/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.griffin.engine.join;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.BuildSideRule;
import io.questdb.std.Misc;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class HashJoinLightRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    // A join that hashes the smaller input, see BuildSide.SMALLER, hashes a slave that cannot tell its size until it
    // holds more than this many rows per row of a master that tells its size, and then hashes the master instead.
    private static final long MAX_SLAVE_ROWS_PER_MASTER_ROW = 8;
    private final BuildSide buildSide;
    private final @Nullable BuildSideRule buildSideRule;
    private final @Nullable JoinKeyTable keyTable;
    private final RecordSink masterSink;
    private final int @Nullable [] masterSymbolKeyColumnIndices;
    private final RecordSink slaveKeySink;
    private final JoinSymbolTableSource slaveFilterSymbolTableSource;
    private final int @Nullable [] slaveSymbolKeyColumnIndices;
    private HashJoinRecordCursor cursor;
    private boolean isMasterHashed;
    private boolean isMasterHashedInstead;
    private @Nullable Function slaveFilter;
    private @Nullable SymbolTranslatingRecord symbolTranslatingRecord;

    /**
     * {@code slaveFilter} reads columns of the slave alone. A cursor that hashes its master evaluates it once for each
     * slave row whose key the master holds, and one that hashes its slave once per pair of rows it joins.
     * {@code keyTable} publishes the table of a join that hashes its slave to an outer join under it; null when none
     * reads it.
     */
    public HashJoinLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // this expected to be just 2 INTs, we store chain references in map
            RecordSink masterSink,
            RecordSink slaveKeySink,
            int columnSplit,
            Plannable joinCondition,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            BuildSide buildSide,
            @Nullable BuildSideRule buildSideRule,
            @Nullable Function slaveFilter,
            @Nullable JoinKeyTable keyTable
    ) {
        super(metadata, joinCondition, masterFactory, slaveFactory);
        assert buildSide != BuildSide.SMALLER && buildSideRule == null || masterFactory.recordCursorSupportsRandomAccess()
                : "hashed master lacks random access";
        // Operator planning gave the slave random access, of its own or from a copy, while the input to hash was open.
        assert buildSideRule == null || slaveFactory.recordCursorSupportsRandomAccess() : "hashed slave lacks random access";
        assert keyTable == null || (buildSide == BuildSide.FIXED_MASTER || buildSide == BuildSide.SLAVE) && buildSideRule == null
                : "published key table of a join that may hash its master";
        this.buildSide = buildSide;
        this.keyTable = keyTable;
        this.buildSideRule = buildSideRule;
        this.slaveFilter = slaveFilter;
        this.slaveFilterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
        this.masterSymbolKeyColumnIndices = masterSymbolKeyColumnIndices;
        this.slaveSymbolKeyColumnIndices = slaveSymbolKeyColumnIndices;
        try {
            this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null ?
                    new SymbolTranslatingRecord(configuration, Math.max(masterFactory.getMetadata().getColumnCount(), slaveFactory.getMetadata().getColumnCount()),
                            masterSymbolKeyColumnIndices.length) : null;
            this.masterSink = masterSink;
            this.slaveKeySink = slaveKeySink;
            this.cursor = new HashJoinRecordCursor(columnSplit, configuration, joinColumnTypes, valueTypes);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return buildSide == BuildSide.FIXED_MASTER && masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor slaveCursor = slaveFactory.getCursor(executionContext);
        RecordCursor masterCursor = null;
        try {
            masterCursor = masterFactory.getCursor(executionContext);
            long buildRowLimit = -1;
            final boolean isMasterBuilt = switch (buildSideRule != null ? buildSideRule.chooseAtExecution() : buildSide) {
                case MASTER -> true;
                case FIXED_MASTER, SLAVE -> false;
                case SMALLER -> {
                    final long masterRows = masterCursor.sizeEstimate();
                    final long slaveRows = slaveCursor.sizeEstimate();
                    // Both cursors tell their sizes: the join hashes the smaller input. Neither or only the slave
                    // tells: the join hashes the slave. Only the master tells, L rows: the join hashes the slave until
                    // it outgrows MAX_SLAVE_ROWS_PER_MASTER_ROW * L rows, then drops that hash and hashes the master
                    // instead, see hashMasterInstead(). The switch costs the most just past that limit, where it also
                    // reads the slave rows it hashed again, by row id, and probes with them, up to about twice the
                    // work of hashing the slave whole; the more the slave holds, the more the smaller hash saves.
                    // Without row count estimates of filtered inputs this is the best tradeoff available: a master
                    // that cannot tell its size stays streamed, as a trial on it would delay the first row by a scan
                    // nothing bounds, and a slave up to 8 times the master stays hashed.
                    if (masterRows > -1 && slaveRows < 0) {
                        buildRowLimit = masterRows > Long.MAX_VALUE / MAX_SLAVE_ROWS_PER_MASTER_ROW
                                ? Long.MAX_VALUE : masterRows * MAX_SLAVE_ROWS_PER_MASTER_ROW;
                        yield false;
                    }
                    yield BuildSide.smaller(masterRows, slaveRows, BuildSide.SLAVE) == BuildSide.MASTER;
                }
            };
            isMasterHashed = isMasterBuilt;
            isMasterHashedInstead = false;
            if (isMasterBuilt) {
                final RecordCursor temp = masterCursor;
                masterCursor = slaveCursor;
                slaveCursor = temp;
            }

            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext, isMasterBuilt, buildRowLimit);
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor);
            Misc.free(masterCursor);
            // of() binds the per-query tracker and reopens the join map, slave chain and caches before it adopts
            // the cursors; close() frees them under that tracker and resets isOpen so the factory is reusable.
            Misc.free(cursor);
            throw e;
        }
    }

    @Override
    public int getScanDirection() {
        return buildSide == BuildSide.FIXED_MASTER ? masterFactory.getScanDirection() : SCAN_DIRECTION_OTHER;
    }

    /**
     * Whether the last cursor the factory opened hashes the master rather than the slave, final once the cursor has
     * built its hash table.
     */
    @TestOnly
    public boolean isMasterHashed() {
        return isMasterHashed;
    }

    /**
     * Whether the last cursor the factory opened hashed its slave first and its master instead, once the slave
     * outgrew {@link #MAX_SLAVE_ROWS_PER_MASTER_ROW} rows per master row; final once the cursor has built its hash
     * table.
     */
    @TestOnly
    public boolean isMasterHashedInstead() {
        return isMasterHashedInstead;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return masterFactory.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Hash Join Light");
        sink.attr("condition").val(joinCondition);
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        if (slaveFilter != null) {
            sink.attr("filter").val(slaveFilter);
        }
        if (buildSide == BuildSide.MASTER) {
            sink.child(slaveFactory);
            sink.child("Hash", masterFactory);
        } else {
            sink.child(masterFactory);
            sink.child("Hash", slaveFactory);
        }
    }

    /**
     * Hashes the rows of {@code cursor} after those {@code rowIDChain} holds, and stops at the row that would take the
     * chain past {@code maxRowCount} rows without hashing it. Returns whether the cursor ran out of rows first.
     */
    private static boolean populateRowIDHashMap(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map keyMap,
            RecordSink recordSink,
            LongChain rowIDChain,
            Record keyRecord,
            long maxRowCount
    ) {
        final Record record = cursor.getRecord();
        long rowCount = rowIDChain.valueCount();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (rowCount++ == maxRowCount) {
                return false;
            }

            MapKey key = keyMap.withKey();
            key.put(keyRecord, recordSink);
            MapValue value = key.createValue();
            if (value.isNew()) {
                value.putInt(0, rowIDChain.put(record.getRowId(), -1));
                value.putInt(1, 1);
            } else {
                value.putInt(0, rowIDChain.put(record.getRowId(), value.getInt(0)));
                value.addInt(1, 1);
            }
        }
        return true;
    }

    @Override
    protected void _close() {
        final HashJoinRecordCursor cursor = this.cursor;
        this.cursor = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        final Function slaveFilter = this.slaveFilter;
        this.slaveFilter = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
        failure = Misc.freeBestEffort(failure, slaveFilter);
        CairoException.rethrowCleanupFailure(failure);
    }

    private class HashJoinRecordCursor extends AbstractJoinCursor {
        private final Map joinKeyMap;
        private final JoinRecord record;
        private final LongChain slaveChain;
        // The most rows the cursor hashes of slaveCursor, which could not tell its size, before it hashes masterCursor
        // instead, see MAX_SLAVE_ROWS_PER_MASTER_ROW; -1 once the input it hashes is final.
        private long buildRowLimit;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isMapBuilt;
        private boolean isMapEmpty;
        private boolean isOpen;
        private RecordSink masterCursorSink;
        private Record masterRecord;
        private LongChain.Cursor slaveChainCursor;
        private RecordSink slaveCursorSink;
        private Record slaveRecord;
        private boolean swapped;
        // The rows of masterCursor that the cursor read while it hashed masterCursor, before it hashed the other input
        // instead: the first values slaveChain holds, by row id in the order it read them. It probes with them before
        // it reads masterCursor on.
        private long trialRowCount;
        // The index into slaveChain of the next of those rows to probe with, -1 when the cursor reads masterCursor on.
        private long trialRowIndex = -1;

        public HashJoinRecordCursor(int columnSplit, CairoConfiguration configuration, ColumnTypes joinColumnTypes, ColumnTypes valueTypes) {
            super(columnSplit);
            try {
                record = new JoinRecord(columnSplit);
                // Lazy variant: the map skeleton is constructed but the native backing is not
                // allocated until the first cursor's of() binds a MemoryTracker and reopens it.
                joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
                slaveChain = new LongChain(configuration.getSqlHashJoinLightValuePageSize(), configuration.getSqlHashJoinLightValueMaxPages(), true);
                isOpen = false;
            } catch (Throwable th) {
                close();
                throw th;
            }
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            buildMapOfSlaveRecords();
            if (isMapEmpty) {
                return;
            }
            if (slaveFilter != null) {
                calculateSizeFiltered(circuitBreaker, counter, slaveFilter);
                return;
            }
            while (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                slaveChainCursor.next();
                counter.inc();
            }

            while (hasNextProbeRow()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final MapValue value = findValue();
                if (value != null) {
                    counter.add(value.getInt(1));
                }
            }
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                if (keyTable != null) {
                    keyTable.clear();
                }
                Throwable failure = Misc.freeBestEffort(null, joinKeyMap);
                failure = Misc.freeBestEffort(failure, slaveChain);
                failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
                try {
                    super.close();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                failure = Function.cursorClosedBestEffort(failure, slaveFilter);
                CairoException.rethrowCleanupFailure(failure);
            }
        }

        /**
         * The slave that the cursor hashes until it holds more than {@link #buildRowLimit} rows may become the input it
         * probes with, and an async filter sizes its frames for a limited read only before it reads its first row, so
         * the cursor passes the hint to that slave too.
         */
        @Override
        public void expectLimitedIteration() {
            masterCursor.expectLimitedIteration();
            if (buildRowLimit > -1) {
                slaveCursor.expectLimitedIteration();
            }
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (columnIndex < columnSplit) {
                RecordCursor cursor = swapped ? slaveCursor : masterCursor;
                return cursor.getSymbolTable(columnIndex);
            } else {
                RecordCursor cursor = swapped ? masterCursor : slaveCursor;
                return cursor.getSymbolTable(columnIndex - columnSplit);
            }
        }

        @Override
        public boolean hasNext() {
            buildMapOfSlaveRecords();
            if (isMapEmpty) {
                return false;
            }
            if (slaveFilter != null) {
                return hasNextFiltered(slaveFilter);
            }
            if (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                return true;
            }

            while (hasNextProbeRow()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final MapValue value = findValue();
                if (value != null) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    // we know cursor has values
                    // advance to get the first value
                    slaveChainCursor.hasNext();
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return masterCursor.isKnownEmpty() || slaveCursor.isKnownEmpty();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (columnIndex < columnSplit) {
                RecordCursor cursor = swapped ? slaveCursor : masterCursor;
                return cursor.newSymbolTable(columnIndex);
            } else {
                RecordCursor cursor = swapped ? masterCursor : slaveCursor;
                return cursor.newSymbolTable(columnIndex - columnSplit);
            }
        }

        @Override
        public long preComputedStateSize() {
            return isMapBuilt ? 1 : 0;
        }

        @Override
        public long remainingMasterRowCount() {
            // Only the LIMIT that reads a growing suffix of the master rows asks, see LimitRecordCursorFactory, and it
            // fixes the master side of every light INNER hash join step it reads, see BuildSide.FIXED_MASTER, so the
            // cursor neither hashes its master nor counts the rows of an input to pick the one it hashes.
            assert !swapped && trialRowIndex < 0 : "master-suffix LIMIT over a light hash join that may hash its master";
            if (slaveFilter != null) {
                return -1;
            }
            final long masterRowsLeft = masterCursor.remainingMasterRowCount();
            if (masterRowsLeft != 0) {
                return -1;
            }
            return slaveChainCursor != null ? slaveChainCursor.remaining() : 0;
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            buildMapOfSlaveRecords();
            if (isMapEmpty) {
                return;
            }
            if (slaveFilter != null) {
                while (rowCount.get() > 0 && hasNextFiltered(slaveFilter)) {
                    rowCount.dec();
                }
                return;
            }
            if (slaveChainCursor != null) {
                rowCount.dec(slaveChainCursor.skip(rowCount.get()));
            }
            while (rowCount.get() > 0 && hasNextProbeRow()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final MapValue value = findValue();
                if (value != null) {
                    final int chainLength = value.getInt(1);
                    if (chainLength <= rowCount.get()) {
                        rowCount.dec(chainLength);
                        slaveChainCursor = null;
                    } else {
                        slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                        slaveChainCursor.skip(rowCount.get());
                        rowCount.clear();
                    }
                }
            }
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            if (trialRowIndex > -1) {
                endTrialRows();
            }
            slaveChainCursor = null;
            if (!isMapBuilt) {
                slaveCursor.toTop();
                joinKeyMap.clear();
                slaveChain.clear();
            }
            if (slaveFilter != null) {
                slaveFilter.toTop();
            }
        }

        private void buildMapOfSlaveRecords() {
            if (!isMapBuilt) {
                if (buildRowLimit < 0) {
                    populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, getKeyRecord(), Long.MAX_VALUE);
                } else if (!populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, getKeyRecord(), buildRowLimit)) {
                    hashMasterInstead();
                    populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, getKeyRecord(), Long.MAX_VALUE);
                }
                buildRowLimit = -1;
                isMapBuilt = true;
                isMapEmpty = joinKeyMap.size() == 0;
                if (keyTable != null) {
                    keyTable.of(joinKeyMap, masterCursorSink);
                }
            }
        }

        private void calculateSizeFiltered(SqlExecutionCircuitBreaker circuitBreaker, Counter counter, Function slaveFilter) {
            countChain(circuitBreaker, counter, slaveFilter);
            while (hasNextProbeRow()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final MapValue value = findValue();
                if (value != null) {
                    if (swapped) {
                        if (slaveFilter.getBool(record)) {
                            counter.add(value.getInt(1));
                        }
                    } else {
                        slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                        countChain(circuitBreaker, counter, slaveFilter);
                    }
                }
            }
        }

        private void countChain(SqlExecutionCircuitBreaker circuitBreaker, Counter counter, Function slaveFilter) {
            while (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (isNextChainRowPassing(slaveFilter)) {
                    counter.inc();
                }
            }
        }

        private MapValue findValue() {
            final MapKey key = joinKeyMap.withKey();
            key.put(masterRecord, masterCursorSink);
            return key.findValue();
        }

        private Record getKeyRecord() {
            return symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
        }

        /**
         * Switches the probe from the rows of masterCursor the cursor read while it hashed masterCursor back to reading
         * masterCursor on.
         */
        private void endTrialRows() {
            trialRowIndex = -1;
            setMasterRecord(masterCursor.getRecord());
        }

        /**
         * Drops the hash of the slave, which holds more than {@link #buildRowLimit} rows, and swaps the inputs, so that
         * the cursor hashes the master and probes with the slave: first with the rows of the slave it hashed and the
         * row past them, by their row ids, and then with the rows the slave reads on, so that it reads each input once
         * and emits the rows in the order a read after toTop() does. The chain keeps the row ids of those rows ahead of
         * the chains of the master, which no key of the map reaches.
         */
        private void hashMasterInstead() {
            assert !swapped : "switch of a cursor that hashes its master";
            // a rebuild after a failure hashes the master whole
            buildRowLimit = -1;
            joinKeyMap.clear();
            slaveChain.put(slaveCursor.getRecord().getRowId(), -1);
            trialRowCount = slaveChain.valueCount();
            trialRowIndex = 0;
            final RecordCursor probeCursor = slaveCursor;
            probeCursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
            slaveCursor = masterCursor;
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            masterCursor = probeCursor;
            orient(masterCursor, slaveCursor, true);
            isMasterHashed = true;
            isMasterHashedInstead = true;
            setMasterRecord(masterCursor.getRecordB());
        }

        /**
         * Moves masterRecord to the next row to probe the hash with: the next of the rows the cursor read of
         * masterCursor while it hashed masterCursor, else the next row of masterCursor.
         */
        private boolean hasNextProbeRow() {
            if (trialRowIndex > -1) {
                if (trialRowIndex < trialRowCount) {
                    masterCursor.recordAt(masterRecord, slaveChain.valueAt(trialRowIndex++));
                    return true;
                }
                endTrialRows();
            }
            return masterCursor.hasNext();
        }

        private boolean hasNextFiltered(Function slaveFilter) {
            while (true) {
                while (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (isNextChainRowPassing(slaveFilter)) {
                        return true;
                    }
                }
                slaveChainCursor = null;
                if (!hasNextProbeRow()) {
                    return false;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final MapValue value = findValue();
                if (value != null && (!swapped || slaveFilter.getBool(record))) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                }
            }
        }

        /**
         * Moves to the next row of the chain. A swapped cursor evaluated the filter on the slave row that found the
         * chain before it started on it.
         */
        private boolean isNextChainRowPassing(Function slaveFilter) {
            slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
            return swapped || slaveFilter.getBool(record);
        }

        private void of(
                RecordCursor masterCursor,
                RecordCursor slaveCursor,
                SqlExecutionContext executionContext,
                boolean swapped,
                long buildRowLimit
        ) throws SqlException {
            if (!isOpen) {
                isOpen = true;
                joinKeyMap.setMemoryTracker(executionContext.getMemoryTracker());
                joinKeyMap.reopen();
                slaveChain.setMemoryTracker(executionContext.getMemoryTracker());
                slaveChain.reopen();
            }
            this.circuitBreaker = executionContext.getCircuitBreaker();
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.setMemoryTracker(executionContext.getMemoryTracker());
            }
            orient(masterCursor, slaveCursor, swapped);
            setMasterRecord(masterCursor.getRecord());
            this.buildRowLimit = buildRowLimit;
            trialRowIndex = -1;
            slaveChainCursor = null;
            // An input known to hold no rows empties the join, which then reads neither input.
            isMapEmpty = masterCursor.isKnownEmpty() || slaveCursor.isKnownEmpty();
            isMapBuilt = isMapEmpty;
            if (slaveFilter != null) {
                slaveFilterSymbolTableSource.of(swapped ? slaveCursor : masterCursor, swapped ? masterCursor : slaveCursor);
                slaveFilter.init(slaveFilterSymbolTableSource, executionContext);
            }
            // Adopt the cursors last so a throw above leaves them unset for the getCursor() catch.
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }

        /**
         * Points the key sinks and the symbol translation at the cursors, {@code slaveCursor} the one to hash;
         * {@code swapped} when that one reads the master. {@link #setMasterRecord} then points the joined record at them.
         */
        private void orient(RecordCursor masterCursor, RecordCursor slaveCursor, boolean swapped) {
            slaveRecord = slaveCursor.getRecordB();
            this.swapped = swapped;
            if (swapped) {
                this.masterCursorSink = slaveKeySink;
                this.slaveCursorSink = masterSink;
            } else {
                this.masterCursorSink = masterSink;
                this.slaveCursorSink = slaveKeySink;
            }
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                if (swapped) {
                    symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                            masterSymbolKeyColumnIndices, slaveSymbolKeyColumnIndices);
                } else {
                    symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                            slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
                }
            }
        }

        /**
         * Points the joined record at {@code masterRecord}, a record of masterCursor, and the record that reads the
         * hashed rows back.
         */
        private void setMasterRecord(Record masterRecord) {
            this.masterRecord = masterRecord;
            if (swapped) {
                record.of(slaveRecord, masterRecord);
            } else {
                record.of(masterRecord, slaveRecord);
            }
        }
    }
}
