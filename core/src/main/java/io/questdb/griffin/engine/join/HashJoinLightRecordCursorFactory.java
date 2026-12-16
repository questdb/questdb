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
            final boolean isMasterBuilt = isMasterHashedAtOpen(masterCursor, slaveCursor);
            isMasterHashed = isMasterBuilt;
            if (isMasterBuilt) {
                final RecordCursor temp = masterCursor;
                masterCursor = slaveCursor;
                slaveCursor = temp;
            }

            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext, isMasterBuilt);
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
     * Whether the last cursor the factory opened hashes the master rather than the slave.
     */
    @TestOnly
    public boolean isMasterHashed() {
        return isMasterHashed;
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

    private static void populateRowIDHashMap(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map keyMap,
            RecordSink recordSink,
            LongChain rowIDChain,
            Record keyRecord
    ) {
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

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

    /**
     * Whether the cursor the factory opens hashes its master: the input the compile chose, see {@link BuildSide}, or,
     * where the row counts of the tables that bound the two inputs decide, the input the rule picks from the row
     * counts the scans opened with, see {@link BuildSideRule#chooseAtExecution}, so that the factory hashes the input a
     * new compile would. Where neither input is proven never to hold more rows than the other, the input the rule
     * picks from the sizes the cursors report and the row bounds of the inputs whose cursors cannot tell, see
     * {@link BuildSideRule#chooseBySize}. Without a rule, the input whose cursor reports fewer rows, and the slave when
     * either cursor cannot tell or both report as many.
     */
    private boolean isMasterHashedAtOpen(RecordCursor masterCursor, RecordCursor slaveCursor) {
        return switch (buildSideRule != null ? buildSideRule.chooseAtExecution() : buildSide) {
            case MASTER -> true;
            case FIXED_MASTER, SLAVE -> false;
            case SMALLER -> {
                final long masterRows = masterCursor.sizeEstimate();
                final long slaveRows = slaveCursor.sizeEstimate();
                yield (buildSideRule != null
                        ? buildSideRule.chooseBySize(masterRows, slaveRows)
                        : BuildSide.smaller(masterRows, slaveRows, BuildSide.SLAVE)) == BuildSide.MASTER;
            }
        };
    }

    private class HashJoinRecordCursor extends AbstractJoinCursor {
        private final Map joinKeyMap;
        private final JoinRecord record;
        private final LongChain slaveChain;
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

            final Record masterRecord = masterCursor.getRecord();
            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterCursorSink);
                MapValue value = key.findValue();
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

            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterCursorSink);
                MapValue value = key.findValue();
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
            if (swapped || slaveFilter != null) {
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
            while (rowCount.get() > 0 && masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterCursorSink);
                MapValue value = key.findValue();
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
                Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, keyRecord);
                isMapBuilt = true;
                isMapEmpty = joinKeyMap.size() == 0;
                if (keyTable != null) {
                    keyTable.of(joinKeyMap, masterCursorSink);
                }
            }
        }

        private void calculateSizeFiltered(SqlExecutionCircuitBreaker circuitBreaker, Counter counter, Function slaveFilter) {
            countChain(circuitBreaker, counter, slaveFilter);
            while (masterCursor.hasNext()) {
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

        private boolean hasNextFiltered(Function slaveFilter) {
            while (true) {
                while (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (isNextChainRowPassing(slaveFilter)) {
                        return true;
                    }
                }
                slaveChainCursor = null;
                if (!masterCursor.hasNext()) {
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
                boolean swapped
        ) throws SqlException {
            if (!isOpen) {
                isOpen = true;
                joinKeyMap.setMemoryTracker(executionContext.getMemoryTracker());
                joinKeyMap.reopen();
                slaveChain.setMemoryTracker(executionContext.getMemoryTracker());
                slaveChain.reopen();
            }
            this.circuitBreaker = executionContext.getCircuitBreaker();
            masterRecord = masterCursor.getRecord();
            slaveRecord = slaveCursor.getRecordB();
            this.swapped = swapped;
            if (swapped) {
                record.of(slaveRecord, masterRecord);
                this.masterCursorSink = slaveKeySink;
                this.slaveCursorSink = masterSink;
            } else {
                record.of(masterRecord, slaveRecord);
                this.masterCursorSink = masterSink;
                this.slaveCursorSink = slaveKeySink;
            }
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.setMemoryTracker(executionContext.getMemoryTracker());
                if (swapped) {
                    symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                            masterSymbolKeyColumnIndices, slaveSymbolKeyColumnIndices);
                } else {
                    symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                            slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
                }
            }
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
    }
}
