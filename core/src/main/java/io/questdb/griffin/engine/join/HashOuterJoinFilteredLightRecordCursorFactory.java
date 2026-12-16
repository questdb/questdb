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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordIdSink;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.MatchFilterScope;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.std.Misc;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Same as HashOuterJoinLightRecordCursorFactory but with added filtering (for non-equality
 * or complex join conditions that use functions).
 */
public class HashOuterJoinFilteredLightRecordCursorFactory extends AbstractJoinRecordCursorFactory implements RightOuterJoinRecordSource {

    private final BuildSide buildSide;
    private final int columnSplit;
    private final long deferredNullKeyBatchRows;
    private final JoinSymbolTableSource filterSymbolTableSource;
    private final boolean hasBucketState;
    private final MatchFilterScope matchFilterScope;
    private final JoinKind joinType;
    private final @Nullable JoinKeyTableRead keyTableRead;
    private final RecordSink masterKeySink;
    private final int @Nullable [] masterSymbolKeyColumnIndices;
    private final JoinNullExtension nullExtension;
    private final @Nullable NullKeyMatch nullKeyMatch;
    private final RecordSink slaveKeySink;
    private final int @Nullable [] slaveSymbolKeyColumnIndices;
    private AbstractHashOuterJoinLightRecordCursor cursor;
    private Function filter;
    private Map joinKeyMap;
    private Map matchIdsMap;
    private @Nullable Function nullKeyCheck;
    private @Nullable RecordCursorFactory nullKeyGate;
    private LongChain slaveChain;
    private @Nullable Function slaveNullKeyCheck;
    private @Nullable SymbolTranslatingRecord symbolTranslatingRecord;

    public HashOuterJoinFilteredLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // INT chain head, for RIGHT and FULL then a BOOLEAN, or the LONG bucket state, see HashJoinBucketStates
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            int columnSplit,
            @NotNull Function filter,
            Plannable joinCondition,
            JoinKind joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            JoinNullExtension nullExtension,
            @Nullable Function nullKeyCheck,
            @Nullable Function slaveNullKeyCheck,
            @Nullable NullKeyMatch nullKeyMatch,
            MatchFilterScope matchFilterScope,
            @Nullable RecordCursorFactory nullKeyGate,
            @Nullable JoinKeyTableRead keyTableRead,
            @Nullable BuildSide buildSide,
            long deferredNullKeyBatchRows
    ) {
        super(metadata, joinCondition, masterFactory, slaveFactory);
        assert deferredNullKeyBatchRows == 0 || joinType.isMasterNulling() && nullKeyMatch == NullKeyMatch.PER_PAIR
                : "deferred NULL key match of a join that NULL-extends no hashed slave row";
        assert buildSide != BuildSide.SMALLER || joinType.isMasterNulling() && masterFactory.recordCursorSupportsRandomAccess()
                && (nullExtension == JoinNullExtension.BY_KEYS || slaveNullKeyCheck != null) : "hashed master lacks random access or a slave NULL key check";
        this.buildSide = buildSide;
        this.deferredNullKeyBatchRows = deferredNullKeyBatchRows;
        this.filter = filter;
        this.nullExtension = nullExtension;
        this.nullKeyCheck = nullKeyCheck;
        this.slaveNullKeyCheck = slaveNullKeyCheck;
        this.nullKeyMatch = nullKeyMatch;
        this.matchFilterScope = matchFilterScope;
        hasBucketState = joinType != JoinKind.LEFT_OUTER && matchFilterScope != MatchFilterScope.PER_PAIR;
        assert !hasBucketState || nullExtension == JoinNullExtension.BY_KEYS && valueTypes.getColumnCount() == 2
                && valueTypes.getColumnType(1) == ColumnType.LONG : "bucket state of a join NULL-extended by its ON residual or without a LONG value";
        assert matchFilterScope != MatchFilterScope.PER_SLAVE_ROW || hasBucketState : "per slave row filter of a LEFT join";
        this.nullKeyGate = nullKeyGate;
        this.keyTableRead = keyTableRead;
        this.masterSymbolKeyColumnIndices = masterSymbolKeyColumnIndices;
        this.slaveSymbolKeyColumnIndices = slaveSymbolKeyColumnIndices;
        try {
            this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                    ? new SymbolTranslatingRecord(
                    configuration,
                    Math.max(masterFactory.getMetadata().getColumnCount(), slaveFactory.getMetadata().getColumnCount()),
                    masterSymbolKeyColumnIndices.length
            )
                    : null;
            this.masterKeySink = masterKeySink;
            this.slaveKeySink = slaveKeySink;
            this.joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
            this.slaveChain = new LongChain(configuration.getSqlHashJoinLightValuePageSize(), configuration.getSqlHashJoinLightValueMaxPages(), true);
            this.columnSplit = columnSplit;
            this.joinType = joinType;
            if (joinType != JoinKind.LEFT_OUTER && !hasBucketState) {
                matchIdsMap = MapFactory.createUnorderedMap(configuration, RecordIdSink.RECORD_ID_COLUMN_TYPE, ArrayColumnTypes.EMPTY, false, false);
            }
            this.filterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return joinType == JoinKind.LEFT_OUTER && masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            switch (joinType) {
                case LEFT_OUTER:
                    cursor = new HashLeftOuterJoinLightRecordCursor(
                            columnSplit,
                            NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                            joinKeyMap,
                            slaveChain
                    );
                    break;
                case RIGHT_OUTER:
                case FULL_OUTER:
                    cursor = new HashRightOrFullOuterJoinLightRecordCursor(
                            columnSplit,
                            NullRecordFactory.getInstance(masterFactory.getMetadata()),
                            NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                            joinKeyMap,
                            matchIdsMap,
                            slaveChain
                    );
                    break;
                default:
                    assert false : "invalid join type " + joinType;
            }
            this.joinKeyMap = null;
            this.slaveChain = null;
            this.matchIdsMap = null;
        }

        RecordCursor slaveCursor = slaveFactory.getCursor(executionContext);
        RecordCursor masterCursor = null;
        try {
            masterCursor = masterFactory.getCursor(executionContext);
            if (buildSide == BuildSide.SMALLER
                    && BuildSide.smaller(masterCursor.sizeEstimate(), slaveCursor.sizeEstimate(), BuildSide.SLAVE) == BuildSide.MASTER) {
                final RecordCursor temp = masterCursor;
                masterCursor = slaveCursor;
                slaveCursor = temp;
                slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                ((HashRightOrFullOuterJoinLightRecordCursor) cursor).of(masterCursor, slaveCursor, executionContext, true);
                return cursor;
            }
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext);
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor);
            Misc.free(masterCursor);
            // of() binds the per-query tracker and reopens the slave chain, join map and match-ids map
            // before it can throw; close() frees them under that tracker and resets isOpen for reuse.
            Misc.free(cursor);
            throw e;
        }
    }

    @Override
    public RightOuterJoinRecord getRightOuterJoinRecord() {
        return cursor != null ? (RightOuterJoinRecord) cursor.getRecord() : null;
    }

    @Override
    public int getScanDirection() {
        return joinType == JoinKind.LEFT_OUTER ? masterFactory.getScanDirection() : SCAN_DIRECTION_OTHER;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Hash ").val(outerJoinTypeToString(joinType)).val(" Outer Join Light");
        sink.optAttr("condition", joinCondition);
        if (nullExtension == JoinNullExtension.BY_ON_RESIDUAL) {
            sink.attr("impliedKey").val(true);
        }
        if (keyTableRead != null) {
            sink.attr("keyTable").val(keyTableRead.table());
        }
        if (deferredNullKeyBatchRows > 0) {
            sink.attr("nullKeyMatchBatch").val(deferredNullKeyBatchRows);
        }
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.attr("filter").val(filter);
        sink.child(masterFactory);
        sink.child("Hash", slaveFactory);
        if (nullKeyGate != null) {
            sink.child("Null key gate", nullKeyGate);
        }
    }

    protected static CharSequence outerJoinTypeToString(JoinKind joinType) {
        return switch (joinType) {
            case LEFT_OUTER -> "Left";
            case RIGHT_OUTER -> "Right";
            case FULL_OUTER -> "Full";
            default -> "Unknown";
        };
    }

    @Override
    protected void _close() {
        final AbstractHashOuterJoinLightRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final Function nullKeyCheck = this.nullKeyCheck;
        this.nullKeyCheck = null;
        final Function slaveNullKeyCheck = this.slaveNullKeyCheck;
        this.slaveNullKeyCheck = null;
        final RecordCursorFactory nullKeyGate = this.nullKeyGate;
        this.nullKeyGate = null;
        final Map joinKeyMap = this.joinKeyMap;
        this.joinKeyMap = null;
        final Map matchIdsMap = this.matchIdsMap;
        this.matchIdsMap = null;
        final LongChain slaveChain = this.slaveChain;
        this.slaveChain = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, nullKeyCheck);
        failure = Misc.freeBestEffort(failure, slaveNullKeyCheck);
        failure = Misc.freeBestEffort(failure, nullKeyGate);
        failure = Misc.freeBestEffort(failure, joinKeyMap);
        failure = Misc.freeBestEffort(failure, slaveChain);
        if (matchIdsMap != joinKeyMap) {
            failure = Misc.freeBestEffort(failure, matchIdsMap);
        }
        failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
        CairoException.rethrowCleanupFailure(failure);
    }

    private abstract class AbstractHashOuterJoinFilteredLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        final HashOuterJoinNullKeys nullKeys;

        AbstractHashOuterJoinFilteredLightRecordCursor(int columnSplit, Map joinKeyMap, LongChain slaveChain) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord);
            nullKeys = new HashOuterJoinNullKeys(new NullKeyChains(), filter, joinKeyMap, masterKeySink, nullExtension, nullKeyCheck, slaveNullKeyCheck,
                    nullKeyMatch, nullKeyGate, keyTableRead, masterFactory.getMetadata(), slaveFactory.getMetadata(), deferredNullKeyBatchRows);
        }

        @Override
        public void close() {
            Throwable failure = nullKeys.closeBestEffort(null);
            try {
                super.close();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            // _close() detaches the filter and the NULL key checks before it frees this cursor
            failure = Function.cursorClosedBestEffort(failure, filter);
            failure = Function.cursorClosedBestEffort(failure, nullKeyCheck);
            failure = Function.cursorClosedBestEffort(failure, slaveNullKeyCheck);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void toTop() {
            super.toTop();
            nullKeys.toTop();
            filter.toTop();
            if (nullKeyCheck != null) {
                nullKeyCheck.toTop();
            }
            if (slaveNullKeyCheck != null) {
                slaveNullKeyCheck.toTop();
            }
        }

        @Override
        protected void ofWithoutAdopt(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            super.ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            nullKeys.of(sqlExecutionContext);
        }

        void initFunctions(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (nullKeyCheck != null) {
                nullKeyCheck.init(masterCursor, sqlExecutionContext);
            }
            if (slaveNullKeyCheck != null) {
                slaveNullKeyCheck.init(slaveCursor, sqlExecutionContext);
            }
        }

        private final class NullKeyChains implements HashOuterJoinNullKeys.SlaveChains {
            private LongChain.Cursor chain;

            @Override
            public long chainHead(MapValue value) {
                return value.getInt(0);
            }

            @Override
            public boolean hasPassingSlaveRow(Function filter, Record joined, long skippedChainHead) {
                // Reads the rows in the reverse of the slave's order, as the skipped chain returns its own.
                final LongChain.Cursor skipped = slaveChain.getCursor((int) skippedChainHead);
                for (long i = slaveChain.valueCount() - 1; i > -1; i--) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (i == skipped.nextIndex()) {
                        skipped.next();
                        continue;
                    }
                    slaveCursor.recordAt(slaveRecord, slaveChain.valueAt(i));
                    if (filter.getBool(joined)) {
                        return true;
                    }
                }
                return false;
            }

            @Override
            public boolean hasSeveralRows(MapValue value) {
                final LongChain.Cursor rows = slaveChain.getCursor(value.getInt(0));
                rows.next();
                return rows.hasNext();
            }

            @Override
            public boolean nextChainRow() {
                if (chain.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, chain.next());
                    return true;
                }
                return false;
            }

            @Override
            public void toChain(long chainHead) {
                chain = slaveChain.getCursor((int) chainHead);
            }

            @Override
            public void toRow(long rowId) {
                slaveCursor.recordAt(slaveRecord, rowId);
            }
        }
    }

    private class HashLeftOuterJoinLightRecordCursor extends AbstractHashOuterJoinFilteredLightRecordCursor {
        private final boolean isFilterPerMasterRow = matchFilterScope == MatchFilterScope.PER_MASTER_ROW;
        private final OuterJoinRecord record;

        public HashLeftOuterJoinLightRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain);
            record = new OuterJoinRecord(columnSplit, nullRecord);
            isOpen = false;
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
            }

            if (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                record.hasSlave(true);
                while (slaveChainCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    if (isFilterPerMasterRow || filter.getBool(record)) {
                        return true;
                    }
                }
            }

            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterKeySink);
                MapValue value = key.findValue();
                record.hasSlave(true);
                if (value != null && (!isFilterPerMasterRow || filter.getBool(record)) && !nullKeys.isChainSkipped(record, value)) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    while (slaveChainCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (isFilterPerMasterRow || filter.getBool(record)) {
                            return true;
                        }
                    }
                }
                slaveChainCursor = null;
                if (!nullKeys.isMasterRowDropped(masterRecord, record, value)) {
                    record.hasSlave(false);
                    return true;
                }
            }

            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return masterCursor.isKnownEmpty();
        }

        @Override
        protected boolean isSlaveNullExtended() {
            return true;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            // No row of a master known to hold none probes the hash table, so the slave goes unread.
            isMapBuilt = masterCursor.isKnownEmpty();
            record.of(masterRecord, slaveRecord);
            initFunctions(masterCursor, slaveCursor, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                        slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    /**
     * Joins a RIGHT or FULL join: hashes the slave and probes it with the master, or, when {@link #swapped}, hashes the
     * master and probes it with the slave. The probed rows it NULL-extends come out as it reads them, the hashed ones
     * last. A match filter it evaluates once per row of one input, see {@link MatchFilterScope}, it tests on each
     * probed row before it walks the key's rows when the filter reads the probed input, and on the hashed rows of a
     * key at its first probe otherwise, see {@link HashJoinBucketStates}; the state of each key then records which
     * hashed rows matched, in place of {@link #matchIdsMap}.
     */
    private class HashRightOrFullOuterJoinLightRecordCursor extends AbstractHashOuterJoinFilteredLightRecordCursor {
        private final @Nullable HashJoinBucketStates bucketStates;
        private final @Nullable Map matchIdsMap;
        private final Record masterNullRecord;
        private final FullOuterJoinRecord record;
        // The chain head and the map value address of the key whose hashed rows the cursor tests as it walks them.
        private int bucketChainHead;
        private long bucketValueAddress;
        private boolean isBucketTested;
        private boolean isHashedNullExtended;
        private boolean isProbeEnded;
        private boolean isProbeFiltered;
        private boolean isProbedNullExtended;
        private MapRecordCursor mapCursor;
        private RecordSink masterCursorSink;
        private RecordSink slaveCursorSink;
        private boolean swapped;
        private LongChain.Cursor unmatchedChainCursor;

        public HashRightOrFullOuterJoinLightRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                Map matchIdsMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain);
            this.masterNullRecord = masterNullRecord;
            record = new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            this.matchIdsMap = matchIdsMap;
            bucketStates = hasBucketState ? new HashJoinBucketStates() : null;
            isOpen = false;
        }

        @Override
        public void close() {
            if (isOpen && matchIdsMap != null) {
                matchIdsMap.close();
            }
            isBucketTested = false;
            Misc.free(bucketStates);
            mapCursor = Misc.free(mapCursor);
            super.close();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            final SymbolTable st;
            if (columnIndex < columnSplit) {
                RecordCursor cursor = swapped ? slaveCursor : masterCursor;
                st = cursor.getSymbolTable(columnIndex);
            } else {
                RecordCursor cursor = swapped ? masterCursor : slaveCursor;
                st = cursor.getSymbolTable(columnIndex - columnSplit);
            }
            return isNullExtended(columnIndex) ? wrapNullExtendedSymbolTable(columnIndex, st) : st;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                if (bucketStates != null) {
                    populateRowIDHashMapWithBucketState(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, keyRecord);
                } else {
                    populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, keyRecord);
                }
                isMapBuilt = true;
                nullKeys.findNullKeyChain(masterNullRecord);
                hasMaster(true);
            }

            if (!isProbeEnded && (bucketStates != null ? hasNextProbedByBucket() : hasNextProbed())) {
                return true;
            }
            if (!isHashedNullExtended) {
                return false;
            }
            if (nullKeys.isMatchDeferred()) {
                return hasNextDeferred();
            }
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            if (bucketStates != null) {
                return hasNextUnmatchedByBucket();
            }
            while (true) {
                if (unmatchedChainCursor != null) {
                    while (unmatchedChainCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        slaveCursor.recordAt(slaveRecord, unmatchedChainCursor.next());
                        if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                            return true;
                        }
                    }
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final long chainHead = nullKeys.nextUnmatchedChain(mapCursor);
                if (chainHead == HashOuterJoinNullKeys.NO_CHAIN) {
                    return false;
                }
                unmatchedChainCursor = slaveChain.getCursor((int) chainHead);
            }
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            final SymbolTable st;
            if (columnIndex < columnSplit) {
                RecordCursor cursor = swapped ? slaveCursor : masterCursor;
                st = cursor.newSymbolTable(columnIndex);
            } else {
                RecordCursor cursor = swapped ? masterCursor : slaveCursor;
                st = cursor.newSymbolTable(columnIndex - columnSplit);
            }
            return isNullExtended(columnIndex) ? NullIncludingSymbolTable.wrapOwned(st) : st;
        }

        @Override
        public void toTop() {
            super.toTop();
            unmatchedChainCursor = null;
            mapCursor = null;
            isProbeEnded = false;
            hasMaster(true);
            isBucketTested = false;
            if (bucketStates != null) {
                // A built hash table keeps the states of the keys the cursor finished testing.
                if (isMapBuilt) {
                    bucketStates.abort();
                } else {
                    bucketStates.clear();
                }
            }
            if (!isMapBuilt && matchIdsMap != null) {
                matchIdsMap.clear();
            }
        }

        private void hasMaster(boolean value) {
            if (swapped) {
                record.hasSlave(value);
            } else {
                record.hasMaster(value);
            }
        }

        /**
         * Moves to the next row of the hashed rows of the key the cursor walks, see {@link #toKeyRows}: the next one
         * when the walk passes them all, else the next one that passes the filter, which it records in the state of
         * the key, see {@link HashJoinBucketStates}; seals the state once the last row passes or the rows end. False
         * past the last row.
         */
        private boolean hasNextBucketRow() {
            assert bucketStates != null;
            while (slaveChainCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final long rowId = slaveChainCursor.next();
                slaveCursor.recordAt(slaveRecord, rowId);
                if (!isBucketTested) {
                    return true;
                }
                if (filter.getBool(record)) {
                    bucketStates.pass(rowId);
                    if (!slaveChainCursor.hasNext()) {
                        sealBucket();
                    }
                    return true;
                }
                final long passed = bucketStates.passedBeforeFirstFail();
                if (passed > 0) {
                    // The rows before this one, the first to fail, all passed: list them from the head of the chain,
                    // then walk on past this row.
                    bucketStates.beginPassedRows();
                    slaveChainCursor = slaveChain.getCursor(bucketChainHead);
                    for (long i = 0; i < passed; i++) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        bucketStates.addPassedRow(slaveChainCursor.next());
                    }
                    slaveChainCursor.next();
                }
                bucketStates.fail();
            }
            slaveChainCursor = null;
            if (isBucketTested) {
                sealBucket();
            }
            return false;
        }

        /**
         * Moves to the next row the probe emits when the cursor evaluates the filter once per row of one input, see
         * {@link #hasNextProbed}: a hashed row of the key of the probed row that pairs with it, see {@link #toKeyRows},
         * or a probed row the join NULL-extends.
         */
        private boolean hasNextProbedByBucket() {
            assert bucketStates != null;
            if (bucketStates.hasWindowRow()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveCursor.recordAt(slaveRecord, bucketStates.nextWindowRow());
                return true;
            }
            if (slaveChainCursor != null && hasNextBucketRow()) {
                return true;
            }
            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterCursorSink);
                MapValue value = key.findValue();
                if (value != null && toKeyRows(value)) {
                    return true;
                }
                if (isProbedNullExtended) {
                    hasSlave(false);
                    return true;
                }
            }
            isProbeEnded = true;
            if (isHashedNullExtended) {
                hasMaster(false);
                hasSlave(true);
            }
            return false;
        }

        /**
         * Moves to the next hashed row no probed row matched, once the probe ended, for a cursor that records the
         * matches in the states of the keys, see {@link HashJoinBucketStates}: each row of a key no probed row found
         * or whose rows all fail, and each row of a key the filter split that is not one of its passing rows. False
         * past the last row.
         */
        private boolean hasNextUnmatchedByBucket() {
            assert bucketStates != null;
            while (true) {
                if (unmatchedChainCursor != null) {
                    while (unmatchedChainCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long rowId = unmatchedChainCursor.next();
                        if (!bucketStates.skipsWindowRow(rowId)) {
                            slaveCursor.recordAt(slaveRecord, rowId);
                            return true;
                        }
                    }
                    unmatchedChainCursor = null;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (!mapCursor.hasNext()) {
                    return false;
                }
                final MapValue value = mapCursor.getRecord().getValue();
                final long state = value.getLong(1);
                if (state != HashJoinBucketStates.ALL_PASS) {
                    if (state > -1) {
                        bucketStates.openWindow(state);
                    }
                    unmatchedChainCursor = slaveChain.getCursor(value.getInt(0));
                }
            }
        }

        private void sealBucket() {
            assert bucketStates != null;
            joinKeyMap.valueAt(bucketValueAddress).putLong(1, bucketStates.seal());
            isBucketTested = false;
        }

        /**
         * Starts the hashed rows of {@code value}, the key of the probed row, that pair with the probed row and moves
         * to the first; false when none does. A filter over the probed input passes or fails them all, and marks the
         * key's rows matched when it passes. Over the hashed input, the state of the key decides: no row, every row, the
         * rows of its window, or, for a key not tested yet, the rows that pass as the cursor tests them, see
         * {@link #hasNextBucketRow}.
         */
        private boolean toKeyRows(MapValue value) {
            assert bucketStates != null;
            if (isProbeFiltered) {
                // The filter reads no hashed column, so the NULL hashed side leaves its value as it is.
                hasSlave(false);
                if (!filter.getBool(record)) {
                    return false;
                }
                if (value.getLong(1) != HashJoinBucketStates.ALL_PASS) {
                    value.putLong(1, HashJoinBucketStates.ALL_PASS);
                }
                return toUnfilteredRows(value.getInt(0));
            }
            final long state = value.getLong(1);
            if (state == HashJoinBucketStates.EMPTY) {
                return false;
            }
            if (state == HashJoinBucketStates.ALL_PASS) {
                return toUnfilteredRows(value.getInt(0));
            }
            hasSlave(true);
            if (state > -1) {
                bucketStates.openWindow(state);
                slaveCursor.recordAt(slaveRecord, bucketStates.nextWindowRow());
                return true;
            }
            assert state == HashJoinBucketStates.UNFILTERED;
            bucketChainHead = value.getInt(0);
            bucketValueAddress = value.getStartAddress();
            isBucketTested = true;
            slaveChainCursor = slaveChain.getCursor(bucketChainHead);
            return hasNextBucketRow();
        }

        private boolean toUnfilteredRows(int chainHead) {
            slaveChainCursor = slaveChain.getCursor(chainHead);
            // A key has at least one row.
            slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
            hasSlave(true);
            return true;
        }

        /**
         * Moves to the next row of the NULL key chain no probed row passes the ON residual with, once the probe ended,
         * for a join that defers matching them, see {@link HashOuterJoinNullKeys#isMatchDeferred}: reads the probed rows
         * once, from the first, for each batch of the chain's rows until each row of the batch is matched or the probed
         * rows end, and returns the rows of the batch left unmatched. False past the last row of the chain.
         */
        private boolean hasNextDeferred() {
            while (!nullKeys.nextDeferredRow()) {
                if (!nullKeys.loadDeferredRows(slaveRecord, matchIdsMap)) {
                    return false;
                }
                hasMaster(true);
                masterCursor.toTop();
                while (masterCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (!nullKeys.matchDeferredRows(record, slaveRecord, matchIdsMap)) {
                        break;
                    }
                }
                hasMaster(false);
            }
            return true;
        }

        /**
         * Moves to the next row the probe emits: a pair of rows that passes the ON residual, or a probed row the join
         * NULL-extends; false once the probed rows end, when the join records that the probe ended.
         */
        private boolean hasNextProbed() {
            if (slaveChainCursor != null) {
                while (slaveChainCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    if (filter.getBool(record)) {
                        nullKeys.recordMatch(slaveRecord, matchIdsMap);
                        return true;
                    }
                }
                slaveChainCursor = null;
            }

            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                hasSlave(true);
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterCursorSink);
                MapValue value = key.findValue();
                if (isHashedNullExtended) {
                    nullKeys.matchNullKeyRows(record, slaveRecord, matchIdsMap, value);
                }
                if (value != null && !nullKeys.isChainSkipped(record, value)) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    while (slaveChainCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        hasSlave(true);
                        if (filter.getBool(record)) {
                            nullKeys.recordMatch(slaveRecord, matchIdsMap);
                            return true;
                        }
                    }
                }
                slaveChainCursor = null;
                if (isProbedNullExtended && !nullKeys.isMasterRowDropped(masterRecord, record, value)) {
                    hasSlave(false);
                    return true;
                }
            }
            isProbeEnded = true;
            if (isHashedNullExtended) {
                nullKeys.endMaster();
                hasMaster(false);
                hasSlave(true);
            }
            return false;
        }

        private void hasSlave(boolean value) {
            if (swapped) {
                record.hasMaster(value);
            } else {
                record.hasSlave(value);
            }
        }

        private boolean isNullExtended(int columnIndex) {
            return columnIndex < columnSplit ? joinType.isMasterNulling() : joinType.isSlaveNulling();
        }

        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext, boolean swapped) throws SqlException {
            if (!isOpen) {
                if (matchIdsMap != null) {
                    matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                    matchIdsMap.reopen();
                }
                if (bucketStates != null) {
                    bucketStates.of(sqlExecutionContext.getMemoryTracker());
                }
            }
            if (bucketStates != null) {
                bucketStates.clear();
            }
            isBucketTested = false;
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            this.swapped = swapped;
            // A filter over the probed input passes or fails each probed row whatever hashed row pairs with it.
            isProbeFiltered = matchFilterScope == (swapped ? MatchFilterScope.PER_SLAVE_ROW : MatchFilterScope.PER_MASTER_ROW);
            isHashedNullExtended = swapped ? joinType.isSlaveNulling() : joinType.isMasterNulling();
            isProbedNullExtended = swapped ? joinType.isMasterNulling() : joinType.isSlaveNulling();
            nullKeys.setMasterHashed(swapped);
            if (swapped) {
                record.of(slaveRecord, masterRecord);
                this.masterCursorSink = slaveKeySink;
                this.slaveCursorSink = masterKeySink;
            } else {
                record.of(masterRecord, slaveRecord);
                this.masterCursorSink = masterKeySink;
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
            // The filter source mirrors this cursor's getSymbolTable(): when swapped, master/slave
            // columns resolve against the swapped-back cursors. Adopt master/slave last so an
            // initFunctions() throw leaves them unset for the getCursor() catch.
            if (swapped) {
                initFunctions(slaveCursor, masterCursor, sqlExecutionContext);
            } else {
                initFunctions(masterCursor, slaveCursor, sqlExecutionContext);
            }
            this.mapCursor = Misc.free(mapCursor);
            this.unmatchedChainCursor = null;
            this.isProbeEnded = false;
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            of(masterCursor, slaveCursor, sqlExecutionContext, false);
        }
    }
}
