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
import io.questdb.cairo.RecordChain;
import io.questdb.cairo.RecordIdSink;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.MatchFilterScope;
import io.questdb.griffin.plan.logical.NullKeyMatch;
import io.questdb.std.Misc;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.outerJoinTypeToString;

/**
 * Same as HashOuterJoinRecordCursorFactory but with added filtering (for non-equality
 * or complex join conditions that use functions).
 */
public class HashOuterJoinFilteredRecordCursorFactory extends AbstractJoinRecordCursorFactory implements RightOuterJoinRecordSource {
    private final int columnSplit;
    private final long deferredNullKeyBatchRows;
    private final JoinSymbolTableSource filterSymbolTableSource;
    private final boolean hasBucketState;
    private final boolean isFilterPerMasterRow;
    private final JoinKind joinType;
    private final @Nullable JoinKeyTableRead keyTableRead;
    private final RecordSink masterSink;
    private final JoinNullExtension nullExtension;
    private final @Nullable NullKeyMatch nullKeyMatch;
    private final RecordSink slaveKeySink;
    private AbstractHashOuterJoinRecordCursor cursor;
    private Function filter;
    private Map joinKeyMap;
    private Map matchIdsMap;
    private @Nullable Function nullKeyCheck;
    private @Nullable RecordCursorFactory nullKeyGate;
    private RecordChain slaveChain;
    private SymbolTranslatingRecord symbolTranslatingRecord;

    public HashOuterJoinFilteredRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // LONG chain head, tail and row count, then the LONG bucket state, see HashJoinBucketStates
            RecordSink masterSink,
            RecordSink slaveKeySink,
            RecordSink slaveChainSink,
            int columnSplit,
            @NotNull Function filter,
            Plannable joinCondition,
            JoinKind joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            JoinNullExtension nullExtension,
            @Nullable Function nullKeyCheck,
            @Nullable NullKeyMatch nullKeyMatch,
            MatchFilterScope matchFilterScope,
            @Nullable RecordCursorFactory nullKeyGate,
            @Nullable JoinKeyTableRead keyTableRead,
            long deferredNullKeyBatchRows
    ) {
        super(metadata, joinCondition, masterFactory, slaveFactory);
        assert deferredNullKeyBatchRows == 0 || joinType.isMasterNulling() && nullKeyMatch == NullKeyMatch.PER_PAIR
                : "deferred NULL key match of a join that NULL-extends no slave row";
        this.deferredNullKeyBatchRows = deferredNullKeyBatchRows;
        this.filter = filter;
        this.nullExtension = nullExtension;
        this.nullKeyCheck = nullKeyCheck;
        this.nullKeyMatch = nullKeyMatch;
        isFilterPerMasterRow = matchFilterScope == MatchFilterScope.PER_MASTER_ROW;
        hasBucketState = joinType != JoinKind.LEFT_OUTER && matchFilterScope != MatchFilterScope.PER_PAIR;
        assert !hasBucketState || nullExtension == JoinNullExtension.BY_KEYS && valueTypes.getColumnCount() == 4
                && valueTypes.getColumnType(3) == ColumnType.LONG : "bucket state of a join NULL-extended by its ON residual or without a LONG value";
        assert matchFilterScope != MatchFilterScope.PER_SLAVE_ROW || hasBucketState : "per slave row filter of a LEFT join";
        this.nullKeyGate = nullKeyGate;
        this.keyTableRead = keyTableRead;
        try {
            this.masterSink = masterSink;
            this.slaveKeySink = slaveKeySink;
            this.joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
            this.slaveChain = new RecordChain(slaveFactory.getMetadata(),
                    slaveChainSink,
                    configuration.getSqlHashJoinLightValuePageSize(),
                    configuration.getSqlHashJoinValuePageSize(),
                    configuration.getSqlHashJoinValueMaxPages());
            this.columnSplit = columnSplit;
            this.joinType = joinType;
            if (joinType != JoinKind.LEFT_OUTER && !hasBucketState) {
                matchIdsMap = MapFactory.createUnorderedMap(configuration, RecordIdSink.RECORD_ID_COLUMN_TYPE, ArrayColumnTypes.EMPTY, false, false);
            }
            this.filterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
            this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                    ? new SymbolTranslatingRecord(configuration, slaveFactory.getMetadata().getColumnCount(), slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices)
                    : null;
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
                    cursor = new HashLeftOuterJoinFilteredRecordCursor(
                            columnSplit,
                            NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                            joinKeyMap,
                            slaveChain
                    );
                    break;
                case RIGHT_OUTER:
                    cursor = new HashRightOuterJoinFilteredRecordCursor(
                            columnSplit,
                            NullRecordFactory.getInstance(masterFactory.getMetadata()),
                            joinKeyMap,
                            matchIdsMap,
                            slaveChain
                    );
                    break;
                case FULL_OUTER:
                    cursor = new HashFullOuterJoinFilteredRecordCursor(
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
            cursor.of(masterCursor, slaveCursor, executionContext);
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor);
            Misc.free(masterCursor);
            // of() reopens the join map (and, for FULL/RIGHT, the match-ids map) under the bound
            // per-query tracker before it can throw; close() frees them (and the slave chain) under
            // that tracker and resets isOpen for reuse.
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
        sink.type("Hash ").val(outerJoinTypeToString(joinType)).val(" Outer Join");
        sink.optAttr("condition", joinCondition);
        if (nullExtension == JoinNullExtension.BY_ON_RESIDUAL) {
            sink.attr("impliedKey").val(true);
        }
        if (keyTableRead != null) {
            sink.attr("keyTable").val(keyTableRead.table());
        }
        HashOuterJoinNullKeys.toPlan(sink, deferredNullKeyBatchRows);
        sink.attr("filter").val(filter);
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.child(masterFactory);
        sink.child("Hash", slaveFactory);
        if (nullKeyGate != null) {
            sink.child("Null key gate", nullKeyGate);
        }
    }

    @Override
    protected void _close() {
        final AbstractHashOuterJoinRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final Function nullKeyCheck = this.nullKeyCheck;
        this.nullKeyCheck = null;
        final RecordCursorFactory nullKeyGate = this.nullKeyGate;
        this.nullKeyGate = null;
        final Map joinKeyMap = this.joinKeyMap;
        this.joinKeyMap = null;
        final Map matchIdsMap = this.matchIdsMap;
        this.matchIdsMap = null;
        final RecordChain slaveChain = this.slaveChain;
        this.slaveChain = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, nullKeyCheck);
        failure = Misc.freeBestEffort(failure, nullKeyGate);
        failure = Misc.freeBestEffort(failure, joinKeyMap);
        failure = Misc.freeBestEffort(failure, slaveChain);
        if (matchIdsMap != joinKeyMap) {
            failure = Misc.freeBestEffort(failure, matchIdsMap);
        }
        failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    protected boolean isSlaveHashed() {
        return true;
    }

    private abstract class AbstractHashOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinRecordCursor {
        // The states of the keys of a RIGHT or FULL join that evaluates its filter once per row of one input, see
        // MatchFilterScope and HashJoinBucketStates; null for any other join.
        final @Nullable HashJoinBucketStates bucketStates;
        final HashOuterJoinNullKeys nullKeys;
        // The chain head and the map value address of the key whose rows the cursor tests as it walks them.
        private long bucketChainHead;
        private long bucketValueAddress;
        private boolean isBucketTested;
        private boolean isUnmatchedChainRead;
        boolean isProbeEnded;

        AbstractHashOuterJoinFilteredRecordCursor(int columnSplit, Map joinKeyMap, RecordChain slaveChain) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord);
            nullKeys = new HashOuterJoinNullKeys(new NullKeyChains(), filter, joinKeyMap, masterSink, nullExtension, nullKeyCheck, null, nullKeyMatch, nullKeyGate,
                    keyTableRead, masterFactory.getMetadata(), slaveFactory.getMetadata(), deferredNullKeyBatchRows);
            bucketStates = hasBucketState ? new HashJoinBucketStates() : null;
        }

        @Override
        public void close() {
            isBucketTested = false;
            isUnmatchedChainRead = false;
            Misc.free(bucketStates);
            Throwable failure = nullKeys.closeBestEffort(null);
            try {
                super.close();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            // _close() detaches the filter and the NULL key check before it frees this cursor
            failure = Function.cursorClosedBestEffort(failure, filter);
            failure = Function.cursorClosedBestEffort(failure, nullKeyCheck);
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
            isBucketTested = false;
            isUnmatchedChainRead = false;
            isProbeEnded = false;
            if (bucketStates != null) {
                // A built hash table keeps the states of the keys the cursor finished testing.
                if (isMapBuilt) {
                    bucketStates.abort();
                } else {
                    bucketStates.clear();
                }
            }
        }

        /**
         * Moves to the next slave row of the NULL key chain no master row passes the ON residual with, once the probe
         * ended, for a join that defers matching them, see {@link HashOuterJoinNullKeys#hasNextDeferred}: the passes
         * over the master pair its rows with the slave row on {@code record}, which then NULL-extends the slave row.
         */
        boolean hasNextDeferred(RightOuterJoinRecord record, Map matchIdsMap) {
            record.hasMaster(true);
            final boolean hasRow = nullKeys.hasNextDeferred(masterCursor, record, slaveRecord, matchIdsMap);
            record.hasMaster(false);
            return hasRow;
        }

        /**
         * Moves to the next row of the key the cursor walks, see {@link #toKeyRows}: the next one when the walk passes
         * them all, else the next one that passes the filter on {@code joined}, which it records in the state of the
         * key, see {@link HashJoinBucketStates}; seals the state once the rows end. False past the last row.
         */
        boolean hasNextBucketRow(Record joined) {
            assert bucketStates != null;
            while (slaveChain.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (!isBucketTested) {
                    return true;
                }
                final long rowId = slaveRecord.getRowId();
                if (filter.getBool(joined)) {
                    bucketStates.pass(rowId);
                    return true;
                }
                final long passed = bucketStates.passedBeforeFirstFail();
                if (passed > 0) {
                    // The rows before this one, the first to fail, all passed: list them from the head of the chain,
                    // then walk on past this row.
                    bucketStates.beginPassedRows();
                    slaveChain.of(bucketChainHead);
                    for (long i = 0; i < passed; i++) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        slaveChain.hasNext();
                        bucketStates.addPassedRow(slaveRecord.getRowId());
                    }
                    slaveChain.hasNext();
                }
                bucketStates.fail();
            }
            useSlaveCursor = false;
            if (isBucketTested) {
                joinKeyMap.valueAt(bucketValueAddress).putLong(3, bucketStates.seal());
                isBucketTested = false;
            }
            return false;
        }

        /**
         * Moves to the next row the probe emits from the key the cursor walks, see {@link #toKeyRows}: a row of the
         * window of passing rows, or the next row of the walk.
         */
        boolean hasNextKeyRow(Record joined) {
            assert bucketStates != null;
            if (bucketStates.hasWindowRow()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveChain.recordAt(slaveRecord, bucketStates.nextWindowRow());
                return true;
            }
            return useSlaveCursor && hasNextBucketRow(joined);
        }

        /**
         * Moves to the next slave row no master row matched, once the probe ended: each row of a key no master row
         * found or whose rows all fail, and each row of a key the filter split that is not one of its passing rows.
         * False past the last row.
         */
        boolean hasNextUnmatchedByBucket(MapRecordCursor keys) {
            assert bucketStates != null;
            while (true) {
                if (isUnmatchedChainRead) {
                    while (slaveChain.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (!bucketStates.skipsWindowRow(slaveRecord.getRowId())) {
                            return true;
                        }
                    }
                    isUnmatchedChainRead = false;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (!keys.hasNext()) {
                    return false;
                }
                final MapValue value = keys.getRecord().getValue();
                final long state = value.getLong(3);
                if (state != HashJoinBucketStates.ALL_PASS) {
                    if (state > -1) {
                        bucketStates.openWindow(state);
                    }
                    slaveChain.of(value.getLong(0));
                    isUnmatchedChainRead = true;
                }
            }
        }

        /**
         * Starts the slave rows of {@code value}, the key of the master row, that pair with the master row on
         * {@code joined} and moves to the first; false when none does. A filter over the master passes or fails them
         * all, and marks the key's rows matched when it passes. Over the slave, the state of the key decides: no row,
         * every row, the rows of its window, or, for a key not tested yet, the rows that pass as the cursor tests them,
         * see {@link #hasNextBucketRow}.
         */
        boolean toKeyRows(MapValue value, Record joined) {
            assert bucketStates != null;
            final long state;
            if (isFilterPerMasterRow) {
                if (!filter.getBool(joined)) {
                    return false;
                }
                if (value.getLong(3) != HashJoinBucketStates.ALL_PASS) {
                    value.putLong(3, HashJoinBucketStates.ALL_PASS);
                }
                state = HashJoinBucketStates.ALL_PASS;
            } else {
                state = value.getLong(3);
            }
            if (state == HashJoinBucketStates.EMPTY) {
                return false;
            }
            if (state > -1) {
                bucketStates.openWindow(state);
                slaveChain.recordAt(slaveRecord, bucketStates.nextWindowRow());
                return true;
            }
            if (state == HashJoinBucketStates.UNFILTERED) {
                bucketChainHead = value.getLong(0);
                bucketValueAddress = value.getStartAddress();
                isBucketTested = true;
            }
            slaveChain.of(value.getLong(0));
            useSlaveCursor = true;
            return hasNextBucketRow(joined);
        }

        @Override
        protected void ofWithoutAdopt(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (bucketStates != null) {
                if (!isOpen) {
                    bucketStates.of(sqlExecutionContext.getMemoryTracker());
                }
                bucketStates.clear();
            }
            isBucketTested = false;
            isUnmatchedChainRead = false;
            isProbeEnded = false;
            super.ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            nullKeys.of(sqlExecutionContext);
        }

        void populateHashMap(RecordCursor slaveCursor) {
            final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
            if (bucketStates != null) {
                populateRecordHashMapWithBucketState(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            } else {
                populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            }
        }

        void initFunctions(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (nullKeyCheck != null) {
                nullKeyCheck.init(masterCursor, sqlExecutionContext);
            }
        }

        private final class NullKeyChains implements HashOuterJoinNullKeys.SlaveChains {
            @Override
            public long chainHead(MapValue value) {
                return value.getLong(0);
            }

            @Override
            public boolean hasPassingSlaveRow(Function filter, Record joined, long skippedChainHead) {
                final MapRecordCursor keys = joinKeyMap.getCursor();
                try {
                    while (keys.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long chainHead = keys.getRecord().getValue().getLong(0);
                        if (chainHead == skippedChainHead) {
                            continue;
                        }
                        slaveChain.of(chainHead);
                        while (slaveChain.hasNext()) {
                            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                            if (filter.getBool(joined)) {
                                return true;
                            }
                        }
                    }
                    return false;
                } finally {
                    keys.toTop();
                }
            }

            @Override
            public boolean hasSeveralRows(MapValue value) {
                return value.getLong(2) > 1;
            }

            @Override
            public boolean nextChainRow() {
                return slaveChain.hasNext();
            }

            @Override
            public void toChain(long chainHead) {
                slaveChain.of(chainHead);
            }

            @Override
            public void toRow(long rowId) {
                slaveChain.recordAt(slaveRecord, rowId);
            }
        }
    }

    private class HashFullOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinFilteredRecordCursor {
        private final @Nullable Map matchIdsMap;
        private final Record masterNullRecord;
        private final FullOuterJoinRecord record;
        private MapRecordCursor mapCursor;

        public HashFullOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                Map matchIdsMap,
                RecordChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain);
            this.masterNullRecord = masterNullRecord;
            record = new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            this.matchIdsMap = matchIdsMap;
        }

        @Override
        public void close() {
            if (isOpen && matchIdsMap != null) {
                matchIdsMap.close();
            }
            mapCursor = Misc.free(mapCursor);
            super.close();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                populateHashMap(slaveCursor);
                isMapBuilt = true;
                nullKeys.findNullKeyChain(masterNullRecord);
                record.hasMaster(true);
            }
            if (bucketStates != null) {
                return hasNextByBucket();
            }
            if (!isProbeEnded) {
                if (hasNextProbed()) {
                    return true;
                }
                isProbeEnded = true;
                nullKeys.endMaster();
                record.hasMaster(false);
                record.hasSlave(true);
            }
            return nullKeys.isMatchDeferred() ? hasNextDeferred(record, matchIdsMap) : hasNextUnmatched();
        }

        @Override
        public void toTop() {
            super.toTop();
            mapCursor = null;
            record.hasMaster(true);
            if (!isMapBuilt && matchIdsMap != null) {
                matchIdsMap.clear();
            }
        }

        @Override
        protected boolean isMasterNullExtended() {
            return true;
        }

        @Override
        protected boolean isSlaveNullExtended() {
            return true;
        }

        /**
         * Moves to the next row of a join that evaluates its filter once per row of one input: a pair of rows that
         * passes it, a master row NULL-extended, or, once the master ends, a slave row no master row matched.
         */
        private boolean hasNextByBucket() {
            if (!isProbeEnded) {
                if (hasNextKeyRow(record)) {
                    return true;
                }
                if (masterCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    record.hasSlave(true);
                    final MapKey key = joinKeyMap.withKey();
                    key.put(masterRecord, masterSink);
                    final MapValue value = key.findValue();
                    if (value == null || !toKeyRows(value, record)) {
                        record.hasSlave(false);
                    }
                    return true;
                }
                isProbeEnded = true;
                record.hasMaster(false);
                record.hasSlave(true);
            }
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            return hasNextUnmatchedByBucket(mapCursor);
        }

        /**
         * Moves to the next row the probe emits: a pair of rows that passes the ON residual, or a master row the join
         * NULL-extends; false once the master rows end.
         */
        private boolean hasNextProbed() {
            if (useSlaveCursor) {
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (filter.getBool(record)) {
                        nullKeys.recordMatch(slaveRecord, matchIdsMap);
                        return true;
                    }
                }
                useSlaveCursor = false;
            }
            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                record.hasSlave(true);
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterSink);
                MapValue value = key.findValue();
                nullKeys.matchNullKeyRows(record, slaveRecord, matchIdsMap, value);
                if (value != null && !nullKeys.isChainSkipped(record, value)) {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    while (slaveChain.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (filter.getBool(record)) {
                            nullKeys.recordMatch(slaveRecord, matchIdsMap);
                            return true;
                        }
                    }
                }
                useSlaveCursor = false;
                if (!nullKeys.isMasterRowDropped(masterRecord, record, value)) {
                    record.hasSlave(false);
                    return true;
                }
            }
            return false;
        }

        /**
         * Moves to the next slave row no master row matched, once the probe ended, see
         * {@link HashOuterJoinNullKeys#nextUnmatchedChain}; false past the last.
         */
        private boolean hasNextUnmatched() {
            if (useSlaveCursor) {
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                        return true;
                    }
                }
                useSlaveCursor = false;
            }
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final long chainHead = nullKeys.nextUnmatchedChain(mapCursor);
                if (chainHead == HashOuterJoinNullKeys.NO_CHAIN) {
                    return false;
                }
                slaveChain.of(chainHead);
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                        useSlaveCursor = true;
                        return true;
                    }
                }
            }
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen && matchIdsMap != null) {
                matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            record.of(masterRecord, slaveRecord);
            // Adopt the cursors last so an initFunctions() throw leaves them unset for the getCursor() catch.
            initFunctions(masterCursor, slaveCursor, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            this.mapCursor = Misc.free(mapCursor);
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class HashLeftOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinFilteredRecordCursor {
        private final OuterJoinRecord record;

        public HashLeftOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                RecordChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain);
            record = new OuterJoinRecord(columnSplit, nullRecord);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
            }

            if (useSlaveCursor) {
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (isFilterPerMasterRow || filter.getBool(record)) {
                        return true;
                    }
                }
            }

            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterSink);
                MapValue value = key.findValue();
                record.hasSlave(true);
                if (value != null && (!isFilterPerMasterRow || filter.getBool(record)) && !nullKeys.isChainSkipped(record, value)) {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    while (slaveChain.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (isFilterPerMasterRow || filter.getBool(record)) {
                            return true;
                        }
                    }
                }
                useSlaveCursor = false;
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
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class HashRightOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinFilteredRecordCursor {
        private final @Nullable Map matchIdsMap;
        private final Record masterNullRecord;
        private final RightOuterJoinRecord record;
        private MapRecordCursor mapCursor;

        public HashRightOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                Map matchIdsMap,
                RecordChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain);
            masterNullRecord = nullRecord;
            record = new RightOuterJoinRecord(columnSplit, nullRecord);
            this.matchIdsMap = matchIdsMap;
        }

        @Override
        public void close() {
            if (isOpen && matchIdsMap != null) {
                matchIdsMap.close();
            }
            mapCursor = Misc.free(mapCursor);
            super.close();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        protected boolean isMasterNullExtended() {
            return true;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                populateHashMap(slaveCursor);
                isMapBuilt = true;
                nullKeys.findNullKeyChain(masterNullRecord);
                record.hasMaster(true);
            }
            if (bucketStates != null) {
                return hasNextByBucket();
            }
            if (!isProbeEnded) {
                if (hasNextProbed()) {
                    return true;
                }
                isProbeEnded = true;
                nullKeys.endMaster();
                record.hasMaster(false);
            }
            return nullKeys.isMatchDeferred() ? hasNextDeferred(record, matchIdsMap) : hasNextUnmatched();
        }

        @Override
        public void toTop() {
            super.toTop();
            mapCursor = null;
            record.hasMaster(true);
            if (!isMapBuilt && matchIdsMap != null) {
                matchIdsMap.clear();
            }
        }

        /**
         * Moves to the next row of a join that evaluates its filter once per row of one input: a pair of rows that
         * passes it, or, once the master ends, a slave row no master row matched.
         */
        private boolean hasNextByBucket() {
            if (!isProbeEnded) {
                if (hasNextKeyRow(record)) {
                    return true;
                }
                while (masterCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final MapKey key = joinKeyMap.withKey();
                    key.put(masterRecord, masterSink);
                    final MapValue value = key.findValue();
                    if (value != null && toKeyRows(value, record)) {
                        return true;
                    }
                }
                isProbeEnded = true;
                record.hasMaster(false);
            }
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            return hasNextUnmatchedByBucket(mapCursor);
        }

        /**
         * Moves to the next pair of rows the probe emits that passes the ON residual; false once the master rows end.
         */
        private boolean hasNextProbed() {
            if (useSlaveCursor) {
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (filter.getBool(record)) {
                        nullKeys.recordMatch(slaveRecord, matchIdsMap);
                        return true;
                    }
                }
                useSlaveCursor = false;
            }
            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterSink);
                MapValue value = key.findValue();
                nullKeys.matchNullKeyRows(record, slaveRecord, matchIdsMap, value);
                if (value != null && !nullKeys.isChainSkipped(record, value)) {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    while (slaveChain.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (filter.getBool(record)) {
                            nullKeys.recordMatch(slaveRecord, matchIdsMap);
                            return true;
                        }
                    }
                    useSlaveCursor = false;
                }
            }
            return false;
        }

        /**
         * Moves to the next slave row no master row matched, once the probe ended, see
         * {@link HashOuterJoinNullKeys#nextUnmatchedChain}; false past the last.
         */
        private boolean hasNextUnmatched() {
            if (useSlaveCursor) {
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                        return true;
                    }
                }
                useSlaveCursor = false;
            }
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final long chainHead = nullKeys.nextUnmatchedChain(mapCursor);
                if (chainHead == HashOuterJoinNullKeys.NO_CHAIN) {
                    return false;
                }
                slaveChain.of(chainHead);
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                        useSlaveCursor = true;
                        return true;
                    }
                }
            }
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen && matchIdsMap != null) {
                matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            record.of(masterRecord, slaveRecord);
            initFunctions(masterCursor, slaveCursor, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            this.mapCursor = Misc.free(mapCursor);
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
