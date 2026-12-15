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
    private final boolean isFilterPerMasterRow;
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
            @Transient ColumnTypes valueTypes, // this expected to be just INT + optional BOOLEAN, we store chain references in map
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
            boolean isFilterPerMasterRow,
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
        this.isFilterPerMasterRow = isFilterPerMasterRow;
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
            if (joinType != JoinKind.LEFT_OUTER) {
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
                    nullKeyMatch, nullKeyGate, keyTableRead, getMetadata(), deferredNullKeyBatchRows);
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
            nullKeys.restartDeferredRows();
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
     * last.
     */
    private class HashRightOrFullOuterJoinLightRecordCursor extends AbstractHashOuterJoinFilteredLightRecordCursor {
        private final Map matchIdsMap;
        private final Record masterNullRecord;
        private final FullOuterJoinRecord record;
        private boolean isHashedNullExtended;
        private boolean isProbeEnded;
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
            isOpen = false;
        }

        @Override
        public void close() {
            if (isOpen) {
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
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, keyRecord);
                isMapBuilt = true;
                nullKeys.findNullKeyChain(masterNullRecord);
                hasMaster(true);
            }

            if (!isProbeEnded && hasNextProbed()) {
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
                if (!mapCursor.hasNext()) {
                    return false;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final int chainHead = mapCursor.getRecord().getValue().getInt(0);
                unmatchedChainCursor = nullKeys.isUnmatchedChainSkipped(chainHead) ? null : slaveChain.getCursor(chainHead);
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
            if (!isMapBuilt) {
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
                matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            this.swapped = swapped;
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
