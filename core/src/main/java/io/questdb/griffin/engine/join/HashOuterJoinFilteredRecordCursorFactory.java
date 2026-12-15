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
    private final JoinSymbolTableSource filterSymbolTableSource;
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
            @Transient ColumnTypes valueTypes, // this expected to be just 3 LONGs, we store chain references in map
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
            boolean isFilterPerMasterRow,
            @Nullable RecordCursorFactory nullKeyGate,
            @Nullable JoinKeyTableRead keyTableRead
    ) {
        super(metadata, joinCondition, masterFactory, slaveFactory);
        this.filter = filter;
        this.nullExtension = nullExtension;
        this.nullKeyCheck = nullKeyCheck;
        this.nullKeyMatch = nullKeyMatch;
        this.isFilterPerMasterRow = isFilterPerMasterRow;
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
            if (joinType != JoinKind.LEFT_OUTER) {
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
        final HashOuterJoinNullKeys nullKeys;

        AbstractHashOuterJoinFilteredRecordCursor(int columnSplit, Map joinKeyMap, RecordChain slaveChain) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord);
            nullKeys = new HashOuterJoinNullKeys(new NullKeyChains(), filter, joinKeyMap, masterSink, nullExtension, nullKeyCheck, null, nullKeyMatch, nullKeyGate,
                    keyTableRead, getMetadata(), 0);
        }

        @Override
        public void close() {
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
            filter.toTop();
            if (nullKeyCheck != null) {
                nullKeyCheck.toTop();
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
        private final Map matchIdsMap;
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
        public boolean hasNext() {
            if (!isMapBuilt) {
                final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
                nullKeys.findNullKeyChain(masterNullRecord);
                record.hasMaster(true);
            }

            if (useSlaveCursor && slaveChain.hasNext()) {
                do {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (record.hasMaster()) {
                        if (filter.getBool(record)) {
                            nullKeys.recordMatch(slaveRecord, matchIdsMap);
                            return true;
                        }
                    } else {
                        if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                            return true;
                        }
                    }
                } while (slaveChain.hasNext());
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

            nullKeys.endMaster();
            record.hasMaster(false);
            record.hasSlave(true);
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapValue value = mapCursor.getRecord().getValue();
                if (nullKeys.isUnmatchedChainSkipped(value.getLong(0))) {
                    continue;
                }
                slaveChain.of(value.getLong(0));
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                        useSlaveCursor = true;
                        return true;
                    }
                }
            }

            return false;
        }

        @Override
        public void toTop() {
            super.toTop();
            mapCursor = null;
            record.hasMaster(true);
            if (!isMapBuilt) {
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

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen) {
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
        private final Map matchIdsMap;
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
        protected boolean isMasterNullExtended() {
            return true;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
                nullKeys.findNullKeyChain(masterNullRecord);
                record.hasMaster(true);
            }

            if (useSlaveCursor) {
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (record.hasMaster()) {
                        if (filter.getBool(record)) {
                            nullKeys.recordMatch(slaveRecord, matchIdsMap);
                            return true;
                        }
                    } else {
                        if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                            return true;
                        }
                    }
                }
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
                }
            }

            nullKeys.endMaster();
            record.hasMaster(false);
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapValue value = mapCursor.getRecord().getValue();
                if (nullKeys.isUnmatchedChainSkipped(value.getLong(0))) {
                    continue;
                }
                slaveChain.of(value.getLong(0));
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (nullKeys.isSlaveRowUnmatched(record, slaveRecord, matchIdsMap)) {
                        useSlaveCursor = true;
                        return true;
                    }
                }
            }

            return false;
        }

        @Override
        public void toTop() {
            super.toTop();
            mapCursor = null;
            record.hasMaster(true);
            if (!isMapBuilt) {
                matchIdsMap.clear();
            }
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen) {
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
