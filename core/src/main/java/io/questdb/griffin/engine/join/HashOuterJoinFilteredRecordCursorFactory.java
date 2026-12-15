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
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.JoinContext;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.hasColumnTypeTag;
import static io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.isNullKey;
import static io.questdb.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.outerJoinTypeToString;

/**
 * Same as HashOuterJoinRecordCursorFactory but with added filtering (for non-equality
 * or complex join conditions that use functions).
 */
public class HashOuterJoinFilteredRecordCursorFactory extends AbstractJoinRecordCursorFactory implements OuterJoinRecordSource {
    private final int columnSplit;
    private final JoinSymbolTableSource filterSymbolTableSource;
    // true when SqlOptimiser promoted join keys from a later INNER join or WHERE predicate
    private final boolean isImpliedKey;
    // the filter reads no slave column, so the cursor evaluates it once per master row
    private final boolean isMasterOnlyFilter;
    // the filter reads no master column, so the implied-key cursor evaluates slave existence once during build
    private final boolean isSlaveOnlyFilter;
    private final int joinType;
    private final int @Nullable [] masterNullKeyColIndices;
    private final int @Nullable [] masterNullKeyColTypes;
    private final RecordSink masterSink;
    private final boolean preservesScanOrder;
    private final RecordSink slaveKeySink;
    private final @Nullable CoalescedTagSpec coalescedTagSpec;
    private AbstractHashOuterJoinRecordCursor cursor;
    private Function filter;
    private @Nullable ObjList<JoinKeyFilter> joinKeyFilters;
    private Map joinKeyMap;
    private @Nullable ObjList<JoinKeyFilter> masterOnlyJoinKeyFilters;
    private Map matchIdsMap;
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
            boolean isMasterOnlyFilter,
            boolean isSlaveOnlyFilter,
            int @Nullable [] masterNullKeyColIndices,
            int @Nullable [] masterNullKeyColTypes,
            JoinContext joinContext,
            int joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices
    ) {
        this(
                configuration,
                metadata,
                masterFactory,
                slaveFactory,
                joinColumnTypes,
                valueTypes,
                masterSink,
                slaveKeySink,
                slaveChainSink,
                columnSplit,
                filter,
                isMasterOnlyFilter,
                isSlaveOnlyFilter,
                masterNullKeyColIndices,
                masterNullKeyColTypes,
                joinContext,
                joinType,
                masterSymbolKeyColumnIndices,
                slaveSymbolKeyColumnIndices,
                true
        );
    }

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
            boolean isMasterOnlyFilter,
            boolean isSlaveOnlyFilter,
            int @Nullable [] masterNullKeyColIndices,
            int @Nullable [] masterNullKeyColTypes,
            JoinContext joinContext,
            int joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            boolean preservesScanOrder
    ) {
        this(
                configuration,
                metadata,
                masterFactory,
                slaveFactory,
                joinColumnTypes,
                valueTypes,
                masterSink,
                slaveKeySink,
                slaveChainSink,
                columnSplit,
                filter,
                isMasterOnlyFilter,
                isSlaveOnlyFilter,
                masterNullKeyColIndices,
                masterNullKeyColTypes,
                joinContext,
                joinType,
                masterSymbolKeyColumnIndices,
                slaveSymbolKeyColumnIndices,
                preservesScanOrder,
                null
        );
    }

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
            boolean isMasterOnlyFilter,
            boolean isSlaveOnlyFilter,
            int @Nullable [] masterNullKeyColIndices,
            int @Nullable [] masterNullKeyColTypes,
            JoinContext joinContext,
            int joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            boolean preservesScanOrder,
            @Nullable CoalescedTagSpec tagSpec
    ) {
        super(metadata, joinContext, masterFactory, slaveFactory);
        this.isMasterOnlyFilter = isMasterOnlyFilter;
        this.isSlaveOnlyFilter = isSlaveOnlyFilter;
        this.isImpliedKey = masterNullKeyColIndices != null;
        assert !isImpliedKey || (masterNullKeyColTypes != null && masterNullKeyColIndices.length == masterNullKeyColTypes.length && masterNullKeyColIndices.length > 0);
        this.masterNullKeyColIndices = masterNullKeyColIndices;
        this.masterNullKeyColTypes = masterNullKeyColTypes;
        this.preservesScanOrder = preservesScanOrder;
        this.coalescedTagSpec = tagSpec;
        try {
            this.masterSink = masterSink;
            this.slaveKeySink = slaveKeySink;
            this.joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
            this.slaveChain = new RecordChain(slaveFactory.getMetadata(),
                    slaveChainSink,
                    configuration.getSqlHashJoinValuePageSize(),
                    configuration.getSqlHashJoinValueMaxPages());
            this.columnSplit = columnSplit;
            this.joinType = joinType;
            if (joinType != IQueryModel.JOIN_LEFT_OUTER) {
                matchIdsMap = MapFactory.createUnorderedMap(configuration, RecordIdSink.RECORD_ID_COLUMN_TYPE, ArrayColumnTypes.EMPTY, false, false);
            }
            this.filter = filter;
            this.filterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
            this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                    ? new SymbolTranslatingRecord(configuration, slaveFactory.getMetadata().getColumnCount(), slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices)
                    : null;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public void addJoinKeyFilter(@NotNull JoinKeyFilter filter, boolean isMasterOnly) {
        assert isImpliedKey;
        if (joinKeyFilters == null) {
            joinKeyFilters = new ObjList<>(2);
        }
        joinKeyFilters.add(filter);
        if (isMasterOnly) {
            if (masterOnlyJoinKeyFilters == null) {
                masterOnlyJoinKeyFilters = new ObjList<>(2);
            }
            masterOnlyJoinKeyFilters.add(filter);
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER && masterFactory.followedOrderByAdvice();
    }

    public int getColumnSplit() {
        return columnSplit;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            if (isImpliedKey) {
                cursor = new ImpliedKeyHashOuterJoinFilteredRecordCursor(
                        columnSplit,
                        NullRecordFactory.getInstance(masterFactory.getMetadata()),
                        NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                        joinKeyMap,
                        matchIdsMap,
                        slaveChain
                );
            } else {
                switch (joinType) {
                    case IQueryModel.JOIN_LEFT_OUTER:
                        cursor = new HashLeftOuterJoinFilteredRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                                joinKeyMap,
                                slaveChain
                        );
                        break;
                    case IQueryModel.JOIN_RIGHT_OUTER:
                        cursor = new HashRightOuterJoinFilteredRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(masterFactory.getMetadata()),
                                joinKeyMap,
                                matchIdsMap,
                                slaveChain
                        );
                        break;
                    case IQueryModel.JOIN_FULL_OUTER:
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

    // The record of the RIGHT or FULL join's cursor, see OuterJoinNullCheck.
    @Override
    public @Nullable Record getOuterJoinRecord() {
        return cursor != null ? cursor.getRecord() : null;
    }

    @Override
    public int getScanDirection() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER ? masterFactory.getScanDirection() : SCAN_DIRECTION_OTHER;
    }

    @Override
    public @Nullable RecordCursorFactory getTailWindowBase() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER && filter.isStableWithinExecution() ? masterFactory : null;
    }

    @Override
    public boolean isTailWindowBlocking() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Hash ").val(outerJoinTypeToString(joinType)).val(" Outer Join");
        sink.optAttr("condition", joinContext);
        if (isImpliedKey) {
            sink.attr("impliedKey").val(true);
        }
        sink.attr("filter").val(filter);
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.child(masterFactory);
        sink.child("Hash", slaveFactory);
    }

    @Override
    protected void _close() {
        final AbstractHashOuterJoinRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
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

    // The cursors call this from close() to release what filter.init() built. _close() nulls the
    // filter before it closes the cursor.
    private void filterCursorClosed() {
        if (filter != null) {
            filter.cursorClosed();
        }
    }

    private class HashFullOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinRecordCursor {
        private final Map matchIdsMap;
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
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec, true);
            record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            this.matchIdsMap = matchIdsMap;
        }

        @Override
        public void close() {
            if (isOpen) {
                matchIdsMap.close();
            }
            super.close();
            mapCursor = Misc.free(mapCursor);
            filterCursorClosed();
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
                record.hasMaster(true);
            }

            if (useSlaveCursor && slaveChain.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                do {
                    if (record.hasMaster()) {
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    } else {
                        MapKey keys = matchIdsMap.withKey();
                        keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                        if (keys.findValue() == null) {
                            return true;
                        }
                    }
                } while (slaveChain.hasNext());
                useSlaveCursor = false;
            }

            if (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterSink);
                MapValue value = key.findValue();
                if (value != null) {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    record.hasSlave(true);
                    while (slaveChain.hasNext()) {
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    }
                }

                useSlaveCursor = false;
                record.hasSlave(false);
                return true;
            }

            record.hasMaster(false);
            record.hasSlave(true);
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapValue value = mapCursor.getRecord().getValue();
                slaveChain.of(value.getLong(0));
                while (slaveChain.hasNext()) {
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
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
            filter.toTop();
            // The next probe can grow the map, so hasNext() takes a fresh cursor after it.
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
            // filter.init() resolves symbols through a source over the master/slave cursors. Adopt the
            // cursors last so an init() throw above leaves them unset for the getCursor() catch.
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            this.mapCursor = Misc.free(mapCursor);
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class HashLeftOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinRecordCursor {
        private final OuterJoinRecord record;
        private boolean isKnownEmpty;

        public HashLeftOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                RecordChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec);
            record = tagSpec != null
                    ? new CoalescedTagOuterJoinRecord(columnSplit, nullRecord, tagSpec, getDynamicSymbolDicts())
                    : new OuterJoinRecord(columnSplit, nullRecord);
        }

        @Override
        public void close() {
            super.close();
            filterCursorClosed();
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
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                while (slaveChain.hasNext()) {
                    // a master-only filter passed for this master row before the chain walk began
                    if (isMasterOnlyFilter || filter.getBool(record)) {
                        return true;
                    }
                }
            }

            if (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterSink);
                MapValue value = key.findValue();
                // A filter that reads master columns only has one value per master row, so one
                // evaluation decides the whole chain: skip it or return every entry unfiltered.
                if (value != null && (!isMasterOnlyFilter || isFilterTrueForMasterRow())) {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    record.hasSlave(true);
                    while (slaveChain.hasNext()) {
                        if (isMasterOnlyFilter || filter.getBool(record)) {
                            return true;
                        }
                    }
                }
                useSlaveCursor = false;
                record.hasSlave(false);
                return true;
            }
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return isKnownEmpty;
        }

        @Override
        public void toTop() {
            super.toTop();
            filter.toTop();
        }

        private boolean isFilterTrueForMasterRow() {
            // the filter reads no slave column, so the null slave side cannot change its value
            record.hasSlave(false);
            return filter.getBool(record);
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            // A LEFT join returns no row without a master row, so a master that knows it has none, see
            // RecordCursor.isKnownEmpty(), empties the join. The hash table then stays empty, and the cursor
            // leaves the slave unread.
            isKnownEmpty = masterCursor.isKnownEmpty();
            if (isKnownEmpty) {
                isMapBuilt = true;
            }
            record.of(masterRecord, slaveRecord);
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class HashRightOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinRecordCursor {
        private final Map matchIdsMap;
        private final RightOuterJoinRecord record;
        private MapRecordCursor mapCursor;

        public HashRightOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                Map matchIdsMap,
                RecordChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord);
            record = new RightOuterJoinRecord(columnSplit, nullRecord);
            this.matchIdsMap = matchIdsMap;
        }

        @Override
        public void close() {
            if (isOpen) {
                matchIdsMap.close();
            }
            super.close();
            mapCursor = Misc.free(mapCursor);
            filterCursorClosed();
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
                record.hasMaster(true);
            }

            if (useSlaveCursor) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                while (slaveChain.hasNext()) {
                    if (record.hasMaster()) {
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    } else {
                        MapKey keys = matchIdsMap.withKey();
                        keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                        if (keys.findValue() == null) {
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
                if (value != null) {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    while (slaveChain.hasNext()) {
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    }
                }
            }

            record.hasMaster(false);
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapValue value = mapCursor.getRecord().getValue();
                slaveChain.of(value.getLong(0));
                while (slaveChain.hasNext()) {
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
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
            filter.toTop();
            // The next probe can grow the map, so hasNext() takes a fresh cursor after it.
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
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            this.mapCursor = Misc.free(mapCursor);
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    // Full-fat mirror of HashOuterJoinFilteredLightRecordCursorFactory.ImpliedKeyHashOuterJoinLightRecordCursor.
    private class ImpliedKeyHashOuterJoinFilteredRecordCursor extends AbstractHashOuterJoinRecordCursor {
        private final boolean isPreservingMaster;
        private final boolean isPreservingSlave;
        private final Record masterNullRecord;
        private final ImpliedKeyFilterGate masterOnlyFilterGate = new ImpliedKeyFilterGate();
        private final @Nullable Map matchIdsMap;
        private final @Nullable Decimal128 nullCheckDecimal128;
        private final @Nullable Decimal256 nullCheckDecimal256;
        private final FullOuterJoinRecord record;
        private boolean hasAnyMasterRow;
        private boolean hasAnyNonNullMasterRow;
        private boolean isCurrentMasterKeyNull;
        private boolean isKnownEmpty;
        private boolean isMasterHintScattered;
        private boolean isMasterNullChecked;
        private boolean isPhase3PrunedByMasterNull;
        private boolean isScanningUnmatchedSlave;
        private boolean isSlaveEmpty;
        private boolean isUnmatchedSlaveBucketProbed;
        private boolean masterHasAnyFilterMatch;
        private int phase2ChainSteps;
        private boolean slaveHasAnyFilterMatch;

        public ImpliedKeyHashOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                @Nullable Map matchIdsMap,
                RecordChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec, true);
            assert masterNullKeyColTypes != null;
            this.masterNullRecord = masterNullRecord;
            this.matchIdsMap = matchIdsMap;
            this.nullCheckDecimal128 = hasColumnTypeTag(masterNullKeyColTypes, ColumnType.DECIMAL128) ? new Decimal128() : null;
            this.nullCheckDecimal256 = hasColumnTypeTag(masterNullKeyColTypes, ColumnType.DECIMAL256) ? new Decimal256() : null;
            this.isPreservingMaster = joinType == IQueryModel.JOIN_LEFT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.isPreservingSlave = joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
        }

        @Override
        public void close() {
            if (isOpen && matchIdsMap != null) {
                matchIdsMap.close();
            }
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
                final long slaveRowCount = buildSlaveMap(keyRecord);
                masterOnlyFilterGate.setBucketStats(slaveRowCount, joinKeyMap.size());
                isMapBuilt = true;
            }

            if (useSlaveCursor) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (!isScanningUnmatchedSlave) {
                    while (slaveChain.hasNext()) {
                        if (masterOnlyJoinKeyFilters != null
                                && !masterOnlyFilterGate.isActive()
                                && phase2ChainSteps < ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                && ++phase2ChainSteps == ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                && canPruneCurrentMasterRow()
                                && masterOnlyFilterGate.isRowDroppedOnLongChain(masterOnlyJoinKeyFilters, record)) {
                            break;
                        }
                        if (isMasterOnlyFilter || filter.getBool(record)) {
                            if (isPreservingSlave && isCurrentMasterKeyNull) {
                                markSlaveMatched(slaveRecord);
                            }
                            return true;
                        }
                    }
                    useSlaveCursor = false;
                } else {
                    while (slaveChain.hasNext()) {
                        if (shouldEmitUnmatchedSlave()) {
                            return true;
                        }
                    }
                    useSlaveCursor = false;
                    return false;
                }
            }

            if (!isScanningUnmatchedSlave) {
                assert masterNullKeyColIndices != null && masterNullKeyColTypes != null;
                if (isPreservingSlave && masterOnlyJoinKeyFilters != null && !isMasterNullChecked) {
                    isMasterNullChecked = true;
                    record.hasMaster(false);
                    record.hasSlave(false);
                    isPhase3PrunedByMasterNull = !ImpliedKeyFilterGate.matchesAll(masterOnlyJoinKeyFilters, record);
                }
                while (masterCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    hasAnyMasterRow = true;
                    record.hasMaster(true);

                    if (masterOnlyJoinKeyFilters != null
                            && (!isPreservingSlave || isPhase3PrunedByMasterNull)
                            && masterOnlyFilterGate.isRowDropped(masterOnlyJoinKeyFilters, record)) {
                        continue;
                    }

                    boolean masterOnlyPassed = true;
                    if (isMasterOnlyFilter) {
                        record.hasSlave(false);
                        masterOnlyPassed = filter.getBool(record);
                        if (masterOnlyPassed) {
                            masterHasAnyFilterMatch = true;
                        }
                    }

                    isCurrentMasterKeyNull = isNullKey(
                            masterRecord,
                            masterNullKeyColIndices,
                            masterNullKeyColTypes,
                            nullCheckDecimal128,
                            nullCheckDecimal256
                    );
                    if (!isCurrentMasterKeyNull) {
                        hasAnyNonNullMasterRow = true;
                        if (isPreservingSlave
                                && !isPhase3PrunedByMasterNull
                                && masterOnlyJoinKeyFilters != null
                                && masterOnlyFilterGate.isRowDropped(masterOnlyJoinKeyFilters, record)) {
                            continue;
                        }
                    }
                    long skippedChainHead = -1L;
                    boolean masterDroppedInChain = false;
                    if (masterOnlyPassed) {
                        MapKey key = joinKeyMap.withKey();
                        key.put(masterRecord, masterSink);
                        MapValue value = key.findValue();
                        if (value != null) {
                            final long chainHead = value.getLong(0);
                            if (isCurrentMasterKeyNull) {
                                skippedChainHead = chainHead;
                            }
                            slaveChain.of(chainHead);
                            useSlaveCursor = true;
                            phase2ChainSteps = 0;
                            record.hasSlave(true);
                            while (slaveChain.hasNext()) {
                                if (masterOnlyJoinKeyFilters != null
                                        && !masterOnlyFilterGate.isActive()
                                        && phase2ChainSteps < ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                        && ++phase2ChainSteps == ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                        && canPruneCurrentMasterRow()
                                        && masterOnlyFilterGate.isRowDroppedOnLongChain(masterOnlyJoinKeyFilters, record)) {
                                    masterDroppedInChain = true;
                                    break;
                                }
                                if (isMasterOnlyFilter || filter.getBool(record)) {
                                    if (isPreservingSlave && isCurrentMasterKeyNull) {
                                        markSlaveMatched(slaveRecord);
                                    }
                                    return true;
                                }
                            }
                            useSlaveCursor = false;
                        }
                    }

                    if (!masterDroppedInChain
                            && isPreservingMaster
                            && isCurrentMasterKeyNull
                            && shouldEmitNullExtendedMaster(masterOnlyPassed, skippedChainHead)) {
                        record.hasSlave(false);
                        return true;
                    }
                }
            }

            if (!isPreservingSlave || isPhase3PrunedByMasterNull) {
                return false;
            }
            isScanningUnmatchedSlave = true;
            if (!isUnmatchedSlaveBucketProbed) {
                isUnmatchedSlaveBucketProbed = true;
                record.hasMaster(false);
                record.hasSlave(true);
                MapKey key = joinKeyMap.withKey();
                key.put(masterNullRecord, masterSink);
                MapValue value = key.findValue();
                if (value != null) {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    while (slaveChain.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (shouldEmitUnmatchedSlave()) {
                            return true;
                        }
                    }
                    useSlaveCursor = false;
                }
            }
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return isKnownEmpty;
        }

        @Override
        public void toTop() {
            super.toTop();
            filter.toTop();
            hasAnyMasterRow = false;
            hasAnyNonNullMasterRow = false;
            masterHasAnyFilterMatch = false;
            isCurrentMasterKeyNull = false;
            isMasterNullChecked = false;
            isPhase3PrunedByMasterNull = false;
            isScanningUnmatchedSlave = false;
            isUnmatchedSlaveBucketProbed = false;
            phase2ChainSteps = 0;
            masterOnlyFilterGate.reset(masterOnlyJoinKeyFilters);
            record.hasMaster(true);
            record.hasSlave(true);
            if (matchIdsMap != null) {
                matchIdsMap.clear();
            }
            if (!isMapBuilt) {
                isSlaveEmpty = false;
                slaveHasAnyFilterMatch = false;
            }
        }

        private long buildSlaveMap(Record keyRecord) {
            final long rowCount;
            if (!isSlaveOnlyFilter) {
                rowCount = populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            } else {
                long count = 0;
                final Record rawSlaveRecord = slaveCursor.getRecord();
                record.of(masterRecord, rawSlaveRecord);
                record.hasMaster(false);
                record.hasSlave(true);
                try {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                    while (slaveCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (!slaveHasAnyFilterMatch && filter.getBool(record)) {
                            slaveHasAnyFilterMatch = true;
                        }
                        MapKey key = joinKeyMap.withKey();
                        key.put(keyRecord, slaveKeySink);
                        MapValue value = key.createValue();
                        if (value.isNew()) {
                            long offset = slaveChain.put(rawSlaveRecord, -1);
                            value.putLong(0, offset);
                            value.putLong(1, offset);
                            value.putLong(2, 1);
                        } else {
                            value.putLong(1, slaveChain.put(rawSlaveRecord, value.getLong(1)));
                            value.addLong(2, 1);
                        }
                        count++;
                    }
                } finally {
                    record.of(masterRecord, slaveRecord);
                    record.hasMaster(true);
                    record.hasSlave(true);
                }
                rowCount = count;
            }
            isSlaveEmpty = joinKeyMap.size() == 0;
            return rowCount;
        }

        private boolean canPruneCurrentMasterRow() {
            return !isPreservingSlave || isPhase3PrunedByMasterNull || !isCurrentMasterKeyNull;
        }

        private void markSlaveMatched(Record matchedSlave) {
            assert matchIdsMap != null;
            MapKey keys = matchIdsMap.withKey();
            keys.put(matchedSlave, RecordIdSink.RECORD_ID_SINK);
            keys.createValue();
        }

        private boolean matchesJoinKeyFilters() {
            assert joinKeyFilters != null;
            return ImpliedKeyFilterGate.matchesAll(joinKeyFilters, record);
        }

        private boolean shouldEmitNullExtendedMaster(boolean masterOnlyPassed, long skippedChainHead) {
            if (isSlaveEmpty) {
                return true;
            }
            if (isMasterOnlyFilter) {
                return !masterOnlyPassed;
            }
            if (isSlaveOnlyFilter) {
                return !slaveHasAnyFilterMatch;
            }
            if (joinKeyFilters != null) {
                record.hasMaster(true);
                record.hasSlave(false);
                if (!matchesJoinKeyFilters()) {
                    return false;
                }
            }
            // Phase 2 already evaluated every slave row in the NULL-sentinel bucket against this
            // master row and found no match; skip that bucket so volatile ON predicates are never
            // double-evaluated (and deterministic filters avoid redundant work).
            if (skippedChainHead != -1L && joinKeyMap.size() == 1) {
                return true;
            }
            record.hasMaster(true);
            record.hasSlave(true);
            final MapRecordCursor mapCursor = joinKeyMap.getCursor();
            while (mapCursor.hasNext()) {
                final long chainHead = mapCursor.getRecord().getValue().getLong(0);
                if (chainHead == skippedChainHead) {
                    continue;
                }
                slaveChain.of(chainHead);
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (filter.getBool(record)) {
                        return false;
                    }
                }
            }
            return true;
        }

        private boolean shouldEmitUnmatchedSlave() {
            assert matchIdsMap != null;
            MapKey keys = matchIdsMap.withKey();
            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
            if (keys.findValue() != null) {
                return false;
            }
            if (!hasAnyMasterRow) {
                record.hasMaster(false);
                record.hasSlave(true);
                return true;
            }
            if (isSlaveOnlyFilter) {
                record.hasMaster(false);
                record.hasSlave(true);
                return !filter.getBool(record);
            }
            if (isMasterOnlyFilter) {
                record.hasMaster(false);
                record.hasSlave(true);
                return !masterHasAnyFilterMatch;
            }
            if (joinKeyFilters != null) {
                record.hasMaster(false);
                record.hasSlave(true);
                if (!matchesJoinKeyFilters()) {
                    return false;
                }
            }
            // Phase 2 already evaluated every NULL-key master row against this NULL-key slave row
            // (and would have marked it in matchIdsMap on any match); only non-NULL master rows
            // remain untested, avoiding double evaluation of volatile ON predicates.
            if (!hasAnyNonNullMasterRow) {
                record.hasMaster(false);
                record.hasSlave(true);
                return true;
            }
            if (!isMasterHintScattered) {
                masterCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                isMasterHintScattered = true;
            }
            masterCursor.toTop();
            record.hasMaster(true);
            record.hasSlave(true);
            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (isNullKey(
                        masterRecord,
                        masterNullKeyColIndices,
                        masterNullKeyColTypes,
                        nullCheckDecimal128,
                        nullCheckDecimal256
                )) {
                    continue;
                }
                if (filter.getBool(record)) {
                    record.hasMaster(false);
                    return false;
                }
            }
            record.hasMaster(false);
            return true;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen && matchIdsMap != null) {
                matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            isKnownEmpty = !isPreservingSlave && masterCursor.isKnownEmpty();
            if (isKnownEmpty) {
                isMapBuilt = true;
            }
            isSlaveEmpty = false;
            slaveHasAnyFilterMatch = false;
            hasAnyMasterRow = false;
            hasAnyNonNullMasterRow = false;
            masterHasAnyFilterMatch = false;
            isCurrentMasterKeyNull = false;
            isMasterHintScattered = false;
            isMasterNullChecked = false;
            isPhase3PrunedByMasterNull = false;
            isScanningUnmatchedSlave = false;
            isUnmatchedSlaveBucketProbed = false;
            phase2ChainSteps = 0;
            masterOnlyFilterGate.reset(masterOnlyJoinKeyFilters);
            record.of(masterRecord, slaveRecord);
            record.hasMaster(true);
            record.hasSlave(true);
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
