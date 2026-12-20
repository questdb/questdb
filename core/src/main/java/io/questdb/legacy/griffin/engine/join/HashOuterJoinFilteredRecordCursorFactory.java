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

package io.questdb.legacy.griffin.engine.join;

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
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.legacy.griffin.model.JoinContext;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.BUCKET_ALL_PASS;
import static io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.BUCKET_EMPTY;
import static io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.BUCKET_UNFILTERED;
import static io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.hasColumnTypeTag;
import static io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.isNullKey;
import static io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory.outerJoinTypeToString;

/**
 * Same as HashOuterJoinRecordCursorFactory but with added filtering (for non-equality
 * or complex join conditions that use functions).
 */
public class HashOuterJoinFilteredRecordCursorFactory extends AbstractLegacyJoinRecordCursorFactory implements OuterJoinRecordSource {
    private static final int WALK_COMPACTING = 2;
    private static final int WALK_NORMAL = 0;
    private static final int WALK_UNFILTERED_PASS = 1;

    private final int columnSplit;
    private final JoinSymbolTableSource filterSymbolTableSource;
    // true when SqlOptimiser promoted join keys from a later INNER join or WHERE predicate
    private final boolean isImpliedKey;
    // the filter reads no slave column, so outer join cursors evaluate it once per hit master row
    private final boolean isMasterOnlyFilter;
    // the filter reads no master column, so RIGHT/FULL outer join cursors evaluate it lazily per
    // hit bucket, and the implied-key cursor evaluates slave existence once during build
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
    private @Nullable DirectLongList filteredRowIds;
    private @Nullable ObjList<JoinKeyFilter> joinKeyFilters;
    private Map joinKeyMap;
    private @Nullable ObjList<JoinKeyFilter> masterOnlyJoinKeyFilters;
    private @Nullable Map matchIdsMap;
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
        assert !(isMasterOnlyFilter && isSlaveOnlyFilter);
        this.isImpliedKey = masterNullKeyColIndices != null;
        assert !isImpliedKey || (masterNullKeyColTypes != null && masterNullKeyColIndices.length == masterNullKeyColTypes.length && masterNullKeyColIndices.length > 0);
        this.masterNullKeyColIndices = masterNullKeyColIndices;
        this.masterNullKeyColTypes = masterNullKeyColTypes;
        this.preservesScanOrder = preservesScanOrder;
        this.coalescedTagSpec = tagSpec;
        try {
            this.masterSink = masterSink;
            this.slaveKeySink = slaveKeySink;
            final boolean hasSingleSideState = !isImpliedKey
                    && (joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER)
                    && (isSlaveOnlyFilter || isMasterOnlyFilter);
            final boolean hasBuildSideBucketFilter = !isImpliedKey
                    && isSlaveOnlyFilter
                    && (joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER);
            assert !hasSingleSideState || (valueTypes.getColumnCount() >= 3 && valueTypes.getColumnType(2) == ColumnType.LONG);
            this.joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
            this.slaveChain = new RecordChain(slaveFactory.getMetadata(),
                    slaveChainSink,
                    configuration.getSqlHashJoinValuePageSize(),
                    configuration.getSqlHashJoinValueMaxPages());
            this.columnSplit = columnSplit;
            this.joinType = joinType;
            if (joinType != IQueryModel.JOIN_LEFT_OUTER && !hasSingleSideState) {
                matchIdsMap = MapFactory.createUnorderedMap(configuration, RecordIdSink.RECORD_ID_COLUMN_TYPE, ArrayColumnTypes.EMPTY, false, false);
            }
            if (hasBuildSideBucketFilter) {
                this.filteredRowIds = new DirectLongList(16, MemoryTag.NATIVE_LONG_LIST, true);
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
                                slaveChain,
                                filteredRowIds
                        );
                        break;
                    case IQueryModel.JOIN_FULL_OUTER:
                        cursor = new HashFullOuterJoinFilteredRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(masterFactory.getMetadata()),
                                NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                                joinKeyMap,
                                matchIdsMap,
                                slaveChain,
                                filteredRowIds
                        );
                        break;
                    default:
                        assert false : "invalid join type " + joinType;
                }
            }
            this.joinKeyMap = null;
            this.slaveChain = null;
            this.matchIdsMap = null;
            this.filteredRowIds = null;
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
    public boolean isStableAcrossRewinds() {
        return super.isStableAcrossRewinds() && filter.isStableWithinExecution() && !filter.isRandom();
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
        final DirectLongList filteredRowIds = this.filteredRowIds;
        this.filteredRowIds = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, joinKeyMap);
        failure = Misc.freeBestEffort(failure, slaveChain);
        failure = Misc.freeBestEffort(failure, filteredRowIds);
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
        private final @Nullable DirectLongList filteredRowIds;
        private final @Nullable Map matchIdsMap;
        private final FullOuterJoinRecord record;
        private long bucketCompactionStart = -1L;
        private long bucketFailed;
        private long bucketOriginalHead = -1L;
        private long bucketPassed;
        private long bucketValueStartAddr = -1L;
        private int bucketWalkMode = WALK_NORMAL;
        private long compactedEnd;
        private long compactedPos;
        private MapRecordCursor mapCursor;
        private long unmatchedSkipEnd;
        private long unmatchedSkipPos;

        public HashFullOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                @Nullable Map matchIdsMap,
                RecordChain slaveChain,
                @Nullable DirectLongList filteredRowIds
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec, true);
            record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            this.matchIdsMap = matchIdsMap;
            this.filteredRowIds = filteredRowIds;
        }

        @Override
        public void close() {
            abortBucketCompaction();
            if (isOpen && matchIdsMap != null) {
                matchIdsMap.close();
            }
            if (filteredRowIds != null) {
                filteredRowIds.close();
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
                buildMap();
            }

            if (compactedPos < compactedEnd) {
                assert record.hasMaster() && filteredRowIds != null;
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveChain.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                return true;
            }

            if (useSlaveCursor && nextFromSlaveChain()) {
                return true;
            }

            if (record.hasMaster() && nextFromMaster()) {
                return true;
            }

            return nextUnmatchedSlave();
        }

        @Override
        public void toTop() {
            abortBucketCompaction();
            super.toTop();
            filter.toTop();
            // The next probe can grow the map, so hasNext() takes a fresh cursor after it.
            mapCursor = null;
            record.hasMaster(true);
            if (!isMapBuilt) {
                if (matchIdsMap != null) {
                    matchIdsMap.clear();
                }
                assert filteredRowIds == null || filteredRowIds.size() == 0;
            }
        }

        private void abortBucketCompaction() {
            if (bucketWalkMode == WALK_COMPACTING && bucketCompactionStart >= 0) {
                assert filteredRowIds != null && filteredRowIds.getAddress() != 0;
                filteredRowIds.setPos(bucketCompactionStart);
            }
            bucketCompactionStart = -1L;
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
            compactedPos = 0;
            compactedEnd = 0;
            unmatchedSkipPos = 0;
            unmatchedSkipEnd = 0;
        }

        private void buildMap() {
            final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
            if (matchIdsMap == null) {
                populateRecordHashMapWithFilterState(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            } else {
                populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            }
            isMapBuilt = true;
            record.hasMaster(true);
        }

        private void compactBucket(MapValue value, long chainHead) {
            final boolean hasFirst = slaveChain.hasNext();
            assert hasFirst;
            if (chainHead == value.getLong(1)) {
                if (filter.getBool(record)) {
                    value.putLong(2, BUCKET_ALL_PASS);
                    return;
                }
                value.putLong(2, BUCKET_EMPTY);
                record.hasSlave(false);
                return;
            }
            useSlaveCursor = true;
            bucketWalkMode = WALK_COMPACTING;
            bucketOriginalHead = chainHead;
            bucketValueStartAddr = value.getStartAddress();
            bucketPassed = 0;
            bucketFailed = 0;
            bucketCompactionStart = -1L;
            if (filter.getBool(record)) {
                recordBucketPass(slaveRecord.getRowId());
                return;
            }
            recordBucketFail();
            while (slaveChain.hasNext()) {
                if (filter.getBool(record)) {
                    recordBucketPass(slaveRecord.getRowId());
                    return;
                }
                recordBucketFail();
            }
            assert bucketPassed == 0 && bucketCompactionStart < 0;
            value.putLong(2, BUCKET_EMPTY);
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
            useSlaveCursor = false;
            record.hasSlave(false);
        }

        private boolean isFilterTrueForMasterRow() {
            // The filter reads no slave column, so the null slave side cannot change its value.
            record.hasSlave(false);
            return filter.getBool(record);
        }

        private void markSlaveMatched() {
            assert matchIdsMap != null;
            MapKey keys = matchIdsMap.withKey();
            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
            keys.createValue();
        }

        private boolean nextFromMaster() {
            if (!masterCursor.hasNext()) {
                return false;
            }
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            MapKey key = joinKeyMap.withKey();
            key.put(masterRecord, masterSink);
            MapValue value = key.findValue();
            if (value != null) {
                if (isSlaveOnlyFilter) {
                    final long bucketState = value.getLong(2);
                    if (bucketState == BUCKET_EMPTY) {
                        record.hasSlave(false);
                        return true;
                    }
                    if (bucketState >= 0) {
                        assert filteredRowIds != null;
                        final long count = filteredRowIds.get(bucketState);
                        assert count > 0;
                        compactedPos = bucketState + 1;
                        compactedEnd = compactedPos + count;
                        slaveChain.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                        record.hasSlave(true);
                        return true;
                    }
                    final long chainHead = value.getLong(0);
                    slaveChain.of(chainHead);
                    record.hasSlave(true);
                    if (bucketState == BUCKET_ALL_PASS) {
                        final boolean hasFirst = slaveChain.hasNext();
                        assert hasFirst;
                        if (chainHead != value.getLong(1)) {
                            useSlaveCursor = true;
                            bucketWalkMode = WALK_UNFILTERED_PASS;
                        }
                        return true;
                    }
                    assert bucketState == BUCKET_UNFILTERED;
                    compactBucket(value, chainHead);
                    return true;
                } else if (isMasterOnlyFilter) {
                    if (isFilterTrueForMasterRow()) {
                        if (value.getLong(2) != BUCKET_ALL_PASS) {
                            value.putLong(2, BUCKET_ALL_PASS);
                        }
                        final long chainHead = value.getLong(0);
                        slaveChain.of(chainHead);
                        record.hasSlave(true);
                        final boolean hasFirst = slaveChain.hasNext();
                        assert hasFirst;
                        if (chainHead != value.getLong(1)) {
                            useSlaveCursor = true;
                            bucketWalkMode = WALK_UNFILTERED_PASS;
                        }
                        return true;
                    }
                } else {
                    slaveChain.of(value.getLong(0));
                    useSlaveCursor = true;
                    record.hasSlave(true);
                    while (slaveChain.hasNext()) {
                        if (filter.getBool(record)) {
                            markSlaveMatched();
                            return true;
                        }
                    }
                }
            }

            useSlaveCursor = false;
            record.hasSlave(false);
            return true;
        }

        private boolean nextFromSlaveChain() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            while (slaveChain.hasNext()) {
                if (record.hasMaster()) {
                    if (bucketWalkMode == WALK_UNFILTERED_PASS) {
                        return true;
                    }
                    if (filter.getBool(record)) {
                        if (bucketWalkMode == WALK_COMPACTING) {
                            recordBucketPass(slaveRecord.getRowId());
                        } else {
                            markSlaveMatched();
                        }
                        return true;
                    }
                    if (bucketWalkMode == WALK_COMPACTING) {
                        recordBucketFail();
                    }
                } else if (matchIdsMap == null) {
                    if (unmatchedSkipPos < unmatchedSkipEnd && slaveRecord.getRowId() == filteredRowIds.get(unmatchedSkipPos)) {
                        unmatchedSkipPos++;
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        continue;
                    }
                    return true;
                } else {
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
                        return true;
                    }
                }
            }
            if (bucketWalkMode == WALK_COMPACTING) {
                sealCompactedBucket();
            } else {
                bucketWalkMode = WALK_NORMAL;
            }
            if (!record.hasMaster()) {
                assert unmatchedSkipPos == unmatchedSkipEnd;
                unmatchedSkipPos = 0;
                unmatchedSkipEnd = 0;
            }
            useSlaveCursor = false;
            return false;
        }

        private boolean nextUnmatchedSlave() {
            assert compactedPos == compactedEnd && bucketWalkMode == WALK_NORMAL;
            record.hasMaster(false);
            record.hasSlave(true);
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapValue value = mapCursor.getRecord().getValue();
                if (matchIdsMap == null) {
                    final long bucketState = value.getLong(2);
                    if (bucketState == BUCKET_ALL_PASS) {
                        continue;
                    }
                    slaveChain.of(value.getLong(0));
                    if (bucketState >= 0) {
                        assert filteredRowIds != null;
                        final long count = filteredRowIds.get(bucketState);
                        assert count > 0;
                        unmatchedSkipPos = bucketState + 1;
                        unmatchedSkipEnd = unmatchedSkipPos + count;
                        // bucketState >= 0 implies bucketPassed > 0 && bucketFailed > 0,
                        // so at least one unmatched entry exists in this chain.
                        for (; ; ) {
                            final boolean hasEntry = slaveChain.hasNext();
                            assert hasEntry;
                            if (unmatchedSkipPos < unmatchedSkipEnd && slaveRecord.getRowId() == filteredRowIds.get(unmatchedSkipPos)) {
                                unmatchedSkipPos++;
                                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                                continue;
                            }
                            useSlaveCursor = true;
                            return true;
                        }
                    }
                    unmatchedSkipPos = 0;
                    unmatchedSkipEnd = 0;
                    final boolean hasFirst = slaveChain.hasNext();
                    assert hasFirst;
                    useSlaveCursor = true;
                    return true;
                }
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

        private void recordBucketFail() {
            if (bucketFailed == 0 && bucketPassed > 0) {
                assert filteredRowIds != null;
                filteredRowIds.reopen();
                bucketCompactionStart = filteredRowIds.size();
                filteredRowIds.add(0L);
                final long resumeOffset = slaveRecord.getRowId();
                try {
                    slaveChain.of(bucketOriginalHead);
                    for (long i = 0; i < bucketPassed; i++) {
                        if ((i & 1023) == 0) {
                            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        }
                        final boolean hasEntry = slaveChain.hasNext();
                        assert hasEntry;
                        filteredRowIds.add(slaveRecord.getRowId());
                    }
                } finally {
                    slaveChain.of(resumeOffset);
                    final boolean isRestored = slaveChain.hasNext();
                    assert isRestored;
                }
            }
            if ((++bucketFailed & 1023) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            }
        }

        private void recordBucketPass(long rowOffset) {
            if (bucketFailed > 0) {
                assert filteredRowIds != null;
                if (bucketCompactionStart < 0) {
                    filteredRowIds.reopen();
                    bucketCompactionStart = filteredRowIds.size();
                    filteredRowIds.add(0L);
                }
                filteredRowIds.add(rowOffset);
            }
            bucketPassed++;
        }

        private void sealCompactedBucket() {
            assert bucketWalkMode == WALK_COMPACTING && bucketValueStartAddr != -1L && bucketPassed > 0;
            final MapValue value = joinKeyMap.valueAt(bucketValueStartAddr);
            if (bucketFailed == 0) {
                assert bucketCompactionStart < 0;
                value.putLong(2, BUCKET_ALL_PASS);
            } else {
                assert filteredRowIds != null && bucketCompactionStart >= 0;
                final long count = filteredRowIds.size() - bucketCompactionStart - 1;
                assert count == bucketPassed;
                filteredRowIds.set(bucketCompactionStart, count);
                value.putLong(2, bucketCompactionStart);
            }
            bucketCompactionStart = -1L;
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            abortBucketCompaction();
            if (!isOpen) {
                if (matchIdsMap != null) {
                    matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                    matchIdsMap.reopen();
                }
                if (filteredRowIds != null) {
                    filteredRowIds.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                }
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            assert (isSlaveOnlyFilter || isMasterOnlyFilter) == (matchIdsMap == null);
            assert !isSlaveOnlyFilter || filteredRowIds != null;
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
        private final @Nullable DirectLongList filteredRowIds;
        private final @Nullable Map matchIdsMap;
        private final RightOuterJoinRecord record;
        private long bucketCompactionStart = -1L;
        private long bucketFailed;
        private long bucketOriginalHead = -1L;
        private long bucketPassed;
        private long bucketValueStartAddr = -1L;
        private int bucketWalkMode = WALK_NORMAL;
        private long compactedEnd;
        private long compactedPos;
        private MapRecordCursor mapCursor;
        private long unmatchedSkipEnd;
        private long unmatchedSkipPos;

        public HashRightOuterJoinFilteredRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                @Nullable Map matchIdsMap,
                RecordChain slaveChain,
                @Nullable DirectLongList filteredRowIds
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord);
            record = new RightOuterJoinRecord(columnSplit, nullRecord);
            this.matchIdsMap = matchIdsMap;
            this.filteredRowIds = filteredRowIds;
        }

        @Override
        public void close() {
            abortBucketCompaction();
            if (isOpen && matchIdsMap != null) {
                matchIdsMap.close();
            }
            if (filteredRowIds != null) {
                filteredRowIds.close();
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
                buildMap();
            }

            if (compactedPos < compactedEnd) {
                assert record.hasMaster() && filteredRowIds != null;
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveChain.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                return true;
            }

            if (useSlaveCursor && nextFromSlaveChain()) {
                return true;
            }

            if (record.hasMaster() && nextFromMaster()) {
                return true;
            }

            return nextUnmatchedSlave();
        }

        @Override
        public void toTop() {
            abortBucketCompaction();
            super.toTop();
            filter.toTop();
            // The next probe can grow the map, so hasNext() takes a fresh cursor after it.
            mapCursor = null;
            record.hasMaster(true);
            if (!isMapBuilt) {
                if (matchIdsMap != null) {
                    matchIdsMap.clear();
                }
                assert filteredRowIds == null || filteredRowIds.size() == 0;
            }
        }

        private void abortBucketCompaction() {
            if (bucketWalkMode == WALK_COMPACTING && bucketCompactionStart >= 0) {
                assert filteredRowIds != null && filteredRowIds.getAddress() != 0;
                filteredRowIds.setPos(bucketCompactionStart);
            }
            bucketCompactionStart = -1L;
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
            compactedPos = 0;
            compactedEnd = 0;
            unmatchedSkipPos = 0;
            unmatchedSkipEnd = 0;
        }

        private void buildMap() {
            final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
            if (matchIdsMap == null) {
                populateRecordHashMapWithFilterState(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            } else {
                populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            }
            isMapBuilt = true;
            record.hasMaster(true);
        }

        private boolean compactBucket(MapValue value, long chainHead) {
            final boolean hasFirst = slaveChain.hasNext();
            assert hasFirst;
            if (chainHead == value.getLong(1)) {
                if (filter.getBool(record)) {
                    value.putLong(2, BUCKET_ALL_PASS);
                    return true;
                }
                value.putLong(2, BUCKET_EMPTY);
                return false;
            }
            useSlaveCursor = true;
            bucketWalkMode = WALK_COMPACTING;
            bucketOriginalHead = chainHead;
            bucketValueStartAddr = value.getStartAddress();
            bucketPassed = 0;
            bucketFailed = 0;
            bucketCompactionStart = -1L;
            if (filter.getBool(record)) {
                recordBucketPass(slaveRecord.getRowId());
                return true;
            }
            recordBucketFail();
            while (slaveChain.hasNext()) {
                if (filter.getBool(record)) {
                    recordBucketPass(slaveRecord.getRowId());
                    return true;
                }
                recordBucketFail();
            }
            assert bucketPassed == 0 && bucketCompactionStart < 0;
            value.putLong(2, BUCKET_EMPTY);
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
            useSlaveCursor = false;
            return false;
        }

        private void markSlaveMatched() {
            assert matchIdsMap != null;
            MapKey keys = matchIdsMap.withKey();
            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
            keys.createValue();
        }

        private boolean nextFromMaster() {
            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterSink);
                MapValue value = key.findValue();
                if (value != null) {
                    if (isSlaveOnlyFilter) {
                        final long bucketState = value.getLong(2);
                        if (bucketState == BUCKET_EMPTY) {
                            continue;
                        }
                        if (bucketState >= 0) {
                            assert filteredRowIds != null;
                            final long count = filteredRowIds.get(bucketState);
                            assert count > 0;
                            compactedPos = bucketState + 1;
                            compactedEnd = compactedPos + count;
                            slaveChain.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                            return true;
                        }
                        final long chainHead = value.getLong(0);
                        slaveChain.of(chainHead);
                        if (bucketState == BUCKET_ALL_PASS) {
                            final boolean hasFirst = slaveChain.hasNext();
                            assert hasFirst;
                            if (chainHead != value.getLong(1)) {
                                useSlaveCursor = true;
                                bucketWalkMode = WALK_UNFILTERED_PASS;
                            }
                            return true;
                        }
                        assert bucketState == BUCKET_UNFILTERED;
                        if (compactBucket(value, chainHead)) {
                            return true;
                        }
                    } else if (isMasterOnlyFilter) {
                        if (filter.getBool(record)) {
                            if (value.getLong(2) != BUCKET_ALL_PASS) {
                                value.putLong(2, BUCKET_ALL_PASS);
                            }
                            final long chainHead = value.getLong(0);
                            slaveChain.of(chainHead);
                            final boolean hasFirst = slaveChain.hasNext();
                            assert hasFirst;
                            if (chainHead != value.getLong(1)) {
                                useSlaveCursor = true;
                                bucketWalkMode = WALK_UNFILTERED_PASS;
                            }
                            return true;
                        }
                    } else {
                        slaveChain.of(value.getLong(0));
                        useSlaveCursor = true;
                        while (slaveChain.hasNext()) {
                            if (filter.getBool(record)) {
                                markSlaveMatched();
                                return true;
                            }
                        }
                        useSlaveCursor = false;
                    }
                }
            }
            return false;
        }

        private boolean nextFromSlaveChain() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            while (slaveChain.hasNext()) {
                if (record.hasMaster()) {
                    if (bucketWalkMode == WALK_UNFILTERED_PASS) {
                        return true;
                    }
                    if (filter.getBool(record)) {
                        if (bucketWalkMode == WALK_COMPACTING) {
                            recordBucketPass(slaveRecord.getRowId());
                        } else {
                            markSlaveMatched();
                        }
                        return true;
                    }
                    if (bucketWalkMode == WALK_COMPACTING) {
                        recordBucketFail();
                    }
                } else if (matchIdsMap == null) {
                    if (unmatchedSkipPos < unmatchedSkipEnd && slaveRecord.getRowId() == filteredRowIds.get(unmatchedSkipPos)) {
                        unmatchedSkipPos++;
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        continue;
                    }
                    return true;
                } else {
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
                        return true;
                    }
                }
            }
            if (bucketWalkMode == WALK_COMPACTING) {
                sealCompactedBucket();
            } else {
                bucketWalkMode = WALK_NORMAL;
            }
            if (!record.hasMaster()) {
                assert unmatchedSkipPos == unmatchedSkipEnd;
                unmatchedSkipPos = 0;
                unmatchedSkipEnd = 0;
            }
            useSlaveCursor = false;
            return false;
        }

        private boolean nextUnmatchedSlave() {
            assert compactedPos == compactedEnd && bucketWalkMode == WALK_NORMAL;
            record.hasMaster(false);
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapValue value = mapCursor.getRecord().getValue();
                if (matchIdsMap == null) {
                    final long bucketState = value.getLong(2);
                    if (bucketState == BUCKET_ALL_PASS) {
                        continue;
                    }
                    slaveChain.of(value.getLong(0));
                    if (bucketState >= 0) {
                        assert filteredRowIds != null;
                        final long count = filteredRowIds.get(bucketState);
                        assert count > 0;
                        unmatchedSkipPos = bucketState + 1;
                        unmatchedSkipEnd = unmatchedSkipPos + count;
                        // bucketState >= 0 implies bucketPassed > 0 && bucketFailed > 0,
                        // so at least one unmatched entry exists in this chain.
                        for (; ; ) {
                            final boolean hasEntry = slaveChain.hasNext();
                            assert hasEntry;
                            if (unmatchedSkipPos < unmatchedSkipEnd && slaveRecord.getRowId() == filteredRowIds.get(unmatchedSkipPos)) {
                                unmatchedSkipPos++;
                                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                                continue;
                            }
                            useSlaveCursor = true;
                            return true;
                        }
                    }
                    unmatchedSkipPos = 0;
                    unmatchedSkipEnd = 0;
                    final boolean hasFirst = slaveChain.hasNext();
                    assert hasFirst;
                    useSlaveCursor = true;
                    return true;
                }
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

        private void recordBucketFail() {
            if (bucketFailed == 0 && bucketPassed > 0) {
                assert filteredRowIds != null;
                filteredRowIds.reopen();
                bucketCompactionStart = filteredRowIds.size();
                filteredRowIds.add(0L);
                final long resumeOffset = slaveRecord.getRowId();
                try {
                    slaveChain.of(bucketOriginalHead);
                    for (long i = 0; i < bucketPassed; i++) {
                        if ((i & 1023) == 0) {
                            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        }
                        final boolean hasEntry = slaveChain.hasNext();
                        assert hasEntry;
                        filteredRowIds.add(slaveRecord.getRowId());
                    }
                } finally {
                    slaveChain.of(resumeOffset);
                    final boolean isRestored = slaveChain.hasNext();
                    assert isRestored;
                }
            }
            if ((++bucketFailed & 1023) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            }
        }

        private void recordBucketPass(long rowOffset) {
            if (bucketFailed > 0) {
                assert filteredRowIds != null;
                if (bucketCompactionStart < 0) {
                    filteredRowIds.reopen();
                    bucketCompactionStart = filteredRowIds.size();
                    filteredRowIds.add(0L);
                }
                filteredRowIds.add(rowOffset);
            }
            bucketPassed++;
        }

        private void sealCompactedBucket() {
            assert bucketWalkMode == WALK_COMPACTING && bucketValueStartAddr != -1L && bucketPassed > 0;
            final MapValue value = joinKeyMap.valueAt(bucketValueStartAddr);
            if (bucketFailed == 0) {
                assert bucketCompactionStart < 0;
                value.putLong(2, BUCKET_ALL_PASS);
            } else {
                assert filteredRowIds != null && bucketCompactionStart >= 0;
                final long count = filteredRowIds.size() - bucketCompactionStart - 1;
                assert count == bucketPassed;
                filteredRowIds.set(bucketCompactionStart, count);
                value.putLong(2, bucketCompactionStart);
            }
            bucketCompactionStart = -1L;
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            abortBucketCompaction();
            if (!isOpen) {
                if (matchIdsMap != null) {
                    matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                    matchIdsMap.reopen();
                }
                if (filteredRowIds != null) {
                    filteredRowIds.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                }
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            assert (isSlaveOnlyFilter || isMasterOnlyFilter) == (matchIdsMap == null);
            assert !isSlaveOnlyFilter || filteredRowIds != null;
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
        private static final int PHASE3_INITIAL_BATCH_CAPACITY = 64;
        private static final long PHASE3_MAX_BATCH_ROWS = 4_096L;
        private static final long PHASE3_MAX_TRACKED_BATCH_BYTES = 8_192L;
        private static final long PHASE3_MIN_TRACKED_BATCH_BYTES = 512L;
        private final boolean isPhase3Stable;
        private final boolean isPreservingMaster;
        private final boolean isPreservingSlave;
        private final Record masterNullRecord;
        private final ImpliedKeyFilterGate masterOnlyFilterGate = new ImpliedKeyFilterGate();
        private final @Nullable Map matchIdsMap;
        private final @Nullable Decimal128 nullCheckDecimal128;
        private final @Nullable Decimal256 nullCheckDecimal256;
        private final @Nullable DirectLongList phase3Batch;
        private final FullOuterJoinRecord record;
        private boolean hasAnyMasterRow;
        private boolean hasAnyNonNullMasterRow;
        private boolean hasPendingPhase3RowId;
        private boolean hasPhase3SingleRow;
        private boolean isCurrentMasterKeyNull;
        private boolean isKnownEmpty;
        private boolean isLastPhase3BatchEmpty;
        private boolean isMasterHintScattered;
        private boolean isMasterNullChecked;
        private boolean isPhase3PrunedByMasterNull;
        private boolean isPhase3TrackedClosePending;
        private boolean isScanningUnmatchedSlave;
        private boolean isSlaveEmpty;
        private boolean isUnmatchedSlaveBucketProbed;
        private boolean masterHasAnyFilterMatch;
        private @Nullable MemoryTracker memoryTracker;
        private long pendingPhase3RowId;
        private int phase2ChainSteps;
        private long phase3BaseWorkDone;
        private long phase3BatchHi;
        private long phase3DeferredBaseWork;
        private long phase3DeferredHi;
        private long phase3DeferredLo;
        private long phase3EmitIdx;
        private long phase3EvaluatedRows;
        private long phase3LastBatchMasterRows;
        private long phase3LastMasterRows = 1L;
        private long phase3OomRowCap = Long.MAX_VALUE;
        private long phase3OverheadWork;
        private long phase3RemainingLimitedRows = -1L;
        private long phase3SingleRowId;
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
            this.isPhase3Stable = filter.isStableWithinExecution()
                    && !filter.isRandom()
                    && masterFactory.isStableAcrossRewinds();
            this.isPreservingMaster = joinType == IQueryModel.JOIN_LEFT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.isPreservingSlave = joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.phase3Batch = isPreservingSlave && isPhase3Stable
                    ? new DirectLongList(PHASE3_INITIAL_BATCH_CAPACITY, MemoryTag.NATIVE_RECORD_CHAIN, true)
                    : null;
            this.record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
        }

        @Override
        public void close() {
            if (isOpen) {
                if (matchIdsMap != null) {
                    matchIdsMap.close();
                }
            }
            if (phase3Batch != null) {
                phase3Batch.close();
                phase3Batch.setMemoryTracker(null);
            }
            memoryTracker = null;
            super.close();
            filterCursorClosed();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (hasNext0()) {
                if (phase3RemainingLimitedRows > 0L && phase3RemainingLimitedRows < Long.MAX_VALUE) {
                    phase3RemainingLimitedRows--;
                }
                return true;
            }
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return isKnownEmpty;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            if (maxRowsAfterSkip != UNBOUNDED_ROW_COUNT && maxRowsAfterSkip >= 0L) {
                final long toSkip = Math.max(0L, rowCount.get());
                phase3RemainingLimitedRows = toSkip >= Long.MAX_VALUE - maxRowsAfterSkip
                        ? Long.MAX_VALUE
                        : toSkip + maxRowsAfterSkip;
            }
            super.skipRows(rowCount, maxRowsAfterSkip);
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
            resetPhase3BatchState();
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

        private static long saturatedAdd(long a, long b) {
            return a >= Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
        }

        private static long saturatedMul(long a, long b) {
            assert a > 0L && b > 0L;
            return a >= Long.MAX_VALUE / b ? Long.MAX_VALUE : a * b;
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

        private boolean collectPhase3Batch() {
            if (phase3Batch != null && phase3DeferredLo == phase3DeferredHi) {
                phase3Batch.clear();
            }
            phase3BatchHi = 0L;
            phase3EmitIdx = 0L;
            hasPhase3SingleRow = false;

            final long rowCap = computePhase3RowCap();
            long batchSize = 0L;
            long skippedAfterCandidate = 0L;
            long firstRowId = -1L;

            while (batchSize < rowCap && (phase3DeferredLo < phase3DeferredHi || hasPendingPhase3RowId || slaveChain.hasNext())) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (phase3DeferredLo < phase3DeferredHi) {
                    final long rowId = phase3Batch.get(phase3DeferredLo++);
                    if (batchSize == 0) {
                        firstRowId = rowId;
                    } else {
                        if (batchSize == 1) {
                            phase3Batch.set(0L, firstRowId);
                        }
                        phase3Batch.set(batchSize, rowId);
                    }
                    batchSize++;
                    if (phase3DeferredLo == phase3DeferredHi) {
                        phase3DeferredLo = 0L;
                        phase3DeferredHi = 0L;
                        phase3Batch.setPos(batchSize == 1 ? 0L : batchSize);
                    }
                    continue;
                }

                final long rowId;
                final boolean isFromPending;
                if (hasPendingPhase3RowId) {
                    rowId = pendingPhase3RowId;
                    hasPendingPhase3RowId = false;
                    isFromPending = true;
                } else {
                    rowId = slaveRecord.getRowId();
                    isFromPending = false;
                }

                if (!isFromPending) {
                    if (isSlaveMatchedInPhase2(rowId)) {
                        if (batchSize > 0L && ++skippedAfterCandidate >= computePhase3SkipLimit(batchSize)) {
                            break;
                        }
                        continue;
                    }
                    if (joinKeyFilters != null) {
                        record.hasMaster(false);
                        record.hasSlave(true);
                        if (!matchesJoinKeyFilters()) {
                            if (batchSize > 0L && ++skippedAfterCandidate >= computePhase3SkipLimit(batchSize)) {
                                break;
                            }
                            continue;
                        }
                    }
                }

                if (batchSize == 0) {
                    firstRowId = rowId;
                } else if (batchSize == 1) {
                    if (!tryAddPhase3Candidate(firstRowId) || !tryAddPhase3Candidate(rowId)) {
                        phase3OomRowCap = 1L;
                        phase3Batch.close();
                        pendingPhase3RowId = rowId;
                        hasPendingPhase3RowId = true;
                        break;
                    }
                } else if (!tryAddPhase3Candidate(rowId)) {
                    phase3OomRowCap = batchSize;
                    pendingPhase3RowId = rowId;
                    hasPendingPhase3RowId = true;
                    break;
                }
                batchSize++;
            }

            shrinkPhase3BatchIfPending(batchSize);
            if (batchSize == 1) {
                phase3SingleRowId = firstRowId;
                hasPhase3SingleRow = true;
                return true;
            }
            phase3BatchHi = batchSize;
            phase3EmitIdx = batchSize;
            return batchSize > 0;
        }

        private long computePhase3RowCap() {
            if (!isPhase3Stable) {
                return 1L;
            }
            // Online 2x doubling bounded by earned BASE ON-filter work keeps early-stop overhead
            // <= 2x while keeping master scans O(log(min(S, B)) + S/B). After an all-suppressed
            // batch, dividing by 2*lastMasterRows retains headroom for increasing suppression depths.
            long cap = Math.min(PHASE3_MAX_BATCH_ROWS, Math.max(1L, phase3EvaluatedRows));
            final long spareOverhead = computePhase3SpareOverhead();
            final long lastMasterRows = Math.max(1L, phase3LastMasterRows);
            final long denom = isLastPhase3BatchEmpty ? saturatedMul(2L, lastMasterRows) : lastMasterRows;
            final long extraByWork = spareOverhead / denom;
            final long workCap = extraByWork >= PHASE3_MAX_BATCH_ROWS - 1L
                    ? PHASE3_MAX_BATCH_ROWS
                    : 1L + extraByWork;
            cap = Math.min(cap, workCap);
            if (!isLastPhase3BatchEmpty && phase3RemainingLimitedRows >= 0L) {
                cap = Math.min(cap, Math.max(1L, phase3RemainingLimitedRows));
            }
            final long trackedCap = computePhase3TrackedRowCap();
            return Math.max(1L, Math.min(cap, Math.min(trackedCap, phase3OomRowCap)));
        }

        private long computePhase3SkipLimit(long batchSize) {
            assert batchSize > 0L;
            if (phase3RemainingLimitedRows >= 0L && batchSize >= phase3RemainingLimitedRows) {
                return 1L;
            }
            return Math.max(1L, Math.min(phase3LastMasterRows, saturatedMul(batchSize, 16L)));
        }

        private long computePhase3SpareOverhead() {
            final long unconfirmed = saturatedAdd(phase3OverheadWork, phase3DeferredBaseWork);
            return phase3BaseWorkDone > unconfirmed ? phase3BaseWorkDone - unconfirmed : 0L;
        }

        private long computePhase3TrackedRowCap() {
            assert phase3Batch != null;
            if (memoryTracker == null) {
                return PHASE3_MAX_BATCH_ROWS;
            }
            final long rawAvailable = memoryTracker.getAvailableBytes();
            if (rawAvailable == Long.MAX_VALUE) {
                return PHASE3_MAX_BATCH_ROWS;
            }
            final long existingBytes = phase3Batch.getCapacity() * Long.BYTES;
            final long maxNeededAvailable = PHASE3_MAX_TRACKED_BATCH_BYTES << 4;
            final long available = rawAvailable >= maxNeededAvailable
                    ? maxNeededAvailable
                    : Math.max(0L, rawAvailable + existingBytes);
            final long allowedBytes = Math.min(PHASE3_MAX_TRACKED_BATCH_BYTES, available >>> 4);
            final boolean hasDeferred = phase3DeferredLo < phase3DeferredHi;
            if (allowedBytes < PHASE3_MIN_TRACKED_BATCH_BYTES) {
                if (hasDeferred) {
                    isPhase3TrackedClosePending = true;
                } else {
                    phase3Batch.close();
                    isPhase3TrackedClosePending = false;
                }
                return 1L;
            }
            if (existingBytes > allowedBytes) {
                if (hasDeferred) {
                    isPhase3TrackedClosePending = true;
                } else {
                    phase3Batch.close();
                    isPhase3TrackedClosePending = false;
                }
            } else {
                isPhase3TrackedClosePending = false;
            }
            return Long.highestOneBit(allowedBytes >>> 3);
        }

        private void deferPhase3ExcessRows(long deferFrom, long deferTo) {
            assert phase3Batch != null && deferFrom < deferTo;
            final long count = deferTo - deferFrom;
            if (phase3DeferredLo == phase3DeferredHi) {
                phase3DeferredLo = deferFrom;
                phase3DeferredHi = deferTo;
                return;
            }
            final long dstLo = phase3DeferredLo - count;
            assert dstLo >= deferFrom;
            for (long j = count - 1; j >= 0; j--) {
                phase3Batch.set(dstLo + j, phase3Batch.get(deferFrom + j));
            }
            phase3DeferredLo = dstLo;
        }

        private boolean hasNext0() {
            if (!isMapBuilt) {
                final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                final long slaveRowCount = buildSlaveMap(keyRecord);
                masterOnlyFilterGate.setBucketStats(slaveRowCount, joinKeyMap.size());
                isMapBuilt = true;
            }

            if (phase3EmitIdx < phase3BatchHi) {
                assert phase3Batch != null;
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveChain.recordAt(slaveRecord, phase3Batch.get(phase3EmitIdx++));
                phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, phase3LastBatchMasterRows);
                record.hasMaster(false);
                record.hasSlave(true);
                return true;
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
                    return nextUnmatchedSlave();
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
                    return nextUnmatchedSlave();
                }
            }
            return false;
        }

        private boolean isPhase3MasterScanNeeded() {
            return hasAnyMasterRow && hasAnyNonNullMasterRow && !isSlaveOnlyFilter && !isMasterOnlyFilter;
        }

        private boolean isSlaveMatchedInPhase2(long rowId) {
            assert matchIdsMap != null;
            final MapKey keys = matchIdsMap.withKey();
            keys.putLong(rowId);
            return keys.findValue() != null;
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

        private boolean nextUnmatchedSlave() {
            if (!isPhase3MasterScanNeeded()) {
                while (slaveChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (isSlaveMatchedInPhase2(slaveRecord.getRowId())) {
                        continue;
                    }
                    if (shouldEmitUnmatchedSlaveNoMasterScan()) {
                        return true;
                    }
                }
                useSlaveCursor = false;
                return false;
            }

            while (collectPhase3Batch()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (hasPhase3SingleRow) {
                    hasPhase3SingleRow = false;
                    final boolean isRowEmitted = resolvePhase3SingleRow(phase3SingleRowId);
                    if (phase3EvaluatedRows < PHASE3_MAX_BATCH_ROWS) {
                        phase3EvaluatedRows++;
                    }
                    isLastPhase3BatchEmpty = !isRowEmitted;
                    if (isRowEmitted) {
                        return true;
                    }
                    continue;
                }
                if (phase3BatchHi > 0) {
                    final long resolvedRows = resolvePhase3Batch();
                    if (phase3EvaluatedRows < PHASE3_MAX_BATCH_ROWS) {
                        phase3EvaluatedRows = Math.min(PHASE3_MAX_BATCH_ROWS, phase3EvaluatedRows + resolvedRows);
                    }
                    if (phase3BatchHi > 0) {
                        assert phase3Batch != null;
                        isLastPhase3BatchEmpty = false;
                        phase3EmitIdx = 0L;
                        slaveChain.recordAt(slaveRecord, phase3Batch.get(phase3EmitIdx++));
                        phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, phase3LastBatchMasterRows);
                        record.hasMaster(false);
                        record.hasSlave(true);
                        return true;
                    }
                    isLastPhase3BatchEmpty = true;
                }
            }
            if (phase3Batch != null) {
                phase3Batch.close();
            }
            useSlaveCursor = false;
            return false;
        }

        private void resetPhase3BatchState() {
            hasPendingPhase3RowId = false;
            hasPhase3SingleRow = false;
            isLastPhase3BatchEmpty = false;
            isPhase3TrackedClosePending = false;
            pendingPhase3RowId = -1L;
            phase3BaseWorkDone = 0L;
            phase3BatchHi = 0L;
            phase3DeferredBaseWork = 0L;
            phase3DeferredHi = 0L;
            phase3DeferredLo = 0L;
            phase3EmitIdx = 0L;
            phase3EvaluatedRows = 0L;
            phase3LastBatchMasterRows = 0L;
            phase3LastMasterRows = 1L;
            phase3OomRowCap = Long.MAX_VALUE;
            phase3OverheadWork = 0L;
            phase3RemainingLimitedRows = -1L;
            phase3SingleRowId = -1L;
            if (phase3Batch != null) {
                phase3Batch.close();
            }
        }

        // Phase 2 already evaluated every NULL-key master row against every NULL-key slave row
        // (and marked matches in matchIdsMap); only non-NULL master rows remain untested. Scanning
        // master once per candidate batch bounds master rewinds to O(1) while in-place compaction
        // preserves original emission order. Only stable Phase 3 inputs enter this batched path;
        // unstable inputs stay single-row. When scanning one more non-NULL master row would push
        // cumulative excess work past earned BASE work, the excess tail beyond the first live
        // candidate is parked in-place inside phase3Batch (and never on the final master row) so
        // early-stopping queries remain strictly <= 2x competitive.
        private long resolvePhase3Batch() {
            assert isPhase3Stable && phase3Batch != null && phase3BatchHi > 0;
            // Batch 1 always runs resolvePhase3SingleRow() first (cap=1) and hints master SCATTERED.
            assert isMasterHintScattered;
            masterCursor.toTop();
            record.hasMaster(true);
            record.hasSlave(true);
            final long initialCount = phase3BatchHi;
            final long spareOverhead = computePhase3SpareOverhead();
            long masterRowsScanned = 0L;
            long batchExcessWork = 0L;
            long batchMultiEliminatedWork = 0L;
            long batchTailEliminatedWork = 0L;
            long deferredCount = 0L;
            boolean hasNextMasterRow = false;
            while (phase3BatchHi > 1L && masterCursor.hasNext()) {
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
                final long excess = phase3BatchHi - 1L;
                if (masterRowsScanned > 0L && excess > spareOverhead - batchExcessWork) {
                    assert saturatedMul(excess, masterRowsScanned) <= spareOverhead;
                    deferPhase3ExcessRows(1L, phase3BatchHi);
                    phase3BatchHi = 1L;
                    phase3OverheadWork = saturatedAdd(phase3OverheadWork, saturatedMul(masterRowsScanned, excess));
                    deferredCount += excess;
                    hasNextMasterRow = true;
                    break;
                }
                masterRowsScanned++;
                batchExcessWork = saturatedAdd(batchExcessWork, excess);
                final long prevLive = phase3BatchHi;
                long write = 0L;
                for (long i = 0L; i < phase3BatchHi; i++) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final long rowId = phase3Batch.get(i);
                    slaveChain.recordAt(slaveRecord, rowId);
                    if (!filter.getBool(record)) {
                        if (write != i) {
                            phase3Batch.set(write, rowId);
                        }
                        write++;
                    }
                }
                phase3BatchHi = write;
                if (phase3BatchHi < prevLive) {
                    batchMultiEliminatedWork = saturatedAdd(batchMultiEliminatedWork, saturatedMul(masterRowsScanned, prevLive - phase3BatchHi));
                }
            }
            if (phase3BatchHi == 1L) {
                boolean isSinglePositioned = false;
                while (hasNextMasterRow || masterCursor.hasNext()) {
                    if (hasNextMasterRow) {
                        hasNextMasterRow = false;
                    } else {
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
                    }
                    if (!isSinglePositioned) {
                        slaveChain.recordAt(slaveRecord, phase3Batch.get(0L));
                        isSinglePositioned = true;
                    }
                    masterRowsScanned++;
                    if (filter.getBool(record)) {
                        batchTailEliminatedWork = masterRowsScanned;
                        phase3BatchHi = 0L;
                        break;
                    }
                }
            }
            record.hasMaster(false);
            phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, batchTailEliminatedWork);
            if (deferredCount == 0L) {
                phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, batchMultiEliminatedWork);
            } else {
                phase3DeferredBaseWork = saturatedAdd(phase3DeferredBaseWork, batchMultiEliminatedWork);
            }
            if (phase3DeferredLo == phase3DeferredHi && phase3DeferredBaseWork > 0L) {
                phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, phase3DeferredBaseWork);
                phase3DeferredBaseWork = 0L;
            }
            phase3LastMasterRows = Math.max(1L, masterRowsScanned);
            phase3LastBatchMasterRows = masterRowsScanned;
            return initialCount - deferredCount;
        }

        private boolean resolvePhase3SingleRow(long rowId) {
            if (!isMasterHintScattered) {
                masterCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                isMasterHintScattered = true;
            }
            masterCursor.toTop();
            slaveChain.recordAt(slaveRecord, rowId);
            record.hasMaster(true);
            record.hasSlave(true);
            long masterRowsScanned = 0L;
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
                masterRowsScanned++;
                if (filter.getBool(record)) {
                    record.hasMaster(false);
                    phase3LastMasterRows = masterRowsScanned;
                    phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, masterRowsScanned);
                    if (phase3DeferredLo == phase3DeferredHi && phase3DeferredBaseWork > 0L) {
                        phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, phase3DeferredBaseWork);
                        phase3DeferredBaseWork = 0L;
                    }
                    return false;
                }
            }
            record.hasMaster(false);
            phase3LastMasterRows = Math.max(1L, masterRowsScanned);
            phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, masterRowsScanned);
            if (phase3DeferredLo == phase3DeferredHi && phase3DeferredBaseWork > 0L) {
                phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, phase3DeferredBaseWork);
                phase3DeferredBaseWork = 0L;
            }
            return true;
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

        private boolean shouldEmitUnmatchedSlaveNoMasterScan() {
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
            assert !hasAnyNonNullMasterRow;
            record.hasMaster(false);
            record.hasSlave(true);
            return true;
        }

        private void shrinkPhase3BatchIfPending(long batchSize) {
            if (!isPhase3TrackedClosePending) {
                return;
            }
            assert phase3Batch != null;
            if (phase3DeferredLo == phase3DeferredHi) {
                if (batchSize <= 1) {
                    phase3Batch.close();
                } else {
                    final long targetCap = Long.highestOneBit(batchSize - 1L) << 1;
                    if (targetCap < phase3Batch.getCapacity()) {
                        phase3Batch.setPos(batchSize);
                        phase3Batch.setCapacity(targetCap);
                    }
                }
                isPhase3TrackedClosePending = false;
                return;
            }
            final long active = batchSize == 1 ? 0L : batchSize;
            final long remainingDeferred = phase3DeferredHi - phase3DeferredLo;
            final long liveLongs = active + remainingDeferred;
            final long targetCap = liveLongs <= 1L ? 1L : Long.highestOneBit(liveLongs - 1L) << 1;
            if (targetCap < phase3Batch.getCapacity()) {
                if (phase3DeferredLo > active) {
                    for (long i = 0L; i < remainingDeferred; i++) {
                        phase3Batch.set(active + i, phase3Batch.get(phase3DeferredLo + i));
                    }
                    phase3DeferredLo = active;
                    phase3DeferredHi = liveLongs;
                }
                phase3Batch.setPos(active);
                phase3Batch.setCapacity(targetCap);
            }
        }

        private boolean tryAddPhase3Candidate(long rowId) {
            assert phase3Batch != null;
            try {
                phase3Batch.reopen();
                phase3Batch.add(rowId);
                return true;
            } catch (CairoException e) {
                if (e.isOutOfMemory()) {
                    return false;
                }
                throw e;
            }
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            memoryTracker = sqlExecutionContext.getMemoryTracker();
            if (!isOpen) {
                if (matchIdsMap != null) {
                    matchIdsMap.setMemoryTracker(memoryTracker);
                    matchIdsMap.reopen();
                }
                if (phase3Batch != null) {
                    phase3Batch.setMemoryTracker(memoryTracker);
                }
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
            resetPhase3BatchState();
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
