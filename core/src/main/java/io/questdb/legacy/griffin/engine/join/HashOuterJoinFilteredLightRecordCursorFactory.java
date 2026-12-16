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
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.RecordIdSink;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.CompressedOffsets;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.legacy.griffin.model.JoinContext;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.Long256Impl;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Same as HashOuterJoinLightRecordCursorFactory but with added filtering (for non-equality
 * or complex join conditions that use functions).
 */
public class HashOuterJoinFilteredLightRecordCursorFactory extends AbstractLegacyJoinRecordCursorFactory implements OuterJoinRecordSource {
    // Lazy per-bucket filter/match state stored in joinKeyMap when a RIGHT/FULL outer join
    // has a single-side deterministic filter. Values >= 0 index a [count, rowId_0, ...,
    // rowId_{count-1}] slice in filteredRowIds (LongChain's 16 GiB heap cap bounds slice offsets
    // strictly below Integer.MAX_VALUE on the light path).
    static final int BUCKET_ALL_PASS = -3;
    static final int BUCKET_EMPTY = -2;
    static final int BUCKET_UNFILTERED = -1;
    private static final int WALK_COMPACTING = 2;
    private static final int WALK_NORMAL = 0;
    private static final int WALK_UNFILTERED_PASS = 1;

    private final int columnSplit;
    private final JoinSymbolTableSource filterSymbolTableSource;
    // true when SqlOptimiser promoted join keys from a later INNER join or WHERE predicate
    private final boolean isImpliedKey;
    // the filter reads no slave column, so outer join cursors evaluate it once per hit master row
    // (or lazily per bucket when FULL JOIN swaps master to the build side)
    private final boolean isMasterOnlyFilter;
    // the filter reads no master column, so RIGHT/FULL outer join cursors evaluate it lazily per
    // hit bucket (or once per probe row when FULL JOIN swaps slave to the probe side), and the
    // implied-key cursor evaluates slave existence once during build
    private final boolean isSlaveOnlyFilter;
    private final int joinType;
    private final RecordSink masterKeySink;
    private final int @Nullable [] masterNullKeyColIndices;
    private final int @Nullable [] masterNullKeyColTypes;
    private final int @Nullable [] masterSymbolKeyColumnIndices;
    private final boolean preservesScanOrder;
    private final RecordSink slaveKeySink;
    private final int @Nullable [] slaveSymbolKeyColumnIndices;
    private final @Nullable CoalescedTagSpec coalescedTagSpec;
    private AbstractHashOuterJoinLightRecordCursor cursor;
    private Function filter;
    private @Nullable DirectLongList filteredRowIds;
    private @Nullable ObjList<JoinKeyFilter> joinKeyFilters;
    private Map joinKeyMap;
    private @Nullable ObjList<JoinKeyFilter> masterOnlyJoinKeyFilters;
    private @Nullable Map matchIdsMap;
    private LongChain slaveChain;
    private @Nullable SymbolTranslatingRecord symbolTranslatingRecord;

    public HashOuterJoinFilteredLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // expected to be INT + optional INT (single-side filter/match state) for chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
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
                masterKeySink,
                slaveKeySink,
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

    public HashOuterJoinFilteredLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // expected to be INT + optional INT (single-side filter/match state) for chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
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
                masterKeySink,
                slaveKeySink,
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

    public HashOuterJoinFilteredLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // expected to be INT + optional INT (single-side filter/match state) for chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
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
        this.masterSymbolKeyColumnIndices = masterSymbolKeyColumnIndices;
        this.preservesScanOrder = preservesScanOrder;
        this.slaveSymbolKeyColumnIndices = slaveSymbolKeyColumnIndices;
        this.coalescedTagSpec = tagSpec;
        this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                ? new SymbolTranslatingRecord(
                configuration,
                Math.max(masterFactory.getMetadata().getColumnCount(), slaveFactory.getMetadata().getColumnCount()),
                masterSymbolKeyColumnIndices.length
        )
                : null;
        try {
            this.masterKeySink = masterKeySink;
            this.slaveKeySink = slaveKeySink;
            final boolean hasSingleSideState = !isImpliedKey
                    && (joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER)
                    && (isSlaveOnlyFilter || isMasterOnlyFilter);
            final boolean hasBuildSideBucketFilter = !isImpliedKey
                    && ((joinType == IQueryModel.JOIN_RIGHT_OUTER && isSlaveOnlyFilter)
                    || (joinType == IQueryModel.JOIN_FULL_OUTER
                    && (isSlaveOnlyFilter || (isMasterOnlyFilter && masterFactory.recordCursorSupportsRandomAccess()))));
            assert !hasSingleSideState || (valueTypes.getColumnCount() >= 2 && valueTypes.getColumnType(1) == ColumnType.INT);
            this.joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
            this.slaveChain = new LongChain(configuration.getSqlHashJoinLightValuePageSize(), configuration.getSqlHashJoinLightValueMaxPages(), true);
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
                cursor = new ImpliedKeyHashOuterJoinLightRecordCursor(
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
                        cursor = new HashLeftOuterJoinLightRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                                joinKeyMap,
                                slaveChain

                        );
                        break;
                    case IQueryModel.JOIN_RIGHT_OUTER:
                        cursor = new HashRightOuterJoinLightRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(masterFactory.getMetadata()),
                                joinKeyMap,
                                matchIdsMap,
                                slaveChain,
                                filteredRowIds
                        );
                        break;
                    case IQueryModel.JOIN_FULL_OUTER:
                        cursor = new HashFullOuterJoinLightRecordCursor(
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
            if (joinType == IQueryModel.JOIN_FULL_OUTER && !isImpliedKey) {
                boolean swapped = false;
                if (masterFactory.recordCursorSupportsRandomAccess()) {
                    long masterSize = masterCursor.sizeEstimate();
                    long slaveSize = slaveCursor.sizeEstimate();

                    if (masterSize > 0 && slaveSize > 0 && masterSize < slaveSize) {
                        RecordCursor temp = masterCursor;
                        masterCursor = slaveCursor;
                        slaveCursor = temp;
                        swapped = true;
                    }
                }
                if (swapped) {
                    slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                    ((HashFullOuterJoinLightRecordCursor) cursor).of(masterCursor, slaveCursor, executionContext, true);
                    return cursor;
                }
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
        sink.type("Hash ").val(outerJoinTypeToString(joinType)).val(" Outer Join Light");
        sink.optAttr("condition", joinContext);
        if (isImpliedKey) {
            sink.attr("impliedKey").val(true);
        }
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.attr("filter").val(filter);
        sink.child(masterFactory);
        sink.child("Hash", slaveFactory);
    }

    static boolean hasColumnTypeTag(int[] colTypes, int tag) {
        for (int colType : colTypes) {
            if (ColumnType.tagOf(colType) == tag) {
                return true;
            }
        }
        return false;
    }

    // Returns true when every implied key column of record equals the NULL-extension value of its
    // type (NULL for nullable types, 0/false for BYTE/SHORT/CHAR/BOOLEAN). Covers every key type
    // accepted by SqlOptimiser.isFilterEqualToKeyMatch() and isDerivedOuterJoinKeyEligible().
    // FLOAT and DOUBLE compare raw NaN bits to match DoubleConstant.NULL / FloatConstant.NULL
    // written into joinKeyMap by OrderedMap.
    static boolean isNullKey(
            Record record,
            int[] colIndices,
            int[] colTypes,
            @Nullable Decimal128 decimal128,
            @Nullable Decimal256 decimal256
    ) {
        for (int i = 0, n = colIndices.length; i < n; i++) {
            final int col = colIndices[i];
            final boolean isNull = switch (ColumnType.tagOf(colTypes[i])) {
                case ColumnType.BOOLEAN -> !record.getBool(col);
                case ColumnType.BYTE -> record.getByte(col) == 0;
                case ColumnType.SHORT -> record.getShort(col) == 0;
                case ColumnType.CHAR -> record.getChar(col) == 0;
                case ColumnType.INT -> record.getInt(col) == Numbers.INT_NULL;
                case ColumnType.LONG -> record.getLong(col) == Numbers.LONG_NULL;
                case ColumnType.DATE -> record.getDate(col) == Numbers.LONG_NULL;
                case ColumnType.TIMESTAMP -> record.getTimestamp(col) == Numbers.LONG_NULL;
                case ColumnType.FLOAT ->
                        Float.floatToRawIntBits(record.getFloat(col)) == Float.floatToRawIntBits(Float.NaN);
                case ColumnType.DOUBLE ->
                        Double.doubleToRawLongBits(record.getDouble(col)) == Double.doubleToRawLongBits(Double.NaN);
                case ColumnType.SYMBOL -> record.getSymA(col) == null;
                case ColumnType.STRING -> record.getStrA(col) == null;
                case ColumnType.VARCHAR -> record.getVarcharA(col) == null;
                case ColumnType.UUID, ColumnType.LONG128 -> record.getLong128Lo(col) == Numbers.LONG_NULL
                        && record.getLong128Hi(col) == Numbers.LONG_NULL;
                case ColumnType.IPv4 -> record.getIPv4(col) == Numbers.IPv4_NULL;
                case ColumnType.LONG256 -> Long256Impl.isNull(record.getLong256A(col));
                case ColumnType.GEOBYTE -> record.getGeoByte(col) == GeoHashes.BYTE_NULL;
                case ColumnType.GEOSHORT -> record.getGeoShort(col) == GeoHashes.SHORT_NULL;
                case ColumnType.GEOINT -> record.getGeoInt(col) == GeoHashes.INT_NULL;
                case ColumnType.GEOLONG -> record.getGeoLong(col) == GeoHashes.NULL;
                case ColumnType.DECIMAL8 -> record.getDecimal8(col) == Decimals.DECIMAL8_NULL;
                case ColumnType.DECIMAL16 -> record.getDecimal16(col) == Decimals.DECIMAL16_NULL;
                case ColumnType.DECIMAL32 -> record.getDecimal32(col) == Decimals.DECIMAL32_NULL;
                case ColumnType.DECIMAL64 -> record.getDecimal64(col) == Decimals.DECIMAL64_NULL;
                case ColumnType.DECIMAL128 -> {
                    assert decimal128 != null;
                    record.getDecimal128(col, decimal128);
                    yield decimal128.isNull();
                }
                case ColumnType.DECIMAL256 -> {
                    assert decimal256 != null;
                    record.getDecimal256(col, decimal256);
                    yield decimal256.isNull();
                }
                default ->
                        throw new AssertionError("unexpected implied outer join key type: " + ColumnType.nameOf(colTypes[i]));
            };
            if (!isNull) {
                return false;
            }
        }
        return true;
    }

    protected static CharSequence outerJoinTypeToString(int joinType) {
        return switch (joinType) {
            case IQueryModel.JOIN_LEFT_OUTER -> "Left";
            case IQueryModel.JOIN_RIGHT_OUTER -> "Right";
            case IQueryModel.JOIN_FULL_OUTER -> "Full";
            default -> "Unknown";
        };
    }

    @Override
    protected void _close() {
        final AbstractHashOuterJoinLightRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final Map joinKeyMap = this.joinKeyMap;
        this.joinKeyMap = null;
        final Map matchIdsMap = this.matchIdsMap;
        this.matchIdsMap = null;
        final LongChain slaveChain = this.slaveChain;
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

    // The cursors call this from close() to release what filter.init() built. _close() nulls the
    // filter before it closes the cursor.
    private void filterCursorClosed() {
        if (filter != null) {
            filter.cursorClosed();
        }
    }

    private class HashFullOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private final @Nullable DirectLongList filteredRowIds;
        private final @Nullable Map matchIdsMap;
        private final FullOuterJoinRecord record;
        private long bucketCompactionStart = -1L;
        private long bucketFailed;
        private int bucketOriginalHead = LongChain.CHAIN_END;
        private long bucketPassed;
        private long bucketValueStartAddr = -1L;
        private int bucketWalkMode = WALK_NORMAL;
        private long compactedEnd;
        private long compactedPos;
        private boolean isBuildOnlyFilter;
        private boolean isProbeOnlyFilter;
        // Tells the master scan from the sweep of unmatched slave rows. record.hasMaster() cannot:
        // when the sides are swapped, it reports the slave side, which the sweep keeps present.
        private boolean isScanningMaster;
        private MapRecordCursor mapCursor;
        private RecordSink masterCursorSink;
        private RecordSink slaveCursorSink;
        private boolean swapped;
        private long unmatchedSkipEnd;
        private long unmatchedSkipPos;

        public HashFullOuterJoinLightRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                @Nullable Map matchIdsMap,
                LongChain slaveChain,
                @Nullable DirectLongList filteredRowIds
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec, true);
            record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            this.matchIdsMap = matchIdsMap;
            this.filteredRowIds = filteredRowIds;
            isOpen = false;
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
        public SymbolTable getSymbolTable(int columnIndex) {
            if (tagSpec != null && columnIndex >= tagSpec.getTagBase()) {
                return getCoalescedTagSymbolTable(columnIndex - tagSpec.getTagBase());
            }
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
            if (!isMapBuilt) {
                buildMap();
            }

            if (compactedPos < compactedEnd) {
                assert isScanningMaster && filteredRowIds != null;
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveCursor.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                return true;
            }

            if (slaveChainCursor != null && nextFromSlaveChain()) {
                return true;
            }

            if (isScanningMaster && nextFromMaster()) {
                return true;
            }

            return nextUnmatchedSlave();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (tagSpec != null && columnIndex >= tagSpec.getTagBase()) {
                return newCoalescedTagSymbolTable(columnIndex - tagSpec.getTagBase());
            }
            if (columnIndex < columnSplit) {
                RecordCursor cursor = swapped ? slaveCursor : masterCursor;
                return cursor.newSymbolTable(columnIndex);
            } else {
                RecordCursor cursor = swapped ? masterCursor : slaveCursor;
                return cursor.newSymbolTable(columnIndex - columnSplit);
            }
        }

        @Override
        public void toTop() {
            abortBucketCompaction();
            super.toTop();
            filter.toTop();
            // The next probe can grow the map, so hasNext() takes a fresh cursor after it.
            mapCursor = null;
            hasMaster(true);
            isScanningMaster = true;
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
            Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
            if (matchIdsMap == null) {
                populateRowIDHashMapWithFilterState(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, keyRecord);
            } else {
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, keyRecord);
            }
            isMapBuilt = true;
            hasMaster(true);
            isScanningMaster = true;
        }

        private void compactBucket(MapValue value, int chainHead) {
            final boolean hasFirst = slaveChainCursor.hasNext();
            assert hasFirst;
            final long firstRowId = slaveChainCursor.next();
            slaveCursor.recordAt(slaveRecord, firstRowId);
            hasSlave(true);
            if (!slaveChainCursor.hasNext()) {
                slaveChainCursor = null;
                if (filter.getBool(record)) {
                    value.putInt(1, BUCKET_ALL_PASS);
                    return;
                }
                value.putInt(1, BUCKET_EMPTY);
                hasSlave(false);
                return;
            }
            bucketWalkMode = WALK_COMPACTING;
            bucketOriginalHead = chainHead;
            bucketValueStartAddr = value.getStartAddress();
            bucketPassed = 0;
            bucketFailed = 0;
            bucketCompactionStart = -1L;
            if (filter.getBool(record)) {
                recordBucketPass(firstRowId);
                return;
            }
            recordBucketFail();
            while (slaveChainCursor.hasNext()) {
                final long rowId = slaveChainCursor.next();
                slaveCursor.recordAt(slaveRecord, rowId);
                if (filter.getBool(record)) {
                    recordBucketPass(rowId);
                    if (!slaveChainCursor.hasNext()) {
                        sealCompactedBucket(value);
                        slaveChainCursor = null;
                    }
                    return;
                }
                recordBucketFail();
            }
            assert bucketPassed == 0 && bucketCompactionStart < 0;
            value.putInt(1, BUCKET_EMPTY);
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
            slaveChainCursor = null;
            hasSlave(false);
        }

        private void hasMaster(boolean value) {
            if (swapped) {
                record.hasSlave(value);
            } else {
                record.hasMaster(value);
            }
        }

        private void hasSlave(boolean value) {
            if (swapped) {
                record.hasMaster(value);
            } else {
                record.hasSlave(value);
            }
        }

        private boolean isFilterTrueForProbeRow() {
            // The filter reads no build-side column, so the null build side cannot change its value.
            hasSlave(false);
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
            key.put(masterRecord, masterCursorSink);
            MapValue value = key.findValue();
            if (value != null) {
                if (isBuildOnlyFilter) {
                    final int bucketState = value.getInt(1);
                    if (bucketState == BUCKET_EMPTY) {
                        hasSlave(false);
                        return true;
                    }
                    if (bucketState >= 0) {
                        assert filteredRowIds != null;
                        final long count = filteredRowIds.get(bucketState);
                        assert count > 0;
                        compactedPos = bucketState + 1L;
                        compactedEnd = compactedPos + count;
                        slaveCursor.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                        hasSlave(true);
                        return true;
                    }
                    final int chainHead = value.getInt(0);
                    slaveChainCursor = slaveChain.getCursor(chainHead);
                    if (bucketState == BUCKET_ALL_PASS) {
                        final boolean hasFirst = slaveChainCursor.hasNext();
                        assert hasFirst;
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        hasSlave(true);
                        if (slaveChainCursor.hasNext()) {
                            bucketWalkMode = WALK_UNFILTERED_PASS;
                        } else {
                            slaveChainCursor = null;
                        }
                        return true;
                    }
                    assert bucketState == BUCKET_UNFILTERED;
                    compactBucket(value, chainHead);
                    return true;
                } else if (isProbeOnlyFilter) {
                    if (isFilterTrueForProbeRow()) {
                        if (value.getInt(1) != BUCKET_ALL_PASS) {
                            value.putInt(1, BUCKET_ALL_PASS);
                        }
                        slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                        final boolean hasFirst = slaveChainCursor.hasNext();
                        assert hasFirst;
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        hasSlave(true);
                        if (slaveChainCursor.hasNext()) {
                            bucketWalkMode = WALK_UNFILTERED_PASS;
                        } else {
                            slaveChainCursor = null;
                        }
                        return true;
                    }
                } else {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    while (slaveChainCursor.hasNext()) {
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        hasSlave(true);
                        if (filter.getBool(record)) {
                            markSlaveMatched();
                            return true;
                        }
                    }
                }
            }
            slaveChainCursor = null;
            hasSlave(false);
            return true;
        }

        private boolean nextFromSlaveChain() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            while (slaveChainCursor.hasNext()) {
                final long rowId = slaveChainCursor.next();
                if (isScanningMaster) {
                    slaveCursor.recordAt(slaveRecord, rowId);
                    if (bucketWalkMode == WALK_UNFILTERED_PASS) {
                        return true;
                    }
                    if (filter.getBool(record)) {
                        if (bucketWalkMode == WALK_COMPACTING) {
                            recordBucketPass(rowId);
                            if (!slaveChainCursor.hasNext()) {
                                sealCompactedBucket();
                                slaveChainCursor = null;
                            }
                        } else {
                            markSlaveMatched();
                        }
                        return true;
                    }
                    if (bucketWalkMode == WALK_COMPACTING) {
                        recordBucketFail();
                    }
                } else if (matchIdsMap == null) {
                    if (unmatchedSkipPos < unmatchedSkipEnd && rowId == filteredRowIds.get(unmatchedSkipPos)) {
                        unmatchedSkipPos++;
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        continue;
                    }
                    slaveCursor.recordAt(slaveRecord, rowId);
                    if (!slaveChainCursor.hasNext()) {
                        assert unmatchedSkipPos == unmatchedSkipEnd;
                        unmatchedSkipPos = 0;
                        unmatchedSkipEnd = 0;
                        slaveChainCursor = null;
                    }
                    return true;
                } else {
                    slaveCursor.recordAt(slaveRecord, rowId);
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
            if (!isScanningMaster) {
                assert unmatchedSkipPos == unmatchedSkipEnd;
                unmatchedSkipPos = 0;
                unmatchedSkipEnd = 0;
            }
            slaveChainCursor = null;
            return false;
        }

        private boolean nextUnmatchedSlave() {
            assert compactedPos == compactedEnd && bucketWalkMode == WALK_NORMAL;
            hasMaster(false);
            hasSlave(true);
            isScanningMaster = false;
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapValue value = mapCursor.getRecord().getValue();
                if (matchIdsMap == null) {
                    final int bucketState = value.getInt(1);
                    if (bucketState == BUCKET_ALL_PASS) {
                        continue;
                    }
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    if (bucketState >= 0) {
                        assert filteredRowIds != null;
                        final long count = filteredRowIds.get(bucketState);
                        assert count > 0;
                        unmatchedSkipPos = bucketState + 1L;
                        unmatchedSkipEnd = unmatchedSkipPos + count;
                        // bucketState >= 0 implies bucketPassed > 0 && bucketFailed > 0,
                        // so at least one unmatched entry exists in this chain.
                        for (; ; ) {
                            final boolean hasEntry = slaveChainCursor.hasNext();
                            assert hasEntry;
                            final long rowId = slaveChainCursor.next();
                            if (unmatchedSkipPos < unmatchedSkipEnd && rowId == filteredRowIds.get(unmatchedSkipPos)) {
                                unmatchedSkipPos++;
                                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                                continue;
                            }
                            slaveCursor.recordAt(slaveRecord, rowId);
                            if (!slaveChainCursor.hasNext()) {
                                assert unmatchedSkipPos == unmatchedSkipEnd;
                                unmatchedSkipPos = 0;
                                unmatchedSkipEnd = 0;
                                slaveChainCursor = null;
                            }
                            return true;
                        }
                    }
                    unmatchedSkipPos = 0;
                    unmatchedSkipEnd = 0;
                    final boolean hasFirst = slaveChainCursor.hasNext();
                    assert hasFirst;
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    if (!slaveChainCursor.hasNext()) {
                        slaveChainCursor = null;
                    }
                    return true;
                }
                slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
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
                final int savedNext = slaveChainCursor.getNextOffset();
                try {
                    final LongChain.Cursor backfill = slaveChain.getCursor(bucketOriginalHead);
                    for (long i = 0; i < bucketPassed; i++) {
                        if ((i & 1023) == 0) {
                            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        }
                        final boolean hasEntry = backfill.hasNext();
                        assert hasEntry;
                        filteredRowIds.add(backfill.next());
                    }
                } finally {
                    slaveChainCursor.of(savedNext);
                }
            }
            if ((++bucketFailed & 1023) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            }
        }

        private void recordBucketPass(long rowId) {
            if (bucketFailed > 0) {
                assert filteredRowIds != null;
                if (bucketCompactionStart < 0) {
                    filteredRowIds.reopen();
                    bucketCompactionStart = filteredRowIds.size();
                    filteredRowIds.add(0L);
                }
                filteredRowIds.add(rowId);
            }
            bucketPassed++;
        }

        private void sealCompactedBucket() {
            assert bucketValueStartAddr != -1L;
            sealCompactedBucket(joinKeyMap.valueAt(bucketValueStartAddr));
        }

        private void sealCompactedBucket(MapValue value) {
            assert bucketWalkMode == WALK_COMPACTING && bucketPassed > 0;
            if (bucketFailed == 0) {
                assert bucketCompactionStart < 0;
                value.putInt(1, BUCKET_ALL_PASS);
            } else {
                assert filteredRowIds != null && bucketCompactionStart >= 0 && bucketCompactionStart <= Integer.MAX_VALUE;
                final long count = filteredRowIds.size() - bucketCompactionStart - 1;
                assert count == bucketPassed;
                filteredRowIds.set(bucketCompactionStart, count);
                value.putInt(1, (int) bucketCompactionStart);
            }
            bucketCompactionStart = -1L;
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
        }

        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext, boolean swapped) throws SqlException {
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
            this.swapped = swapped;
            this.isProbeOnlyFilter = swapped ? isSlaveOnlyFilter : isMasterOnlyFilter;
            this.isBuildOnlyFilter = swapped ? isMasterOnlyFilter : isSlaveOnlyFilter;
            assert !(isProbeOnlyFilter && isBuildOnlyFilter);
            assert !isBuildOnlyFilter || filteredRowIds != null;
            assert (isBuildOnlyFilter || isProbeOnlyFilter) == (matchIdsMap == null);
            // The filter source mirrors this cursor's getSymbolTable(): when swapped, master/slave
            // columns resolve against the swapped-back cursors.
            if (swapped) {
                record.of(slaveRecord, masterRecord);
                this.masterCursorSink = slaveKeySink;
                this.slaveCursorSink = masterKeySink;
                filterSymbolTableSource.of(slaveCursor, masterCursor);
            } else {
                record.of(masterRecord, slaveRecord);
                this.masterCursorSink = masterKeySink;
                this.slaveCursorSink = slaveKeySink;
                filterSymbolTableSource.of(masterCursor, slaveCursor);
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
            // Adopt master/slave last so an init() throw above leaves them unset for the getCursor() catch.
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            this.mapCursor = Misc.free(mapCursor);
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            of(masterCursor, slaveCursor, sqlExecutionContext, false);
        }
    }

    private class HashLeftOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private final OuterJoinRecord record;
        private boolean isKnownEmpty;

        public HashLeftOuterJoinLightRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec);
            record = tagSpec != null
                    ? new CoalescedTagOuterJoinRecord(columnSplit, nullRecord, tagSpec, getDynamicSymbolDicts())
                    : new OuterJoinRecord(columnSplit, nullRecord);
            isOpen = false;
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
                Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
            }

            if (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                record.hasSlave(true);
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    // a master-only filter passed for this master row before the chain walk began
                    if (isMasterOnlyFilter || filter.getBool(record)) {
                        return true;
                    }
                }
            }

            if (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterKeySink);
                MapValue value = key.findValue();
                // A filter that reads master columns only has one value per master row, so one
                // evaluation decides the whole chain: skip it or return every entry unfiltered.
                if (value != null && (!isMasterOnlyFilter || isFilterTrueForMasterRow())) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    record.hasSlave(true);
                    while (slaveChainCursor.hasNext()) {
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (isMasterOnlyFilter || filter.getBool(record)) {
                            return true;
                        }
                    }
                }
                slaveChainCursor = null;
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
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                        slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class HashRightOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private final @Nullable DirectLongList filteredRowIds;
        private final @Nullable Map matchIdsMap;
        private final RightOuterJoinRecord record;
        private long bucketCompactionStart = -1L;
        private long bucketFailed;
        private int bucketOriginalHead = LongChain.CHAIN_END;
        private long bucketPassed;
        private long bucketValueStartAddr = -1L;
        private int bucketWalkMode = WALK_NORMAL;
        private long compactedEnd;
        private long compactedPos;
        private MapRecordCursor mapCursor;
        private long unmatchedSkipEnd;
        private long unmatchedSkipPos;

        public HashRightOuterJoinLightRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                @Nullable Map matchIdsMap,
                LongChain slaveChain,
                @Nullable DirectLongList filteredRowIds
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord);
            record = new RightOuterJoinRecord(columnSplit, nullRecord);
            this.matchIdsMap = matchIdsMap;
            this.filteredRowIds = filteredRowIds;
            isOpen = false;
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
                slaveCursor.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                return true;
            }

            if (slaveChainCursor != null && nextFromSlaveChain()) {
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
            Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
            if (matchIdsMap == null) {
                populateRowIDHashMapWithFilterState(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            } else {
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            }
            isMapBuilt = true;
            record.hasMaster(true);
        }

        private boolean compactBucket(MapValue value, int chainHead) {
            final boolean hasFirst = slaveChainCursor.hasNext();
            assert hasFirst;
            final long firstRowId = slaveChainCursor.next();
            slaveCursor.recordAt(slaveRecord, firstRowId);
            if (!slaveChainCursor.hasNext()) {
                slaveChainCursor = null;
                if (filter.getBool(record)) {
                    value.putInt(1, BUCKET_ALL_PASS);
                    return true;
                }
                value.putInt(1, BUCKET_EMPTY);
                return false;
            }
            bucketWalkMode = WALK_COMPACTING;
            bucketOriginalHead = chainHead;
            bucketValueStartAddr = value.getStartAddress();
            bucketPassed = 0;
            bucketFailed = 0;
            bucketCompactionStart = -1L;
            if (filter.getBool(record)) {
                recordBucketPass(firstRowId);
                return true;
            }
            recordBucketFail();
            while (slaveChainCursor.hasNext()) {
                final long rowId = slaveChainCursor.next();
                slaveCursor.recordAt(slaveRecord, rowId);
                if (filter.getBool(record)) {
                    recordBucketPass(rowId);
                    if (!slaveChainCursor.hasNext()) {
                        sealCompactedBucket(value);
                        slaveChainCursor = null;
                    }
                    return true;
                }
                recordBucketFail();
            }
            assert bucketPassed == 0 && bucketCompactionStart < 0;
            value.putInt(1, BUCKET_EMPTY);
            bucketValueStartAddr = -1L;
            bucketWalkMode = WALK_NORMAL;
            slaveChainCursor = null;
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
                key.put(masterRecord, masterKeySink);
                MapValue value = key.findValue();
                if (value != null) {
                    if (isSlaveOnlyFilter) {
                        final int bucketState = value.getInt(1);
                        if (bucketState == BUCKET_EMPTY) {
                            continue;
                        }
                        if (bucketState >= 0) {
                            assert filteredRowIds != null;
                            final long count = filteredRowIds.get(bucketState);
                            assert count > 0;
                            compactedPos = bucketState + 1L;
                            compactedEnd = compactedPos + count;
                            slaveCursor.recordAt(slaveRecord, filteredRowIds.get(compactedPos++));
                            return true;
                        }
                        final int chainHead = value.getInt(0);
                        slaveChainCursor = slaveChain.getCursor(chainHead);
                        if (bucketState == BUCKET_ALL_PASS) {
                            final boolean hasFirst = slaveChainCursor.hasNext();
                            assert hasFirst;
                            slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                            if (slaveChainCursor.hasNext()) {
                                bucketWalkMode = WALK_UNFILTERED_PASS;
                            } else {
                                slaveChainCursor = null;
                            }
                            return true;
                        }
                        assert bucketState == BUCKET_UNFILTERED;
                        if (compactBucket(value, chainHead)) {
                            return true;
                        }
                    } else if (isMasterOnlyFilter) {
                        if (filter.getBool(record)) {
                            if (value.getInt(1) != BUCKET_ALL_PASS) {
                                value.putInt(1, BUCKET_ALL_PASS);
                            }
                            slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                            final boolean hasFirst = slaveChainCursor.hasNext();
                            assert hasFirst;
                            slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                            if (slaveChainCursor.hasNext()) {
                                bucketWalkMode = WALK_UNFILTERED_PASS;
                            } else {
                                slaveChainCursor = null;
                            }
                            return true;
                        }
                    } else {
                        slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                        while (slaveChainCursor.hasNext()) {
                            slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                            if (filter.getBool(record)) {
                                markSlaveMatched();
                                return true;
                            }
                        }
                        slaveChainCursor = null;
                    }
                }
            }
            return false;
        }

        private boolean nextFromSlaveChain() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            while (slaveChainCursor.hasNext()) {
                final long rowId = slaveChainCursor.next();
                if (record.hasMaster()) {
                    slaveCursor.recordAt(slaveRecord, rowId);
                    if (bucketWalkMode == WALK_UNFILTERED_PASS) {
                        return true;
                    }
                    if (filter.getBool(record)) {
                        if (bucketWalkMode == WALK_COMPACTING) {
                            recordBucketPass(rowId);
                            if (!slaveChainCursor.hasNext()) {
                                sealCompactedBucket();
                                slaveChainCursor = null;
                            }
                        } else {
                            markSlaveMatched();
                        }
                        return true;
                    }
                    if (bucketWalkMode == WALK_COMPACTING) {
                        recordBucketFail();
                    }
                } else if (matchIdsMap == null) {
                    if (unmatchedSkipPos < unmatchedSkipEnd && rowId == filteredRowIds.get(unmatchedSkipPos)) {
                        unmatchedSkipPos++;
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        continue;
                    }
                    slaveCursor.recordAt(slaveRecord, rowId);
                    if (!slaveChainCursor.hasNext()) {
                        assert unmatchedSkipPos == unmatchedSkipEnd;
                        unmatchedSkipPos = 0;
                        unmatchedSkipEnd = 0;
                        slaveChainCursor = null;
                    }
                    return true;
                } else {
                    slaveCursor.recordAt(slaveRecord, rowId);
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
            slaveChainCursor = null;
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
                    final int bucketState = value.getInt(1);
                    if (bucketState == BUCKET_ALL_PASS) {
                        continue;
                    }
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    if (bucketState >= 0) {
                        assert filteredRowIds != null;
                        final long count = filteredRowIds.get(bucketState);
                        assert count > 0;
                        unmatchedSkipPos = bucketState + 1L;
                        unmatchedSkipEnd = unmatchedSkipPos + count;
                        // bucketState >= 0 implies bucketPassed > 0 && bucketFailed > 0,
                        // so at least one unmatched entry exists in this chain.
                        for (; ; ) {
                            final boolean hasEntry = slaveChainCursor.hasNext();
                            assert hasEntry;
                            final long rowId = slaveChainCursor.next();
                            if (unmatchedSkipPos < unmatchedSkipEnd && rowId == filteredRowIds.get(unmatchedSkipPos)) {
                                unmatchedSkipPos++;
                                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                                continue;
                            }
                            slaveCursor.recordAt(slaveRecord, rowId);
                            if (!slaveChainCursor.hasNext()) {
                                assert unmatchedSkipPos == unmatchedSkipEnd;
                                unmatchedSkipPos = 0;
                                unmatchedSkipEnd = 0;
                                slaveChainCursor = null;
                            }
                            return true;
                        }
                    }
                    unmatchedSkipPos = 0;
                    unmatchedSkipEnd = 0;
                    final boolean hasFirst = slaveChainCursor.hasNext();
                    assert hasFirst;
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    if (!slaveChainCursor.hasNext()) {
                        slaveChainCursor = null;
                    }
                    return true;
                }
                slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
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
                final int savedNext = slaveChainCursor.getNextOffset();
                try {
                    final LongChain.Cursor backfill = slaveChain.getCursor(bucketOriginalHead);
                    for (long i = 0; i < bucketPassed; i++) {
                        if ((i & 1023) == 0) {
                            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        }
                        final boolean hasEntry = backfill.hasNext();
                        assert hasEntry;
                        filteredRowIds.add(backfill.next());
                    }
                } finally {
                    slaveChainCursor.of(savedNext);
                }
            }
            if ((++bucketFailed & 1023) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            }
        }

        private void recordBucketPass(long rowId) {
            if (bucketFailed > 0) {
                assert filteredRowIds != null;
                if (bucketCompactionStart < 0) {
                    filteredRowIds.reopen();
                    bucketCompactionStart = filteredRowIds.size();
                    filteredRowIds.add(0L);
                }
                filteredRowIds.add(rowId);
            }
            bucketPassed++;
        }

        private void sealCompactedBucket() {
            assert bucketValueStartAddr != -1L;
            sealCompactedBucket(joinKeyMap.valueAt(bucketValueStartAddr));
        }

        private void sealCompactedBucket(MapValue value) {
            assert bucketWalkMode == WALK_COMPACTING && bucketPassed > 0;
            if (bucketFailed == 0) {
                assert bucketCompactionStart < 0;
                value.putInt(1, BUCKET_ALL_PASS);
            } else {
                assert filteredRowIds != null && bucketCompactionStart >= 0 && bucketCompactionStart <= Integer.MAX_VALUE;
                final long count = filteredRowIds.size() - bucketCompactionStart - 1;
                assert count == bucketPassed;
                filteredRowIds.set(bucketCompactionStart, count);
                value.putInt(1, (int) bucketCompactionStart);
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
            mapCursor = Misc.free(mapCursor);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                        slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    // Executes an outer join whose keys SqlOptimiser promoted from a later INNER join or WHERE
    // predicate rather than its written ON clause. The cursor probes joinKeyMap in O(1) for matched
    // pairs and emits a NULL-extended row only when its key equals the opposite side's NULL sentinel
    // AND the written ON filter finds no match on the opposite side.
    private class ImpliedKeyHashOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private static final int PHASE3_INITIAL_BATCH_CAPACITY = 64;
        private static final long PHASE3_MAX_BATCH_ROWS = 4_096L;
        private static final long PHASE3_MAX_TRACKED_BATCH_BYTES = 8_192L;
        private static final long PHASE3_MIN_TRACKED_BATCH_BYTES = 512L;
        private static final int SINGLE_PASS_EMIT_MATCH = 1;
        private static final int SINGLE_PASS_EMIT_NULL_EXTENDED = 2;
        private static final int SINGLE_PASS_NULL_MISS_THRESHOLD = 2;
        private static final int SINGLE_PASS_SUPPRESSED = 0;
        private final boolean isPhase3Stable;
        private final boolean isPreservingMaster;
        private final boolean isPreservingSlave;
        private final Record masterNullRecord;
        private final ImpliedKeyFilterGate masterOnlyFilterGate = new ImpliedKeyFilterGate();
        private final @Nullable Map matchIdsMap;
        private final @Nullable Decimal128 nullCheckDecimal128;
        private final @Nullable Decimal256 nullCheckDecimal256;
        private final @Nullable DirectLongList phase3Batch;
        private final @Nullable ObjList<PageFrameMemoryPool> phase3SlavePools;
        private final FullOuterJoinRecord record;
        private int consecutiveNullMisses;
        private boolean hasAnyMasterRow;
        private boolean hasAnyNonNullMasterRow;
        private boolean hasPendingPhase3RowId;
        private boolean hasPhase3ParquetSlave;
        private boolean hasPhase3SingleRow;
        private boolean isCurrentMasterKeyNull;
        private boolean isKnownEmpty;
        private boolean isLastPhase3BatchEmpty;
        private boolean isMasterHintScattered;
        private boolean isMasterNullChecked;
        private boolean isPendingPhase3FilterChecked;
        private boolean isPhase3PrunedByMasterNull;
        private boolean isPhase3SlavePoolsChecked;
        private boolean isPhase3TrackedClosePending;
        private boolean isScanningUnmatchedSlave;
        private boolean isSlaveEmpty;
        private boolean isUnmatchedSlaveBucketProbed;
        private boolean lastSlaveScanReverse;
        private boolean masterHasAnyFilterMatch;
        private @Nullable MemoryTracker memoryTracker;
        private long pendingPhase3RowId;
        private int phase2ChainSteps;
        private long phase3BaseWorkDone;
        private @Nullable IntHashSet phase3BatchFrames;
        private long phase3BatchHi;
        private long phase3BatchLo;
        private long phase3CompletedColdFrames;
        private long phase3DeferredBaseWork;
        private long phase3DeferredHi;
        private long phase3DeferredLo;
        private long phase3EmitIdx;
        private long phase3EvaluatedRows;
        private long phase3LastBatchColdFrames;
        private long phase3LastBatchMasterRows;
        private long phase3LastMasterRows = 1L;
        private long phase3OomRowCap = Long.MAX_VALUE;
        private long phase3OverheadWork;
        private int phase3OversizedBatchFrame = -1;
        private long phase3RemainingLimitedRows = -1L;
        private long phase3SingleRowId;
        private long phase3SlaveBudgetBytes = Long.MAX_VALUE;
        private int phase3SlaveFrameLimit = Integer.MAX_VALUE;
        private int phase3UnmeasuredSingleFrame = -1;
        private boolean slaveHasAnyFilterMatch;

        public ImpliedKeyHashOuterJoinLightRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                @Nullable Map matchIdsMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec, true);
            assert masterNullKeyColTypes != null;
            this.masterNullRecord = masterNullRecord;
            this.matchIdsMap = matchIdsMap;
            this.nullCheckDecimal128 = hasColumnTypeTag(masterNullKeyColTypes, ColumnType.DECIMAL128) ? new Decimal128() : null;
            this.nullCheckDecimal256 = hasColumnTypeTag(masterNullKeyColTypes, ColumnType.DECIMAL256) ? new Decimal256() : null;
            this.isPhase3Stable = filter.isStableWithinExecution()
                    && !filter.isRandom()
                    && masterFactory.isStableAcrossRewinds()
                    && slaveFactory.isStableAcrossRewinds();
            this.isPreservingMaster = joinType == IQueryModel.JOIN_LEFT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.isPreservingSlave = joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.phase3Batch = isPreservingSlave && isPhase3Stable
                    ? new DirectLongList(PHASE3_INITIAL_BATCH_CAPACITY, MemoryTag.NATIVE_RECORD_CHAIN, true)
                    : null;
            this.phase3SlavePools = isPreservingSlave ? new ObjList<>(2) : null;
            this.record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            isOpen = false;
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
            if (phase3SlavePools != null) {
                phase3SlavePools.clear();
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
            consecutiveNullMisses = 0;
            hasAnyMasterRow = false;
            hasAnyNonNullMasterRow = false;
            masterHasAnyFilterMatch = false;
            isCurrentMasterKeyNull = false;
            isMasterNullChecked = false;
            isPhase3PrunedByMasterNull = false;
            isScanningUnmatchedSlave = false;
            isUnmatchedSlaveBucketProbed = false;
            lastSlaveScanReverse = false;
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
                enablePhase3SlaveKnownDecodedBytes();
            }
        }

        private static long saturatedAdd(long a, long b) {
            return a >= Long.MAX_VALUE - b ? Long.MAX_VALUE : a + b;
        }

        private static long saturatedMul(long a, long b) {
            assert a > 0L && b > 0L;
            return a >= Long.MAX_VALUE / b ? Long.MAX_VALUE : a * b;
        }

        private void addPhase3BatchFrame(int frame) {
            if (phase3BatchFrames == null) {
                phase3BatchFrames = new IntHashSet();
            }
            phase3BatchFrames.add(frame);
        }

        private void buildSlaveMap(Record keyRecord) {
            if (!isSlaveOnlyFilter) {
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            } else {
                final Record rawSlaveRecord = slaveCursor.getRecord();
                record.of(masterRecord, rawSlaveRecord);
                record.hasMaster(false);
                record.hasSlave(true);
                try {
                    while (slaveCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (!slaveHasAnyFilterMatch && filter.getBool(record)) {
                            slaveHasAnyFilterMatch = true;
                        }
                        MapKey key = joinKeyMap.withKey();
                        key.put(keyRecord, slaveKeySink);
                        MapValue value = key.createValue();
                        if (value.isNew()) {
                            value.putInt(0, slaveChain.put(rawSlaveRecord.getRowId(), -1));
                        } else {
                            value.putInt(0, slaveChain.put(rawSlaveRecord.getRowId(), value.getInt(0)));
                        }
                    }
                } finally {
                    record.of(masterRecord, slaveRecord);
                    record.hasMaster(true);
                    record.hasSlave(true);
                }
            }
            isSlaveEmpty = joinKeyMap.size() == 0;
            lastSlaveScanReverse = false;
        }

        private boolean canEmitNullExtendedByJoinKeyFilters() {
            if (joinKeyFilters == null) {
                return true;
            }
            record.hasMaster(true);
            record.hasSlave(false);
            return matchesJoinKeyFilters();
        }

        private boolean canPruneCurrentMasterRow() {
            return !isPreservingSlave || isPhase3PrunedByMasterNull || !isCurrentMasterKeyNull;
        }

        private boolean collectPhase3Batch() {
            if (phase3Batch != null && phase3DeferredLo == phase3DeferredHi) {
                phase3Batch.clear();
            }
            if (phase3BatchFrames != null) {
                phase3BatchFrames.clear();
            }
            phase3BatchLo = 0L;
            phase3BatchHi = 0L;
            phase3EmitIdx = 0L;
            phase3UnmeasuredSingleFrame = -1;
            hasPhase3SingleRow = false;

            phase3CompletedColdFrames = saturatedAdd(phase3CompletedColdFrames, phase3LastBatchColdFrames);
            phase3LastBatchColdFrames = 0L;
            final long rowCap = computePhase3RowCap();
            final long maxBatchColdFrames = phase3CompletedColdFrames;
            long batchColdFrames = 0L;
            long batchSize = 0L;
            long skippedAfterCandidate = 0L;
            long firstRowId = -1L;
            int batchDistinctFrames = 0;
            long batchRetainedBytes = 0L;
            int lastFrame = -1;
            boolean hasUnmeasuredFirstFrame = false;
            int unmeasuredFirstFrame = -1;
            long unmeasuredFirstRowId = -1L;

            while (batchSize < rowCap && (phase3DeferredLo < phase3DeferredHi || hasPendingPhase3RowId || slaveChainCursor.hasNext())) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                final long rowId;
                final boolean isFromDeferred;
                final boolean isFromPending;
                final boolean isFilterChecked;
                if (phase3DeferredLo < phase3DeferredHi) {
                    rowId = phase3Batch.get(phase3DeferredLo);
                    isFromDeferred = true;
                    isFromPending = true;
                    isFilterChecked = true;
                } else if (hasPendingPhase3RowId) {
                    rowId = pendingPhase3RowId;
                    hasPendingPhase3RowId = false;
                    isFromDeferred = false;
                    isFromPending = true;
                    isFilterChecked = isPendingPhase3FilterChecked;
                    isPendingPhase3FilterChecked = false;
                } else {
                    rowId = slaveChainCursor.next();
                    isFromDeferred = false;
                    isFromPending = false;
                    isFilterChecked = false;
                }

                if (!isFromPending && isSlaveMatchedInPhase2(rowId)) {
                    if (batchSize > 0L && ++skippedAfterCandidate >= computePhase3SkipLimit(batchSize)) {
                        break;
                    }
                    continue;
                }

                int frame = -1;
                boolean isDecodedFrame = false;
                boolean isNewFrame = false;
                boolean isColdFrame = false;
                long frameBytes = -1L;
                if (hasPhase3ParquetSlave) {
                    frame = Rows.toPartitionIndex(slaveCursor.resolveBaseRowId(rowId));
                    isDecodedFrame = isSlaveFrameDecoded(frame);
                    if (isDecodedFrame) {
                        isNewFrame = frame != lastFrame
                                && !(hasUnmeasuredFirstFrame && frame == unmeasuredFirstFrame)
                                && (phase3BatchFrames == null || !phase3BatchFrames.contains(frame));
                    }
                }

                if (batchSize == 0 && isDecodedFrame) {
                    frameBytes = getSlaveFrameRetainedBytes(frame);
                    isColdFrame = frameBytes < 0L;
                } else if (batchSize > 0 && isNewFrame) {
                    frameBytes = getSlaveFrameRetainedBytes(frame);
                    if (!isFromDeferred) {
                        if (frameBytes < 0L
                                && ((!hasUnmeasuredFirstFrame && batchDistinctFrames == 0)
                                || skippedAfterCandidate > 0L
                                || batchColdFrames >= maxBatchColdFrames
                                || (phase3RemainingLimitedRows >= 0L && batchSize >= phase3RemainingLimitedRows))) {
                            parkPhase3PendingRow(rowId, isFilterChecked);
                            break;
                        }
                        if (hasUnmeasuredFirstFrame) {
                            if (phase3SlaveFrameLimit <= 1 || phase3SlaveBudgetBytes == 0L) {
                                parkPhase3PendingRow(rowId, isFilterChecked);
                                break;
                            }
                            if (frameBytes >= 0L) {
                                touchSlaveFrame(frame);
                            }
                            final long firstBytes = measureAndTrackSlaveFrame(unmeasuredFirstFrame, unmeasuredFirstRowId);
                            batchDistinctFrames = 1;
                            batchRetainedBytes = firstBytes;
                            hasUnmeasuredFirstFrame = false;
                            frameBytes = getSlaveFrameRetainedBytes(frame);
                            if (frameBytes < 0L
                                    && (skippedAfterCandidate > 0L
                                    || batchColdFrames >= maxBatchColdFrames
                                    || (phase3RemainingLimitedRows >= 0L && batchSize >= phase3RemainingLimitedRows))) {
                                parkPhase3PendingRow(rowId, isFilterChecked);
                                break;
                            }
                        }
                        if (batchDistinctFrames >= phase3SlaveFrameLimit
                                || (batchDistinctFrames > 0 && batchRetainedBytes >= phase3SlaveBudgetBytes)) {
                            parkPhase3PendingRow(rowId, isFilterChecked);
                            break;
                        }
                        if (batchDistinctFrames > 0) {
                            final long remainingBudget = phase3SlaveBudgetBytes - batchRetainedBytes;
                            if (frameBytes >= 0L) {
                                if (frameBytes > remainingBudget) {
                                    parkPhase3PendingRow(rowId, isFilterChecked);
                                    break;
                                }
                            } else {
                                final long knownBytes = getSlaveFrameKnownDecodedBytes(frame);
                                if (knownBytes < 0L || knownBytes > remainingBudget) {
                                    parkPhase3PendingRow(rowId, isFilterChecked);
                                    break;
                                }
                            }
                        }
                    }
                    isColdFrame = frameBytes < 0L;
                }

                if (phase3OversizedBatchFrame >= 0 && isDecodedFrame && frame != phase3OversizedBatchFrame) {
                    evictSlaveFrame(phase3OversizedBatchFrame);
                    phase3OversizedBatchFrame = -1;
                }

                boolean isRecordAtDone = false;
                if (joinKeyFilters != null && !isFilterChecked) {
                    slaveCursor.recordAt(slaveRecord, rowId);
                    isRecordAtDone = true;
                    record.hasMaster(false);
                    record.hasSlave(true);
                    if (!matchesJoinKeyFilters()) {
                        if (isNewFrame && isDecodedFrame) {
                            final long rejectedBytes = getSlaveFrameRetainedBytes(frame);
                            if (rejectedBytes >= 0L) {
                                if (batchSize > 0) {
                                    if (batchDistinctFrames > 0
                                            && (rejectedBytes > phase3SlaveBudgetBytes - batchRetainedBytes
                                            || (phase3SlaveBudgetBytes > 0L && rejectedBytes >= phase3SlaveBudgetBytes))) {
                                        evictSlaveFrame(frame);
                                        break;
                                    }
                                    if (phase3SlaveBudgetBytes > 0L && rejectedBytes >= phase3SlaveBudgetBytes) {
                                        phase3OversizedBatchFrame = frame;
                                    } else {
                                        addPhase3BatchFrame(frame);
                                        batchDistinctFrames++;
                                        batchRetainedBytes += rejectedBytes;
                                    }
                                } else if (phase3SlaveBudgetBytes > 0L && rejectedBytes >= phase3SlaveBudgetBytes) {
                                    phase3OversizedBatchFrame = frame;
                                }
                            }
                        }
                        if (batchSize > 0L && ++skippedAfterCandidate >= computePhase3SkipLimit(batchSize)) {
                            break;
                        }
                        continue;
                    }
                }

                if (!isFromDeferred && isNewFrame && isDecodedFrame && batchSize > 0 && batchDistinctFrames > 0 && frameBytes < 0L) {
                    if (!isRecordAtDone) {
                        slaveCursor.recordAt(slaveRecord, rowId);
                    }
                    frameBytes = getSlaveFrameRetainedBytes(frame);
                    if (frameBytes >= 0L && frameBytes > phase3SlaveBudgetBytes - batchRetainedBytes) {
                        evictSlaveFrame(frame);
                        parkPhase3PendingRow(rowId, true);
                        break;
                    }
                }

                if (isFromDeferred) {
                    phase3DeferredLo++;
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
                } else {
                    if (batchSize == 0) {
                        firstRowId = rowId;
                    } else if (batchSize == 1) {
                        if (!tryAddPhase3Candidate(firstRowId) || !tryAddPhase3Candidate(rowId)) {
                            phase3OomRowCap = 1L;
                            phase3Batch.close();
                            parkPhase3PendingRow(rowId, true);
                            break;
                        }
                    } else if (!tryAddPhase3Candidate(rowId)) {
                        phase3OomRowCap = batchSize;
                        parkPhase3PendingRow(rowId, true);
                        break;
                    }
                    batchSize++;
                }

                if (isDecodedFrame) {
                    lastFrame = frame;
                    if (isNewFrame) {
                        if (isColdFrame) {
                            batchColdFrames++;
                        }
                        if (batchDistinctFrames == 0 && !hasUnmeasuredFirstFrame) {
                            if (frameBytes < 0L && isRecordAtDone) {
                                frameBytes = getSlaveFrameRetainedBytes(frame);
                            }
                            if (frameBytes >= 0L) {
                                addPhase3BatchFrame(frame);
                                touchSlaveFrame(frame);
                                batchDistinctFrames = 1;
                                batchRetainedBytes = frameBytes;
                            } else {
                                hasUnmeasuredFirstFrame = true;
                                unmeasuredFirstFrame = frame;
                                unmeasuredFirstRowId = rowId;
                            }
                        } else if (frameBytes >= 0L) {
                            addPhase3BatchFrame(frame);
                            touchSlaveFrame(frame);
                            batchDistinctFrames++;
                            batchRetainedBytes += frameBytes;
                        }
                    }
                }
            }

            phase3LastBatchColdFrames = batchColdFrames;
            if (hasPhase3ParquetSlave
                    && phase3SlaveBudgetBytes > 0L
                    && batchDistinctFrames == 1
                    && batchRetainedBytes >= phase3SlaveBudgetBytes) {
                phase3OversizedBatchFrame = lastFrame;
            }
            phase3UnmeasuredSingleFrame = hasUnmeasuredFirstFrame ? unmeasuredFirstFrame : -1;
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

        private void enablePhase3SlaveKnownDecodedBytes() {
            if (!isPreservingSlave || !isPhase3Stable || slaveCursor == null) {
                return;
            }
            assert phase3SlavePools != null;
            phase3SlavePools.clear();
            slaveCursor.collectFrameMemoryPools(phase3SlavePools);
            for (int i = 0, n = phase3SlavePools.size(); i < n; i++) {
                phase3SlavePools.getQuick(i).enableKnownDecodedBytesRecording();
            }
            phase3SlavePools.clear();
        }

        private void evictSlaveFrame(int frameIndex) {
            assert phase3SlavePools != null;
            for (int i = 0, n = phase3SlavePools.size(); i < n; i++) {
                phase3SlavePools.getQuick(i).evictFrame(frameIndex);
            }
        }

        private long getSlaveFrameKnownDecodedBytes(int frameIndex) {
            assert phase3SlavePools != null;
            long totalBytes = -1L;
            for (int i = 0, n = phase3SlavePools.size(); i < n; i++) {
                final PageFrameMemoryPool pool = phase3SlavePools.getQuick(i);
                if (!pool.isFrameDecoded(frameIndex)) {
                    continue;
                }
                final long bytes = pool.getKnownFrameDecodedBytes(frameIndex);
                if (bytes < 0L) {
                    return -1L;
                }
                totalBytes = totalBytes < 0L ? bytes : totalBytes + bytes;
            }
            return totalBytes;
        }

        private long getSlaveFrameRetainedBytes(int frameIndex) {
            assert phase3SlavePools != null;
            long totalBytes = -1L;
            for (int i = 0, n = phase3SlavePools.size(); i < n; i++) {
                final long bytes = phase3SlavePools.getQuick(i).getFrameRetainedBytes(frameIndex);
                if (bytes >= 0L) {
                    totalBytes = totalBytes < 0L ? bytes : totalBytes + bytes;
                }
            }
            return totalBytes;
        }

        private boolean hasNext0() {
            if (!isMapBuilt) {
                final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                buildSlaveMap(keyRecord);
                masterOnlyFilterGate.setBucketStats(slaveChain.size(), joinKeyMap.size());
                isMapBuilt = true;
            }

            if (phase3EmitIdx < phase3BatchHi) {
                assert phase3Batch != null;
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveCursor.recordAt(slaveRecord, phase3Batch.get(phase3EmitIdx++));
                phase3BaseWorkDone = saturatedAdd(phase3BaseWorkDone, phase3LastBatchMasterRows);
                record.hasMaster(false);
                record.hasSlave(true);
                return true;
            }

            if (slaveChainCursor != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (!isScanningUnmatchedSlave) {
                    while (slaveChainCursor.hasNext()) {
                        if (masterOnlyJoinKeyFilters != null
                                && !masterOnlyFilterGate.isActive()
                                && phase2ChainSteps < ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                && ++phase2ChainSteps == ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                && canPruneCurrentMasterRow()
                                && masterOnlyFilterGate.isRowDroppedOnLongChain(masterOnlyJoinKeyFilters, record)) {
                            break;
                        }
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (isMasterOnlyFilter || filter.getBool(record)) {
                            if (isPreservingSlave && isCurrentMasterKeyNull) {
                                markSlaveMatched(slaveRecord);
                            }
                            return true;
                        }
                    }
                    slaveChainCursor = null;
                    lastSlaveScanReverse = true;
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
                    int skippedChainHead = LongChain.CHAIN_END;
                    boolean masterDroppedInChain = false;
                    boolean nullExtendedRejectedByFilters = false;
                    if (masterOnlyPassed) {
                        MapKey key = joinKeyMap.withKey();
                        key.put(masterRecord, masterKeySink);
                        MapValue value = key.findValue();
                        if (value != null) {
                            final int chainHead = value.getInt(0);
                            if (isCurrentMasterKeyNull) {
                                skippedChainHead = chainHead;
                                if (isPreservingMaster
                                        && !isMasterOnlyFilter
                                        && !isSlaveOnlyFilter
                                        && consecutiveNullMisses >= SINGLE_PASS_NULL_MISS_THRESHOLD
                                        && joinKeyMap.size() > 1) {
                                    if (canEmitNullExtendedByJoinKeyFilters()) {
                                        // Merge Phase 2 (NULL-bucket matching) and Phase 2b (NULL-extension
                                        // suppression) into a single backwards pass over slaveChain's
                                        // contiguous append-order heap so unmatched NULL/0/false master rows
                                        // decode each Parquet frame once instead of twice.
                                        final int outcome = scanNullKeySinglePass(chainHead);
                                        if (outcome == SINGLE_PASS_EMIT_NULL_EXTENDED) {
                                            record.hasSlave(false);
                                            return true;
                                        }
                                        if (outcome == SINGLE_PASS_EMIT_MATCH) {
                                            return true;
                                        }
                                        continue;
                                    }
                                    nullExtendedRejectedByFilters = true;
                                }
                            }
                            slaveChainCursor = slaveChain.getCursor(chainHead);
                            phase2ChainSteps = 0;
                            record.hasSlave(true);
                            while (slaveChainCursor.hasNext()) {
                                if (masterOnlyJoinKeyFilters != null
                                        && !masterOnlyFilterGate.isActive()
                                        && phase2ChainSteps < ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                        && ++phase2ChainSteps == ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                        && canPruneCurrentMasterRow()
                                        && masterOnlyFilterGate.isRowDroppedOnLongChain(masterOnlyJoinKeyFilters, record)) {
                                    masterDroppedInChain = true;
                                    break;
                                }
                                slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                                if (isMasterOnlyFilter || filter.getBool(record)) {
                                    if (isCurrentMasterKeyNull) {
                                        consecutiveNullMisses = 0;
                                        if (isPreservingSlave) {
                                            markSlaveMatched(slaveRecord);
                                        }
                                    }
                                    return true;
                                }
                            }
                            slaveChainCursor = null;
                            lastSlaveScanReverse = true;
                        }
                    }

                    if (!masterDroppedInChain
                            && !nullExtendedRejectedByFilters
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
                key.put(masterNullRecord, masterKeySink);
                MapValue value = key.findValue();
                if (value != null) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    return nextUnmatchedSlave();
                }
            }
            return false;
        }

        private void initPhase3SlavePoolLimits() {
            assert phase3SlavePools != null;
            isPhase3SlavePoolsChecked = true;
            phase3SlavePools.clear();
            slaveCursor.collectFrameMemoryPools(phase3SlavePools);
            if (phase3SlavePools.size() == 0) {
                hasPhase3ParquetSlave = false;
                phase3SlaveFrameLimit = Integer.MAX_VALUE;
                phase3SlaveBudgetBytes = Long.MAX_VALUE;
                return;
            }
            boolean hasDecoded = false;
            int minMaxFrames = Integer.MAX_VALUE;
            long minBudgetBytes = Long.MAX_VALUE;
            for (int i = 0, n = phase3SlavePools.size(); i < n; i++) {
                final PageFrameMemoryPool pool = phase3SlavePools.getQuick(i);
                // Release FRAME_MEMORY / RECORD_A / RECORD_B pins left by Phase 1 or Phase 2 so
                // every cached buffer slot and byte of budget is evictable during Phase 3 while
                // staying warm in LRU for cache hits.
                pool.unbindAll();
                if (pool.hasDecodedFrames()) {
                    hasDecoded = true;
                    final int maxFrames = pool.getMaxCachedBuffers();
                    if (maxFrames < minMaxFrames) {
                        minMaxFrames = maxFrames;
                    }
                    final long budgetBytes = pool.getEffectiveBudgetBytes();
                    if (budgetBytes < minBudgetBytes) {
                        minBudgetBytes = budgetBytes;
                    }
                }
            }
            hasPhase3ParquetSlave = hasDecoded;
            phase3SlaveFrameLimit = hasDecoded ? Math.max(1, minMaxFrames) : Integer.MAX_VALUE;
            phase3SlaveBudgetBytes = hasDecoded ? minBudgetBytes : Long.MAX_VALUE;
        }

        private boolean isPhase3MasterScanNeeded() {
            return hasAnyMasterRow && hasAnyNonNullMasterRow && !isSlaveOnlyFilter && !isMasterOnlyFilter;
        }

        private boolean isSlaveFrameDecoded(int frameIndex) {
            assert phase3SlavePools != null;
            for (int i = 0, n = phase3SlavePools.size(); i < n; i++) {
                if (phase3SlavePools.getQuick(i).isFrameDecoded(frameIndex)) {
                    return true;
                }
            }
            return false;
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

        private long measureAndTrackSlaveFrame(int frame, long rowId) {
            long bytes = getSlaveFrameRetainedBytes(frame);
            if (bytes < 0L) {
                slaveCursor.recordAt(slaveRecord, rowId);
                bytes = getSlaveFrameRetainedBytes(frame);
            } else {
                touchSlaveFrame(frame);
            }
            addPhase3BatchFrame(frame);
            return Math.max(0L, bytes);
        }

        private boolean nextUnmatchedSlave() {
            if (!isPhase3MasterScanNeeded()) {
                while (slaveChainCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final long rowId = slaveChainCursor.next();
                    if (isSlaveMatchedInPhase2(rowId)) {
                        continue;
                    }
                    slaveCursor.recordAt(slaveRecord, rowId);
                    if (shouldEmitUnmatchedSlaveNoMasterScan()) {
                        return true;
                    }
                }
                slaveChainCursor = null;
                return false;
            }

            if (!isPhase3SlavePoolsChecked) {
                initPhase3SlavePoolLimits();
            }

            while (collectPhase3Batch()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (hasPhase3SingleRow) {
                    hasPhase3SingleRow = false;
                    final boolean isRowEmitted = resolvePhase3SingleRow(phase3SingleRowId);
                    if (phase3EvaluatedRows < PHASE3_MAX_BATCH_ROWS) {
                        phase3EvaluatedRows++;
                    }
                    trackUnmeasuredOversizedPhase3Frame();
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
                    trackUnmeasuredOversizedPhase3Frame();
                    if (phase3BatchLo < phase3BatchHi) {
                        assert phase3Batch != null;
                        isLastPhase3BatchEmpty = false;
                        phase3EmitIdx = phase3BatchLo;
                        slaveCursor.recordAt(slaveRecord, phase3Batch.get(phase3EmitIdx++));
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
            slaveChainCursor = null;
            return false;
        }

        private void parkPhase3PendingRow(long rowId, boolean isFilterChecked) {
            pendingPhase3RowId = rowId;
            hasPendingPhase3RowId = true;
            isPendingPhase3FilterChecked = isFilterChecked;
        }

        private void resetPhase3BatchState() {
            hasPendingPhase3RowId = false;
            hasPhase3ParquetSlave = false;
            hasPhase3SingleRow = false;
            isLastPhase3BatchEmpty = false;
            isPendingPhase3FilterChecked = false;
            isPhase3SlavePoolsChecked = false;
            isPhase3TrackedClosePending = false;
            pendingPhase3RowId = -1L;
            phase3BaseWorkDone = 0L;
            phase3BatchHi = 0L;
            phase3BatchLo = 0L;
            phase3CompletedColdFrames = 0L;
            phase3DeferredBaseWork = 0L;
            phase3DeferredHi = 0L;
            phase3DeferredLo = 0L;
            phase3EmitIdx = 0L;
            phase3EvaluatedRows = 0L;
            phase3LastBatchColdFrames = 0L;
            phase3LastBatchMasterRows = 0L;
            phase3LastMasterRows = 1L;
            phase3OomRowCap = Long.MAX_VALUE;
            phase3OverheadWork = 0L;
            phase3OversizedBatchFrame = -1;
            phase3RemainingLimitedRows = -1L;
            phase3SingleRowId = -1L;
            phase3SlaveBudgetBytes = Long.MAX_VALUE;
            phase3SlaveFrameLimit = Integer.MAX_VALUE;
            phase3UnmeasuredSingleFrame = -1;
            if (phase3Batch != null) {
                phase3Batch.close();
            }
            if (phase3BatchFrames != null) {
                phase3BatchFrames.clear();
            }
            if (phase3SlavePools != null) {
                phase3SlavePools.clear();
            }
        }

        // Phase 2 already evaluated every NULL-key master row against every NULL-key slave row
        // (and marked matches in matchIdsMap); only non-NULL master rows remain untested. Scanning
        // master once per candidate batch bounds master rewinds to O(1) while ping-pong compaction
        // preserves original emission order and keeps slave Parquet frames inside their decode cache.
        // Only stable Phase 3 inputs enter this batched path; unstable inputs stay single-row. When
        // scanning one more non-NULL master row would push cumulative excess work past earned BASE
        // work, the excess tail beyond the first live candidate is parked in-place inside phase3Batch
        // (and never on the final master row) so early-stopping queries remain strictly <= 2x competitive.
        private long resolvePhase3Batch() {
            assert isPhase3Stable && phase3Batch != null && phase3BatchHi > 0;
            // Batch 1 always runs resolvePhase3SingleRow() first (cap=1) and hints master SCATTERED.
            assert isMasterHintScattered;
            masterCursor.toTop();
            record.hasMaster(true);
            record.hasSlave(true);
            final long initialCount = phase3BatchHi - phase3BatchLo;
            final long spareOverhead = computePhase3SpareOverhead();
            long masterRowsScanned = 0L;
            long batchExcessWork = 0L;
            long batchMultiEliminatedWork = 0L;
            long batchTailEliminatedWork = 0L;
            long deferredCount = 0L;
            boolean hasNextMasterRow = false;
            boolean isReverse = true;
            while (phase3BatchHi - phase3BatchLo > 1L && masterCursor.hasNext()) {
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
                final long excess = (phase3BatchHi - phase3BatchLo) - 1L;
                if (masterRowsScanned > 0L && excess > spareOverhead - batchExcessWork) {
                    assert saturatedMul(excess, masterRowsScanned) <= spareOverhead;
                    deferPhase3ExcessRows(phase3BatchLo + 1L, phase3BatchHi);
                    phase3BatchHi = phase3BatchLo + 1L;
                    phase3OverheadWork = saturatedAdd(phase3OverheadWork, saturatedMul(masterRowsScanned, excess));
                    deferredCount += excess;
                    hasNextMasterRow = true;
                    break;
                }
                masterRowsScanned++;
                batchExcessWork = saturatedAdd(batchExcessWork, excess);
                final long prevLive = phase3BatchHi - phase3BatchLo;
                if (!isReverse) {
                    long write = phase3BatchLo;
                    for (long i = phase3BatchLo; i < phase3BatchHi; i++) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long rowId = phase3Batch.get(i);
                        slaveCursor.recordAt(slaveRecord, rowId);
                        if (!filter.getBool(record)) {
                            if (write != i) {
                                phase3Batch.set(write, rowId);
                            }
                            write++;
                        }
                    }
                    phase3BatchHi = write;
                } else {
                    long write = phase3BatchHi;
                    for (long i = phase3BatchHi - 1; i >= phase3BatchLo; i--) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        final long rowId = phase3Batch.get(i);
                        slaveCursor.recordAt(slaveRecord, rowId);
                        if (!filter.getBool(record)) {
                            write--;
                            if (write != i) {
                                phase3Batch.set(write, rowId);
                            }
                        }
                    }
                    phase3BatchLo = write;
                }
                isReverse = !isReverse;
                final long liveCount = phase3BatchHi - phase3BatchLo;
                if (liveCount < prevLive) {
                    batchMultiEliminatedWork = saturatedAdd(batchMultiEliminatedWork, saturatedMul(masterRowsScanned, prevLive - liveCount));
                }
            }
            if (phase3BatchHi - phase3BatchLo == 1L) {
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
                        slaveCursor.recordAt(slaveRecord, phase3Batch.get(phase3BatchLo));
                        isSinglePositioned = true;
                    }
                    masterRowsScanned++;
                    if (filter.getBool(record)) {
                        batchTailEliminatedWork = masterRowsScanned;
                        phase3BatchHi = phase3BatchLo;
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
            slaveCursor.recordAt(slaveRecord, rowId);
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

        private int scanNullKeySinglePass(int chainHead) {
            record.hasMaster(true);
            record.hasSlave(true);
            int nextSkipOffset = chainHead;
            long skipRawOff = CompressedOffsets.uncompressAligned4(chainHead);
            final long usedBytes = slaveChain.getUsedBytes();
            for (long rawOff = usedBytes - LongChain.CHAIN_VALUE_SIZE; rawOff >= 0; rawOff -= LongChain.CHAIN_VALUE_SIZE) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveCursor.recordAt(slaveRecord, slaveChain.getValueAtRawOffset(rawOff));
                if (rawOff == skipRawOff) {
                    nextSkipOffset = slaveChain.getParentAtRawOffset(rawOff);
                    skipRawOff = nextSkipOffset != LongChain.CHAIN_END
                            ? CompressedOffsets.uncompressAligned4(nextSkipOffset)
                            : -1L;
                    if (filter.getBool(record)) {
                        consecutiveNullMisses = 0;
                        if (isPreservingSlave) {
                            markSlaveMatched(slaveRecord);
                        }
                        if (nextSkipOffset != LongChain.CHAIN_END) {
                            slaveChainCursor = slaveChain.getCursor(nextSkipOffset);
                            phase2ChainSteps = 0;
                        }
                        return SINGLE_PASS_EMIT_MATCH;
                    }
                } else if (filter.getBool(record)) {
                    // A non-NULL slave row satisfied ON, so this master row cannot be NULL-extended.
                    // Finish testing any remaining NULL-bucket slave rows via the normal Phase 2 chain.
                    if (nextSkipOffset != LongChain.CHAIN_END) {
                        slaveChainCursor = slaveChain.getCursor(nextSkipOffset);
                        phase2ChainSteps = 0;
                        while (slaveChainCursor.hasNext()) {
                            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                            slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                            if (filter.getBool(record)) {
                                consecutiveNullMisses = 0;
                                if (isPreservingSlave) {
                                    markSlaveMatched(slaveRecord);
                                }
                                return SINGLE_PASS_EMIT_MATCH;
                            }
                        }
                        slaveChainCursor = null;
                        lastSlaveScanReverse = true;
                    }
                    return SINGLE_PASS_SUPPRESSED;
                }
            }
            assert nextSkipOffset == LongChain.CHAIN_END && skipRawOff == -1L;
            lastSlaveScanReverse = true;
            return SINGLE_PASS_EMIT_NULL_EXTENDED;
        }

        private boolean shouldEmitNullExtendedMaster(boolean masterOnlyPassed, int skippedChainHead) {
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
            if (skippedChainHead != LongChain.CHAIN_END && joinKeyMap.size() == 1) {
                return true;
            }
            record.hasMaster(true);
            record.hasSlave(true);
            if (skippedChainHead == LongChain.CHAIN_END) {
                // No NULL-sentinel rows in slave: alternate scan direction across calls so
                // consecutive unmatched NULL master rows (and interleaved Phase 2 reverse walks)
                // reuse the LRU-warm end of Parquet frames instead of cycling through evictions.
                if (lastSlaveScanReverse) {
                    final long usedBytes = slaveChain.getUsedBytes();
                    for (long rawOff = 0; rawOff < usedBytes; rawOff += LongChain.CHAIN_VALUE_SIZE) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        slaveCursor.recordAt(slaveRecord, slaveChain.getValueAtRawOffset(rawOff));
                        if (filter.getBool(record)) {
                            return false;
                        }
                    }
                    lastSlaveScanReverse = false;
                    return true;
                }
            } else if (consecutiveNullMisses < SINGLE_PASS_NULL_MISS_THRESHOLD) {
                consecutiveNullMisses++;
            }
            // Walk slaveChain in reverse insertion order (skipping the NULL-sentinel chain in O(1)
            // memory) so multi-partition Parquet slaves visit each frame monotonically at most once
            // instead of thrashing the decode cache bucket by bucket.
            final LongChain.ReverseExcludingCursor revCursor = slaveChain.getReverseCursorExcluding(skippedChainHead);
            while (revCursor.hasNext(circuitBreaker)) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveCursor.recordAt(slaveRecord, revCursor.next());
                if (filter.getBool(record)) {
                    return false;
                }
            }
            lastSlaveScanReverse = true;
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

        private void touchSlaveFrame(int frameIndex) {
            assert phase3SlavePools != null;
            for (int i = 0, n = phase3SlavePools.size(); i < n; i++) {
                phase3SlavePools.getQuick(i).touchCachedFrame(frameIndex);
            }
        }

        private void trackUnmeasuredOversizedPhase3Frame() {
            if (hasPhase3ParquetSlave && phase3UnmeasuredSingleFrame >= 0 && phase3SlaveBudgetBytes > 0L && phase3OversizedBatchFrame < 0) {
                final long bytes = getSlaveFrameRetainedBytes(phase3UnmeasuredSingleFrame);
                if (bytes >= phase3SlaveBudgetBytes) {
                    phase3OversizedBatchFrame = phase3UnmeasuredSingleFrame;
                }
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
            consecutiveNullMisses = 0;
            hasAnyMasterRow = false;
            hasAnyNonNullMasterRow = false;
            masterHasAnyFilterMatch = false;
            isCurrentMasterKeyNull = false;
            isMasterHintScattered = false;
            isMasterNullChecked = false;
            isPhase3PrunedByMasterNull = false;
            isScanningUnmatchedSlave = false;
            isUnmatchedSlaveBucketProbed = false;
            lastSlaveScanReverse = false;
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
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                        slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
            enablePhase3SlaveKnownDecodedBytes();
        }
    }
}
