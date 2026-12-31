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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Owns Parquet row-group pushdown filter buffers, dynamic runtime-filter row-group and page-index
 * descriptors, intra-row-group page-index slicing scratch buffers, deduplicated skip/stats
 * accounting, and {@link MemoryTracker} lifecycle across mmap cursors and explicit-IO scans.
 */
public final class ParquetFilterState implements QuietCloseable {
    // Skip parsing the Thrift footer / PageIndex for tiny mmap row groups below 128 KiB,
    // matching IoRowGroups.MIN_IO_PAGE_INDEX_RG_BYTES.
    private static final long MIN_MMAP_PAGE_INDEX_RG_BYTES = 128L << 10;
    private @Nullable ObjList<PushdownFilterCondition> combinedConditions;
    private @Nullable IntList dynamicConditionIndexes;
    private @Nullable ObjList<PushdownFilterCondition> dynamicConditions;
    private @Nullable TablePageFrameCursor.DynamicRowGroupListener dynamicRowGroupListener;
    private @Nullable DirectLongList dynamicSingleFilterScratch;
    private int dynamicStaticConditionCount;
    private int dynamicStaticEntryCount;
    private long filterBufEnd = -1;
    private @Nullable DirectLongList filterList;
    private @Nullable MemoryCARWImpl filterValues;
    private int lastDynamicCountedPartition = -1;
    private int lastDynamicCountedRowGroup = -1;
    private int lastSkippedPartition = -1;
    private int lastSkippedRowGroup = -1;
    private boolean isProjectedColumnsPrepared;
    private boolean isSlicingAllowedCached;
    private boolean hasSlicingIntervalFilter;
    private int slicingPartitionIndex = -1;
    private int slicingWorkerCount = -1;
    private @Nullable IntList pendingProjectedColumnIndexes;
    private @Nullable TableReaderMetadata pendingProjectedTableMeta;
    private int pendingSliceCursor;
    private @Nullable DirectLongList pendingSlices;
    private @Nullable IntList prefetchConditionIndexes;
    private @Nullable DirectLongList prefetchFilterList;
    private @Nullable MemoryCARWImpl prefetchFilterValues;
    private @Nullable DirectLongList prefetchRfFilters;
    private @Nullable DirectIntList projectedParquetCols;
    private @Nullable IntList rfPageColumnTypes;
    private @Nullable DirectLongList rfPageFilterStubs;
    private @Nullable DirectLongList rfPageFilters;
    private @Nullable LongList rfPageHandles;
    private @Nullable IntList rfPageSourceIndexes;
    private @Nullable DirectLongList rfPageStatsBuf;
    private @Nullable TablePageFrameCursor.DynamicPageStatsListener rfPageStatsListener;
    private @Nullable IntList rfPageWriterIndexes;
    private long skippedRowGroups;
    private @Nullable ObjList<PushdownFilterCondition> staticConditions;
    private @Nullable DirectLongList tmpPruneRanges;
    private @Nullable DirectLongList tmpSliceRanges;
    private @Nullable MemoryTracker tracker;

    public ParquetFilterState() {
        this(null);
    }

    public ParquetFilterState(@Nullable ObjList<PushdownFilterCondition> staticConditions) {
        this.staticConditions = staticConditions != null && staticConditions.size() > 0 ? staticConditions : null;
    }

    public void addPendingSlice(long lo, long hi) {
        ensureSliceBuffers();
        pendingSlices.add(lo);
        pendingSlices.add(hi);
    }

    public void advanceSlice() {
        pendingSliceCursor += 2;
    }

    public boolean buildIoRowGroupSlices(
            ParquetMetaFileReader metadata,
            int rowGroup,
            int pruneCount,
            long rgLocalLo,
            long rgLocalHi,
            boolean isSlicingActive,
            boolean isBackward,
            int minSlice,
            long maxSlices
    ) {
        ensureSliceBuffers();
        return appendPrunedSlices(null, metadata, rowGroup, pruneCount, rgLocalLo, rgLocalHi, 0L, minSlice, maxSlices, isSlicingActive, isBackward, false);
    }

    public boolean canSkipRowGroup(int partitionIndex, int rowGroup, ParquetMetaFileReader metadata) {
        if (filterBufEnd == -1 && !hasRfPageFilters()) {
            return false;
        }
        final boolean isNewDynamicRg = (dynamicRowGroupListener != null || rfPageStatsListener != null)
                && (partitionIndex != lastDynamicCountedPartition || rowGroup != lastDynamicCountedRowGroup);
        if (isNewDynamicRg) {
            lastDynamicCountedPartition = partitionIndex;
            lastDynamicCountedRowGroup = rowGroup;
        }
        boolean isSkipped;
        if (hasRfPageFilters()) {
            final int code = evalRowGroupWithRf(rowGroup, metadata);
            if (code == -1) {
                if (partitionIndex != lastSkippedPartition || rowGroup != lastSkippedRowGroup) {
                    ParquetRowGroupFilter.recordRowGroupSkipped();
                }
                isSkipped = true;
            } else if (code >= 0) {
                if (isNewDynamicRg && rfPageStatsListener != null && rfPageSourceIndexes != null && code < rfPageSourceIndexes.size()) {
                    rfPageStatsListener.onDynamicRowGroupByRfIndex(rfPageSourceIndexes.getQuick(code));
                }
                isSkipped = true;
            } else {
                final boolean hasUnmatchedDynamic = filterBufEnd != -1
                        && dynamicConditions != null && dynamicConditions.size() > 0
                        && rfPageWriterIndexes != null
                        && (rfPageSourceIndexes == null || rfPageSourceIndexes.size() < rfPageWriterIndexes.size());
                if (hasUnmatchedDynamic) {
                    isSkipped = isNewDynamicRg
                            ? ParquetRowGroupFilter.canSkipRowGroupWithDynamic(rowGroup, metadata, filterList, filterBufEnd,
                            dynamicStaticEntryCount, dynamicConditionIndexes, dynamicStaticConditionCount,
                            dynamicSingleFilterScratch, dynamicRowGroupListener)
                            : ParquetRowGroupFilter.canSkipRowGroup(rowGroup, metadata, filterList, filterBufEnd);
                } else {
                    if (isNewDynamicRg && rfPageStatsListener != null) {
                        rfPageStatsListener.onDynamicRowGroupByRfIndex(-1);
                    }
                    isSkipped = false;
                }
            }
        } else {
            isSkipped = isNewDynamicRg
                    ? ParquetRowGroupFilter.canSkipRowGroupWithDynamic(rowGroup, metadata, filterList, filterBufEnd,
                    dynamicStaticEntryCount, dynamicConditionIndexes, dynamicStaticConditionCount,
                    dynamicSingleFilterScratch, dynamicRowGroupListener)
                    : ParquetRowGroupFilter.canSkipRowGroup(rowGroup, metadata, filterList, filterBufEnd);
        }
        if (isSkipped) {
            if (partitionIndex != lastSkippedPartition || rowGroup != lastSkippedRowGroup) {
                lastSkippedPartition = partitionIndex;
                lastSkippedRowGroup = rowGroup;
                skippedRowGroups++;
            }
            return true;
        }
        return false;
    }

    /**
     * Statelessly collects up to {@code maxRgs} surviving row-group indices in scan order from
     * {@code nextMeta} for cross-partition prefetch, applying active pushdown filters, dynamic
     * runtime-filter descriptors, and optional designated-timestamp {@code intervals} without
     * mutating this state's current-partition buffers, skip counters, or listeners.
     *
     * @return the number of surviving row groups appended to {@code outRgs}
     */
    public int collectPrefetchRowGroups(
            ParquetMetaFileReader nextMeta,
            boolean isBackward,
            int maxRgs,
            @Nullable LongList intervals,
            int expectedTimestampType,
            IntList outRgs
    ) {
        final int rgCount = nextMeta.getRowGroupCount();
        final int startRg = isBackward ? rgCount - 1 : 0;
        return collectPrefetchRowGroups(nextMeta, isBackward, startRg, maxRgs, intervals, expectedTimestampType, outRgs);
    }

    /**
     * Statelessly collects up to {@code maxRgs} surviving row-group indices in scan order starting
     * from {@code startRg} in {@code nextMeta}, without mutating current-partition filter state,
     * skip counters, or listeners.
     *
     * @return the number of surviving row groups appended to {@code outRgs}
     */
    public int collectPrefetchRowGroups(
            ParquetMetaFileReader nextMeta,
            boolean isBackward,
            int startRg,
            int maxRgs,
            @Nullable LongList intervals,
            int expectedTimestampType,
            IntList outRgs
    ) {
        outRgs.clear();
        final int rgCount = nextMeta.getRowGroupCount();
        if (rgCount <= 0 || maxRgs <= 0 || startRg < 0 || startRg >= rgCount) {
            return 0;
        }
        if (intervals != null && intervals.size() == 0) {
            return 0;
        }
        final int expectedTs = ColumnType.setDesignatedTimestampBit(expectedTimestampType, false);
        final int tsCol = intervals != null && ColumnType.isTimestamp(expectedTs)
                ? nextMeta.getDesignatedTimestampColumnIndex()
                : -1;
        final boolean hasTsIntervalFilter = tsCol >= 0
                && ColumnType.setDesignatedTimestampBit(nextMeta.getColumnType(tsCol), false) == expectedTs;
        final boolean hasPushdown = hasActiveFilter();
        final int start = startRg;
        final int end = isBackward ? -1 : rgCount;
        final int step = isBackward ? -1 : 1;
        if (!hasPushdown && !hasTsIntervalFilter) {
            for (int rg = start; rg != end && outRgs.size() < maxRgs; rg += step) {
                outRgs.add(rg);
            }
            return outRgs.size();
        }

        long scratchFilterBufEnd = -1;
        int scratchStaticEntryCount = 0;
        int matchedRfCount = 0;
        boolean hasScratchRf = false;
        final boolean hasDynamic = dynamicConditions != null && dynamicConditions.size() > 0;
        if (hasPushdown) {
            try {
                final int staticCount = staticConditions != null ? staticConditions.size() : 0;
                final ObjList<PushdownFilterCondition> activeConditions = hasDynamic
                        ? (staticCount > 0 ? combinedConditions : dynamicConditions)
                        : staticConditions;
                if (activeConditions != null && activeConditions.size() > 0) {
                    ensurePrefetchFilterBuffers(activeConditions.size());
                    final IntList condIndexes;
                    if (hasDynamic && staticCount > 0) {
                        if (prefetchConditionIndexes == null) {
                            prefetchConditionIndexes = new IntList(activeConditions.size());
                        }
                        condIndexes = prefetchConditionIndexes;
                    } else {
                        condIndexes = null;
                    }
                    if (ParquetRowGroupFilter.prepareFilterList(nextMeta, activeConditions, prefetchFilterList, prefetchFilterValues, true, condIndexes)) {
                        scratchFilterBufEnd = prefetchFilterValues.getAddress() + prefetchFilterValues.getAppendOffset();
                        if (condIndexes != null) {
                            for (int idx = 0, n = condIndexes.size(); idx < n; idx++) {
                                if (condIndexes.getQuick(idx) < staticCount) {
                                    scratchStaticEntryCount++;
                                } else {
                                    break;
                                }
                            }
                        } else if (!hasDynamic) {
                            scratchStaticEntryCount = (int) (prefetchFilterList.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
                        }
                    }
                }
                if (rfPageWriterIndexes != null && rfPageWriterIndexes.size() > 0 && rfPageColumnTypes != null && rfPageHandles != null) {
                    final int rfCount = rfPageWriterIndexes.size();
                    if (prefetchRfFilters == null) {
                        prefetchRfFilters = new DirectLongList(2L * rfCount, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                    }
                    reopenTracked(prefetchRfFilters);
                    prefetchRfFilters.clear();
                    for (int idx = 0; idx < rfCount; idx++) {
                        final int parquetColIdx = nextMeta.getColumnIndexById(rfPageWriterIndexes.getQuick(idx));
                        if (parquetColIdx < 0) {
                            continue;
                        }
                        final int colType = ColumnType.setDesignatedTimestampBit(rfPageColumnTypes.getQuick(idx), false);
                        final int parquetColType = ColumnType.setDesignatedTimestampBit(nextMeta.getColumnType(parquetColIdx), false);
                        if (!isRfStatsTypeCompatible(parquetColType, colType)) {
                            continue;
                        }
                        prefetchRfFilters.add((parquetColIdx & 0xFFFF_FFFFL) | ((long) parquetColType << 32));
                        prefetchRfFilters.add(rfPageHandles.getQuick(idx));
                        matchedRfCount++;
                    }
                    hasScratchRf = prefetchRfFilters.size() > 0;
                }
            } catch (CairoException e) {
                if (e.isOutOfMemory()) {
                    // Speculative prefetch is optional under memory pressure.
                    return 0;
                }
                throw e;
            }
        }

        final boolean hasUnmatchedDynamic = scratchFilterBufEnd != -1
                && hasDynamic
                && rfPageWriterIndexes != null
                && matchedRfCount < rfPageWriterIndexes.size();
        for (int rg = start; rg != end && outRgs.size() < maxRgs; rg += step) {
            if (hasTsIntervalFilter
                    && nextMeta.hasInlinedMinStat(rg, tsCol)
                    && nextMeta.hasInlinedMaxStat(rg, tsCol)
                    && !overlapsIntervals(intervals, nextMeta.getRowGroupMinTimestamp(rg, tsCol), nextMeta.getRowGroupMaxTimestamp(rg, tsCol))) {
                continue;
            }
            if (canSkipPrefetchRowGroup(nextMeta, rg, scratchFilterBufEnd, scratchStaticEntryCount, hasScratchRf, hasUnmatchedDynamic)) {
                continue;
            }
            outRgs.add(rg);
        }
        return outRgs.size();
    }

    private boolean canSkipPrefetchRowGroup(
            ParquetMetaFileReader nextMeta,
            int rowGroup,
            long scratchFilterBufEnd,
            int scratchStaticEntryCount,
            boolean hasScratchRf,
            boolean hasUnmatchedDynamic
    ) {
        try {
            if (hasScratchRf) {
                final boolean hasStatic = scratchFilterBufEnd != -1 && prefetchFilterList != null && scratchStaticEntryCount > 0;
                final long savedPos = prefetchFilterList != null ? prefetchFilterList.size() : 0;
                if (hasStatic) {
                    prefetchFilterList.setPos((long) scratchStaticEntryCount * ParquetRowGroupFilter.LONGS_PER_FILTER);
                }
                final int code;
                try {
                    final DirectLongList staticList = hasStatic ? prefetchFilterList : null;
                    final long staticEnd = hasStatic ? scratchFilterBufEnd : 0;
                    code = nextMeta.canSkipRowGroupWithRf(rowGroup, staticList, staticEnd, prefetchRfFilters);
                } finally {
                    if (hasStatic) {
                        prefetchFilterList.setPos(savedPos);
                    }
                }
                if (code != -2) {
                    return true;
                }
                return hasUnmatchedDynamic && nextMeta.canSkipRowGroup(rowGroup, prefetchFilterList, scratchFilterBufEnd);
            }
            return scratchFilterBufEnd != -1
                    && prefetchFilterList != null
                    && nextMeta.canSkipRowGroup(rowGroup, prefetchFilterList, scratchFilterBufEnd);
        } catch (Exception ignored) {
            return false;
        }
    }

    public boolean canSkipRowGroupStateless(int rowGroup, ParquetMetaFileReader metadata) {
        if (hasRfPageFilters()) {
            if (evalRowGroupWithRf(rowGroup, metadata) != -2) {
                return true;
            }
            final boolean hasUnmatchedDynamic = filterBufEnd != -1
                    && dynamicConditions != null && dynamicConditions.size() > 0
                    && rfPageWriterIndexes != null
                    && (rfPageSourceIndexes == null || rfPageSourceIndexes.size() < rfPageWriterIndexes.size());
            return hasUnmatchedDynamic && ParquetRowGroupFilter.canSkipRowGroup(rowGroup, metadata, filterList, filterBufEnd);
        }
        return filterBufEnd != -1 && ParquetRowGroupFilter.canSkipRowGroup(rowGroup, metadata, filterList, filterBufEnd);
    }

    public static boolean isRfStatsTypeCompatible(int parquetType, int tableType) {
        final int p = ColumnType.setDesignatedTimestampBit(parquetType, false);
        final int t = ColumnType.setDesignatedTimestampBit(tableType, false);
        if (p == t) {
            return true;
        }
        return switch (p) {
            // Only strictly non-wrapping widenings with matching SQL NULL semantics:
            // - BYTE -> SHORT: both non-nullable (def_level=0 decodes to 0)
            // - INT -> LONG: both nullable via sentinel (def_level=0 decodes to SQL NULL)
            // - SYMBOL/VARCHAR/STRING: UTF-8 text family with matching nullability
            // Temporal ALTER COLUMN widenings (DATE/TIMESTAMP_MICRO -> TIMESTAMP_NANO) use wrapping_mul
            // on decode (e.g. '2500-01-01'::TIMESTAMP), so they must not use non-wrapping Parquet stats.
            case ColumnType.BYTE -> t == ColumnType.SHORT;
            case ColumnType.INT -> t == ColumnType.LONG;
            case ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.STRING ->
                    t == ColumnType.SYMBOL || t == ColumnType.VARCHAR || t == ColumnType.STRING;
            default -> false;
        };
    }

    private int evalRowGroupWithRf(int rowGroup, ParquetMetaFileReader metadata) {
        final boolean hasStatic = hasStaticEntries();
        final long savedPos = filterList != null ? filterList.size() : 0;
        if (hasStatic) {
            filterList.setPos((long) dynamicStaticEntryCount * ParquetRowGroupFilter.LONGS_PER_FILTER);
        }
        try {
            final DirectLongList staticList = hasStatic ? filterList : null;
            final long staticEnd = hasStatic ? filterBufEnd : 0;
            return metadata.canSkipRowGroupWithRf(rowGroup, staticList, staticEnd, rfPageFilters);
        } finally {
            if (hasStatic) {
                filterList.setPos(savedPos);
            }
        }
    }

    public void clearPendingSlices() {
        if (pendingSlices != null) {
            pendingSlices.clear();
        }
        pendingSliceCursor = 0;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(releaseExecution(null, false));
    }

    public @Nullable DirectLongList getPageIndexFilterStubs() {
        return hasRfPageFilters() ? rfPageFilterStubs : (filterBufEnd != -1 ? filterList : null);
    }

    public DirectIntList getProjectedColumns() {
        ensureSliceBuffers();
        return projectedParquetCols;
    }

    public long getSkippedRowGroups() {
        return skippedRowGroups;
    }

    public boolean hasActiveFilter() {
        return (staticConditions != null && staticConditions.size() > 0)
                || (dynamicConditions != null && dynamicConditions.size() > 0)
                || (rfPageWriterIndexes != null && rfPageWriterIndexes.size() > 0);
    }

    public boolean hasFilterList() {
        return filterBufEnd != -1;
    }

    public boolean hasPendingSlices() {
        return pendingSlices != null && pendingSliceCursor < pendingSlices.size();
    }

    public boolean hasRfPageFilters() {
        return rfPageFilters != null && rfPageFilters.size() > 0;
    }

    public boolean hasStaticEntries() {
        return filterBufEnd != -1 && filterList != null && dynamicStaticEntryCount > 0;
    }

    public void initStaticConditions(SqlExecutionContext executionContext) throws SqlException {
        if (staticConditions != null) {
            for (int i = 0, n = staticConditions.size(); i < n; i++) {
                staticConditions.getQuick(i).init(executionContext);
            }
        }
    }

    public long nextSliceHi() {
        return pendingSlices.get(pendingSliceCursor + 1);
    }

    public long nextSliceLo() {
        return pendingSlices.get(pendingSliceCursor);
    }

    public void open(@Nullable ObjList<PushdownFilterCondition> staticConditions, @Nullable MemoryTracker tracker) {
        this.staticConditions = staticConditions != null && staticConditions.size() > 0 ? staticConditions : null;
        this.dynamicConditions = null;
        this.dynamicRowGroupListener = null;
        if (combinedConditions != null) {
            combinedConditions.clear();
        }
        if (prefetchConditionIndexes != null) {
            prefetchConditionIndexes.clear();
        }
        clearRfPageInputs();
        clearPendingSlices();
        this.tracker = tracker;
        bindMemoryTracker(tracker);
        resetIteration(true);
    }

    public void prepareForPartition(ParquetMetaFileReader metadata, boolean isBuildingRfStubs) {
        filterBufEnd = -1;
        dynamicStaticConditionCount = 0;
        dynamicStaticEntryCount = 0;
        boolean hasDynamic = dynamicConditions != null && dynamicConditions.size() > 0;
        ObjList<PushdownFilterCondition> activeConditions;
        if (hasDynamic) {
            dynamicStaticConditionCount = staticConditions != null ? staticConditions.size() : 0;
            activeConditions = dynamicStaticConditionCount > 0 ? combinedConditions : dynamicConditions;
            try {
                if (dynamicSingleFilterScratch != null) {
                    dynamicSingleFilterScratch.setMemoryTracker(tracker);
                    dynamicSingleFilterScratch.reopen();
                }
                if (activeConditions != null && activeConditions.size() > 0) {
                    ensureFilterBuffers(activeConditions.size());
                    if (ParquetRowGroupFilter.prepareFilterList(metadata, activeConditions, filterList, filterValues,
                            true, dynamicConditionIndexes)) {
                        filterBufEnd = filterValues.getAddress() + filterValues.getAppendOffset();
                        if (dynamicConditionIndexes != null && dynamicStaticConditionCount > 0) {
                            for (int idx = 0, n = dynamicConditionIndexes.size(); idx < n; idx++) {
                                if (dynamicConditionIndexes.getQuick(idx) < dynamicStaticConditionCount) {
                                    dynamicStaticEntryCount++;
                                } else {
                                    break;
                                }
                            }
                        }
                    }
                }
            } catch (CairoException e) {
                if (!e.isOutOfMemory()) {
                    throw e;
                }
                // Dynamic RF pushdown is optional: drop it on OOM and fall back to static conditions only.
                dropDynamicConditionsOnOom();
                hasDynamic = false;
                filterBufEnd = -1;
                dynamicStaticConditionCount = 0;
                dynamicStaticEntryCount = 0;
                activeConditions = staticConditions;
                if (activeConditions != null && activeConditions.size() > 0) {
                    ensureFilterBuffers(activeConditions.size());
                    if (ParquetRowGroupFilter.prepareFilterList(metadata, activeConditions, filterList, filterValues,
                            true, null)) {
                        filterBufEnd = filterValues.getAddress() + filterValues.getAppendOffset();
                        dynamicStaticEntryCount = (int) (filterList.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
                    }
                }
            }
        } else {
            activeConditions = staticConditions;
            if (activeConditions != null && activeConditions.size() > 0) {
                ensureFilterBuffers(activeConditions.size());
                if (ParquetRowGroupFilter.prepareFilterList(metadata, activeConditions, filterList, filterValues,
                        true, null)) {
                    filterBufEnd = filterValues.getAddress() + filterValues.getAppendOffset();
                    dynamicStaticEntryCount = (int) (filterList.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
                }
            }
        }
        if (rfPageWriterIndexes != null && rfPageWriterIndexes.size() > 0 && rfPageColumnTypes != null && rfPageHandles != null) {
            assert rfPageFilters != null && rfPageStatsBuf != null && rfPageSourceIndexes != null;
            try {
                reopenTracked(rfPageFilters);
                rfPageFilters.clear();
                reopenTracked(rfPageStatsBuf);
                rfPageStatsBuf.clear();
                rfPageStatsBuf.ensureCapacity(2L * rfPageWriterIndexes.size());
                rfPageSourceIndexes.clear();
                final boolean hasStubs = isBuildingRfStubs && rfPageFilterStubs != null;
                if (hasStubs) {
                    reopenTracked(rfPageFilterStubs);
                    rfPageFilterStubs.clear();
                    if (filterBufEnd != -1 && dynamicStaticEntryCount > 0) {
                        final long staticLongs = (long) dynamicStaticEntryCount * ParquetRowGroupFilter.LONGS_PER_FILTER;
                        for (long k = 0; k < staticLongs; k++) {
                            rfPageFilterStubs.add(filterList.get(k));
                        }
                    }
                }
                for (int idx = 0, n = rfPageWriterIndexes.size(); idx < n; idx++) {
                    final int parquetColIdx = metadata.getColumnIndexById(rfPageWriterIndexes.getQuick(idx));
                    if (parquetColIdx < 0) {
                        continue;
                    }
                    final int colType = ColumnType.setDesignatedTimestampBit(rfPageColumnTypes.getQuick(idx), false);
                    final int parquetColType = ColumnType.setDesignatedTimestampBit(metadata.getColumnType(parquetColIdx), false);
                    if (!isRfStatsTypeCompatible(parquetColType, colType)) {
                        continue;
                    }
                    rfPageFilters.add((parquetColIdx & 0xFFFF_FFFFL) | ((long) parquetColType << 32));
                    rfPageFilters.add(rfPageHandles.getQuick(idx));
                    rfPageSourceIndexes.add(idx);
                    if (hasStubs) {
                        rfPageFilterStubs.add(parquetColIdx & 0xFFFF_FFFFL);
                        rfPageFilterStubs.add(0);
                        rfPageFilterStubs.add(parquetColType);
                    }
                }
            } catch (CairoException e) {
                if (!e.isOutOfMemory()) {
                    throw e;
                }
                dropDynamicPageFiltersOnOom();
            }
        } else {
            clearRfPageBuffers();
        }
    }

    public void prepareIoPartition(ParquetMetaFileReader metadata, TableReaderMetadata tableMeta, IntList columnIndexes) {
        prepareForPartition(metadata, true);
        ensureSliceBuffers();
        clearPendingSlices();
        ParquetMetaFileReader.collectProjectedColumns(metadata, tableMeta, columnIndexes, projectedParquetCols);
        isProjectedColumnsPrepared = true;
    }

    public boolean prepareMmapBatchSlices(
            ParquetPartitionDecoder decoder,
            ParquetMetaFileReader metadata,
            TableReader reader,
            int rg,
            long rgLocalLo,
            long rgLocalHi,
            long rowLimit,
            int minSlice,
            int workerCount,
            boolean hasIntervalFilter,
            boolean isBackward,
            boolean isRowIdOrderSensitive
    ) {
        return prepareMmapBatchSlices(
                decoder,
                metadata,
                reader,
                0,
                rg,
                rgLocalLo,
                rgLocalHi,
                rowLimit,
                minSlice,
                workerCount,
                null,
                hasIntervalFilter,
                isBackward,
                isRowIdOrderSensitive
        );
    }

    public boolean needsMmapBatchSlicing(
            ParquetMetaFileReader metadata,
            TableReader reader,
            int partitionIndex,
            int workerCount,
            @Nullable LongList intervals,
            boolean hasIntervalFilter,
            boolean isBackward,
            boolean isRowIdOrderSensitive
    ) {
        if (hasFilterList() || hasRfPageFilters()) {
            return true;
        }
        return resolveSlicingAllowed(metadata, reader, partitionIndex, workerCount, intervals, hasIntervalFilter, isBackward, isRowIdOrderSensitive);
    }

    public boolean prepareMmapBatchSlices(
            ParquetPartitionDecoder decoder,
            ParquetMetaFileReader metadata,
            TableReader reader,
            int partitionIndex,
            int rg,
            long rgLocalLo,
            long rgLocalHi,
            long rowLimit,
            int minSlice,
            int workerCount,
            @Nullable LongList intervals,
            boolean hasIntervalFilter,
            boolean isBackward,
            boolean isRowIdOrderSensitive
    ) {
        clearPendingSlices();
        if (rgLocalLo >= rgLocalHi) {
            return false;
        }
        final boolean isSlicingAllowed = resolveSlicingAllowed(
                metadata,
                reader,
                partitionIndex,
                workerCount,
                intervals,
                hasIntervalFilter,
                isBackward,
                isRowIdOrderSensitive
        );
        ensureSliceBuffers();
        final boolean hasPageFilter = hasFilterList() || hasRfPageFilters();
        if (isSlicingAllowed || (hasPageFilter && metadata.getPageIndexPtr() == 0)) {
            ensureProjectedColumns(metadata);
        }
        final boolean isPruneAllowed = hasPageFilter
                && (metadata.getPageIndexPtr() != 0 || projectedRowGroupBytes(metadata, rg) >= MIN_MMAP_PAGE_INDEX_RG_BYTES);
        final int pruneCount = isPruneAllowed
                ? pruneRowGroupPages(decoder, null, rg, null, 0, tmpPruneRanges, false)
                : -1;
        return appendPrunedSlices(decoder, null, rg, pruneCount, rgLocalLo, rgLocalHi, rowLimit, minSlice,
                workerCount * 2L, isSlicingAllowed, isBackward, isRowIdOrderSensitive);
    }

    public void prepareMmapSlicing(ParquetPartitionDecoder decoder, TableReaderMetadata tableMeta, IntList columnIndexes) {
        slicingPartitionIndex = -1;
        isProjectedColumnsPrepared = false;
        pendingProjectedTableMeta = tableMeta;
        pendingProjectedColumnIndexes = columnIndexes;
    }

    private void ensureProjectedColumns(ParquetMetaFileReader metadata) {
        if (!isProjectedColumnsPrepared && pendingProjectedTableMeta != null && pendingProjectedColumnIndexes != null) {
            ParquetMetaFileReader.collectProjectedColumns(metadata, pendingProjectedTableMeta, pendingProjectedColumnIndexes, projectedParquetCols);
            isProjectedColumnsPrepared = true;
        }
    }

    private boolean resolveSlicingAllowed(
            ParquetMetaFileReader metadata,
            TableReader reader,
            int partitionIndex,
            int workerCount,
            @Nullable LongList intervals,
            boolean hasIntervalFilter,
            boolean isBackward,
            boolean isRowIdOrderSensitive
    ) {
        if (isBackward && isRowIdOrderSensitive) {
            return false;
        }
        if (slicingPartitionIndex != partitionIndex
                || slicingWorkerCount != workerCount
                || hasSlicingIntervalFilter != hasIntervalFilter) {
            isSlicingAllowedCached = shouldSliceRowGroup(
                    metadata,
                    reader,
                    partitionIndex,
                    intervals,
                    hasIntervalFilter,
                    workerCount
            );
            slicingPartitionIndex = partitionIndex;
            slicingWorkerCount = workerCount;
            hasSlicingIntervalFilter = hasIntervalFilter;
        }
        return isSlicingAllowedCached;
    }

    public long projectedRowGroupBytes(ParquetMetaFileReader metadata, int rg) {
        if (!isProjectedColumnsPrepared && pendingProjectedTableMeta != null && pendingProjectedColumnIndexes != null) {
            ensureSliceBuffers();
            ensureProjectedColumns(metadata);
        }
        long bytes = 0;
        if (projectedParquetCols != null) {
            for (long i = 0, n = projectedParquetCols.size(); i < n; i++) {
                final long sz = metadata.getChunkSize(rg, projectedParquetCols.get(i));
                if (sz > 0) {
                    bytes += sz;
                }
            }
        }
        return bytes;
    }

    public int pruneIoRowGroupPages(ParquetMetaFileReader metadata, int rowGroup, @Nullable DirectLongList bufMeta, int validBufs) {
        ensureSliceBuffers();
        return pruneRowGroupPages(null, metadata, rowGroup, bufMeta, validBufs, tmpPruneRanges, false);
    }

    public boolean pruneRowGroupPagesEmpty(ParquetMetaFileReader metadata, int rowGroup) {
        if (metadata.getPageIndexPtr() == 0 || (!hasStaticEntries() && !hasRfPageFilters())) {
            return false;
        }
        if (tmpPruneRanges == null) {
            tmpPruneRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        reopenTracked(tmpPruneRanges);
        if (pruneRowGroupPages(null, metadata, rowGroup, null, 0, tmpPruneRanges, true) == 0) {
            skippedRowGroups++;
            return true;
        }
        return false;
    }

    public @Nullable Throwable releaseExecution(@Nullable Throwable failure, boolean isClearStaticConditions) {
        failure = Misc.freeBestEffort(failure, filterList);
        failure = Misc.freeBestEffort(failure, filterValues);
        failure = Misc.freeBestEffort(failure, dynamicSingleFilterScratch);
        failure = Misc.freeBestEffort(failure, rfPageFilters);
        failure = Misc.freeBestEffort(failure, rfPageFilterStubs);
        failure = Misc.freeBestEffort(failure, rfPageStatsBuf);
        failure = Misc.freeBestEffort(failure, pendingSlices);
        failure = Misc.freeBestEffort(failure, prefetchFilterList);
        failure = Misc.freeBestEffort(failure, prefetchFilterValues);
        failure = Misc.freeBestEffort(failure, prefetchRfFilters);
        failure = Misc.freeBestEffort(failure, projectedParquetCols);
        failure = Misc.freeBestEffort(failure, tmpPruneRanges);
        failure = Misc.freeBestEffort(failure, tmpSliceRanges);
        bindMemoryTracker(null);
        tracker = null;
        if (isClearStaticConditions) {
            staticConditions = null;
        }
        dynamicConditions = null;
        dynamicRowGroupListener = null;
        if (combinedConditions != null) {
            combinedConditions.clear();
        }
        if (prefetchConditionIndexes != null) {
            prefetchConditionIndexes.clear();
        }
        clearRfPageInputs();
        pendingSliceCursor = 0;
        pendingProjectedTableMeta = null;
        pendingProjectedColumnIndexes = null;
        isProjectedColumnsPrepared = false;
        resetIteration(true);
        return failure;
    }

    public void resetIteration(boolean isResetSkippedCount) {
        filterBufEnd = -1;
        lastSkippedPartition = -1;
        lastSkippedRowGroup = -1;
        lastDynamicCountedPartition = -1;
        lastDynamicCountedRowGroup = -1;
        slicingPartitionIndex = -1;
        slicingWorkerCount = -1;
        isProjectedColumnsPrepared = false;
        if (isResetSkippedCount) {
            skippedRowGroups = 0;
        }
    }

    public void rewindAndTrimSliceHi(long newHi) {
        pendingSliceCursor -= 2;
        pendingSlices.set(pendingSliceCursor + 1, newHi);
    }

    public void rewindAndTrimSliceLo(long newLo) {
        pendingSliceCursor -= 2;
        pendingSlices.set(pendingSliceCursor, newLo);
    }

    public void setDynamicPageFilters(
            @Nullable IntList writerIndexes,
            @Nullable IntList columnTypes,
            @Nullable LongList rfHandles,
            @Nullable TablePageFrameCursor.DynamicPageStatsListener listener,
            boolean hasStubs
    ) {
        if (writerIndexes == null || writerIndexes.size() == 0) {
            clearRfPageInputs();
            return;
        }
        rfPageWriterIndexes = writerIndexes;
        rfPageColumnTypes = columnTypes;
        rfPageHandles = rfHandles;
        rfPageStatsListener = listener;
        final int n = writerIndexes.size();
        if (rfPageFilters == null) {
            rfPageFilters = new DirectLongList(2L * n, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (hasStubs && rfPageFilterStubs == null) {
            rfPageFilterStubs = new DirectLongList((long) n * ParquetRowGroupFilter.LONGS_PER_FILTER, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (rfPageStatsBuf == null) {
            rfPageStatsBuf = new DirectLongList(2L * n, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (rfPageSourceIndexes == null) {
            rfPageSourceIndexes = new IntList(n);
        }
        rfPageFilters.setMemoryTracker(tracker);
        if (rfPageFilterStubs != null) {
            rfPageFilterStubs.setMemoryTracker(tracker);
        }
        rfPageStatsBuf.setMemoryTracker(tracker);
    }

    public void setDynamicPushdownConditions(
            @Nullable ObjList<PushdownFilterCondition> conditions,
            @Nullable TablePageFrameCursor.DynamicRowGroupListener listener
    ) {
        if (conditions == null || conditions.size() == 0) {
            dynamicConditions = null;
            dynamicRowGroupListener = null;
            if (combinedConditions != null) {
                combinedConditions.clear();
            }
            return;
        }
        dynamicConditions = conditions;
        dynamicRowGroupListener = listener;
        final int staticCount = staticConditions != null ? staticConditions.size() : 0;
        final int totalCount = staticCount + conditions.size();
        ensureFilterBuffers(totalCount);
        if (dynamicConditionIndexes == null) {
            dynamicConditionIndexes = new IntList(totalCount);
        }
        if (dynamicSingleFilterScratch == null) {
            dynamicSingleFilterScratch = new DirectLongList(ParquetRowGroupFilter.LONGS_PER_FILTER, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        dynamicSingleFilterScratch.setMemoryTracker(tracker);
        if (staticCount > 0) {
            if (combinedConditions == null) {
                combinedConditions = new ObjList<>(totalCount);
            } else {
                combinedConditions.clear();
            }
            combinedConditions.addAll(staticConditions);
            combinedConditions.addAll(conditions);
        }
    }

    /**
     * Conservative zero-I/O check mirroring {@link #shouldSliceRowGroup} for an unfiltered scan on a
     * reader whose local partitions and Parquet decoders are already open. Returns {@code false} only
     * when every partition is guaranteed to see {@code totalRgs >= workerCount * 2} under
     * {@link #shouldSliceRowGroup}, ensuring {@link #prepareMmapBatchSlices} cannot activate.
     */
    public static boolean canActivateUnfilteredMmapSlicing(TableReader reader, int workerCount) {
        if (workerCount <= 1) {
            return false;
        }
        final int threshold = workerCount * 2;
        final int partitionCount = reader.getPartitionCount();
        final TxReader txFile = reader.getTxFile();
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy()) || partitionCount <= 1) {
            if (partitionCount <= 0 || txFile.getPartitionSize(0) <= 0 || !txFile.isPartitionParquet(0)) {
                return false;
            }
            final ParquetPartitionDecoder decoder = reader.getOpenParquetPartitionDecoder(0);
            return decoder == null || !decoder.metadata().isOpen() || decoder.metadata().getRowGroupCount() < threshold;
        }
        int nonEmptyPartitions = 0;
        for (int p = 0; p < partitionCount; p++) {
            if (txFile.getPartitionSize(p) > 0 && ++nonEmptyPartitions >= threshold) {
                return false;
            }
        }
        long conservativeRgSize = Math.max(1L, reader.getConfiguration().getPartitionEncoderParquetRowGroupSize());
        for (int p = 0; p < partitionCount; p++) {
            if (txFile.getPartitionSize(p) <= 0 || !txFile.isPartitionParquet(p)) {
                continue;
            }
            final ParquetPartitionDecoder decoder = reader.getOpenParquetPartitionDecoder(p);
            if (decoder == null || !decoder.metadata().isOpen()) {
                return true;
            }
            final ParquetMetaFileReader meta = decoder.metadata();
            for (int rg = 0, rgCount = meta.getRowGroupCount(); rg < rgCount; rg++) {
                final long sz = meta.getRowGroupSize(rg);
                if (sz > conservativeRgSize) {
                    conservativeRgSize = sz;
                }
            }
        }
        int totalRgs = 0;
        for (int p = 0; p < partitionCount; p++) {
            if (txFile.getPartitionSize(p) <= 0) {
                continue;
            }
            if (!txFile.isPartitionParquet(p)) {
                totalRgs++;
            } else {
                final ParquetPartitionDecoder decoder = reader.getOpenParquetPartitionDecoder(p);
                if (decoder == null || !decoder.metadata().isOpen()) {
                    return true;
                }
                final int actual = decoder.metadata().getRowGroupCount();
                final int est = estimatePartitionRowGroups(reader, p, conservativeRgSize, threshold - totalRgs);
                totalRgs += Math.min(actual, est);
            }
            if (totalRgs >= threshold) {
                return false;
            }
        }
        return true;
    }

    /**
     * Decides whether intra-row-group page slicing should split row groups for parallel workers.
     * Sums exact row groups in {@code currentPartitionIndex} and zero-I/O metadata estimates across
     * other active (or interval-covered) partitions up to {@code workerCount * 2}, disabling slicing
     * once enough whole row groups exist to saturate the worker pool.
     */
    public static boolean shouldSliceRowGroup(
            ParquetMetaFileReader metadata,
            @Nullable TableReader reader,
            int currentPartitionIndex,
            @Nullable LongList intervals,
            boolean hasIntervalFilter,
            int workerCount
    ) {
        if (workerCount <= 1) {
            return false;
        }
        final int threshold = workerCount * 2;
        final int currentRgCount = metadata.getRowGroupCount();
        int totalRgs;
        if (!hasIntervalFilter) {
            if (currentRgCount >= threshold) {
                return false;
            }
            totalRgs = currentRgCount;
        } else {
            if (intervals == null) {
                return currentRgCount < threshold;
            }
            if (intervals.size() == 0) {
                return false;
            }
            totalRgs = countOverlappingRowGroups(metadata, intervals, threshold);
            if (totalRgs >= threshold) {
                return false;
            }
        }
        if (reader == null || !PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return totalRgs < threshold;
        }
        final int partitionCount = reader.getPartitionCount();
        if (partitionCount <= 1) {
            return totalRgs < threshold;
        }
        final long configuredRgSize = Math.max(1L, reader.getConfiguration().getPartitionEncoderParquetRowGroupSize());
        long maxCurrentRg = 0;
        for (int rg = 0; rg < currentRgCount; rg++) {
            final long sz = metadata.getRowGroupSize(rg);
            if (sz > maxCurrentRg) {
                maxCurrentRg = sz;
            }
        }
        // When the current partition already split into multiple row groups, its largest row group reflects
        // the table's actual row-group size better than the current global encoder default.
        final long estimatedRgSize = currentRgCount >= 2 && maxCurrentRg > 0
                ? maxCurrentRg
                : Math.max(configuredRgSize, maxCurrentRg);
        if (!hasIntervalFilter) {
            for (int p = 0; p < partitionCount; p++) {
                if (p == currentPartitionIndex) {
                    continue;
                }
                totalRgs += estimatePartitionRowGroups(reader, p, estimatedRgSize, threshold - totalRgs);
                if (totalRgs >= threshold) {
                    return false;
                }
            }
            return true;
        }
        int lastCountedPartition = -1;
        final TxReader txFile = reader.getTxFile();
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            final long intervalLo = intervals.getQuick(i);
            final long intervalHi = intervals.getQuick(i + 1);
            if (intervalLo > intervalHi) {
                continue;
            }
            int p = reader.getPartitionIndexByTimestamp(intervalLo);
            if (p < 0) {
                p = 0;
            }
            if (p <= lastCountedPartition) {
                p = lastCountedPartition + 1;
            }
            for (; p < partitionCount; p++) {
                final long partMin = reader.getPartitionMinTimestampFromMetadata(p);
                if (partMin > intervalHi) {
                    break;
                }
                if (p == currentPartitionIndex) {
                    lastCountedPartition = p;
                    continue;
                }
                // Count only interior partitions wholly contained in [intervalLo, intervalHi]
                // so narrow cross-boundary intervals conservatively retain intra-RG slicing.
                final long nextLogicalTs = txFile.getNextLogicalPartitionTimestamp(partMin);
                final long partMaxExclusive = p + 1 < partitionCount
                        ? Math.min(reader.getPartitionMinTimestampFromMetadata(p + 1), nextLogicalTs)
                        : nextLogicalTs;
                if (partMin >= intervalLo && partMaxExclusive - 1 <= intervalHi) {
                    lastCountedPartition = p;
                    totalRgs += estimatePartitionRowGroups(reader, p, estimatedRgSize, threshold - totalRgs);
                    if (totalRgs >= threshold) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private static int countOverlappingRowGroups(ParquetMetaFileReader metadata, LongList intervals, int limit) {
        final int rgCount = metadata.getRowGroupCount();
        final int tsCol = metadata.getDesignatedTimestampColumnIndex();
        int count = 0;
        for (int rg = 0; rg < rgCount; rg++) {
            if (tsCol < 0
                    || !metadata.hasInlinedMinStat(rg, tsCol)
                    || !metadata.hasInlinedMaxStat(rg, tsCol)
                    || overlapsIntervals(intervals, metadata.getRowGroupMinTimestamp(rg, tsCol), metadata.getRowGroupMaxTimestamp(rg, tsCol))) {
                if (++count >= limit) {
                    return count;
                }
            }
        }
        return count;
    }

    private static int estimatePartitionRowGroups(TableReader reader, int partitionIndex, long estimatedRgSize, int limit) {
        final TxReader txFile = reader.getTxFile();
        if (txFile.getPartitionHasDelta(partitionIndex)) {
            return 1;
        }
        final long partRows = txFile.getPartitionSize(partitionIndex);
        if (partRows <= 0) {
            return 0;
        }
        if (!txFile.isPartitionParquet(partitionIndex)) {
            return 1;
        }
        final long rgs = (partRows - 1) / estimatedRgSize + 1;
        return rgs >= limit ? limit : (int) rgs;
    }

    private static boolean overlapsIntervals(LongList intervals, long minTs, long maxTs) {
        final int pairCount = intervals.size() >>> 1;
        int lo = 0;
        int hi = pairCount;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (intervals.getQuick(mid * 2 + 1) < minTs) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo < pairCount && intervals.getQuick(lo * 2) <= maxTs;
    }

    private void appendBoundedSlice(long lo, long hi, long rowLimit, boolean isBackward) {
        if (rowLimit <= 0 || hi - lo <= rowLimit) {
            pendingSlices.add(lo);
            pendingSlices.add(hi);
            return;
        }
        if (isBackward) {
            for (long cur = hi; cur > lo; ) {
                final long prev = cur - lo <= rowLimit ? lo : cur - rowLimit;
                pendingSlices.add(prev);
                pendingSlices.add(cur);
                cur = prev;
            }
        } else {
            for (long cur = lo; cur < hi; ) {
                final long next = hi - cur <= rowLimit ? hi : cur + rowLimit;
                pendingSlices.add(cur);
                pendingSlices.add(next);
                cur = next;
            }
        }
    }

    private void appendIntervalSlices(
            @Nullable ParquetPartitionDecoder decoder,
            @Nullable ParquetMetaFileReader metadata,
            int rg,
            long ivLo,
            long ivHi,
            long rowLimit,
            int minSlice,
            long maxSlices,
            boolean isSlicingAllowed,
            boolean isBackward
    ) {
        final long span = ivHi - ivLo;
        if (isSlicingAllowed && minSlice > 0 && span >= 2L * minSlice) {
            final int targetSlices = (int) Math.min(maxSlices, span / minSlice);
            final int sliceCount = decoder != null
                    ? decoder.computeRgPageSlices(rg, projectedParquetCols, (int) ivLo, (int) ivHi, targetSlices, minSlice, tmpSliceRanges)
                    : metadata.computeRgPageSlices(rg, metadata.getParquetFileSize(), 0, projectedParquetCols, (int) ivLo, (int) ivHi, targetSlices, minSlice, tmpSliceRanges);
            if (sliceCount > 0) {
                final int start = isBackward ? sliceCount - 1 : 0;
                final int end = isBackward ? -1 : sliceCount;
                final int step = isBackward ? -1 : 1;
                for (int s = start; s != end; s += step) {
                    appendBoundedSlice(tmpSliceRanges.get(2L * s), tmpSliceRanges.get(2L * s + 1), rowLimit, isBackward);
                }
                return;
            }
        }
        appendBoundedSlice(ivLo, ivHi, rowLimit, isBackward);
    }

    private boolean appendPrunedSlices(
            @Nullable ParquetPartitionDecoder decoder,
            @Nullable ParquetMetaFileReader metadata,
            int rg,
            int pruneCount,
            long rgLocalLo,
            long rgLocalHi,
            long rowLimit,
            int minSlice,
            long maxSlices,
            boolean isSlicingAllowed,
            boolean isBackward,
            boolean isRowIdOrderSensitive
    ) {
        if (pruneCount == 0) {
            return false;
        }
        if (pruneCount < 0) {
            appendIntervalSlices(decoder, metadata, rg, rgLocalLo, rgLocalHi, rowLimit, minSlice, maxSlices, isSlicingAllowed, isBackward);
        } else if (isBackward && isRowIdOrderSensitive) {
            long minLo = Long.MAX_VALUE;
            long maxHi = Long.MIN_VALUE;
            for (int r = 0; r < pruneCount; r++) {
                final long lo = Math.max(rgLocalLo, tmpPruneRanges.get(2L * r));
                final long hi = Math.min(rgLocalHi, tmpPruneRanges.get(2L * r + 1));
                if (lo < hi) {
                    minLo = Math.min(minLo, lo);
                    maxHi = Math.max(maxHi, hi);
                }
            }
            if (minLo < maxHi) {
                appendBoundedSlice(minLo, maxHi, rowLimit, true);
            }
        } else {
            final int start = isBackward ? pruneCount - 1 : 0;
            final int end = isBackward ? -1 : pruneCount;
            final int step = isBackward ? -1 : 1;
            for (int r = start; r != end; r += step) {
                final long lo = Math.max(rgLocalLo, tmpPruneRanges.get(2L * r));
                final long hi = Math.min(rgLocalHi, tmpPruneRanges.get(2L * r + 1));
                if (lo < hi) {
                    appendIntervalSlices(decoder, metadata, rg, lo, hi, rowLimit, minSlice, maxSlices, isSlicingAllowed, isBackward);
                }
            }
        }
        return pendingSlices.size() > 0;
    }

    private void bindMemoryTracker(@Nullable MemoryTracker memTracker) {
        setTracker(filterList, memTracker);
        if (filterValues != null) {
            filterValues.setMemoryTracker(memTracker);
        }
        setTracker(dynamicSingleFilterScratch, memTracker);
        setTracker(rfPageFilters, memTracker);
        setTracker(rfPageFilterStubs, memTracker);
        setTracker(rfPageStatsBuf, memTracker);
        setTracker(pendingSlices, memTracker);
        setTracker(prefetchFilterList, memTracker);
        if (prefetchFilterValues != null) {
            prefetchFilterValues.setMemoryTracker(memTracker);
        }
        setTracker(prefetchRfFilters, memTracker);
        if (projectedParquetCols != null) {
            projectedParquetCols.setMemoryTracker(memTracker);
        }
        setTracker(tmpPruneRanges, memTracker);
        setTracker(tmpSliceRanges, memTracker);
    }

    private void clearRfPageBuffers() {
        if (rfPageFilters != null) {
            rfPageFilters.clear();
        }
        if (rfPageFilterStubs != null) {
            rfPageFilterStubs.clear();
        }
        if (rfPageSourceIndexes != null) {
            rfPageSourceIndexes.clear();
        }
    }

    private void clearRfPageInputs() {
        rfPageWriterIndexes = null;
        rfPageColumnTypes = null;
        rfPageHandles = null;
        rfPageStatsListener = null;
        clearRfPageBuffers();
    }

    private void dropDynamicConditionsOnOom() {
        dynamicConditions = null;
        dynamicRowGroupListener = null;
        if (combinedConditions != null) {
            combinedConditions.clear();
        }
        Misc.free(dynamicSingleFilterScratch);
        Misc.free(filterList);
        Misc.free(filterValues);
    }

    private void dropDynamicPageFiltersOnOom() {
        Misc.free(rfPageFilters);
        Misc.free(rfPageFilterStubs);
        Misc.free(rfPageStatsBuf);
        clearRfPageInputs();
    }

    private void ensureFilterBuffers(int conditionCount) {
        if (filterList == null) {
            filterList = new DirectLongList((long) Math.max(4, conditionCount) * ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (filterValues == null) {
            filterValues = new MemoryCARWImpl(ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE,
                    ParquetRowGroupFilter.FILTER_BUFFER_MAX_PAGES, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        }
        filterList.setMemoryTracker(tracker);
        filterValues.setMemoryTracker(tracker);
    }

    private void ensurePrefetchFilterBuffers(int conditionCount) {
        if (prefetchFilterList == null) {
            prefetchFilterList = new DirectLongList((long) Math.max(4, conditionCount) * ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (prefetchFilterValues == null) {
            prefetchFilterValues = new MemoryCARWImpl(ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE,
                    ParquetRowGroupFilter.FILTER_BUFFER_MAX_PAGES, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        }
        prefetchFilterList.setMemoryTracker(tracker);
        prefetchFilterValues.setMemoryTracker(tracker);
    }

    private void ensureSliceBuffers() {
        if (pendingSlices == null) {
            pendingSlices = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (projectedParquetCols == null) {
            projectedParquetCols = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (tmpPruneRanges == null) {
            tmpPruneRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (tmpSliceRanges == null) {
            tmpSliceRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        reopenTracked(pendingSlices);
        projectedParquetCols.setMemoryTracker(tracker);
        projectedParquetCols.reopen();
        reopenTracked(tmpPruneRanges);
        reopenTracked(tmpSliceRanges);
    }

    private int pruneRowGroupPages(
            @Nullable ParquetPartitionDecoder decoder,
            @Nullable ParquetMetaFileReader metadata,
            int rowGroup,
            @Nullable DirectLongList bufMeta,
            int validBufs,
            DirectLongList outRanges,
            boolean isStaticOnlyWithoutRf
    ) {
        if (hasRfPageFilters()) {
            final boolean hasStatic = hasStaticEntries();
            final long savedPos = filterList != null ? filterList.size() : 0;
            if (hasStatic) {
                filterList.setPos((long) dynamicStaticEntryCount * ParquetRowGroupFilter.LONGS_PER_FILTER);
            }
            final int pruneCount;
            try {
                final DirectLongList staticList = hasStatic ? filterList : null;
                final long staticEnd = hasStatic ? filterBufEnd : 0;
                pruneCount = decoder != null
                        ? decoder.pruneRowGroupPagesWithRf(rowGroup, staticList, staticEnd, rfPageFilters, rfPageStatsBuf, outRanges)
                        : metadata.pruneRowGroupPagesWithRf(rowGroup, metadata.getParquetFileSize(), 0, bufMeta, validBufs,
                        staticList, staticEnd, rfPageFilters, rfPageStatsBuf, outRanges);
            } finally {
                if (hasStatic) {
                    filterList.setPos(savedPos);
                }
            }
            reportDynamicPageStats();
            return pruneCount;
        }
        if (filterBufEnd != -1 && filterList != null) {
            if (decoder != null) {
                return decoder.pruneRowGroupPages(rowGroup, filterList, filterBufEnd, outRanges);
            }
            if (!isStaticOnlyWithoutRf) {
                return metadata.pruneRowGroupPages(rowGroup, metadata.getParquetFileSize(), 0, bufMeta, validBufs,
                        filterList, filterBufEnd, outRanges);
            }
            if (dynamicStaticEntryCount > 0) {
                final long savedPos = filterList.size();
                final long staticLimit = (long) dynamicStaticEntryCount * ParquetRowGroupFilter.LONGS_PER_FILTER;
                if (savedPos > staticLimit) {
                    filterList.setPos(staticLimit);
                }
                try {
                    return metadata.pruneRowGroupPagesWithRf(rowGroup, metadata.getParquetFileSize(), 0, bufMeta, validBufs,
                            filterList, filterBufEnd, null, null, outRanges);
                } finally {
                    if (savedPos > staticLimit) {
                        filterList.setPos(savedPos);
                    }
                }
            }
        }
        return -1;
    }

    private void reopenTracked(DirectLongList list) {
        list.setMemoryTracker(tracker);
        list.reopen();
    }

    private void reportDynamicPageStats() {
        if (rfPageStatsListener != null && rfPageSourceIndexes != null && rfPageStatsBuf != null) {
            final int m = rfPageSourceIndexes.size();
            if (rfPageStatsBuf.size() >= 2L * m) {
                for (int k = 0; k < m; k++) {
                    final long pruned = rfPageStatsBuf.get(2L * k);
                    final long total = rfPageStatsBuf.get(2L * k + 1);
                    if (total > 0) {
                        rfPageStatsListener.onDynamicPageStats(rfPageSourceIndexes.getQuick(k), pruned, total);
                    }
                }
            }
        }
    }

    private static void setTracker(@Nullable DirectLongList list, @Nullable MemoryTracker memTracker) {
        if (list != null) {
            list.setMemoryTracker(memTracker);
        }
    }
}
