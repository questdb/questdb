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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.ParquetFile;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The row groups of a Parquet partition that the drivers of an {@link IoTableScan} claim, in the order of the claims, and
 * the rows of each that lie in the interval of the scan. The metadata of the file rules out the row groups that the pushed
 * filter conditions or the interval leave no row, and tells the rows of any other but one that an end of the interval cuts:
 * a binary search over its timestamps, which reads the pages it compares, finds those. The storage of the search goes to
 * the driver that claims the row group, whose windows read no byte of it again.
 * <p>
 * The state of the search is that of the scan: a claim that waits for a read leaves the search where it is, and the next
 * claim, of any driver, continues it.
 */
final class IoRowGroups implements FileWindow.Listener, QuietCloseable {
    // Skip explicit-IO page-index tail reads for tiny single-page row groups (< 128 KiB projected)
    // unless intra-RG slicing is active or the file's page index is already cached in memory.
    private static final long MIN_IO_PAGE_INDEX_RG_BYTES = 128L << 10;
    // the search decodes the timestamps of so many rows at once
    private static final int SEARCH_BLOCK_ROWS = 4_096;
    // the columns read whole in the last finished row group, copied from the scan when starting read-ahead
    private final IntHashSet aheadColumns = new IntHashSet();
    private final CairoConfiguration configuration;
    private final ParquetFilterState filterState = new ParquetFilterState();
    private final IoTableScan scan;
    private final ColumnMapping timestampMapping = new ColumnMapping();
    private final IntList timestampTypes = new IntList();
    // the prefetched storage for the next row group of the current partition, or null
    private @Nullable ChunkStorage ahead;
    private long aheadHeldBytes;
    private int aheadRowGroup = -1;
    // the rows [blockLo, blockHi) of the row group whose timestamps the search decoded last
    private int blockHi;
    private int blockLo;
    // async FileTask that reads the Thrift footer and coalesced ColumnIndex/OffsetIndex ranges off the claim thread
    private @Nullable ParquetFile.PageIndexTask indexTask;
    private boolean isBackward;
    // whether the search found the first row of the interval in the row group, and looks for the row past the last
    private boolean isFirstFound;
    // whether an async PageIndexTask is pending for the current row group
    private boolean isLoadingPageIndex;
    // whether a per-query MemoryTracker OOM disabled page-index loading for this execution
    private boolean isPageIndexOom;
    // whether the search in the row group has begun
    private boolean isSearching;
    private boolean isSlicingActive;
    private @Nullable ParquetMetaFileReader metadata;
    private @Nullable PlanAnalysis metrics;
    private @Nullable IoPartition partition;
    private int rowGroup;
    private long rowGroupHi;
    private long rowGroupLo;
    private long rowHi;
    private long rowLo;
    // the rows between which the search looks
    private int searchHi;
    private int searchLo;
    // where the timestamp of the row group's first row would lie, of which the block holds only its own rows
    private @Nullable DirectLongList syncBufMeta;
    private @Nullable DirectLongList syncPlannedRanges;
    private @Nullable DirectLongList topKBoundScratch;
    private @Nullable DirectLongList topKFilterList;
    private long topKSkippedRowGroups;
    private long timestampAddress;
    private long timestampHi;
    private long timestampLo;
    // decodes the timestamps of a row group that the interval cuts, built with the first
    private @Nullable RowGroupReader timestamps;
    private @Nullable MemoryTracker tracker;

    IoRowGroups(IoTableScan scan, CairoConfiguration configuration) {
        this.scan = scan;
        this.configuration = configuration;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        indexTask = Misc.free(indexTask);
        syncBufMeta = Misc.free(syncBufMeta);
        syncPlannedRanges = Misc.free(syncPlannedRanges);
        topKBoundScratch = Misc.free(topKBoundScratch);
        topKFilterList = Misc.free(topKFilterList);
        timestamps = Misc.free(timestamps);
    }

    @Override
    public void onReadsComplete(FileWindow window) {
        scan.wakeReaders();
    }

    int getRowGroup() {
        return rowGroup;
    }

    /**
     * The row of the partition that the row group starts at.
     */
    long getRowGroupLo() {
        return rowGroupLo;
    }

    int getRowGroupRows() {
        return (int) (rowGroupHi - rowGroupLo);
    }

    /**
     * The row of the partition past the last row of the row group that the scan reads.
     */
    long getRowHi() {
        return rowHi;
    }

    long getRowLo() {
        return rowLo;
    }

    long getSkippedRowGroups() {
        return filterState.getSkippedRowGroups() + topKSkippedRowGroups;
    }

    /**
     * Whether pending intra-RG or page-pruned slices remain for the current row group.
     */
    boolean hasPendingSlices() {
        return filterState.hasPendingSlices();
    }

    /**
     * Whether a search or a read-ahead already holds memory for the current row group.
     */
    boolean hasPrepared() {
        return hasSearched() || ahead != null && aheadRowGroup == rowGroup;
    }

    /**
     * Whether a search read the row group, or a part of it, into memory that the driver that claims it takes over.
     */
    boolean hasSearched() {
        return timestamps != null && timestamps.hasStorage();
    }

    /**
     * Whether conditions may rule out row groups, which nothing knows before the claims.
     */
    boolean isPruning() {
        return filterState.hasActiveFilter();
    }

    void setDynamicPageFilters(
            @Nullable IntList writerIndexes,
            @Nullable IntList columnTypes,
            @Nullable LongList rfHandles,
            @Nullable TablePageFrameCursor.DynamicPageStatsListener listener
    ) {
        filterState.setDynamicPageFilters(writerIndexes, columnTypes, rfHandles, listener, true);
    }

    void setDynamicPushdownConditions(
            @Nullable ObjList<PushdownFilterCondition> dynamicConditions,
            @Nullable TablePageFrameCursor.DynamicRowGroupListener listener
    ) {
        filterState.setDynamicPushdownConditions(dynamicConditions, listener);
    }

    /**
     * Moves to the next row group that may hold rows of the scan; false past the last. It waits through {@code target} for
     * the open of the file and for the reads of a search.
     */
    boolean next(IoMorselReader target) {
        if (metadata == null) {
            openPartition(target);
        }
        if (filterState.hasPendingSlices()) {
            return consumeNextSlice();
        }
        while (true) {
            if (!isSearching && !isLoadingPageIndex) {
                releaseSearched(target);
                rowGroup += isBackward ? -1 : 1;
                if (rowGroup < 0 || rowGroup == metadata.getRowGroupCount()) {
                    releaseAhead(target);
                    return false;
                }
                if (ahead != null && (isBackward ? aheadRowGroup > rowGroup : aheadRowGroup < rowGroup)) {
                    releaseAhead(target);
                }
                final long size = metadata.getRowGroupSize(rowGroup);
                if (isBackward) {
                    rowGroupHi = rowGroupLo;
                    rowGroupLo = rowGroupHi - size;
                } else {
                    rowGroupLo = rowGroupHi;
                    rowGroupHi = rowGroupLo + size;
                }
                rowLo = rowGroupLo;
                rowHi = Math.min(rowGroupHi, partition.getRowCount());
                if (rowLo >= rowHi) {
                    continue;
                }
                final boolean hasNoBounds = timestampLo == Long.MIN_VALUE && timestampHi == Long.MAX_VALUE;
                boolean isFullyInInterval = hasNoBounds;
                if (!hasNoBounds) {
                    final int timestampColumn = metadata.getDesignatedTimestampColumnIndex();
                    if (timestampColumn >= 0
                            && metadata.hasInlinedMinStat(rowGroup, timestampColumn)
                            && metadata.hasInlinedMaxStat(rowGroup, timestampColumn)) {
                        final long min = metadata.getRowGroupMinTimestamp(rowGroup, timestampColumn);
                        final long max = metadata.getRowGroupMaxTimestamp(rowGroup, timestampColumn);
                        if (max < timestampLo || min > timestampHi) {
                            continue;
                        }
                        isFullyInInterval = min >= timestampLo && max <= timestampHi;
                    }
                }
                if (filterState.canSkipRowGroup(partition.getPartitionIndex(), rowGroup, metadata)) {
                    continue;
                }
                if (canSkipByTopKBar(rowGroup, metadata, true)) {
                    topKSkippedRowGroups++;
                    continue;
                }
                if (!isFullyInInterval) {
                    isSearching = true;
                }
            }
            if (isLoadingPageIndex || !isSearching || searchInterval(target)) {
                if (!isLoadingPageIndex && ahead != null && aheadRowGroup != rowGroup) {
                    releaseAhead(target);
                }
                if (!prepareRowGroupSlices(target)) {
                    releaseSearched(target);
                    continue;
                }
                return consumeNextSlice();
            }
        }
    }

    private boolean consumeNextSlice() {
        rowLo = rowGroupLo + filterState.nextSliceLo();
        rowHi = rowGroupLo + filterState.nextSliceHi();
        filterState.advanceSlice();
        return true;
    }

    private boolean prepareRowGroupSlices(IoMorselReader target) {
        final long rgLocalLo = rowLo - rowGroupLo;
        final long rgLocalHi = rowHi - rowGroupLo;
        if (!isLoadingPageIndex) {
            filterState.clearPendingSlices();
            if (rgLocalLo >= rgLocalHi) {
                return false;
            }
            final int minSlice = configuration.getParquetPageIndexMinSliceRows();
            final boolean needsSlice = isSlicingActive && (rgLocalHi - rgLocalLo) >= 2L * minSlice;
            final boolean hasRfPages = filterState.hasRfPageFilters();
            final boolean hasFilters = filterState.hasFilterList();
            final boolean wantsIndex = hasFilters || hasRfPages || scan.isLateRead()
                    || scan.getScanPrefilter() != null
                    || scan.isTopKPrefilterEligible()
                    || rgLocalLo > 0 || rgLocalHi < getRowGroupRows();
            final boolean needsPageIndex = needsSlice || (wantsIndex
                    && (metadata.getPageIndexPtr() != 0 || filterState.projectedRowGroupBytes(metadata, rowGroup) >= MIN_IO_PAGE_INDEX_RG_BYTES));
            if (isPageIndexOom || !needsPageIndex || (metadata.hasAttemptedPageIndex() && metadata.getPageIndexPtr() == 0)) {
                filterState.addPendingSlice(rgLocalLo, rgLocalHi);
                return true;
            }
            final DirectLongList taskFilterStubs = filterState.getPageIndexFilterStubs();
            final boolean isKeptForPrune = hasFilters || hasRfPages;
            // Synchronous warm fast path: when FilePageIndex is already cached and all required
            // OffsetIndex/ColumnIndex bytes are resident in memory, avoid submitting an async FileTask.
            if (metadata.getPageIndexPtr() != 0 && !scan.getQueue().hasReleaseObservers()) {
                try {
                    if (syncPlannedRanges == null) {
                        syncPlannedRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                    }
                    if (syncBufMeta == null) {
                        syncBufMeta = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                    }
                    syncPlannedRanges.setMemoryTracker(tracker);
                    syncBufMeta.setMemoryTracker(tracker);
                    syncPlannedRanges.reopen();
                    syncBufMeta.reopen();
                    final int syncBufs = partition.getParquetFile().tryLoadRgIndexBuffersSync(
                            rowGroup,
                            taskFilterStubs,
                            filterState.getProjectedColumns(),
                            scan.getIoReader().getGapBytes(),
                            isKeptForPrune,
                            syncPlannedRanges,
                            syncBufMeta
                    );
                    if (syncBufs >= 0) {
                        final int syncPruneCount = syncBufs > 0
                                ? filterState.pruneIoRowGroupPages(metadata, rowGroup, syncBufMeta, syncBufs)
                                : -1;
                        syncBufMeta.clear();
                        return filterState.buildIoRowGroupSlices(metadata, rowGroup, syncPruneCount, rgLocalLo, rgLocalHi, isSlicingActive,
                                isBackward, configuration.getParquetPageIndexMinSliceRows(), Math.max(1L, scan.getFrameSplitDrivers() * 2L));
                    }
                } catch (CairoException e) {
                    if (syncBufMeta != null) {
                        syncBufMeta.clear();
                    }
                    if (e.isOutOfMemory()) {
                        isPageIndexOom = true;
                        filterState.clearPendingSlices();
                        filterState.addPendingSlice(rgLocalLo, rgLocalHi);
                        return true;
                    }
                    throw e;
                }
            }
            if (indexTask == null) {
                indexTask = new ParquetFile.PageIndexTask(scan::wakeReaders);
            }
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_TABLE_READER);
            try {
                indexTask.submit(scan.getQueue(), partition, scan.getTableReader().getTableToken().getTableName(),
                        rowGroup, taskFilterStubs, filterState.getProjectedColumns(), scan.getIoReader().getGapBytes(),
                        allocator, isKeptForPrune, tracker);
            } catch (CairoException e) {
                if (e.isOutOfMemory()) {
                    isPageIndexOom = true;
                    indexTask.finish();
                    filterState.addPendingSlice(rgLocalLo, rgLocalHi);
                    return true;
                }
                throw e;
            }
            isLoadingPageIndex = true;
        }
        target.observeReads();
        if (indexTask.isInFlight()) {
            throw target.suspend();
        }
        isLoadingPageIndex = false;
        int pruneCount = -1;
        try {
            final long bytes = indexTask.getReadBytes();
            if (bytes > 0 && metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, bytes);
                metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, bytes);
            }
            indexTask.check();
            if (indexTask.hasOom()) {
                isPageIndexOom = true;
            }
            if (indexTask.getValidBufs() > 0) {
                pruneCount = filterState.pruneIoRowGroupPages(metadata, rowGroup, indexTask.getBufMeta(), indexTask.getValidBufs());
            }
        } finally {
            indexTask.finish();
        }
        return filterState.buildIoRowGroupSlices(metadata, rowGroup, pruneCount, rgLocalLo, rgLocalHi, isSlicingActive,
                isBackward, configuration.getParquetPageIndexMinSliceRows(), Math.max(1L, scan.getFrameSplitDrivers() * 2L));
    }

    /**
     * Starts an asynchronous read of the next unpruned, wholly-in-interval row group of the current partition while
     * the driver decodes the row group it just claimed. Prefetches only the columns that finished row groups read
     * whole, and backs off when memory is tight or the read pool has no workers.
     */
    void prefetchNext(IoMorselReader target) {
        if (ahead != null || metadata == null || partition == null
                || filterState.hasFilterList() || isSlicingActive || hasPendingSlices()
                || target.isBriefConsumer() || scan.isMemoryLimited()
                || !scan.getQueue().isAsync() || scan.getQueue().isWarmInlineConfirmed()) {
            return;
        }
        final int mode = scan.copyPrefetchColumns(partition.getPartitionIndex(), metadata, aheadColumns);
        if (mode == IoTableScan.PREFETCH_NONE) {
            return;
        }
        final int nextRg = findNextPrefetchRowGroup();
        if (nextRg < 0) {
            return;
        }
        final long estimatedBytes = scan.getLastRowGroupBytes();
        if (!scan.hasRoomForAheadRowGroup(estimatedBytes)) {
            return;
        }
        ChunkStorage storage = null;
        try {
            storage = scan.openRowGroup(scan.getIoReader(), this, partition, nextRg, target.getColumnResolver(),
                    scan.earlyColumns(), -1);
            final long bytes = storage.window.getCapacity();
            storage.readAhead(mode == IoTableScan.PREFETCH_ALL ? null : aheadColumns);
            AbstractTableScan.recordIoRowGroupPrefetch();
            ahead = storage;
            aheadRowGroup = nextRg;
            aheadHeldBytes = scan.holdRowGroup(bytes);
        } catch (Throwable th) {
            final boolean isOom = th instanceof CairoException e && e.isOutOfMemory();
            Throwable failure = isOom ? null : th;
            if (storage != null) {
                failure = storage.letGo(failure);
            }
            if (failure != null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * Begins the row groups of {@code partition}, whose file may still open, from the last to the first when
     * {@code isBackward}, of rows with timestamps in {@code [timestampLo, timestampHi]}.
     */
    void of(IoPartition partition, boolean isBackward, long timestampLo, long timestampHi) {
        assert !isLoadingPageIndex : "partition switched while page index task is pending";
        this.partition = partition;
        this.isBackward = isBackward;
        this.timestampLo = timestampLo;
        this.timestampHi = timestampHi;
        metadata = null;
        isSearching = false;
        isLoadingPageIndex = false;
        isSlicingActive = false;
        filterState.clearPendingSlices();
    }

    /**
     * Binds the row groups to an execution over {@code reader}, whose memory {@code tracker} charges, and to the
     * {@code conditions} pushed to the scan, or null.
     */
    void open(TableReader reader, @Nullable ObjList<PushdownFilterCondition> conditions, @Nullable MemoryTracker tracker, @Nullable PlanAnalysis metrics) {
        filterState.open(conditions, tracker);
        this.tracker = tracker;
        this.metrics = metrics;
        this.isPageIndexOom = false;
        this.topKSkippedRowGroups = 0;
        final int timestampIndex = reader.getMetadata().getTimestampIndex();
        timestampMapping.clear();
        timestampTypes.clear();
        if (timestampIndex >= 0) {
            final int writerIndex = reader.getMetadata().getWriterIndex(timestampIndex);
            timestampMapping.addColumn(timestampIndex, writerIndex, writerIndex);
            timestampTypes.add(reader.getMetadata().getColumnType(timestampIndex));
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (indexTask != null) {
            try {
                if (!indexTask.release(true)) {
                    indexTask = null;
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        isLoadingPageIndex = false;
        isPageIndexOom = false;
        failure = releaseAhead(null, failure);
        if (timestamps != null) {
            failure = timestamps.release(failure);
        }
        failure = filterState.releaseExecution(failure, true);
        failure = Misc.freeBestEffort(failure, syncBufMeta);
        failure = Misc.freeBestEffort(failure, syncPlannedRanges);
        failure = Misc.freeBestEffort(failure, topKBoundScratch);
        failure = Misc.freeBestEffort(failure, topKFilterList);
        if (syncBufMeta != null) {
            syncBufMeta.setMemoryTracker(null);
        }
        if (syncPlannedRanges != null) {
            syncPlannedRanges.setMemoryTracker(null);
        }
        topKSkippedRowGroups = 0;
        isSlicingActive = false;
        metadata = null;
        partition = null;
        tracker = null;
        isSearching = false;
        return failure;
    }

    /**
     * Forgets the partition, as the claims of the scan start over.
     */
    void reset() {
        if (indexTask != null && !indexTask.release(false)) {
            indexTask = null;
        }
        isLoadingPageIndex = false;
        CairoException.rethrowCleanupFailure(releaseAhead(null, null));
        metadata = null;
        partition = null;
        isSearching = false;
        isSlicingActive = false;
        filterState.resetIteration(false);
        filterState.clearPendingSlices();
        final ChunkStorage searched = takeSearched();
        CairoException.rethrowCleanupFailure(searched != null ? searched.letGo(null) : null);
    }

    /**
     * Gives the storage prepared for the current row group (from a read-ahead or a timestamp search) to the driver
     * that claims it, or null when none was prepared.
     */
    @Nullable ChunkStorage takePrepared() {
        if (ahead != null && aheadRowGroup == rowGroup) {
            final ChunkStorage prepared = ahead;
            final long bytes = aheadHeldBytes;
            ahead = null;
            aheadHeldBytes = 0;
            aheadRowGroup = -1;
            scan.leaveRowGroup(bytes);
            return prepared;
        }
        return takeSearched();
    }

    /**
     * Gives the storage in which the row group was searched to the driver that claims it, or null when no search read it.
     */
    @Nullable ChunkStorage takeSearched() {
        return timestamps != null ? timestamps.takeStorage() : null;
    }

    private void beginSearch(IoMorselReader target) {
        if (timestamps == null) {
            timestamps = new RowGroupReader(configuration, scan.getMetadata(), timestampMapping, timestampTypes);
        }
        timestamps.open(tracker);
        timestamps.of(scan.openRowGroup(scan.getIoReader(), this, partition, rowGroup, target.getColumnResolver(), scan.earlyColumns(),
                metadata.getDesignatedTimestampColumnIndex()), getRowGroupRows());
        blockLo = blockHi = 0;
        searchLo = 0;
        searchHi = (int) (rowHi - rowGroupLo);
        isFirstFound = false;
    }

    /**
     * The first row between {@link #searchLo} and {@link #searchHi} whose timestamp is above {@code timestamp}, or at least
     * {@code timestamp} when {@code isAtLeast}; {@link #searchHi} when there is none.
     */
    private int find(IoMorselReader target, long timestamp, boolean isAtLeast) {
        while (searchLo < searchHi) {
            final int middle = (searchLo + searchHi) >>> 1;
            final long value = timestampAt(target, middle);
            if (value < timestamp || !isAtLeast && value == timestamp) {
                searchLo = middle + 1;
            } else {
                searchHi = middle;
            }
        }
        return searchLo;
    }

    /**
     * Searches a partially overlapping row group for rows in {@code [timestampLo, timestampHi]}, updating
     * {@link #getRowLo()} and {@link #getRowHi()}.
     */
    private boolean searchInterval(IoMorselReader target) {
        if (!hasSearched()) {
            scan.awaitRowGroupMemory(target);
            beginSearch(target);
        }
        if (!isFirstFound) {
            rowLo = rowGroupLo + find(target, timestampLo, true);
            searchHi = (int) (rowHi - rowGroupLo);
            isFirstFound = true;
        }
        rowHi = rowGroupLo + find(target, timestampHi, false);
        isSearching = false;
        return rowLo < rowHi;
    }

    private void openPartition(IoMorselReader target) {
        final FileTask open = partition.getPendingOpen();
        if (open != null) {
            target.await(open);
        }
        partition.checkFiles();
        final ParquetMetaFileReader metadata = partition.getParquetFile().getMetadata();
        final long rows = metadata.getPartitionRowCount();
        if (rows < partition.getRowCount()) {
            throw CairoException.critical(0).put("parquet partition row count mismatch [table=").put(scan.getTableReader().getTableToken().getTableName())
                    .put(", partitionIndex=").put(partition.getPartitionIndex())
                    .put(", rowCount=").put(partition.getRowCount())
                    .put(", parquetRowCount=").put(rows)
                    .put(']');
        }
        filterState.prepareIoPartition(metadata, scan.getTableReader().getMetadata(), scan.getColumnIndexes());
        rowGroup = isBackward ? metadata.getRowGroupCount() : -1;
        rowGroupLo = rowGroupHi = isBackward ? rows : 0;
        isSlicingActive = ParquetFilterState.shouldSliceRowGroup(
                metadata,
                scan.getTableReader(),
                partition.getPartitionIndex(),
                scan.getIntervals(),
                scan.hasIntervals(),
                scan.getFrameSplitDrivers()
        );
        this.metadata = metadata;
    }

    private int findNextPrefetchRowGroup() {
        final int step = isBackward ? -1 : 1;
        final int rgCount = metadata.getRowGroupCount();
        final long partRows = partition.getRowCount();
        final boolean hasInterval = timestampLo != Long.MIN_VALUE || timestampHi != Long.MAX_VALUE;
        final int tsCol = hasInterval ? metadata.getDesignatedTimestampColumnIndex() : -1;
        long lo = rowGroupLo;
        long hi = rowGroupHi;
        for (int rg = rowGroup + step; rg >= 0 && rg < rgCount; rg += step) {
            final long size = metadata.getRowGroupSize(rg);
            if (isBackward) {
                hi = lo;
                lo = hi - size;
            } else {
                lo = hi;
                hi = lo + size;
            }
            if (lo >= Math.min(hi, partRows) || filterState.canSkipRowGroupStateless(rg, metadata) || canSkipByTopKBar(rg, metadata, false)) {
                continue;
            }
            if (hasInterval) {
                if (tsCol < 0 || !metadata.hasInlinedMinStat(rg, tsCol) || !metadata.hasInlinedMaxStat(rg, tsCol)) {
                    // missing timestamp stats: leave it to the timestamp search
                    return -1;
                }
                final long min = metadata.getRowGroupMinTimestamp(rg, tsCol);
                final long max = metadata.getRowGroupMaxTimestamp(rg, tsCol);
                if (max < timestampLo || min > timestampHi) {
                    continue;
                }
                if (min < timestampLo || max > timestampHi) {
                    // cut by the interval: leave it to the timestamp search
                    return -1;
                }
            }
            return rg;
        }
        return -1;
    }

    private void releaseAhead(IoMorselReader target) {
        CairoException.rethrowCleanupFailure(releaseAhead(target, null));
    }

    private @Nullable Throwable releaseAhead(@Nullable IoMorselReader target, @Nullable Throwable failure) {
        final ChunkStorage released = ahead;
        if (released != null) {
            final long bytes = aheadHeldBytes;
            ahead = null;
            aheadHeldBytes = 0;
            aheadRowGroup = -1;
            released.window.dropQueuedReads();
            if (target != null) {
                target.countReads(released);
            }
            scan.leaveRowGroup(bytes);
            failure = released.letGo(failure);
        }
        return failure;
    }

    /**
     * Lets go of the storage of the last search when no driver claimed the row group: the interval has no row in it, or the
     * scan skips them for its limit.
     */
    private void releaseSearched(IoMorselReader target) {
        final ChunkStorage searched = takeSearched();
        if (searched != null) {
            target.countReads(searched);
            CairoException.rethrowCleanupFailure(searched.letGo(null));
        }
    }

    private int resolveTopKParquetColumnIndex(ParquetMetaFileReader meta) {
        final int scanCol = scan.getTopKScanColumn();
        if (scanCol < 0) {
            return -1;
        }
        final ColumnMapping mapping = scan.getColumnMapping();
        final int writerIdx = mapping.getWriterIndex(scanCol);
        final int origIdx = mapping.getOriginalWriterIndex(scanCol);
        for (int f = 0, metaCols = meta.getColumnCount(); f < metaCols; f++) {
            final int colId = meta.getColumnId(f);
            if (colId == writerIdx || (origIdx >= 0 && colId == origIdx)) {
                return f;
            }
        }
        return -1;
    }

    private boolean canSkipByTopKBar(int rg, ParquetMetaFileReader meta, boolean isCounted) {
        final long orderBy = scan.getTopKOrderBy();
        final int scanCol = scan.getTopKScanColumn();
        final int scanColType = scan.getTopKScanColumnType();
        if (orderBy == 0 || scanCol < 0 || scan.hasRowBounds() || rg < 0 || rg >= meta.getRowGroupCount()) {
            return false;
        }
        final int pqColIdx = resolveTopKParquetColumnIndex(meta);
        if (pqColIdx < 0) {
            return false;
        }
        if (ColumnType.setDesignatedTimestampBit(meta.getColumnType(pqColIdx), false)
                != ColumnType.setDesignatedTimestampBit(scanColType, false)) {
            return false;
        }
        try {
            if (topKBoundScratch == null) {
                topKBoundScratch = new DirectLongList(2, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            }
            topKBoundScratch.reopen();
            topKBoundScratch.setPos(2);
            if (topKFilterList == null) {
                topKFilterList = new DirectLongList(ParquetRowGroupFilter.LONGS_PER_FILTER, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            }
            topKFilterList.reopen();
        } catch (CairoException ignored) {
            return false;
        }
        return TableScan.evalTopKBarSkip(orderBy, pqColIdx, scanColType, rg, meta, topKBoundScratch, topKFilterList, isCounted);
    }

    private long timestampAt(IoMorselReader target, int row) {
        if (row < blockLo || row >= blockHi) {
            final int lo = row & -SEARCH_BLOCK_ROWS;
            final int hi = Math.min(lo + SEARCH_BLOCK_ROWS, getRowGroupRows());
            target.observeReads();
            if (!timestamps.read(lo, hi, null)) {
                throw target.suspend();
            }
            timestampAddress = timestamps.decode(lo, hi).getPageAddress(0);
            blockLo = lo;
            blockHi = hi;
        }
        return Unsafe.getLong(timestampAddress + (long) row * Long.BYTES);
    }
}
