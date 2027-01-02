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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.kernel.NativeOrderBy;
import io.questdb.cairo.AbstractFullPartitionFrameCursor;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.IntervalBwdPartitionFrameCursor;
import io.questdb.cairo.IntervalFwdPartitionFrameCursor;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexBwdNullReader;
import io.questdb.cairo.idx.IndexFwdNullReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.table.ReadParquetPageFrameCursor;
import io.questdb.griffin.engine.lv.LiveViewPageFrameCursor;
import io.questdb.griffin.engine.lv.LiveViewRouting;
import io.questdb.griffin.engine.table.BwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.FwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetRowGroupSkipper;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The table snapshot of one execution, or the frames of another source such as a Parquet file, handed out as morsels
 * in scan order. Frames are read from the snapshot only as morsels are claimed, so partitions past the rows a query
 * needs are never opened. A native frame is cut into morsels of at most {@link #MORSEL_ROW_LIMIT} rows; a Parquet
 * frame is one morsel, because its rows are decoded together, and so is a frame that an index reads. Claims are
 * serialized by the caller.
 */
public final class TableScan extends AbstractTableScan {
    // the bits that turn the ids of RowIds.FRAME of a backward scan, which counts the frames from the last one on, into the
    // order of the table
    public static final long FLIPPED_FRAMES = Rows.toRowID(-1, 0);
    // 122,880 rows, those of a row group of DuckDB, which its threads take one at a time
    public static final int MORSEL_ROW_LIMIT = 60 * BatchRuntime.BATCH_ROW_COUNT;
    // Maximum small native partitions/frames coalesced into a single morsel claim
    private static final int COALESCE_MAX_PARTITIONS = 64;
    // Coalesce small native partitions only when the table has enough partitions to preserve
    // ample parallel morsel granularity across drivers while collapsing claim-lock overhead.
    private static final int COALESCE_MIN_PARTITIONS = 64;
    private static final int COALESCE_TARGET_MORSELS = 64;
    // Maximum row gap within a partition coalesced into a single key-order index cursor run
    private static final long KEY_ORDER_MAX_GAP_ROWS = 1024;
    // Maximum rows claimed in small slices on a mapped Parquet frame while a terminal sink is admitting.
    private static final int ADMITTING_PARQUET_SLICE_LIMIT = 65_536;
    private static final long CROSS_PARTITION_PHASE2_BUDGET_BYTES = 16L << 20;
    private static final int CROSS_PARTITION_PHASE2_MAX_RGS = 8;
    private static final long CROSS_PARTITION_PREFETCH_BUDGET_BYTES = 32L << 20;
    private static final AtomicLong GLOBAL_CROSS_PARTITION_ADOPTED_COORDINATORS = new AtomicLong();
    private static final AtomicLong GLOBAL_CROSS_PARTITION_PHASE2_PREFETCH_CALLS = new AtomicLong();
    private static final AtomicLong GLOBAL_CROSS_PARTITION_PHASE2_PREFETCHED_RGS = new AtomicLong();
    private static final AtomicLong GLOBAL_CROSS_PARTITION_PREFETCH_CALLS = new AtomicLong();
    private static final AtomicLong GLOBAL_CROSS_PARTITION_PREFETCHED_RGS = new AtomicLong();
    private static final AtomicLong GLOBAL_INITIAL_PARTITION_PREFETCH_CALLS = new AtomicLong();
    private static final AtomicLong GLOBAL_INITIAL_PARTITION_PREFETCHED_RGS = new AtomicLong();
    private int admittingClaimedRows;
    private final ObjList<AtomicFrameSlice> atomicFrameCache = new ObjList<>(0);
    private final IntList columnSizeShifts;
    private final RecordCursor.Counter counter = new RecordCursor.Counter();
    private final @Nullable PageFrames frames;
    private final @Nullable IndexScan index;
    // the live view whose in-memory tier the frames are routed through, or null
    private final @Nullable TableToken liveView;
    private final boolean isUpdate;
    private final boolean isCountOnly;
    private final boolean isTailSnapshotRequired;
    private final boolean isDeferBaseColumns;
    // the runtime intervals of the frames or the keys of the index read can wait for WAL progress as the scan opens
    private final boolean isOpenWaiting;
    private final PartitionFrameCursorFactory partitionFrames;
    private AbstractPostingIndexReader coveredReader;
    private long analyzedBytesRead;
    private int analyzedLastFrameSerial;
    private int analyzedLastParquetPartition;
    private int analyzedLastParquetRowGroup;
    private long analyzedSkippedRowGroups;
    private int atomicFrameNext;
    private PageFrame frame;
    private int frameRow;
    private int frameRowHi;
    // the frame's position in the scan, or in the pass over the frames of one key of a read in key order
    private int frameSerial;
    // the morsels must stay independent of driver count, so skip small-partition coalescing
    private boolean hasFixedMorsels;
    // the scan does not serve its tail, see #fixEnd
    private boolean isEndFixed;
    private boolean isFrameDecoded;
    // a consumer reads the frames in place of drivers, see #openFrames
    private boolean isFrameRead;
    // the drivers share the rows of a frame, see #newReader
    private boolean isFrameShared;
    private boolean isSingleFrameBound;
    private PageFrameCursor openCursor;
    private TablePageFrameCursor pageFrameCursor;
    // first non-empty frame read ahead by peekFirstTimestamp(), consumed by the first nextFrame() call
    private @Nullable PageFrame peekedFrame;
    private long peekedTimestamp = Numbers.LONG_NULL;
    private TablePageFrameCursor tailCursor;
    // the row ids a consumer reads besides those of the retainer, see #rowIds
    private RowIds requestedRowIds = RowIds.NONE;
    // the consumer that keeps rows of the scan by frame row id, for which the scan records its frames, or null
    private @Nullable ScanRows retainer;
    private @Nullable DynamicIntervalCursor dynamicIntervalCursor;
    private @Nullable DynamicIntervalModel dynamicIntervalModel;
    private @Nullable SqlExecutionContext openContext;
    private @Nullable PartitionFrameCursor origPartitionFrameCursor;
    private boolean isAllLocalOpen;
    private final ObjList<MmapPrefetchCoordinator> prefetchCoordinators = new ObjList<>(0);
    private final IntList denseSparseColumnIds = new IntList();
    private final IntList initialPrefetchRgsScratch = new IntList();
    private final IntList pendingPrefetchRgsScratch = new IntList();
    private final IntHashSet prefetchScanColsScratch = new IntHashSet();
    private final IntHashSet prefetchSeenPqColsScratch = new IntHashSet();
    private @Nullable DirectIntList prefetchColumnsScratch;
    private @Nullable MmapPrefetchCoordinator activePrefetchCoordinator;
    private int activePrefetchCoordIdx = -1;
    private long activePrefetchFileAddr;
    private int activePrefetchPartition = -1;
    private int activePrefetchPartitionRgCount;
    private boolean hasDenseSparsePrefetch;
    private boolean isPendingPrefetchPhase2Done;
    private int lastCrossPartitionPrefetched = -1;
    private @Nullable MmapPrefetchCoordinator pendingPrefetchCoord;
    private @Nullable ParquetPartitionDecoder pendingPrefetchDecoder;
    private long pendingPrefetchFileAddr;
    private int pendingPrefetchPartition = -1;
    private volatile int claimedParquetRgs;
    private int lastClaimedPrefetchPartition = -1;
    private int lastClaimedPrefetchRg = -1;
    private volatile boolean isBriefDemand;
    private boolean isIndexOpen;
    private boolean isSamplingIndex;
    private static final byte KEY_ORDER_ACTIVE = 1;
    private static final byte KEY_ORDER_DISABLED = 2;
    private static final byte KEY_ORDER_UNINIT = 0;
    private final IntList keyOrderRunFrameRanges = new IntList();
    private final IntList keyOrderRunNullFlags = new IntList();
    private final ObjList<IndexReader> keyOrderRunReaders = new ObjList<>();
    private final LongList keyOrderRunRowBounds = new LongList();
    private final LongList keyOrderAnalyzedFrameBytes = new LongList(0);
    private final LongList keyOrderAnalyzedParquetKeys = new LongList(0);
    private @Nullable LongHashSet keyOrderCountedParquetGroups;
    private @Nullable DirectLongList keyOrderFrameBounds;
    private int keyOrderFrameHint;
    private int keyOrderKeyIdx;
    private int keyOrderNullFrameIdx = -1;
    private int keyOrderNullRow;
    private @Nullable RowCursor keyOrderRowCursor;
    private int keyOrderRunIdx;
    private byte keyOrderState;
    private int lastTopKSkippedPartition = -1;
    private int lastTopKSkippedRowGroup = -1;
    private @Nullable DirectLongList topKBoundScratch;
    private @Nullable DirectLongList topKFilterList;

    /**
     * The scan of the frames of a table that {@code readPath} keeps on them, see {@link ReadPathPolicy}. Owns
     * {@code index}, the index read of the scan, or null for a scan of frames. {@code liveView} names the live view
     * whose frames the scan routes through the view's in-memory tier, or is null. {@code isOpenWaiting}: see
     * {@link #waitsAtOpen}. {@code isFrameSplitFixed}: see {@link PhysicalTableScan#fixFrames}.
     */
    public TableScan(ReadPathPolicy.ReadPath readPath, RecordMetadata metadata, PartitionFrameCursorFactory partitionFrames, IntList columnIndexes,
                     IntList columnSizeShifts, boolean isBackward, @Nullable IndexScan index, @Nullable TableToken liveView, boolean isUpdate,
                     boolean isOpenWaiting, boolean isFrameSplitFixed) {
        this(readPath, metadata, partitionFrames, columnIndexes, columnSizeShifts, isBackward, index, liveView, isUpdate,
                isOpenWaiting, isFrameSplitFixed, false, false);
    }

    public TableScan(ReadPathPolicy.ReadPath readPath, RecordMetadata metadata, PartitionFrameCursorFactory partitionFrames, IntList columnIndexes,
                     IntList columnSizeShifts, boolean isBackward, @Nullable IndexScan index, @Nullable TableToken liveView, boolean isUpdate,
                     boolean isOpenWaiting, boolean isFrameSplitFixed, boolean isCountOnly, boolean isTailSnapshotRequired) {
        this(readPath, metadata, partitionFrames, columnIndexes, columnSizeShifts, isBackward, index, liveView, isUpdate,
                isOpenWaiting, isFrameSplitFixed, isCountOnly, isTailSnapshotRequired, false);
    }

    public TableScan(ReadPathPolicy.ReadPath readPath, RecordMetadata metadata, PartitionFrameCursorFactory partitionFrames, IntList columnIndexes,
                     IntList columnSizeShifts, boolean isBackward, @Nullable IndexScan index, @Nullable TableToken liveView, boolean isUpdate,
                     boolean isOpenWaiting, boolean isFrameSplitFixed, boolean isCountOnly, boolean isTailSnapshotRequired,
                     boolean isPrivateReaderRequired) {
        super(metadata, columnIndexes, isBackward, isFrameSplitFixed);
        readPath.onBuild(ReadPathPolicy.Path.MAPPED);
        assert liveView == null || index == null;
        this.isUpdate = isUpdate;
        this.isOpenWaiting = isOpenWaiting;
        this.isCountOnly = isCountOnly;
        this.isTailSnapshotRequired = isTailSnapshotRequired;
        this.isDeferBaseColumns = index != null && !isUpdate && liveView == null
                && (index.getCoveringMapping() != null || isCountOnly);
        assert !isUpdate || !isBackward;
        this.liveView = liveView;
        this.partitionFrames = partitionFrames;
        if (partitionFrames instanceof AbstractPartitionFrameCursorFactory factory) {
            if (!isUpdate) {
                factory.requireSnapshot();
            }
            if (!factory.getTableToken().isLiveView()) {
                factory.setSnapshotColumns(columnIndexes, index == null && !isUpdate && !isPrivateReaderRequired);
                if (isDeferBaseColumns) {
                    factory.setDeferBaseColumns(true);
                }
            }
        }
        this.columnSizeShifts = columnSizeShifts;
        this.index = index;
        this.frames = null;
    }

    /**
     * A forward scan of the {@code metadata} columns of the frames that {@code frames} opens, which the scan owns.
     */
    public TableScan(RecordMetadata metadata, PageFrames frames) {
        this(metadata, frames, false, null);
    }

    public TableScan(RecordMetadata metadata, PageFrames frames, boolean isBackward, @Nullable IndexScan index) {
        super(metadata, null, isBackward, false);
        this.frames = frames;
        this.partitionFrames = null;
        this.columnSizeShifts = null;
        this.isUpdate = false;
        this.isOpenWaiting = false;
        this.isCountOnly = false;
        this.isTailSnapshotRequired = false;
        this.isDeferBaseColumns = false;
        this.index = index;
        this.liveView = null;
    }

    @TestOnly
    public static long getGlobalCrossPartitionAdoptedCoordinators() {
        return GLOBAL_CROSS_PARTITION_ADOPTED_COORDINATORS.get();
    }

    @TestOnly
    public static long getGlobalCrossPartitionPhase2PrefetchCalls() {
        return GLOBAL_CROSS_PARTITION_PHASE2_PREFETCH_CALLS.get();
    }

    @TestOnly
    public static long getGlobalCrossPartitionPhase2PrefetchedRgs() {
        return GLOBAL_CROSS_PARTITION_PHASE2_PREFETCHED_RGS.get();
    }

    @TestOnly
    public static long getGlobalCrossPartitionPrefetchCalls() {
        return GLOBAL_CROSS_PARTITION_PREFETCH_CALLS.get();
    }

    @TestOnly
    public static long getGlobalCrossPartitionPrefetchedRgs() {
        return GLOBAL_CROSS_PARTITION_PREFETCHED_RGS.get();
    }

    @TestOnly
    public static long getGlobalInitialPartitionPrefetchCalls() {
        return GLOBAL_INITIAL_PARTITION_PREFETCH_CALLS.get();
    }

    @TestOnly
    public static long getGlobalInitialPartitionPrefetchedRgs() {
        return GLOBAL_INITIAL_PARTITION_PREFETCHED_RGS.get();
    }

    @TestOnly
    public static void resetGlobalInitialPrefetchCounters() {
        GLOBAL_INITIAL_PARTITION_PREFETCH_CALLS.set(0);
        GLOBAL_INITIAL_PARTITION_PREFETCHED_RGS.set(0);
        GLOBAL_CROSS_PARTITION_PREFETCH_CALLS.set(0);
        GLOBAL_CROSS_PARTITION_PREFETCHED_RGS.set(0);
        GLOBAL_CROSS_PARTITION_PHASE2_PREFETCH_CALLS.set(0);
        GLOBAL_CROSS_PARTITION_PHASE2_PREFETCHED_RGS.set(0);
        GLOBAL_CROSS_PARTITION_ADOPTED_COORDINATORS.set(0);
    }

    /**
     * Whether the scan evaluates, as it opens, runtime intervals that can wait for WAL progress, or reads the keys of its
     * index read from a sub-query whose open can, which the open then does in a step that can suspend, see
     * {@link BatchOpen#await}: a wait leaves the scan unopened, to open again once it ends.
     */
    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    @Override
    public long workBound() {
        if (index != null) {
            final long bound = index.getWorkBound();
            if (bound >= 0) {
                return bound;
            }
            if (index.isLatest() || index.isIndexRead()) {
                return -1;
            }
        }
        return openCursor.intervalSize();
    }

    @Override
    public void close() {
        release();
        atomicFrameCache.clear();
        dynamicIntervalCursor = Misc.free(dynamicIntervalCursor);
        pageFrameCursor = Misc.free(pageFrameCursor);
        Misc.free(partitionFrames);
        Misc.free(frames);
        Misc.free(index);
        retainer = Misc.free(retainer);
        keyOrderRowCursor = Misc.free(keyOrderRowCursor);
        keyOrderFrameBounds = Misc.free(keyOrderFrameBounds);
        topKBoundScratch = Misc.free(topKBoundScratch);
        topKFilterList = Misc.free(topKFilterList);
        prefetchColumnsScratch = Misc.free(prefetchColumnsScratch);
        prefetchCoordinators.clear();
        activePrefetchCoordinator = null;
        clearPendingPrefetch();
    }

    @Override
    public boolean applyRuntimeFilters() {
        final TablePageFrameCursor tableCursor = openCursor instanceof TablePageFrameCursor tc ? tc : null;
        final TableReader reader = tableCursor != null ? tableCursor.getTableReader() : null;
        final LongList staticIntervals = tableCursor != null && tableCursor.hasIntervalFilter() ? tableCursor.getIntervals() : null;
        final boolean isPartitionPruningAllowed = tableCursor != null && liveView == null && reader != null
                && reader.getMetadata().getTimestampIndex() >= 0 && (index == null || !index.isLatest());
        final int rc = runtimeFilters.applyLevel1(reader, staticIntervals, isPartitionPruningAllowed);
        syncAnalyzedSkippedPartitions();
        if (rc == ScanRuntimeFilters.LEVEL1_EMPTY) {
            rowsLeft = 0;
            return false;
        }
        if (rc == ScanRuntimeFilters.LEVEL1_DONE) {
            return true;
        }

        boolean isRewindNeeded = false;
        final boolean hasDynamicIntervals = runtimeFilters.hasDynamicIntervals();
        if (hasDynamicIntervals) {
            final int tsIdx = reader.getMetadata().getTimestampIndex();
            final int tsType = reader.getMetadata().getColumnType(tsIdx);
            final LongList dynamicIntervals = runtimeFilters.getDynamicIntervals();
            if (dynamicIntervalModel == null) {
                dynamicIntervalModel = new DynamicIntervalModel(dynamicIntervals, ColumnType.getTimestampDriver(tsType));
            } else {
                dynamicIntervalModel.of(dynamicIntervals, ColumnType.getTimestampDriver(tsType));
            }
            if (dynamicIntervalCursor == null) {
                dynamicIntervalCursor = isBackward
                        ? new DynamicIntervalBwdCursor(reader.getConfiguration(), dynamicIntervalModel, tsIdx)
                        : new DynamicIntervalFwdCursor(reader.getConfiguration(), dynamicIntervalModel, tsIdx);
            }
            try {
                dynamicIntervalCursor.bind(reader, openContext);
            } catch (SqlException e) {
                throw CairoException.nonCritical().put(e.getFlyweightMessage());
            }
            origPartitionFrameCursor = tableCursor.swapPartitionFrameCursor(dynamicIntervalCursor);
            isRewindNeeded = true;
        }

        // Open deferred non-latest IndexScan (or recount an already-opened subquery IndexScan) on the pruned cursor.
        if (index != null && !index.isLatest() && tableCursor != null && openContext != null) {
            if (!isIndexOpen) {
                tableCursor.toTop();
                openDeferredIndex(tableCursor);
                isRewindNeeded = true;
            } else if (hasDynamicIntervals) {
                tableCursor.toTop();
                try {
                    index.recount(tableCursor, openContext);
                } catch (SqlException e) {
                    throw CairoException.nonCritical().put(e.getFlyweightMessage());
                }
                isRewindNeeded = true;
            }
        }

        // Level 2A Parquet row-group / inline Bloom pushdown + Level 2C Page Index RF pruning.
        if (tableCursor != null && reader != null) {
            if (!runtimeFilters.buildLevel2(reader.getMetadata(), reader.getMetadata())) {
                rowsLeft = 0;
                return false;
            }
            if (runtimeFilters.hasDynamicConditions()) {
                tableCursor.setDynamicPushdownConditions(runtimeFilters.getDynamicConditions(), runtimeFilters);
                isRewindNeeded = true;
            }
            if (runtimeFilters.hasDynamicPageFilters()) {
                tableCursor.setDynamicPageFilters(
                        runtimeFilters.getRfPageWriterIndexes(),
                        runtimeFilters.getRfPageColumnTypes(),
                        runtimeFilters.getRfPageHandles(),
                        runtimeFilters
                );
                isRewindNeeded = true;
            }
        } else if (openCursor instanceof ReadParquetPageFrameCursor pqCursor) {
            if (!runtimeFilters.buildLevel2ForFile(metadata)) {
                rowsLeft = 0;
                return false;
            }
            if (runtimeFilters.hasDynamicConditions()) {
                pqCursor.setDynamicPushdownConditions(runtimeFilters.getDynamicConditions(), runtimeFilters);
                isRewindNeeded = true;
            }
            if (runtimeFilters.hasDynamicPageFilters()) {
                pqCursor.setDynamicPageFilters(
                        runtimeFilters.getRfPageWriterIndexes(),
                        runtimeFilters.getRfPageColumnTypes(),
                        runtimeFilters.getRfPageHandles(),
                        runtimeFilters
                );
                isRewindNeeded = true;
            }
        }

        if (isRewindNeeded) {
            rewind();
        }
        return true;
    }

    @Override
    public long getUpdateTxn() {
        assert isUpdate;
        return ((TablePageFrameCursor) pageFrameCursor).getTableReader().getTxn();
    }

    public int getColumnCount() {
        return metadata.getColumnCount();
    }

    @Override
    public @Nullable int[] getCoveringMapping() {
        return index != null ? index.getCoveringMapping() : null;
    }

    @Override
    public TableScan getFrameScan() {
        return this;
    }

    /**
     * Evaluates {@code sampler} on up to {@code maxSlices} evenly spaced native row slices
     * (each up to {@code sliceRows} rows) without advancing this scan's cursor state.
     * Returns the total number of sampled rows, or 0 if the scan cannot be sampled in place.
     */
    public long sampleNativeSlices(
            IntHashSet readColumns,
            int maxSlices,
            int sliceRows,
            NativeSliceSampler sampler
    ) {
        if (!(openCursor instanceof TablePageFrameCursor tc)
                || tc.hasIntervalFilter()
                || liveView != null
                || isCountOnly
                || columnIndexes == null
                || columnSizeShifts == null
                || maxSlices <= 0
                || sliceRows <= 0) {
            return 0;
        }
        final TableReader reader = tc.getTableReader();
        if (reader == null) {
            return 0;
        }
        final int partCount = reader.getPartitionCount();
        long totalRows = 0;
        long nativeRows = 0;
        for (int p = 0; p < partCount; p++) {
            final long rows = reader.getPartitionRowCountFromMetadata(p);
            if (rows > 0) {
                totalRows += rows;
                if (reader.getPartitionFormatFromMetadata(p) == PartitionFormat.NATIVE
                        && !reader.getTxFile().isPartitionComposite(p)) {
                    nativeRows += rows;
                }
            }
        }
        if (nativeRows <= 0 || nativeRows < (totalRows >>> 1)) {
            return 0;
        }
        final int slices = (int) Math.min(maxSlices, Math.max(1L, nativeRows / sliceRows));
        final int colCount = metadata.getColumnCount();
        final BatchView batch = new BatchView(colCount);
        long sampled = 0;
        int curPart = 0;
        long curNativeOffset = 0;
        for (int s = 0; s < slices; s++) {
            final long targetOffset = (long) (((s + 0.5) * nativeRows) / slices);
            while (curPart < partCount) {
                if (reader.getPartitionFormatFromMetadata(curPart) == PartitionFormat.NATIVE
                        && !reader.getTxFile().isPartitionComposite(curPart)) {
                    final long pRows = reader.getPartitionRowCountFromMetadata(curPart);
                    if (pRows > 0) {
                        if (targetOffset < curNativeOffset + pRows) {
                            break;
                        }
                        curNativeOffset += pRows;
                    }
                }
                curPart++;
            }
            if (curPart >= partCount) {
                break;
            }
            final long partRows = reader.openPartition(curPart);
            if (partRows <= 0) {
                continue;
            }
            final long localRow = Math.min(partRows - 1, Math.max(0L, targetOffset - curNativeOffset));
            long sliceLo = Math.max(0L, localRow - (sliceRows >>> 1));
            final long sliceHi = Math.min(partRows, sliceLo + sliceRows);
            final int base = reader.getColumnBase(curPart);
            for (int i = 0; i < colCount; i++) {
                if (!readColumns.contains(i)) {
                    continue;
                }
                final int colIdx = columnIndexes.getQuick(i);
                final int primaryIdx = TableReader.getPrimaryColumnIndex(base, colIdx);
                final MemoryR colMem = reader.getColumn(primaryIdx);
                if (!(colMem instanceof NullMemoryCMR)) {
                    final long top = reader.getColumnTop(base, colIdx);
                    if (top > sliceLo && top < sliceHi) {
                        sliceLo = top;
                    }
                }
            }
            if (sliceHi <= sliceLo) {
                continue;
            }
            boolean isSliceValid = true;
            for (int i = 0; i < colCount; i++) {
                final ColumnView view = batch.getColumn(i);
                if (!readColumns.contains(i)) {
                    view.ofUnread();
                    continue;
                }
                final int colIdx = columnIndexes.getQuick(i);
                final int primaryIdx = TableReader.getPrimaryColumnIndex(base, colIdx);
                final MemoryR colMem = reader.getColumn(primaryIdx);
                final int colType = metadata.getColumnType(i);
                final long top = colMem instanceof NullMemoryCMR
                        ? sliceHi
                        : reader.getColumnTop(base, colIdx);
                final long loAdj = sliceLo - top;
                final long hiAdj = sliceHi - top;
                if (hiAdj <= 0) {
                    view.ofAbsent();
                    continue;
                }
                final int sh = columnSizeShifts.getQuick(i);
                if (sh > -1) {
                    final long address = colMem.getPageAddress(0);
                    if (address == 0) {
                        isSliceValid = false;
                        break;
                    }
                    final long offset = loAdj << sh;
                    final long size = (hiAdj - loAdj) << sh;
                    final SymbolTable symbolTable = ColumnType.isSymbol(colType) ? openCursor.getSymbolTable(i) : null;
                    view.of(ColumnView.LAYOUT_FIXED, address + offset, size, 0, 0, symbolTable);
                    view.isNativePage = true;
                    view.mapIdentity(0, 1);
                } else {
                    final MemoryR auxCol = reader.getColumn(primaryIdx + 1);
                    if (auxCol instanceof NullMemoryCMR) {
                        view.ofAbsent();
                        continue;
                    }
                    final long auxAddress = auxCol.getPageAddress(0);
                    if (auxAddress == 0) {
                        isSliceValid = false;
                        break;
                    }
                    final ColumnTypeDriver driver = ColumnType.getDriver(colType);
                    final long auxOffsetLo = driver.getAuxVectorOffset(loAdj);
                    final long auxOffsetHi = driver.getAuxVectorOffset(hiAdj);
                    final long dataSize = driver.getDataVectorSizeAt(auxAddress, hiAdj - 1);
                    final long dataAddress = dataSize > 0 ? colMem.getPageAddress(0) : 0;
                    if (dataSize > 0 && dataAddress == 0) {
                        isSliceValid = false;
                        break;
                    }
                    view.of(ColumnView.layoutOf(colType, false), dataAddress, dataSize, auxAddress + auxOffsetLo, auxOffsetHi - auxOffsetLo, null);
                    view.isNativePage = true;
                    view.mapIdentity(0, 1);
                }
            }
            if (!isSliceValid) {
                continue;
            }
            final int rows = (int) (sliceHi - sliceLo);
            batch.setRowCount(rows);
            sampler.onSlice(batch);
            sampled += rows;
        }
        return sampled;
    }

    @FunctionalInterface
    public interface NativeSliceSampler {
        void onSlice(BatchView batch);
    }

    @Override
    public long getMaxTimestamp() {
        // the rows of a live view, and frames that something else opens, may be later than those of the table
        return frames != null || liveView != null ? Long.MAX_VALUE
                : MorselScan.maxTimestamp(pageFrameCursor.getTableReader(), pageFrameCursor.hasIntervalFilter() ? pageFrameCursor.getIntervals() : null);
    }

    @Override
    public long getMinTimestamp() {
        return frames != null || liveView != null ? Long.MIN_VALUE
                : MorselScan.minTimestamp(pageFrameCursor.getTableReader(), pageFrameCursor.hasIntervalFilter() ? pageFrameCursor.getIntervals() : null);
    }

    @Override
    public boolean canClaimAtOnce(MorselSource target) {
        if (index != null) {
            return false;
        }
        if (frameRow < frameRowHi && rowsLeft > 0) {
            return !isFrameDecoded || target.holdsFrame(frame, frameSerial);
        }
        if (canDeferSmallNativePartitions(target) && peekHasSmallNativePartition()) {
            return true;
        }
        return isAllLocalOpen && tailCursor == null && origPartitionFrameCursor == null && !openCursor.hasActivePushdownFilter();
    }

    @Override
    public boolean hasMappedPages() {
        return true;
    }

    /**
     * Whether the currently open cursor reads Parquet, catalog, delta, or non-table partitions that must not
     * execute inline on a network thread.
     */
    public boolean hasNonInlinePartitions() {
        if (openCursor instanceof ReadParquetPageFrameCursor || openCursor instanceof LiveViewPageFrameCursor) {
            return true;
        }
        if (openCursor instanceof TablePageFrameCursor tableCursor) {
            final TableReader reader = tableCursor.getTableReader();
            return reader == null
                    || reader.hasParquetPartitions()
                    || reader.hasCatalogPartitions()
                    || reader.hasAnyDelta();
        }
        return true;
    }

    /**
     * The frames of the execution in scan order, valid until {@link #release()}.
     */
    public PageFrameCursor getPageFrameCursor() {
        return openCursor;
    }

    @Override
    public @Nullable BufferOwner getExternalPages() {
        return openCursor instanceof ReadParquetPageFrameCursor pq ? pq.getMappedPages() : null;
    }

    @Override
    public @Nullable TableReaderSnapshot getSnapshot() {
        return liveView == null && !(openCursor instanceof LiveViewPageFrameCursor)
                && openCursor instanceof TablePageFrameCursor table && table.getTableReader() != null
                ? table.getTableReader().getSharedPartitions()
                : null;
    }

    /**
     * Serves rows {@code [lo, hi)} of a scan of frames, counted in scan order, until the next {@link #open}. Call it
     * before the first claim. No LIMIT counts them from the tail, as {@link #calculateSize()} counts every such scan.
     */
    @Override
    public boolean canCountRows() {
        return index == null
                || (!index.isLatest() && index.isPostingCountable() && !isUpdate && liveView == null && frames == null);
    }

    @Override
    public boolean canLimitRows() {
        return index == null && tailCursor == null;
    }

    @Override
    public void limitRows(long lo, long hi) {
        assert 0 <= lo && lo <= hi && frameSerial == 0 && index == null && tailCursor == null;
        rowLo = lo;
        rowHi = hi;
        rewind();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return openCursor.newSymbolTable(columnIndex);
    }

    @Override
    public MorselReader newReader(CairoConfiguration configuration, int batchRowCount, @Nullable BatchLatestPredicate predicate, boolean isFirst) {
        isFrameShared = batchRowCount != Integer.MAX_VALUE;
        return new MorselSource(configuration, this, batchRowCount, predicate, isFirst);
    }

    @Override
    public void open(SqlExecutionContext executionContext) throws SqlException {
        resetScanPrefilter();
        admittingClaimedRows = 0;
        isAllLocalOpen = false;
        isBriefDemand = false;
        isIndexOpen = false;
        clearTopKPruner();
        origPartitionFrameCursor = null;
        openContext = executionContext;
        runtimeFilters.resetForOpen(!isSamplingIndex);
        if (frames != null) {
            openCursor = frames.open(executionContext);
            if (index != null) {
                index.openBound(executionContext);
                isIndexOpen = true;
            }
        } else {
            if (pageFrameCursor == null) {
                pageFrameCursor = newPageCursor(isBackward, executionContext);
            }
            pageFrameCursor.setDynamicPushdownConditions(null, null);
            pageFrameCursor.setDynamicPageFilters(null, null, null, null);
            final AbstractPartitionFrameCursorFactory.Snapshot snapshot =
                    partitionFrames instanceof AbstractPartitionFrameCursorFactory factory ? factory.getSnapshot() : null;
            final boolean isFreshSnapshot = snapshot != null && !snapshot.isOpen();
            final TablePageFrameCursor tableCursor;
            try {
                tableCursor = openTableCursor(executionContext);
            } catch (QueryPendingException e) {
                // runtime intervals wait for WAL: keep their pending wait alive, but release any
                // freshly opened pre-wait snapshot so the retry reads post-wait data
                if (isFreshSnapshot) {
                    Misc.free(snapshot);
                }
                throw e;
            }
            openCursor = liveView != null ? routeLiveView(tableCursor, executionContext) : tableCursor;
            if (index != null) {
                if (hasRuntimeFilters() && !index.isLatest() && !isOpenWaiting && !isSamplingIndex) {
                    isIndexOpen = false;
                } else {
                    try {
                        if (isCountOnly && !index.isLatest() && !isSamplingIndex) {
                            index.openKeysOnly(tableCursor, executionContext);
                        } else {
                            index.open(tableCursor, executionContext);
                        }
                        isIndexOpen = true;
                    } catch (QueryPendingException e) {
                        // the open of the key sub-query waits: release the scan and any freshly
                        // opened pre-wait snapshot so the retry reads post-wait data
                        try {
                            releaseScan();
                        } finally {
                            if (isFreshSnapshot) {
                                Misc.free(snapshot);
                            }
                        }
                        throw e;
                    }
                }
            }
        }
        if (retainer != null) {
            retainer.bind(openCursor, metadata, executionContext);
        }
        final PlanAnalysis activeAnalysis = isSamplingIndex ? null : PlanAnalysis.of(executionContext);
        if (activeAnalysis != null) {
            analyzedBytesRead = 0;
            analyzedSkippedRowGroups = 0;
        }
        final long skippedPartitions = activeAnalysis != null
                && openCursor instanceof TablePageFrameCursor tableCursor && tableCursor.hasIntervalFilter()
                ? MorselScan.countPrunedPartitions(tableCursor.getTableReader(), tableCursor.getIntervals())
                : 0;
        beginAnalysis(activeAnalysis, skippedPartitions);
        resetBounds();
        frameSerial = 0;
        isSingleFrameBound = false;
        isAllLocalOpen = canClaimOpenLocalFrame();
        resetClaims();
    }

    /**
     * Opens the scan for a consumer that reads its page frames itself. They are those that the legacy engine cuts.
     */
    public void openFrames(SqlExecutionContext executionContext) throws SqlException {
        pageFrameCursor = Misc.free(pageFrameCursor);
        isFrameRead = true;
        open(executionContext);
    }

    @Override
    public long peekFirstTimestamp() {
        if (isPeekedEmpty) {
            return Numbers.LONG_NULL;
        }
        if (peekedFrame != null) {
            return peekedTimestamp;
        }
        if (hasRuntimeFilters() || isBackward || tailCursor != null || index != null || isUpdate || liveView != null || frames != null
                || rowLo != 0 || rowHi <= 0 || frameSerial != 0
                || openCursor == null || openCursor != pageFrameCursor
                || openCursor.hasActivePushdownFilter() || pageFrameCursor.hasCustomFrames()) {
            return Numbers.LONG_NULL;
        }
        final TableReader reader = pageFrameCursor.getTableReader();
        if (reader == null || reader.hasAnyDelta() || reader.hasCatalogPartitions()) {
            return Numbers.LONG_NULL;
        }
        final int tableTsIdx = reader.getMetadata().getTimestampIndex();
        if (tableTsIdx < 0 || reader.size() <= 0) {
            return Numbers.LONG_NULL;
        }
        final boolean hasIntervalFilter = pageFrameCursor.hasIntervalFilter();
        final LongList intervals = hasIntervalFilter ? pageFrameCursor.getIntervals() : null;
        final long tier1 = peekFirstTimestampTier1(reader, hasIntervalFilter, intervals);
        if (tier1 != Numbers.LONG_NULL || isPeekedEmpty) {
            return tier1;
        }
        // Tier 2: O(log N) first-frame peek for mid-table interval filters (or PARTITION BY NONE where minTimestamp is
        // unset in _txn); stash the frame so morsel 0 reuses it with zero repeated work.
        PageFrame next;
        while ((next = openCursor.next()) != null) {
            if (next.getPartitionHi() > next.getPartitionLo()) {
                break;
            }
        }
        if (next == null) {
            isPeekedEmpty = true;
            return Numbers.LONG_NULL;
        }
        peekedFrame = next;
        if (next.getPartitionFrameState() == 0 && next.isExactRowCount() && !next.isSkipSkeleton()) {
            if (next.getFormat() == PartitionFormat.NATIVE) {
                final int tsCol = columnIndexes.indexOf(tableTsIdx, 0, columnIndexes.size());
                if (tsCol >= 0) {
                    final long addr = next.getPageAddress(tsCol);
                    if (addr != 0 && next.getPageSize(tsCol) >= Long.BYTES) {
                        peekedTimestamp = Unsafe.getLong(addr);
                        return peekedTimestamp;
                    }
                }
            } else if (next.getFormat() == PartitionFormat.PARQUET
                    && next.getParquetRowGroupLo() == 0
                    && next.getParquetRowGroupHi() > 0
                    && next.getParquetDecoder() instanceof ParquetPartitionDecoder decoder) {
                final int tsCol = decoder.metadata().getDesignatedTimestampColumnIndex();
                final int rg = next.getParquetRowGroup();
                if (tsCol >= 0 && rg >= 0 && rg < decoder.metadata().getRowGroupCount()
                        && ColumnType.setDesignatedTimestampBit(decoder.metadata().getColumnType(tsCol), false)
                        == reader.getMetadata().getColumnType(tableTsIdx)) {
                    final long rgMin = decoder.rowGroupMinTimestamp(rg, tsCol);
                    if (rgMin != Numbers.LONG_NULL
                            && (!pageFrameCursor.hasIntervalFilter()
                            || (intervals != null && MorselScan.intervalsContainMin(intervals, rgMin)))) {
                        peekedTimestamp = rgMin;
                        return peekedTimestamp;
                    }
                }
            }
        }
        return Numbers.LONG_NULL;
    }

    @Override
    public void release() {
        final TablePageFrameCursor tail = tailCursor;
        tailCursor = null;
        if (analysis != null && tail != null) {
            analyzedSkippedRowGroups += tail.getSkippedRowGroups();
        }
        try {
            releaseScan();
        } catch (Throwable th) {
            Misc.free(tail, th);
            throw th;
        }
        Misc.free(tail);
        if (isFrameRead) {
            isFrameRead = false;
            pageFrameCursor = Misc.free(pageFrameCursor);
        }
    }

    /**
     * Gives the scan's rows the ids {@code rowIds}, which a consumer reads besides those of the retainer: the frame row
     * ids by which a sort breaks ties and an aggregate orders first and last values, or the ordinals of a filtered live
     * view, see {@link #rowIds()}.
     */
    public void requestRowIds(RowIds rowIds) {
        assert !isUpdate && rowIds != RowIds.TABLE;
        requestedRowIds = rowIds;
    }

    /**
     * Has the scan refuse to serve its tail, see {@link #openTail}, as the order of its frame row ids is that of its own
     * direction.
     */
    void fixEnd() {
        isEndFixed = true;
    }

    /**
     * Keeps the rows of the scan for a consumer that names them by frame row id and publishes the {@code columns} of
     * them later, see {@link ScanRows#ScanRows}; the scan records its frames for it. A scan keeps the rows of one
     * consumer, so a second consumer that asks fails: the planner shares the rows of one consumer or retains none.
     */
    @Override
    public ScanRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, Publishing publishing) {
        return retain(new ScanRows(this, columns, earlyColumns, null, publishing, false, null));
    }

    @Override
    public ScanRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, Publishing publishing, @Nullable IntHashSet toldColumns) {
        return retain(new ScanRows(this, columns, earlyColumns, null, publishing, false, toldColumns));
    }

    @Override
    public ScanRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, @Nullable IntHashSet decidedEarlyColumns,
                               Publishing publishing, @Nullable IntHashSet toldColumns) {
        return retain(new ScanRows(this, columns, earlyColumns, decidedEarlyColumns, publishing, false, toldColumns));
    }

    @Override
    public boolean supportsComputedColumns() {
        return true;
    }

    /**
     * The scan itself, whose rows a consumer retains by their frame row ids, see {@link #retainRows}, unless they are
     * the rows of an UPDATE, which no consumer retains, or an index that covers the columns reads their values.
     */
    @Override
    public @Nullable RowRetention rowRetention() {
        return getCoveringMapping() == null && !isUpdate ? this : null;
    }

    /**
     * Keeps the rows an index read defers over Parquet partitions for the fetch that reads them in key order, see
     * {@link ScanRows#isIndexRowsDeferred()}. Fails as {@link #retainRows} does.
     */
    ScanRows retainIndexRows() {
        assert index != null;
        return retain(new ScanRows(this, null, null, null, Publishing.ANY_ORDER, true, null));
    }

    /**
     * The ids the rows of the open scan carry, see {@link BatchView#getRowId}.
     */
    @Override
    public RowIds rowIds() {
        if (isUpdate) {
            return RowIds.TABLE;
        }
        return retainer != null && retainer.isRecording() ? RowIds.FRAME : requestedRowIds;
    }

    /**
     * The columns of a decoded frame the scan decodes first, see {@link ScanRows#getEarlyColumns()}, or null for every
     * column.
     */
    @Override
    public @Nullable IntHashSet earlyColumns() {
        return retainer != null ? retainer.getEarlyColumns() : null;
    }

    @Override
    public @Nullable IntHashSet decidedEarlyColumns() {
        return retainer != null ? retainer.getDecidedEarlyColumns() : null;
    }

    long getIndexFirstNLimit() {
        return index != null && isIndexOpen ? index.getFirstNLimit() : -1;
    }

    long getIndexRowBound() {
        return index != null && isIndexOpen ? index.getRowBound() : -1;
    }

    /**
     * Whether the open scan is an index read that publishes the frame row ids of the rows it selects in a decoded frame
     * rather than their values, see {@link ScanRows#isIndexRowsDeferred()}.
     */
    @Override
    public boolean isIndexRowsDeferred() {
        return retainer != null && retainer.isIndexRowsDeferred();
    }

    private ScanRows retain(ScanRows rows) {
        if (retainer != null) {
            Misc.free(rows);
            throw new IllegalStateException("table scan rows are retained already");
        }
        assert !isUpdate;
        retainer = rows;
        return rows;
    }

    private void releaseScan() {
        if (analysis != null) {
            final long skippedRgs = analyzedSkippedRowGroups + (openCursor != null ? openCursor.getSkippedRowGroups() : 0);
            recordFrameAnalysis(analysis, "mmap", analyzedBytesRead, skippedRgs);
            if (index != null && isIndexOpen) {
                analysis.recordAdaptiveIndexReason(this, index.frameScanReason());
            }
            analysis = null;
        }
        if (retainer != null) {
            retainer.unbind();
        }
        coveredReader = null;
        frame = null;
        atomicFrameCache.clear();
        atomicFrameNext = 0;
        isSingleFrameBound = false;
        clearPeeked();
        if (index != null) {
            index.release();
        }
        isAllLocalOpen = false;
        isBriefDemand = false;
        isIndexOpen = false;
        resetScanPrefilter();
        admittingClaimedRows = 0;
        clearTopKPruner();
        resetPrefetchState();
        resetKeyOrderState(true);
        Throwable failure = null;
        if (origPartitionFrameCursor != null && pageFrameCursor != null) {
            pageFrameCursor.swapPartitionFrameCursor(origPartitionFrameCursor);
            origPartitionFrameCursor = null;
        }
        if (dynamicIntervalCursor != null) {
            dynamicIntervalCursor.detach();
        }
        if (pageFrameCursor != null) {
            pageFrameCursor.setDynamicPushdownConditions(null, null);
            pageFrameCursor.setDynamicPageFilters(null, null, null, null);
        }
        if (openCursor instanceof ReadParquetPageFrameCursor pqCursor) {
            pqCursor.setDynamicPushdownConditions(null, null);
            pqCursor.setDynamicPageFilters(null, null, null, null);
        }
        runtimeFilters.clearApplied();
        openContext = null;
        if (openCursor != null) {
            final PageFrameCursor cursor = openCursor;
            openCursor = null;
            try {
                if (frames != null) {
                    frames.release();
                } else {
                    cursor.close();
                }
            } catch (Throwable th) {
                failure = th;
            }
        }
        if (partitionFrames instanceof IntervalPartitionFrameCursorFactory intervalFrames && intervalFrames.getIntervalModel() != null) {
            try {
                intervalFrames.getIntervalModel().cursorClosed();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return index != null || openCursor.hasActivePushdownFilter() ? -1 : openCursor.intervalSize();
    }

    /**
     * The rows of the scan when its snapshot tells them without counting, as legacy's cursor reports a size, or -1.
     */
    @Override
    public long reportedSize() {
        return index != null || hasRuntimeFilters() || openCursor.hasActivePushdownFilter() ? -1 : openCursor.size();
    }

    @Override
    public long rowBound() {
        final long intervalBound = openCursor.intervalSize();
        if (index != null) {
            final long bound = index.getRowBound();
            if (bound >= 0) {
                return intervalBound >= 0 ? Math.min(bound, intervalBound) : bound;
            }
            if (index.isLatest()) {
                final long keys = index.getKeyCount();
                return intervalBound >= 0 ? Math.min(keys, intervalBound) : keys;
            }
        }
        return intervalBound;
    }

    @Override
    public boolean hasIntervals() {
        return (openCursor instanceof TablePageFrameCursor tc && tc.hasIntervalFilter())
                || partitionFrames instanceof IntervalPartitionFrameCursorFactory;
    }

    @Override
    public long estimateRows() {
        // with the rows that a filter may prune, as a scan of explicit reads has it
        final long size = openCursor.intervalSize();
        final long rows = index != null && size > 0 ? index.estimateRows(size) : size;
        return rows < 0 ? -1 : limit(rows);
    }

    /**
     * The rows of the scan, counted without reading them, as legacy's cursor calculates its size. Call it before the
     * first claim.
     */
    @Override
    public long calculateSize() {
        assert frameSerial == 0;
        if (hasRuntimeFilters()) {
            return -1;
        }
        if (peekedFrame != null || isPeekedEmpty) {
            openCursor.toTop();
            clearPeeked();
        }
        if (openCursor.hasActivePushdownFilter()) {
            return -1;
        }
        if (index != null) {
            return calculateIndexedSize();
        }
        final long size = openCursor.intervalSize();
        if (size > -1) {
            return size;
        }
        counter.clear();
        openCursor.calculateSize(counter);
        openCursor.toTop();
        return counter.get();
    }

    private long calculateIndexedSize() {
        if (index.isLatest() || !index.isPostingCountable() || isUpdate || liveView != null || frames != null
                || openCursor != pageFrameCursor || tailCursor != null) {
            return -1;
        }
        if (!isIndexOpen) {
            if (openContext == null) {
                return -1;
            }
            openDeferredIndexKeysOnly(pageFrameCursor);
        }
        if (index.isEmpty()) {
            return 0;
        }
        return index.calculateSize(pageFrameCursor, openContext != null ? openContext.getCircuitBreaker() : null);
    }

    /**
     * The keys whose latest rows the open scan reads from its index, which end the scan once each has one, or -1 for any other
     * scan.
     */
    public long latestKeyCount() {
        return index != null && index.isLatest() ? index.getKeyCount() : -1;
    }

    public long claimedScanRows() {
        return rowHi - rowsLeft - skipLeft;
    }

    @Override
    public ColumnMapping getColumnMapping() {
        return openCursor.getColumnMapping();
    }

    @Override
    public boolean isBriefScan() {
        return isBriefDemand || (rowHi - rowLo) <= MORSEL_ROW_LIMIT;
    }

    @Override
    public int prefetchLookaheadRgs() {
        if (!isBriefScan()) {
            return MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS;
        }
        final int claimed = claimedParquetRgs;
        if (claimed <= 1) {
            return 0;
        }
        if (claimed == 2) {
            return 1;
        }
        if (claimed <= 4) {
            return 2;
        }
        if (claimed <= 8) {
            return 4;
        }
        return MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS;
    }

    @Override
    public long prefetchLookaheadBudgetBytes() {
        if (!isBriefScan()) {
            return MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES;
        }
        final int claimed = claimedParquetRgs;
        if (claimed <= 1) {
            return 0L;
        }
        if (claimed == 2) {
            return 8L << 20;
        }
        if (claimed <= 4) {
            return 16L << 20;
        }
        if (claimed <= 8) {
            return 32L << 20;
        }
        return MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES;
    }

    public void setBriefDemand(boolean isBrief) {
        isBriefDemand = isBrief;
    }

    @Override
    public synchronized void setTopKPruner(long orderBy, int scanColumn, int scanColumnType) {
        lastTopKSkippedPartition = -1;
        lastTopKSkippedRowGroup = -1;
        super.setTopKPruner(orderBy, scanColumn, scanColumnType);
    }

    @Override
    public synchronized void clearTopKPruner() {
        super.clearTopKPruner();
        lastTopKSkippedPartition = -1;
        lastTopKSkippedRowGroup = -1;
    }

    @Override
    public boolean isExternal() {
        return openCursor.isExternal();
    }

    /**
     * Whether an index selects the rows of the scan, whose count is then unknown.
     */
    @Override
    public boolean isIndexed() {
        return index != null;
    }

    public @Nullable String sampleIndex(SqlExecutionContext context) throws SqlException {
        assert index != null;
        isSamplingIndex = true;
        try {
            open(context);
            return index.frameScanReason();
        } finally {
            isSamplingIndex = false;
            release();
        }
    }

    @Override
    public boolean isUsingIndex() {
        return index != null && index.isIndexRead();
    }

    @Override
    public boolean supportsFilteredRewind() {
        return partitionFrames != null && liveView == null && !isUpdate && (index == null || !index.isLatest());
    }

    /**
     * Whether an index read delivers the rows of each key after all rows of the one before.
     */
    public boolean isKeyByKey() {
        return index != null && index.isKeyOrder();
    }

    @Override
    public long fallingRowIdBits() {
        return isRowBackward() ? ~FLIPPED_FRAMES : 0L;
    }

    /**
     * Whether a morsel delivers its rows from the last to the first: an index reads the rows of a frame in the
     * direction of the index, whatever order the frames come in.
     */
    @Override
    public boolean isRowBackward() {
        return index != null ? index.isRowBackward() : isBackward;
    }

    /**
     * Hands the next morsel, of {@code maxRows} rows at most, to {@code target}, reading the next frame from the snapshot
     * when the current one is used up; false when the scan has no more rows. The frame stays valid while its morsels are
     * claimed, because only a claim moves the snapshot to the next frame. A latest read ends once it has found every key.
     */
    @Override
    public boolean nextMorsel(MorselSource target, int maxRows) {
        if (index != null && !isIndexOpen && pageFrameCursor != null && openContext != null) {
            openDeferredIndex(pageFrameCursor);
        }
        if (index != null && isIndexOpen && !index.isCountRowsDone() && pageFrameCursor != null && openContext != null) {
            try {
                index.finishCountRows(pageFrameCursor, openContext);
            } catch (SqlException e) {
                throw CairoException.nonCritical().put(e.getFlyweightMessage());
            }
        }
        if (rowsLeft == 0 || index != null && index.isComplete()) {
            return false;
        }
        if (keyOrderState == KEY_ORDER_UNINIT && isKeyOrderDeferredEligible()) {
            initKeyOrderFrames((TablePageFrameCursor) openCursor);
        }
        if (keyOrderState == KEY_ORDER_ACTIVE) {
            return claimKeyOrderDeferredRows(target, maxRows);
        }
        final boolean isSmallNativeFastPath = frameRow == frameRowHi
                && canDeferSmallNativePartitions(target)
                && peekHasSmallNativePartition();
        if (isSmallNativeFastPath && tryClaimDeferredNativePartitions(target, maxRows)) {
            return true;
        }
        boolean isFreshFrame = false;
        while (frameRow == frameRowHi) {
            if (!nextFrame()) {
                return false;
            }
            isFreshFrame = true;
        }
        final boolean isDeltaCovered = index != null && index.isDeltaCoveredFrame();
        final boolean isCoveredFrame = coveredReader != null || isDeltaCovered;
        final boolean isAdmittingSlice = isSinkAdmitting
                && !target.isWholeFrameRequired()
                && index == null
                && tailCursor == null
                && admittingClaimedRows < ADMITTING_PARQUET_SLICE_LIMIT;
        final boolean isWholeFrame = target.isWholeFrameRequired() || isDeltaCovered || index != null && index.isLatest()
                || !isCoveredFrame && isFrameDecoded && !isAdmittingSlice;
        final long rowLimit = isAdmittingSlice
                ? Math.min(maxRows, 4L * target.getBatchRows())
                : index == null ? maxRows : index.rowLimit(coveredReader == null ? maxRows : index.coveredRowLimit(maxRows, target.getBatchRows()));
        final boolean isTail = isRowBackward() != (tailCursor != null);
        final int lo;
        final int hi;
        if (isTail) {
            lo = (int) Math.max(isWholeFrame ? frameRow : Math.max(frameRow, frameRowHi - rowLimit), frameRowHi - rowsLeft);
            hi = frameRowHi;
        } else {
            lo = frameRow;
            hi = (int) Math.min(isWholeFrame ? frameRowHi : Math.min(frameRowHi, (long) frameRow + rowLimit), frameRow + rowsLeft);
        }
        assert lo < hi;
        final @Nullable MmapPrefetchCoordinator prefetchCoord = isFrameDecoded && !isCoveredFrame
                ? resolveMmapPrefetchCoordinator(frame, target, isFreshFrame && !isAllLocalOpen && !isSmallNativeFastPath)
                : null;
        target.claim(frame, frameSerial, isFrameDecoded, lo, hi, !isTail && requestedRowIds == RowIds.ORDINAL ? claimedScanRows() - lo : -1, prefetchCoord, isCoveredFrame);
        final boolean hasMoreKeyUnits = index != null
                && index.claim(frame, target, coveredReader, rowIds() == RowIds.FRAME && (coveredReader != null || !isFrameDecoded), maxRows);
        if (analysis != null) {
            if (isCoveredFrame) {
                hasAnalyzedClaim = true;
            } else if (index == null || !index.isLatest()) {
                countAnalyzedMorselBytes(frame, isFrameDecoded, lo, hi);
            } else if (frameSerial != analyzedLastFrameSerial) {
                analyzedLastFrameSerial = frameSerial;
                countAnalyzedMorselBytes(frame, isFrameDecoded, lo, hi);
            }
        }
        if (hasMoreKeyUnits) {
            if (isDeltaCovered && index.isLatest()) {
                assert retainer == null;
                frameSerial++;
            }
            // the next morsel reads the same rows
            return true;
        }
        rowsLeft -= hi - lo;
        if (isAdmittingSlice) {
            admittingClaimedRows += hi - lo;
        }
        if (isTail) {
            frameRowHi = lo;
        } else {
            frameRow = hi;
        }
        return true;
    }

    @Nullable AtomicFrameSlice tryPublishAtomicFrame(MorselSource target, int maxRows, int baseOrdinal) {
        if (frame == null || isFrameDecoded || isSinkAdmitting || index != null || tailCursor != null || analysis != null
                || retainer != null || target.isWholeFrameRequired() || maxRows <= 0) {
            return null;
        }
        final int remaining = frameRowHi - frameRow;
        if (remaining <= 0 || rowsLeft <= 0) {
            return null;
        }
        final long avail = Math.min(remaining, rowsLeft);
        if (avail < (long) maxRows * 2L) {
            return null;
        }
        final int sliceCount = (int) ((avail + maxRows - 1) / maxRows);
        final boolean isTail = isRowBackward();
        final int baseLo;
        final int sliceFrameHi;
        final long baseScanOffset;
        if (isTail) {
            baseLo = frameRowHi - (int) avail;
            sliceFrameHi = frameRowHi;
            baseScanOffset = -1;
            frameRowHi = baseLo;
        } else {
            baseLo = frameRow;
            sliceFrameHi = frameRow + (int) avail;
            baseScanOffset = requestedRowIds == RowIds.ORDINAL ? claimedScanRows() - baseLo : -1;
            frameRow = sliceFrameHi;
        }
        rowsLeft -= avail;
        final AtomicFrameSlice slice;
        final int idx = atomicFrameNext++;
        if (idx < atomicFrameCache.size()) {
            slice = atomicFrameCache.getQuick(idx);
        } else {
            slice = new AtomicFrameSlice(metadata);
            atomicFrameCache.add(slice);
        }
        slice.init(this, frame, frameSerial, baseLo, sliceFrameHi, isTail, maxRows, sliceCount, baseOrdinal, baseScanOffset);
        return slice;
    }

    void setHasFixedMorsels() {
        hasFixedMorsels = true;
    }

    void unclaimAtomicFrame(int unconsumedRows, boolean isTail) {
        assert unconsumedRows > 0;
        rowsLeft += unconsumedRows;
        if (isTail) {
            frameRowHi += unconsumedRows;
        } else {
            frameRow -= unconsumedRows;
        }
    }

    private boolean canDeferSmallNativePartitions(MorselSource target) {
        if (isSinkAdmitting || skipLeft > 0 || hasFixedMorsels || isUpdate || index != null || tailCursor != null
                || liveView != null || retainer != null || analysis != null
                || isBriefScan() || target.isWholeFrameRequired() || rowIds() == RowIds.FRAME
                || peekedFrame != null || isPeekedEmpty) {
            return false;
        }
        if (!(openCursor instanceof TablePageFrameCursor tableCursor) || tableCursor.isExternal()) {
            return false;
        }
        final PartitionFrameCursor partCursor = tableCursor.getWholePartitionCursorAtBoundary();
        if (partCursor == null) {
            return false;
        }
        final TableReader reader = tableCursor.getTableReader();
        return reader != null && reader.hasSharedPartitions() && !reader.hasAnyDelta()
                && reader.getPartitionCount() >= COALESCE_MIN_PARTITIONS
                && partCursor.getRemainingWholePartitionCount() >= 2;
    }

    private boolean peekHasSmallNativePartition() {
        final TablePageFrameCursor tableCursor = (TablePageFrameCursor) openCursor;
        final PartitionFrameCursor partCursor = tableCursor.getWholePartitionCursorAtBoundary();
        if (partCursor == null) {
            return false;
        }
        final TableReader reader = tableCursor.getTableReader();
        final long maxSmallPartRows = Math.min(BatchRuntime.LONG_BATCH_ROW_COUNT, tableCursor.getPageFrameMaxRows());
        final int p = partCursor.peekNextWholePartitionIndex();
        if (p < 0) {
            return false;
        }
        final long partRows = reader.getPartitionRowCountFromMetadata(p);
        return partRows >= 1
                && !reader.getTxFile().isPartitionParquet(p)
                && !reader.getTxFile().isPartitionComposite(p)
                && partRows <= maxSmallPartRows;
    }

    private boolean tryClaimDeferredNativePartitions(MorselSource target, int maxRows) {
        final TablePageFrameCursor tableCursor = (TablePageFrameCursor) openCursor;
        final PartitionFrameCursor partCursor = tableCursor.getWholePartitionCursorAtBoundary();
        if (partCursor == null) {
            return false;
        }
        final TableReader reader = tableCursor.getTableReader();
        final long maxSmallPartRows = Math.min(BatchRuntime.LONG_BATCH_ROW_COUNT, tableCursor.getPageFrameMaxRows());
        final int remainingParts = partCursor.getRemainingWholePartitionCount();
        final int maxCoalesceParts = Math.min(COALESCE_MAX_PARTITIONS, Math.max(2, remainingParts / COALESCE_TARGET_MORSELS));
        int coalesced = 0;
        int totalRows = 0;
        while (coalesced < maxCoalesceParts && rowsLeft > 0) {
            final int p = partCursor.peekNextWholePartitionIndex();
            if (p < 0) {
                break;
            }
            final long partRows = reader.getPartitionRowCountFromMetadata(p);
            if (partRows < 1) {
                partCursor.advanceWholePartitionIndex(p, 0);
                continue;
            }
            if (partRows > maxSmallPartRows || reader.getTxFile().isPartitionParquet(p) || reader.getTxFile().isPartitionComposite(p)) {
                break;
            }
            if (skipLeft >= partRows) {
                skipLeft -= partRows;
                partCursor.advanceWholePartitionIndex(p, partRows);
                continue;
            }
            final long avail = partRows - skipLeft;
            final long take = Math.min(avail, rowsLeft);
            if (take > maxRows || (coalesced > 0 && totalRows + take > maxRows)) {
                break;
            }
            final long lo;
            final long hi;
            if (isBackward) {
                hi = partRows - skipLeft;
                lo = hi - take;
            } else {
                lo = skipLeft;
                hi = lo + take;
            }
            skipLeft = 0;
            partCursor.advanceWholePartitionIndex(p, partRows);
            if (coalesced == 0) {
                target.beginCoalescedPartitions(reader, columnIndexes, columnSizeShifts, isBackward);
            }
            final long scanOffset = !isBackward && requestedRowIds == RowIds.ORDINAL ? claimedScanRows() - lo : -1;
            frameSerial++;
            target.addCoalescedPartition(p, lo, hi, frameSerial, scanOffset);
            rowsLeft -= take;
            totalRows += (int) take;
            coalesced++;
        }
        if (coalesced > 0) {
            target.finishCoalescedPartitions();
            return true;
        }
        return false;
    }

    /**
     * See {@link IndexScan#trackListedKeys}.
     */
    public IntList trackListedKeys() {
        assert index != null;
        return index.trackListedKeys();
    }

    public boolean isListedLatestOrder() {
        return index != null && index.isListedLatestOrder();
    }

    /**
     * The original cursor keeps its symbol tables while this cursor visits the same snapshot's frames from the other end,
     * and gives them their ids from there.
     */
    @Override
    public boolean openTail(SqlExecutionContext context) throws SqlException {
        if (hasRuntimeFilters() || !(partitionFrames instanceof AbstractPartitionFrameCursorFactory factory) || factory.getSnapshot() == null
                || liveView != null || isUpdate || isEndFixed || requestedRowIds == RowIds.ORDINAL || rowLo != 0 || rowHi != Long.MAX_VALUE
                || partitionFrames.isNonDeterministic() || openCursor.hasActivePushdownFilter()) {
            return false;
        }
        if (index != null) {
            if (!isTailSnapshotRequired || !isIndexOpen || !index.canOpenTail(isBackward)) {
                return false;
            }
            final TableReader r = pageFrameCursor != null ? pageFrameCursor.getTableReader() : null;
            if (r != null && r.hasAnyDelta()) {
                return false;
            }
        }
        assert frameSerial == 0 && tailCursor == null;
        if (index != null) {
            index.resetPartitionState();
        }
        tailCursor = newPageCursor(!isBackward, context);
        try {
            applyCoveringCursorMode(tailCursor);
            tailCursor.of(context, partitionFrames.getCursor(context, columnIndexes,
                    isBackward ? PartitionFrameCursorFactory.ORDER_ASC : PartitionFrameCursorFactory.ORDER_DESC));
        } catch (Throwable th) {
            Misc.free(tailCursor, th);
            tailCursor = null;
            throw th;
        }
        return true;
    }

    private void applyCoveringCursorMode(TablePageFrameCursor cursor) {
        if (isDeferBaseColumns) {
            cursor.setDeferNativeColumnAddresses(true);
        }
    }

    private TablePageFrameCursor newPageCursor(boolean backward, SqlExecutionContext context) {
        // rows of equal keys go by frame row ids, so the frames are those that the legacy engine cuts for its workers
        final int executionDrivers = BatchRuntime.executionDriverCount(context);
        final boolean isRowIdOrderSensitive = requestedRowIds == RowIds.FRAME;
        final int workerCount = isFrameSplitFixed ? 1
                : isRowIdOrderSensitive ? Math.min(context.getSharedQueryWorkerCount(), executionDrivers) : executionDrivers;
        // drivers that share the rows of a frame wait for each other where one opens the next. A row group is cut for them all
        // the same, as each decodes its own pages
        final int nativeWorkerCount = isFrameShared && !isFrameRead && !isRowIdOrderSensitive && index == null ? 1 : workerCount;
        return backward
                ? new BwdTableReaderPageFrameCursor(columnIndexes, columnSizeShifts, partitionFrames.getPushdownFilterConditions(), workerCount, nativeWorkerCount, isRowIdOrderSensitive)
                : new FwdTableReaderPageFrameCursor(columnIndexes, columnSizeShifts, partitionFrames.getPushdownFilterConditions(), workerCount, nativeWorkerCount);
    }

    private void openDeferredIndex(TablePageFrameCursor tableCursor) {
        try {
            index.open(tableCursor, openContext);
            isIndexOpen = true;
            rowsLeft = index.isEmpty() ? 0 : rowHi - rowLo;
        } catch (SqlException e) {
            throw CairoException.nonCritical().put(e.getFlyweightMessage());
        }
    }

    private void openDeferredIndexKeysOnly(TablePageFrameCursor tableCursor) {
        try {
            index.openKeysOnly(tableCursor, openContext);
            isIndexOpen = true;
            rowsLeft = index.isEmpty() ? 0 : rowHi - rowLo;
        } catch (SqlException e) {
            throw CairoException.nonCritical().put(e.getFlyweightMessage());
        }
    }

    private TablePageFrameCursor openTableCursor(SqlExecutionContext executionContext) throws SqlException {
        try {
            applyCoveringCursorMode(pageFrameCursor);
            return pageFrameCursor.of(executionContext, partitionFrames.getCursor(executionContext, columnIndexes,
                    isBackward ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC));
        } catch (Throwable th) {
            Misc.free(pageFrameCursor, th);
            throw th;
        }
    }

    /**
     * The frames of the live view: the table's frames and those of the view's pinned in-memory slot, or the table's
     * alone when the slot cannot serve the read. A slot newer than the table snapshot opens the snapshot again, a
     * bounded number of times.
     */
    private PageFrameCursor routeLiveView(TablePageFrameCursor tableCursor, SqlExecutionContext executionContext) throws SqlException {
        if (partitionFrames instanceof AbstractPartitionFrameCursorFactory factory && factory.getSnapshot() instanceof LiveViewRouting.Snapshot snapshot) {
            return snapshot.routeFrames(executionContext, tableCursor, isBackward, metadata);
        }
        final LiveViewInstance instance = executionContext.getCairoEngine().getLiveViewRegistry().getViewInstance(liveView.getTableName());
        if (instance == null) {
            return tableCursor;
        }
        for (int attempt = 0; ; attempt++) {
            final PageFrameCursor routed = LiveViewRouting.routeFrames(executionContext, tableCursor, isBackward, instance, metadata,
                    attempt >= LiveViewRouting.MAX_STALE_DISK_RETRIES);
            if (routed != null) {
                return routed;
            }
            tableCursor = openTableCursor(executionContext);
        }
    }

    /**
     * Borrows the only frame of a small table until the scan closes, or returns null where the table has several, such
     * as those that a column top or a configured frame split makes, and leaves the frames to the drivers.
     */
    public @Nullable PageFrame trySingleFrame() {
        assert frameSerial == 0;
        if (peekedFrame != null || isPeekedEmpty) {
            openCursor.toTop();
            clearPeeked();
        }
        if (rowLo != 0 || rowHi != Long.MAX_VALUE) {
            return null;
        }
        final long size = openCursor.hasActivePushdownFilter() ? -1 : openCursor.intervalSize();
        final boolean isIntervalScan = partitionFrames instanceof IntervalPartitionFrameCursorFactory;
        if (size > 0 && size <= BatchRuntime.BATCH_ROW_COUNT
                && (isIntervalScan || (pageFrameCursor.getTableReader().getPartitionCount() == 1
                && !pageFrameCursor.getTableReader().hasParquetPartitions()))) {
            final PageFrame next = openCursor.next();
            if (next != null && next.getFormat() == PartitionFormat.NATIVE && next.getPartitionHi() - next.getPartitionLo() == size) {
                if (retainer != null) {
                    retainer.add(0, next);
                }
                isSingleFrameBound = true;
                return next;
            }
            openCursor.toTop();
        }
        return null;
    }

    public boolean canReadSingleFrame() {
        return !hasRuntimeFilters()
                && (partitionFrames instanceof FullPartitionFrameCursorFactory || partitionFrames instanceof IntervalPartitionFrameCursorFactory)
                && !partitionFrames.isNonDeterministic()
                && liveView == null && !isBackward && index == null && !isUpdate;
    }

    /**
     * Reads exact column statistics across all Parquet row groups directly from metadata without
     * decoding column data chunks, handling both {@code FORMAT PARQUET} tables (via {@code _pm})
     * and mapped {@code read_parquet()} cursors. Returns false so the caller falls back to normal
     * batch execution if any guard or exactness invariant is not met.
     */
    @Override
    public boolean tryReadParquetColumnStats(
            ParquetStatsRequest request,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        if (hasRuntimeFilters() || tailCursor != null || index != null || isUpdate || liveView != null
                || rowLo != 0 || rowHi != Long.MAX_VALUE || frameSerial != 0 || peekedFrame != null
                || openCursor == null || openCursor.hasActivePushdownFilter()) {
            return false;
        }
        circuitBreaker.statefulThrowExceptionIfTripped();
        if (openCursor instanceof ReadParquetPageFrameCursor rpCursor) {
            final long totalRows = rpCursor.size();
            if (totalRows < 0 || !request.verifyScanColumns(metadata)) {
                return false;
            }
            if (totalRows == 0) {
                request.setEmptyResult();
                return true;
            }
            try {
                final PageFrame firstFrame = rpCursor.next();
                if (firstFrame == null || !(firstFrame.getParquetDecoder() instanceof ParquetFileDecoder decoder)) {
                    return false;
                }
                return request.readFromFileDecoder(decoder, rpCursor.getColumnMapping(), metadata, tracker);
            } finally {
                rpCursor.toTop();
            }
        }
        if (frames != null || openCursor != pageFrameCursor
                || pageFrameCursor.hasIntervalFilter() || pageFrameCursor.hasCustomFrames()) {
            return false;
        }
        final TableReader reader = pageFrameCursor.getTableReader();
        if (reader == null || reader.hasAnyDelta() || reader.hasCatalogPartitions()) {
            return false;
        }
        final long totalRows = pageFrameCursor.size();
        if (totalRows < 0) {
            return false;
        }
        final int partCount = reader.getPartitionCount();
        final TxReader txFile = reader.getTxFile();
        long partitionRowsSum = 0;
        for (int p = 0; p < partCount; p++) {
            if ((p & 1023) == 0) {
                circuitBreaker.statefulThrowExceptionIfTripped();
            }
            final long partRows = txFile.getPartitionSize(p);
            if (partRows < 0) {
                return false;
            }
            if (partRows > 0) {
                if (reader.getPartitionFormatFromMetadata(p) != PartitionFormat.PARQUET) {
                    return false;
                }
                final long next = partitionRowsSum + partRows;
                if (next < partitionRowsSum) {
                    return false;
                }
                partitionRowsSum = next;
            }
        }
        if (partitionRowsSum != totalRows) {
            return false;
        }
        if (!request.verifyTableColumns(reader.getMetadata(), columnIndexes)) {
            return false;
        }
        if (totalRows == 0) {
            request.setEmptyResult();
            return true;
        }
        for (int p = 0; p < partCount; p++) {
            circuitBreaker.statefulThrowExceptionIfTripped();
            final long partRows = txFile.getPartitionSize(p);
            if (partRows == 0) {
                continue;
            }
            final long openedRows = reader.openPartition(p);
            if (openedRows != partRows) {
                return false;
            }
            final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(p);
            if (decoder == null) {
                return false;
            }
            if (!request.foldPartitionMeta(decoder.metadata(), reader.getMetadata(), columnIndexes, partRows)) {
                return false;
            }
        }
        return request.getTotalRows() == totalRows;
    }

    /**
     * Reads exact row count and designated-timestamp endpoints directly from the table or interval frames without
     * scanning interior rows. Writes {@code [rowCount, minTs, maxTs, isBackward ? 1 : 0]} into {@code out} when
     * direct access succeeds, or returns false so the caller falls back to batch execution.
     */
    public boolean tryReadTimestampEndpoints(
            long[] out,
            ParquetSliceScratch sliceScratch,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        if (hasRuntimeFilters() || tailCursor != null || index != null || isUpdate || liveView != null || frames != null
                || rowLo != 0 || rowHi != Long.MAX_VALUE || frameSerial != 0 || peekedFrame != null
                || openCursor == null || openCursor != pageFrameCursor
                || openCursor.hasActivePushdownFilter() || pageFrameCursor.hasCustomFrames()) {
            return false;
        }
        final TableReader reader = pageFrameCursor.getTableReader();
        if (reader == null || reader.hasAnyDelta() || reader.hasCatalogPartitions()) {
            return false;
        }
        final int tableTsIdx = reader.getMetadata().getTimestampIndex();
        if (tableTsIdx < 0) {
            return false;
        }
        final int tsType = reader.getMetadata().getColumnType(tableTsIdx);
        if (!pageFrameCursor.hasIntervalFilter()) {
            return tryReadUnfilteredTimestampEndpoints(reader, tableTsIdx, tsType, out, circuitBreaker);
        }
        if (isSingleFrameBound) {
            return false;
        }
        final int frameTsCol = columnIndexes.indexOf(tableTsIdx, 0, columnIndexes.size());
        if (frameTsCol < 0) {
            return false;
        }
        return tryReadIntervalTimestampEndpoints(frameTsCol, tsType, out, sliceScratch, circuitBreaker, tracker);
    }

    private static long readPartitionTimestampEndpoint(TableReader reader, int partitionIndex, int tableTsIdx, int tsType, boolean isLast) {
        final byte format = reader.getPartitionFormatFromMetadata(partitionIndex);
        if (format == PartitionFormat.NATIVE) {
            if (reader.getTxFile().isPartitionComposite(partitionIndex)) {
                return Numbers.LONG_NULL;
            }
            final long partRows = reader.openPartition(partitionIndex);
            if (partRows <= 0) {
                return Numbers.LONG_NULL;
            }
            final int base = reader.getColumnBase(partitionIndex);
            if (reader.getColumnTop(base, tableTsIdx) != 0) {
                return Numbers.LONG_NULL;
            }
            final MemoryR col = reader.getColumn(TableReader.getPrimaryColumnIndex(base, tableTsIdx));
            final long row = isLast ? partRows - 1 : 0;
            return col.getLong(row << 3);
        }
        if (format == PartitionFormat.PARQUET) {
            final long partRows = reader.openPartition(partitionIndex);
            if (partRows <= 0) {
                return Numbers.LONG_NULL;
            }
            final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(partitionIndex);
            if (decoder == null) {
                return Numbers.LONG_NULL;
            }
            final ParquetMetaFileReader meta = decoder.metadata();
            final int parquetTsIdx = meta.getDesignatedTimestampColumnIndex();
            final int rgCount = meta.getRowGroupCount();
            if (parquetTsIdx < 0 || rgCount <= 0
                    || ColumnType.setDesignatedTimestampBit(meta.getColumnType(parquetTsIdx), false) != tsType) {
                return Numbers.LONG_NULL;
            }
            return isLast
                    ? decoder.rowGroupMaxTimestamp(rgCount - 1, parquetTsIdx)
                    : decoder.rowGroupMinTimestamp(0, parquetTsIdx);
        }
        return Numbers.LONG_NULL;
    }

    private boolean tryReadUnfilteredTimestampEndpoints(
            TableReader reader,
            int tableTsIdx,
            int tsType,
            long[] out,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final long totalRows = pageFrameCursor.size();
        if (totalRows < 0) {
            return false;
        }
        final int partCount = reader.getPartitionCount();
        final TxReader txFile = reader.getTxFile();
        long partitionRowsSum = 0;
        int pFirst = -1;
        int pLast = -1;
        for (int p = 0; p < partCount; p++) {
            if ((p & 1023) == 0) {
                circuitBreaker.statefulThrowExceptionIfTripped();
            }
            final long partRows = txFile.getPartitionSize(p);
            if (partRows < 0) {
                return false;
            }
            if (partRows > 0) {
                if (pFirst < 0) {
                    pFirst = p;
                }
                pLast = p;
                final long next = partitionRowsSum + partRows;
                if (next < partitionRowsSum) {
                    return false;
                }
                partitionRowsSum = next;
            }
        }
        // Fall back to scanning all partitions when _txn rowCount disagrees with attached partition
        // sizes (for example after TableWriter.repairDataGaps detects a missing interior partition).
        if (partitionRowsSum != totalRows) {
            return false;
        }
        if (totalRows == 0) {
            out[0] = 0;
            out[1] = Numbers.LONG_NULL;
            out[2] = Numbers.LONG_NULL;
            out[3] = isBackward ? 1L : 0L;
            return true;
        }
        if (pFirst < 0 || pLast < 0) {
            return false;
        }
        final long minTs = readPartitionTimestampEndpoint(reader, pFirst, tableTsIdx, tsType, false);
        final long maxTs = readPartitionTimestampEndpoint(reader, pLast, tableTsIdx, tsType, true);
        if (minTs == Numbers.LONG_NULL || maxTs == Numbers.LONG_NULL || minTs > maxTs) {
            return false;
        }
        out[0] = totalRows;
        out[1] = minTs;
        out[2] = maxTs;
        out[3] = isBackward ? 1L : 0L;
        return true;
    }

    private boolean tryReadIntervalTimestampEndpoints(
            int frameTsCol,
            int tsType,
            long[] out,
            ParquetSliceScratch sliceScratch,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        long totalRows = 0;
        long minTs = Long.MAX_VALUE;
        long maxTs = Long.MIN_VALUE;
        boolean hasRows = false;
        int framesSeen = 0;
        pageFrameCursor.toTop();
        try {
            PageFrame frame;
            while ((frame = pageFrameCursor.next()) != null) {
                if ((++framesSeen & 1023) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTripped();
                }
                if (frame.getPartitionFrameState() != 0 || !frame.isExactRowCount() || frame.isSkipSkeleton()) {
                    return false;
                }
                final long rows = frame.getPartitionHi() - frame.getPartitionLo();
                if (rows <= 0) {
                    continue;
                }
                final long loVal;
                final long hiVal;
                final byte format = frame.getFormat();
                if (format == PartitionFormat.NATIVE) {
                    final long addr = frame.getPageAddress(frameTsCol);
                    if (addr == 0 || frame.getPageSize(frameTsCol) < rows * Long.BYTES) {
                        return false;
                    }
                    loVal = Unsafe.getLong(addr);
                    hiVal = Unsafe.getLong(addr + ((rows - 1) << 3));
                } else if (format == PartitionFormat.PARQUET
                        && frame.getParquetDecoder() instanceof ParquetPartitionDecoder decoder) {
                    final ParquetMetaFileReader meta = decoder.metadata();
                    final int parquetTsIdx = meta.getDesignatedTimestampColumnIndex();
                    final int rg = frame.getParquetRowGroup();
                    if (parquetTsIdx < 0 || rg < 0 || rg >= meta.getRowGroupCount()
                            || ColumnType.setDesignatedTimestampBit(meta.getColumnType(parquetTsIdx), false) != tsType) {
                        return false;
                    }
                    final int rgLo = frame.getParquetRowGroupLo();
                    final int rgHi = frame.getParquetRowGroupHi();
                    final long rgSize = meta.getRowGroupSize(rg);
                    if (rgLo == 0 && rgHi == rgSize) {
                        loVal = decoder.rowGroupMinTimestamp(rg, parquetTsIdx);
                        hiVal = decoder.rowGroupMaxTimestamp(rg, parquetTsIdx);
                    } else if (rgLo >= 0 && rgHi > rgLo && rgHi <= rgSize) {
                        final DirectIntList colIds = sliceScratch.prepareColIds(parquetTsIdx, tsType, tracker);
                        final RowGroupBuffers buffers = sliceScratch.buffers(tracker);
                        decoder.decodeRowGroup(buffers, colIds, rg, rgLo, rgLo + 1);
                        loVal = Unsafe.getLong(buffers.getChunkDataPtr(0));
                        if (rgHi - rgLo == 1) {
                            hiVal = loVal;
                        } else {
                            decoder.decodeRowGroup(buffers, colIds, rg, rgHi - 1, rgHi);
                            hiVal = Unsafe.getLong(buffers.getChunkDataPtr(0));
                        }
                    } else {
                        return false;
                    }
                } else {
                    return false;
                }
                if (loVal == Numbers.LONG_NULL || hiVal == Numbers.LONG_NULL || loVal > hiVal) {
                    return false;
                }
                if (!hasRows) {
                    minTs = loVal;
                    maxTs = hiVal;
                    hasRows = true;
                } else {
                    if (loVal < minTs) {
                        minTs = loVal;
                    }
                    if (hiVal > maxTs) {
                        maxTs = hiVal;
                    }
                }
                totalRows += rows;
            }
        } finally {
            pageFrameCursor.toTop();
        }
        out[0] = totalRows;
        out[1] = hasRows ? minTs : Numbers.LONG_NULL;
        out[2] = hasRows ? maxTs : Numbers.LONG_NULL;
        out[3] = isBackward ? 1L : 0L;
        return true;
    }

    /**
     * Reusable native scratch allocated lazily only when an interval endpoint scan slices a Parquet row group.
     */
    public static final class ParquetSliceScratch implements QuietCloseable {
        private @Nullable MemoryTracker boundTracker;
        private @Nullable RowGroupBuffers buffers;
        private @Nullable DirectIntList colIds;

        @Override
        public void close() {
            buffers = Misc.free(buffers);
            colIds = Misc.free(colIds);
            boundTracker = null;
        }

        public void release() {
            close();
        }

        RowGroupBuffers buffers(@Nullable MemoryTracker tracker) {
            bindTracker(tracker);
            if (buffers == null) {
                buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            }
            buffers.setMemoryTracker(tracker);
            buffers.reopen();
            return buffers;
        }

        DirectIntList prepareColIds(int parquetColIndex, int columnType, @Nullable MemoryTracker tracker) {
            bindTracker(tracker);
            if (colIds == null) {
                colIds = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT, true);
            }
            colIds.setMemoryTracker(tracker);
            colIds.reopen();
            colIds.clear();
            colIds.add(parquetColIndex);
            colIds.add(columnType);
            return colIds;
        }

        private void bindTracker(@Nullable MemoryTracker tracker) {
            if (boundTracker != tracker) {
                if (buffers != null) {
                    buffers.close();
                }
                if (colIds != null) {
                    colIds.close();
                }
                boundTracker = tracker;
            }
        }
    }

    private boolean canClaimOpenLocalFrame() {
        if (index != null || frames != null || liveView != null || retainer != null) {
            return false;
        }
        if (!(openCursor instanceof TablePageFrameCursor table) || table.isExternal() || table.hasActivePushdownFilter()) {
            return false;
        }
        final TableReader reader = table.getTableReader();
        if (reader == null || !reader.hasAllLocalPartitionsOpen()) {
            return false;
        }
        if (reader.hasAllNativePartitionsAndActiveColumnsOpen()) {
            return true;
        }
        // Keep Parquet claims outside synchronized(MorselScheduler) when interval filters can run
        // ParquetTimestampFinder.decodeTimestamps() or when unfiltered intra-RG slicing can parse
        // Thrift footers / PageIndex.
        if (table.hasIntervalFilter()) {
            return false;
        }
        return !ParquetFilterState.canActivateUnfilteredMmapSlicing(reader, table.getSharedQueryWorkerCount());
    }

    private void clearPeeked() {
        peekedFrame = null;
        isPeekedEmpty = false;
        peekedTimestamp = Numbers.LONG_NULL;
    }

    private boolean nextFrame() {
        while (true) {
            final PageFrame next;
            if (tailCursor != null) {
                next = tailCursor.next();
            } else if (isPeekedEmpty) {
                return false;
            } else if (peekedFrame != null) {
                next = peekedFrame;
                peekedFrame = null;
                peekedTimestamp = Numbers.LONG_NULL;
            } else {
                next = skipLeft > 0 && !openCursor.hasActivePushdownFilter() ? openCursor.next(skipLeft) : openCursor.next();
            }
            if (next == null) {
                if (index != null && index.nextKey()) {
                    if (analysis != null) {
                        analyzedSkippedRowGroups += openCursor.getSkippedRowGroups();
                        analyzedLastParquetPartition = -1;
                        analyzedLastParquetRowGroup = -1;
                        analyzedLastFrameSerial = -1;
                    }
                    openCursor.toTop();
                    frameSerial = 0;
                    continue;
                }
                return false;
            }
            final long rowCount = next.getPartitionHi() - next.getPartitionLo();
            if (skipLeft >= rowCount) {
                skipLeft -= rowCount;
                continue;
            }
            if (topKOrderBy != 0 && next.getFormat() == PartitionFormat.PARQUET && canSkipByTopKBar(next)) {
                continue;
            }
            frame = next;
            boolean hasRows = true;
            if (index != null) {
                final PageFrameCursor activeCursor = tailCursor != null ? tailCursor : openCursor;
                hasRows = index.openFrame(next, activeCursor instanceof TablePageFrameCursor table
                        ? table.getTableReader().getPartitionRowCount(next.getPartitionIndex()) : rowCount);
                coveredReader = index.coveringReader(next);
                if (next.getFormat() == PartitionFormat.NATIVE
                        && activeCursor instanceof TablePageFrameCursor table
                        && ((hasRows && coveredReader == null && !index.isDeltaCoveredFrame())
                        || (retainer != null && retainer.isRecording()))) {
                    table.ensureNativeColumnAddresses();
                }
            }
            if (retainer != null) {
                retainer.add(frameSerial, next);
            }
            frameSerial++;
            if (!hasRows) {
                continue;
            }
            isFrameDecoded = next.getFormat() == PartitionFormat.PARQUET;
            if (analysis != null) {
                if (isFrameDecoded) {
                    hasAnalyzedParquet = true;
                } else {
                    hasAnalyzedNative = true;
                }
            }
            // the skipped rows come first in scan order: the last rows of a frame read backward
            frameRow = isBackward ? 0 : (int) skipLeft;
            frameRowHi = (int) (isBackward ? rowCount - skipLeft : rowCount);
            skipLeft = 0;
            return true;
        }
    }

    private void resetClaims() {
        atomicFrameNext = 0;
        coveredReader = null;
        frame = null;
        isSingleFrameBound = false;
        clearPeeked();
        frameRow = frameRowHi = 0;
        resetCommonState(index != null && isIndexOpen && index.isEmpty() ? 0 : rowHi - rowLo);
        analyzedLastParquetPartition = -1;
        analyzedLastParquetRowGroup = -1;
        analyzedLastFrameSerial = -1;
        lastTopKSkippedPartition = -1;
        lastTopKSkippedRowGroup = -1;
        resetPrefetchState();
        resetKeyOrderState(false);
    }

    private boolean isKeyOrderDeferredEligible() {
        return index != null
                && index.isKeyOrder()
                && index.isIndexRead()
                && !index.isEmpty()
                && isIndexRowsDeferred()
                && index.getKeyCount() > 1
                && index.getCoveringMapping() == null
                && isBackward == index.isRowBackward()
                && tailCursor == null
                && skipLeft == 0
                && topKOrderBy == 0
                && peekedFrame == null
                && !isPeekedEmpty
                && openCursor instanceof TablePageFrameCursor;
    }

    private void initKeyOrderFrames(TablePageFrameCursor tableCursor) {
        final SqlExecutionCircuitBreaker circuitBreaker = openContext != null ? openContext.getCircuitBreaker() : null;
        final MemoryTracker tracker = openContext != null ? openContext.getMemoryTracker() : null;
        if (keyOrderFrameBounds == null) {
            keyOrderFrameBounds = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
        }
        keyOrderFrameBounds.setMemoryTracker(tracker);
        keyOrderFrameBounds.reopen();
        keyOrderFrameBounds.clear();
        keyOrderRunReaders.clear();
        keyOrderRunFrameRanges.clear();
        keyOrderRunRowBounds.clear();
        keyOrderRunNullFlags.clear();
        keyOrderAnalyzedFrameBytes.clear();
        keyOrderAnalyzedParquetKeys.clear();
        if (keyOrderCountedParquetGroups != null) {
            keyOrderCountedParquetGroups.clear();
        }
        int currentPartition = -1;
        int runFrameStart = 0;
        long runMinRow = Long.MAX_VALUE;
        long runMaxRow = Long.MIN_VALUE;
        long prevLo = 0;
        long prevHi = 0;
        int serial = 0;
        final boolean isDesc = index.isRowBackward();
        boolean isAborted = false;
        boolean seenParquet = false;
        boolean seenNative = false;
        while (true) {
            if ((serial & 255) == 0 && circuitBreaker != null) {
                circuitBreaker.statefulThrowExceptionIfTripped();
            }
            final PageFrame next = openCursor.next();
            if (next == null) {
                break;
            }
            final long frameLo = next.getIndexRowLo();
            final long frameHi = next.getIndexRowHi();
            if (frameLo >= frameHi) {
                continue;
            }
            if (next.getPartitionFrameState() != 0 || !next.isExactRowCount() || next.isSkipSkeleton()) {
                isAborted = true;
                break;
            }
            final int partition = next.getPartitionIndex();
            if (partition != currentPartition) {
                if (currentPartition != -1) {
                    keyOrderRunFrameRanges.add(runFrameStart);
                    keyOrderRunFrameRanges.add(serial);
                    keyOrderRunRowBounds.add(runMinRow);
                    keyOrderRunRowBounds.add(runMaxRow);
                }
                final IndexReader reader = index.indexReaderForFrame(next);
                final boolean isNullReader = reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader;
                final boolean isDirectReader = isNullReader
                        || reader instanceof AbstractBitmapIndexReader
                        || reader.unwrapBasePostingReader() != null;
                if (!isDirectReader) {
                    isAborted = true;
                    break;
                }
                keyOrderRunReaders.add(reader);
                keyOrderRunNullFlags.add(isNullReader ? 1 : 0);
                currentPartition = partition;
                runFrameStart = serial;
                runMinRow = frameLo;
                runMaxRow = frameHi - 1;
            } else {
                if ((!isDesc && frameLo < prevHi) || (isDesc && frameHi > prevLo)) {
                    isAborted = true;
                    break;
                }
                final long gap = isDesc ? prevLo - frameHi : frameLo - prevHi;
                if (gap >= KEY_ORDER_MAX_GAP_ROWS) {
                    keyOrderRunFrameRanges.add(runFrameStart);
                    keyOrderRunFrameRanges.add(serial);
                    keyOrderRunRowBounds.add(runMinRow);
                    keyOrderRunRowBounds.add(runMaxRow);
                    keyOrderRunReaders.add(keyOrderRunReaders.getLast());
                    keyOrderRunNullFlags.add(keyOrderRunNullFlags.getLast());
                    runFrameStart = serial;
                    runMinRow = frameLo;
                    runMaxRow = frameHi - 1;
                } else {
                    if (frameLo < runMinRow) {
                        runMinRow = frameLo;
                    }
                    if (frameHi - 1 > runMaxRow) {
                        runMaxRow = frameHi - 1;
                    }
                }
            }
            prevLo = frameLo;
            prevHi = frameHi;
            if (next.getFormat() == PartitionFormat.NATIVE) {
                tableCursor.ensureNativeColumnAddresses();
            }
            keyOrderFrameBounds.add(frameLo);
            keyOrderFrameBounds.add(frameHi);
            assert retainer != null;
            retainer.add(serial, next);
            if (analysis != null) {
                final boolean isParquet = next.getFormat() == PartitionFormat.PARQUET;
                if (isParquet) {
                    seenParquet = true;
                    keyOrderAnalyzedParquetKeys.add((((long) partition) << 32) | (next.getParquetRowGroup() & 0xFFFF_FFFFL));
                } else {
                    seenNative = true;
                    keyOrderAnalyzedParquetKeys.add(-1L);
                }
                keyOrderAnalyzedFrameBytes.add(computeAnalyzedMorselBytes(next, isParquet, 0, (int) (frameHi - frameLo)));
            }
            serial++;
        }
        if (isAborted) {
            keyOrderRunReaders.clear();
            keyOrderRunFrameRanges.clear();
            keyOrderRunRowBounds.clear();
            keyOrderRunNullFlags.clear();
            keyOrderAnalyzedFrameBytes.clear();
            keyOrderAnalyzedParquetKeys.clear();
            if (keyOrderCountedParquetGroups != null) {
                keyOrderCountedParquetGroups.clear();
            }
            keyOrderFrameBounds.close();
            openCursor.toTop();
            frameSerial = 0;
            keyOrderState = KEY_ORDER_DISABLED;
            return;
        }
        if (analysis != null) {
            hasAnalyzedParquet |= seenParquet;
            hasAnalyzedNative |= seenNative;
        }
        if (currentPartition != -1) {
            keyOrderRunFrameRanges.add(runFrameStart);
            keyOrderRunFrameRanges.add(serial);
            keyOrderRunRowBounds.add(runMinRow);
            keyOrderRunRowBounds.add(runMaxRow);
        }
        assert retainer != null;
        retainer.markAllIndexRowsDeferred();
        frameSerial = serial;
        keyOrderState = KEY_ORDER_ACTIVE;
        keyOrderKeyIdx = 0;
        keyOrderRunIdx = 0;
        keyOrderFrameHint = 0;
        keyOrderNullFrameIdx = -1;
        keyOrderNullRow = 0;
    }

    private boolean claimKeyOrderDeferredRows(MorselSource target, int maxRows) {
        final DirectIntList keys = index.getKeys();
        final int keyCount = (int) keys.size();
        final int runCount = keyOrderRunReaders.size();
        if (keyOrderKeyIdx >= keyCount || runCount == 0 || rowsLeft <= 0) {
            return false;
        }
        final int limit = (int) Math.min(Math.min(Math.max(maxRows, 1), (long) BatchRuntime.BATCH_ROW_COUNT * 2L), rowsLeft);
        final boolean isDesc = index.isRowBackward();
        final SqlExecutionCircuitBreaker circuitBreaker = openContext != null ? openContext.getCircuitBreaker() : null;
        final DirectLongList out = target.beginDeferredIndexRows();
        int probes = 0;
        try {
            while (out.size() < limit && keyOrderKeyIdx < keyCount) {
                if (keyOrderRunIdx >= runCount) {
                    keyOrderKeyIdx++;
                    keyOrderRunIdx = 0;
                    if (keyOrderKeyIdx >= keyCount) {
                        break;
                    }
                }
                if ((++probes & 255) == 0 && circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTripped();
                }
                final int key = keys.get(keyOrderKeyIdx);
                final int runRangeIdx = keyOrderRunIdx * 2;
                final int runFrameLo = keyOrderRunFrameRanges.getQuick(runRangeIdx);
                final int runFrameHi = keyOrderRunFrameRanges.getQuick(runRangeIdx + 1);
                if (keyOrderRunNullFlags.getQuick(keyOrderRunIdx) != 0) {
                    if (key != 0) {
                        keyOrderRunIdx++;
                        continue;
                    }
                    if (keyOrderNullFrameIdx < 0) {
                        keyOrderNullFrameIdx = runFrameLo;
                        final long fLo = keyOrderFrameBounds.get((long) runFrameLo * 2L);
                        final long fHi = keyOrderFrameBounds.get((long) runFrameLo * 2L + 1L);
                        keyOrderNullRow = isDesc ? (int) (fHi - fLo) - 1 : 0;
                    }
                    while (out.size() < limit && keyOrderNullFrameIdx < runFrameHi) {
                        final long fLo = keyOrderFrameBounds.get((long) keyOrderNullFrameIdx * 2L);
                        final int len = (int) (keyOrderFrameBounds.get((long) keyOrderNullFrameIdx * 2L + 1L) - fLo);
                        final long rowIdBase = Rows.toRowID(keyOrderNullFrameIdx + 1, 0);
                        if (!isDesc) {
                            final int take = Math.min(len - keyOrderNullRow, limit - (int) out.size());
                            if (take > 0 && analysis != null) {
                                recordKeyOrderAnalyzedFrame(keyOrderNullFrameIdx);
                            }
                            for (int i = 0; i < take; i++) {
                                out.add(rowIdBase + (keyOrderNullRow + i));
                            }
                            keyOrderNullRow += take;
                            if (keyOrderNullRow >= len) {
                                keyOrderNullFrameIdx++;
                                keyOrderNullRow = 0;
                            }
                        } else {
                            final int take = Math.min(keyOrderNullRow + 1, limit - (int) out.size());
                            if (take > 0 && analysis != null) {
                                recordKeyOrderAnalyzedFrame(keyOrderNullFrameIdx);
                            }
                            for (int i = 0; i < take; i++) {
                                out.add(rowIdBase + (keyOrderNullRow - i));
                            }
                            keyOrderNullRow -= take;
                            if (keyOrderNullRow < 0) {
                                keyOrderNullFrameIdx++;
                                if (keyOrderNullFrameIdx < runFrameHi) {
                                    final long nextLo = keyOrderFrameBounds.get((long) keyOrderNullFrameIdx * 2L);
                                    final long nextHi = keyOrderFrameBounds.get((long) keyOrderNullFrameIdx * 2L + 1L);
                                    keyOrderNullRow = (int) (nextHi - nextLo) - 1;
                                }
                            }
                        }
                    }
                    if (keyOrderNullFrameIdx >= runFrameHi) {
                        keyOrderNullFrameIdx = -1;
                        keyOrderNullRow = 0;
                        keyOrderRunIdx++;
                    }
                    continue;
                }
                final long runMinRow = keyOrderRunRowBounds.getQuick(runRangeIdx);
                final long runMaxRow = keyOrderRunRowBounds.getQuick(runRangeIdx + 1);
                if (keyOrderRowCursor == null) {
                    keyOrderRowCursor = keyOrderRunReaders.getQuick(keyOrderRunIdx).getCursor(key, runMinRow, runMaxRow);
                    keyOrderFrameHint = runFrameLo;
                }
                boolean isRunExhausted = false;
                while (out.size() < limit) {
                    if (!keyOrderRowCursor.hasNext()) {
                        isRunExhausted = true;
                        break;
                    }
                    final long absRow = runMinRow + keyOrderRowCursor.next();
                    final int frameIdx = findKeyOrderFrame(absRow, keyOrderFrameHint, runFrameHi, isDesc);
                    if (frameIdx == -2) {
                        isRunExhausted = true;
                        break;
                    }
                    if (frameIdx >= 0) {
                        if (analysis != null) {
                            recordKeyOrderAnalyzedFrame(frameIdx);
                        }
                        final long frameLo = keyOrderFrameBounds.get((long) frameIdx * 2L);
                        out.add(Rows.toRowID(frameIdx + 1, (int) (absRow - frameLo)));
                    } else if ((++probes & 255) == 0 && circuitBreaker != null) {
                        circuitBreaker.statefulThrowExceptionIfTripped();
                    }
                }
                if (isRunExhausted) {
                    keyOrderRowCursor = Misc.free(keyOrderRowCursor);
                    keyOrderRunIdx++;
                }
            }
        } catch (Throwable th) {
            keyOrderRowCursor = Misc.free(keyOrderRowCursor);
            target.abortDeferredIndexRows();
            throw th;
        }
        final long emitted = out.size();
        if (emitted == 0) {
            target.abortDeferredIndexRows();
            return false;
        }
        if (analysis != null) {
            hasAnalyzedClaim = true;
        }
        rowsLeft -= emitted;
        target.finishDeferredIndexRows();
        return true;
    }

    /**
     * Locates the frame index in {@code [lo, hi)} containing {@code absRow}, updating {@link #keyOrderFrameHint}.
     * Returns the matching frame index, {@code -1} if {@code absRow} falls in a gap between non-contiguous frames,
     * or {@code -2} if {@code absRow} lies strictly past all remaining frames in the run.
     */
    private int findKeyOrderFrame(long absRow, int lo, int hi, boolean isDesc) {
        final DirectLongList bounds = keyOrderFrameBounds;
        assert bounds != null && lo < hi;
        if (!isDesc) {
            final long lo0 = bounds.get((long) lo * 2L);
            final long hi0 = bounds.get((long) lo * 2L + 1L);
            if (absRow < lo0) {
                return -1;
            }
            if (absRow < hi0) {
                return lo;
            }
            final int next = lo + 1;
            if (next >= hi) {
                return -2;
            }
            final long lo1 = bounds.get((long) next * 2L);
            final long hi1 = bounds.get((long) next * 2L + 1L);
            if (absRow < lo1) {
                keyOrderFrameHint = next;
                return -1;
            }
            if (absRow < hi1) {
                keyOrderFrameHint = next;
                return next;
            }
            if (absRow >= bounds.get((long) (hi - 1) * 2L + 1L)) {
                return -2;
            }
            int l = next + 1;
            int r = hi - 1;
            while (l < r) {
                final int mid = (l + r) >>> 1;
                if (bounds.get((long) mid * 2L + 1L) <= absRow) {
                    l = mid + 1;
                } else {
                    r = mid;
                }
            }
            keyOrderFrameHint = l;
            return absRow >= bounds.get((long) l * 2L) ? l : -1;
        } else {
            final long lo0 = bounds.get((long) lo * 2L);
            final long hi0 = bounds.get((long) lo * 2L + 1L);
            if (absRow >= hi0) {
                return -1;
            }
            if (absRow >= lo0) {
                return lo;
            }
            final int next = lo + 1;
            if (next >= hi) {
                return -2;
            }
            final long lo1 = bounds.get((long) next * 2L);
            final long hi1 = bounds.get((long) next * 2L + 1L);
            if (absRow >= hi1) {
                keyOrderFrameHint = next;
                return -1;
            }
            if (absRow >= lo1) {
                keyOrderFrameHint = next;
                return next;
            }
            if (absRow < bounds.get((long) (hi - 1) * 2L)) {
                return -2;
            }
            int l = next + 1;
            int r = hi - 1;
            while (l < r) {
                final int mid = (l + r) >>> 1;
                if (bounds.get((long) mid * 2L) > absRow) {
                    l = mid + 1;
                } else {
                    r = mid;
                }
            }
            keyOrderFrameHint = l;
            return absRow < bounds.get((long) l * 2L + 1L) ? l : -1;
        }
    }

    private void resetKeyOrderState(boolean releaseMemory) {
        keyOrderRowCursor = Misc.free(keyOrderRowCursor);
        keyOrderState = KEY_ORDER_UNINIT;
        keyOrderKeyIdx = 0;
        keyOrderRunIdx = 0;
        keyOrderFrameHint = 0;
        keyOrderNullFrameIdx = -1;
        keyOrderNullRow = 0;
        keyOrderRunReaders.clear();
        keyOrderRunFrameRanges.clear();
        keyOrderRunRowBounds.clear();
        keyOrderRunNullFlags.clear();
        keyOrderAnalyzedFrameBytes.clear();
        keyOrderAnalyzedParquetKeys.clear();
        if (keyOrderCountedParquetGroups != null) {
            keyOrderCountedParquetGroups.clear();
        }
        if (keyOrderFrameBounds != null) {
            if (releaseMemory) {
                keyOrderFrameBounds.close();
                keyOrderFrameBounds.setMemoryTracker(null);
            } else {
                keyOrderFrameBounds.clear();
            }
        }
    }

    private MmapPrefetchCoordinator allocatePrefetchCoordinator() {
        activePrefetchCoordIdx++;
        if (activePrefetchCoordIdx < prefetchCoordinators.size()) {
            return prefetchCoordinators.getQuick(activePrefetchCoordIdx);
        }
        final MmapPrefetchCoordinator coord = new MmapPrefetchCoordinator();
        prefetchCoordinators.add(coord);
        return coord;
    }

    private void clearPendingPrefetch() {
        pendingPrefetchCoord = null;
        pendingPrefetchDecoder = null;
        pendingPrefetchFileAddr = 0;
        pendingPrefetchPartition = -1;
        isPendingPrefetchPhase2Done = false;
        pendingPrefetchRgsScratch.clear();
    }

    private void resetPrefetchState() {
        activePrefetchCoordinator = null;
        activePrefetchCoordIdx = -1;
        activePrefetchFileAddr = 0;
        activePrefetchPartition = -1;
        activePrefetchPartitionRgCount = 0;
        hasDenseSparsePrefetch = false;
        denseSparseColumnIds.clear();
        initialPrefetchRgsScratch.clear();
        lastCrossPartitionPrefetched = -1;
        clearPendingPrefetch();
        if (prefetchCoordinators.size() > 64) {
            prefetchCoordinators.clear();
        }
        if (prefetchColumnsScratch != null) {
            prefetchColumnsScratch.close();
        }
        claimedParquetRgs = 0;
        lastClaimedPrefetchPartition = -1;
        lastClaimedPrefetchRg = -1;
    }

    private @Nullable MmapPrefetchCoordinator resolveMmapPrefetchCoordinator(
            PageFrame parquetFrame,
            MorselSource target,
            boolean isAllowColdOpen
    ) {
        final int rg = parquetFrame.getParquetRowGroup();
        final ParquetDecoder decoder = parquetFrame.getParquetDecoder();
        if (rg < 0 || decoder == null || !decoder.isMmapBacked()) {
            return null;
        }
        final int partIdx = parquetFrame.getPartitionIndex();
        if (partIdx != lastClaimedPrefetchPartition || rg != lastClaimedPrefetchRg) {
            lastClaimedPrefetchPartition = partIdx;
            lastClaimedPrefetchRg = rg;
            claimedParquetRgs++;
        }
        final long fileAddr = decoder.getFileAddr();
        final int lookaheadRgs = prefetchLookaheadRgs();
        final long budgetBytes = prefetchLookaheadBudgetBytes();
        final boolean isBackward = isRowBackward() != (tailCursor != null);
        boolean isNewCoordinator = false;
        boolean isAdoptedCoordinator = false;
        if (activePrefetchCoordinator == null || partIdx != activePrefetchPartition || fileAddr != activePrefetchFileAddr) {
            if (activePrefetchCoordinator != null) {
                if (activePrefetchCoordinator.hasTriggeredSparseLookahead()) {
                    hasDenseSparsePrefetch = true;
                    activePrefetchCoordinator.copyDenseSparseColumnIds(denseSparseColumnIds);
                } else if (activePrefetchPartitionRgCount >= 3) {
                    hasDenseSparsePrefetch = false;
                    denseSparseColumnIds.clear();
                }
            }
            if (pendingPrefetchCoord != null
                    && partIdx == pendingPrefetchPartition
                    && fileAddr == pendingPrefetchFileAddr) {
                activePrefetchCoordinator = pendingPrefetchCoord;
                clearPendingPrefetch();
                activePrefetchCoordinator.setWarmSparseStart(hasDenseSparsePrefetch);
                GLOBAL_CROSS_PARTITION_ADOPTED_COORDINATORS.incrementAndGet();
                isAdoptedCoordinator = true;
            } else {
                final MmapPrefetchCoordinator coord;
                if (pendingPrefetchCoord != null) {
                    // Unused speculative coordinator whose partition was skipped: safe to reuse since no worker saw it.
                    coord = pendingPrefetchCoord;
                    clearPendingPrefetch();
                } else {
                    coord = allocatePrefetchCoordinator();
                }
                coord.reset(decoder.getRowGroupCount(), isBackward, hasDenseSparsePrefetch);
                activePrefetchCoordinator = coord;
            }
            activePrefetchPartition = partIdx;
            activePrefetchFileAddr = fileAddr;
            activePrefetchPartitionRgCount = decoder.getRowGroupCount();
            isNewCoordinator = true;
        }
        activePrefetchCoordinator.setLookahead(lookaheadRgs, budgetBytes);
        if (isNewCoordinator) {
            prefetchInitialPartitionColumns(decoder, target, activePrefetchCoordinator, rg, lookaheadRgs, budgetBytes, isBackward, isAdoptedCoordinator);
        }
        maybePrefetchNextPartition(partIdx, rg, decoder.getRowGroupCount(), isBackward, target, lookaheadRgs, budgetBytes, isAllowColdOpen);
        return activePrefetchCoordinator;
    }

    private void maybePrefetchNextPartition(
            int partIdx,
            int rg,
            int rgCount,
            boolean isBackward,
            MorselSource target,
            int lookaheadRgs,
            long budgetBytes,
            boolean isAllowColdOpen
    ) {
        if (lookaheadRgs <= 0 || budgetBytes <= 0L || rgCount <= 0
                || coveredReader != null || isIndexRowsDeferred() || target.chunks != null
                || index != null || tailCursor != null || topKOrderBy != 0
                || rowHi != Long.MAX_VALUE || skipLeft > 0 || isBriefScan() || isSinkAdmitting) {
            return;
        }
        final SqlExecutionCircuitBreaker circuitBreaker = openContext != null ? openContext.getCircuitBreaker() : null;
        if (circuitBreaker != null && circuitBreaker.checkIfTripped()) {
            return;
        }
        if (!(openCursor instanceof TablePageFrameCursor table) || table.isExternal()) {
            return;
        }
        final TableReader reader = table.getTableReader();
        if (reader == null) {
            return;
        }
        if (activePrefetchCoordinator != null && activePrefetchCoordinator.hasTriggeredSparseLookahead()) {
            hasDenseSparsePrefetch = true;
            activePrefetchCoordinator.copyDenseSparseColumnIds(denseSparseColumnIds);
        }
        final int workerCount = Math.max(1, table.getSharedQueryWorkerCount());
        final int triggerRgs = Math.min(lookaheadRgs, Math.max(4, workerCount));
        final int remainingRgs = isBackward ? rg : (rgCount - 1 - rg);
        if (remainingRgs >= triggerRgs) {
            return;
        }
        final int nextPart = table.peekNextCandidatePartitionIndex();
        if (nextPart < 0 || nextPart == partIdx || nextPart >= reader.getPartitionCount()) {
            return;
        }
        if (nextPart == lastCrossPartitionPrefetched) {
            if (nextPart == pendingPrefetchPartition
                    && !isPendingPrefetchPhase2Done
                    && pendingPrefetchCoord != null
                    && pendingPrefetchDecoder != null
                    && hasDenseSparsePrefetch
                    && denseSparseColumnIds.size() > 0) {
                prefetchPendingPhase2Columns(pendingPrefetchDecoder, lookaheadRgs, budgetBytes);
            }
            return;
        }
        final TxReader txFile = reader.getTxFile();
        if (txFile.getPartitionHasDelta(nextPart)
                || txFile.isPartitionRemote(nextPart)
                || !txFile.isPartitionParquet(nextPart)
                || txFile.getPartitionSize(nextPart) <= 0) {
            lastCrossPartitionPrefetched = nextPart;
            return;
        }
        final ParquetPartitionDecoder nextDecoder;
        try {
            nextDecoder = isAllowColdOpen
                    ? reader.openAndGetReadyParquetPartitionDecoder(nextPart)
                    : reader.getReadyParquetPartitionDecoder(nextPart);
        } catch (CairoException e) {
            if (e.isInterruption()) {
                throw e;
            }
            // Speculative open failed (e.g. fault injection or corrupt next partition): skip prefetch
            // so nextFrame() surfaces the exact error if and when execution actually reaches nextPart.
            lastCrossPartitionPrefetched = nextPart;
            return;
        }
        if (nextDecoder == null || !nextDecoder.isMmapBacked()) {
            if (isAllowColdOpen) {
                lastCrossPartitionPrefetched = nextPart;
            }
            return;
        }
        final int nextRgCount = nextDecoder.getRowGroupCount();
        if (nextRgCount <= 0) {
            lastCrossPartitionPrefetched = nextPart;
            return;
        }
        lastCrossPartitionPrefetched = nextPart;

        final ParquetMetaFileReader nextMeta = nextDecoder.metadata();
        final int crossLookaheadRgs = Math.min(Math.min(lookaheadRgs, MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS), nextRgCount);
        final int survivingCount = table.collectPrefetchRowGroups(nextMeta, isBackward, crossLookaheadRgs, pendingPrefetchRgsScratch);
        if (survivingCount <= 0) {
            // All row groups in nextPart are pruned: issue zero MADV_WILLNEED and do not cascade-open nextPart + 1.
            pendingPrefetchRgsScratch.clear();
            return;
        }

        if (table.hasActivePushdownFilter()
                || ParquetFilterState.shouldSliceRowGroup(nextMeta, reader, nextPart, table.getIntervals(), table.hasIntervalFilter(), workerCount)) {
            nextDecoder.prefetchMmapFooterOnly();
        }

        final ColumnMapping mapping = openCursor.getColumnMapping();
        final int scanColCount = mapping.getColumnCount();
        if (scanColCount <= 0 || nextDecoder.getColumnCount() <= 0) {
            pendingPrefetchRgsScratch.clear();
            return;
        }
        final @Nullable IntHashSet targetScanCols = selectInitialPrefetchScanColumns(nextDecoder, target, scanColCount);
        if (targetScanCols != null && targetScanCols.size() == 0) {
            pendingPrefetchRgsScratch.clear();
            return;
        }
        if (!collectParquetPrefetchColumns(nextDecoder, nextMeta, mapping, scanColCount, targetScanCols)) {
            pendingPrefetchRgsScratch.clear();
            return;
        }

        final MmapPrefetchCoordinator coord = pendingPrefetchCoord != null ? pendingPrefetchCoord : allocatePrefetchCoordinator();
        final boolean isDenseSparseActive = hasDenseSparsePrefetch;
        coord.reset(nextRgCount, isBackward, isDenseSparseActive);
        coord.setLookahead(lookaheadRgs, budgetBytes);
        if (targetScanCols != null) {
            coord.setPrimaryColumnSet(prefetchColumnsScratch);
        }
        markPrunedRowGroups(coord, nextRgCount, isBackward, isBackward ? nextRgCount - 1 : 0, crossLookaheadRgs, pendingPrefetchRgsScratch);

        final long crossBudgetBytes = Math.min(budgetBytes, CROSS_PARTITION_PREFETCH_BUDGET_BYTES);
        final int prefetched = coord.prefetchRowGroups(nextDecoder, prefetchColumnsScratch, pendingPrefetchRgsScratch, crossBudgetBytes);
        if (prefetched > 0) {
            GLOBAL_CROSS_PARTITION_PREFETCH_CALLS.incrementAndGet();
            GLOBAL_CROSS_PARTITION_PREFETCHED_RGS.addAndGet(prefetched);
        }

        pendingPrefetchCoord = coord;
        pendingPrefetchPartition = nextPart;
        pendingPrefetchFileAddr = nextDecoder.getFileAddr();
        pendingPrefetchDecoder = nextDecoder;
        isPendingPrefetchPhase2Done = targetScanCols == null;

        if (isDenseSparseActive && targetScanCols != null && denseSparseColumnIds.size() > 0) {
            prefetchPendingPhase2Columns(nextDecoder, lookaheadRgs, budgetBytes);
        }
    }

    private boolean collectParquetPrefetchColumns(
            ParquetPartitionDecoder decoder,
            ParquetMetaFileReader meta,
            ColumnMapping mapping,
            int scanColCount,
            @Nullable IntHashSet targetScanCols
    ) {
        final int parquetColCount = decoder.getColumnCount();
        try {
            if (prefetchColumnsScratch == null) {
                prefetchColumnsScratch = new DirectIntList(Math.max(4L, (long) scanColCount * 2L), MemoryTag.NATIVE_DEFAULT, true);
            }
            prefetchColumnsScratch.reopen();
            prefetchColumnsScratch.clear();
            prefetchSeenPqColsScratch.clear();
            for (int i = 0; i < scanColCount; i++) {
                if (targetScanCols != null && !targetScanCols.contains(i)) {
                    continue;
                }
                int pqCol = meta.getColumnIndexById(mapping.getWriterIndex(i));
                if (pqCol < 0) {
                    final int origIdx = mapping.getOriginalWriterIndex(i);
                    if (origIdx >= 0) {
                        pqCol = meta.getColumnIndexById(origIdx);
                    }
                }
                if (pqCol < 0 || pqCol >= parquetColCount) {
                    continue;
                }
                if (prefetchSeenPqColsScratch.add(pqCol)) {
                    prefetchColumnsScratch.add(pqCol);
                    prefetchColumnsScratch.add(decoder.getColumnType(pqCol));
                }
            }
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                return false;
            }
            throw e;
        }
        return prefetchColumnsScratch.size() > 0;
    }

    private void prefetchPendingPhase2Columns(ParquetPartitionDecoder nextDecoder, int lookaheadRgs, long budgetBytes) {
        isPendingPrefetchPhase2Done = true;
        if (pendingPrefetchCoord == null || pendingPrefetchRgsScratch.size() == 0 || openCursor == null) {
            return;
        }
        final ColumnMapping mapping = openCursor.getColumnMapping();
        final int scanColCount = mapping.getColumnCount();
        final int parquetColCount = nextDecoder.getColumnCount();
        if (scanColCount <= 0 || parquetColCount <= 0) {
            return;
        }
        final ParquetMetaFileReader nextMeta = nextDecoder.metadata();
        try {
            if (prefetchColumnsScratch == null) {
                prefetchColumnsScratch = new DirectIntList(Math.max(4L, (long) denseSparseColumnIds.size() * 2L), MemoryTag.NATIVE_DEFAULT, true);
            }
            prefetchColumnsScratch.reopen();
            prefetchColumnsScratch.clear();
            prefetchSeenPqColsScratch.clear();
            for (int i = 0, n = denseSparseColumnIds.size(); i < n; i++) {
                final int colId = denseSparseColumnIds.getQuick(i);
                int pqCol = nextMeta.getColumnIndexById(colId);
                if (pqCol < 0) {
                    for (int s = 0; s < scanColCount; s++) {
                        if (mapping.getWriterIndex(s) == colId || mapping.getOriginalWriterIndex(s) == colId) {
                            pqCol = nextMeta.getColumnIndexById(mapping.getWriterIndex(s));
                            if (pqCol < 0) {
                                final int origIdx = mapping.getOriginalWriterIndex(s);
                                if (origIdx >= 0) {
                                    pqCol = nextMeta.getColumnIndexById(origIdx);
                                }
                            }
                            break;
                        }
                    }
                }
                if (pqCol < 0 || pqCol >= parquetColCount) {
                    continue;
                }
                if (prefetchSeenPqColsScratch.add(pqCol)) {
                    prefetchColumnsScratch.add(pqCol);
                    prefetchColumnsScratch.add(nextDecoder.getColumnType(pqCol));
                }
            }
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                return;
            }
            throw e;
        }
        if (prefetchColumnsScratch.size() == 0) {
            return;
        }
        final int phase2MaxRgs = Math.min(CROSS_PARTITION_PHASE2_MAX_RGS, Math.min(lookaheadRgs, pendingPrefetchRgsScratch.size()));
        final long phase2Budget = Math.min(budgetBytes, CROSS_PARTITION_PHASE2_BUDGET_BYTES);
        final int prefetched = pendingPrefetchCoord.prefetchRowGroups(nextDecoder, prefetchColumnsScratch, pendingPrefetchRgsScratch, phase2MaxRgs, phase2Budget);
        if (prefetched > 0) {
            GLOBAL_CROSS_PARTITION_PHASE2_PREFETCH_CALLS.incrementAndGet();
            GLOBAL_CROSS_PARTITION_PHASE2_PREFETCHED_RGS.addAndGet(prefetched);
        }
    }

    private static void markPrunedRowGroups(
            MmapPrefetchCoordinator coord,
            int rgCount,
            boolean isBackward,
            int startRg,
            int maxRequestedRgs,
            IntList survivingRgs
    ) {
        final int survivingCount = survivingRgs.size();
        if (survivingCount <= 0) {
            return;
        }
        if (!isBackward) {
            final int scanHi = survivingCount < maxRequestedRgs ? rgCount : survivingRgs.getQuick(survivingCount - 1) + 1;
            int idx = 0;
            for (int r = startRg; r < scanHi; r++) {
                if (idx < survivingCount && survivingRgs.getQuick(idx) == r) {
                    idx++;
                } else {
                    coord.markPrunedRowGroup(r);
                }
            }
        } else {
            final int scanLo = survivingCount < maxRequestedRgs ? 0 : survivingRgs.getQuick(survivingCount - 1);
            int idx = 0;
            for (int r = startRg; r >= scanLo; r--) {
                if (idx < survivingCount && survivingRgs.getQuick(idx) == r) {
                    idx++;
                } else {
                    coord.markPrunedRowGroup(r);
                }
            }
        }
    }

    private void prefetchInitialPartitionColumns(
            ParquetDecoder decoder,
            MorselSource target,
            MmapPrefetchCoordinator coord,
            int rg,
            int lookaheadRgs,
            long budgetBytes,
            boolean isBackward,
            boolean isAdoptedCoordinator
    ) {
        if (coveredReader != null || isIndexRowsDeferred() || target.chunks != null || openCursor == null) {
            return;
        }
        final ColumnMapping mapping = openCursor.getColumnMapping();
        final int scanColCount = mapping.getColumnCount();
        if (scanColCount <= 0) {
            return;
        }
        final @Nullable IntHashSet targetScanCols = selectInitialPrefetchScanColumns(decoder, target, scanColCount);
        if (targetScanCols != null && targetScanCols.size() == 0) {
            return;
        }
        final int parquetColCount = decoder.getColumnCount();
        if (parquetColCount <= 0) {
            return;
        }
        try {
            if (prefetchColumnsScratch == null) {
                prefetchColumnsScratch = new DirectIntList(Math.max(4L, (long) scanColCount * 2L), MemoryTag.NATIVE_DEFAULT, true);
            }
            prefetchColumnsScratch.reopen();
            prefetchColumnsScratch.clear();
            prefetchSeenPqColsScratch.clear();

            final ParquetMetaFileReader partMeta = decoder instanceof ParquetPartitionDecoder partDecoder ? partDecoder.metadata() : null;
            final boolean isExternalFile = isExternal() || partMeta == null;
            for (int i = 0; i < scanColCount; i++) {
                if (targetScanCols != null && !targetScanCols.contains(i)) {
                    continue;
                }
                int pqCol = -1;
                if (!isExternalFile) {
                    pqCol = partMeta.getColumnIndexById(mapping.getWriterIndex(i));
                    if (pqCol < 0) {
                        final int origIdx = mapping.getOriginalWriterIndex(i);
                        if (origIdx >= 0) {
                            pqCol = partMeta.getColumnIndexById(origIdx);
                        }
                    }
                } else {
                    pqCol = mapping.getColumnIndex(i);
                }
                if (pqCol < 0 || pqCol >= parquetColCount) {
                    continue;
                }
                if (prefetchSeenPqColsScratch.add(pqCol)) {
                    prefetchColumnsScratch.add(pqCol);
                    prefetchColumnsScratch.add(decoder.getColumnType(pqCol));
                }
            }
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                return;
            }
            throw e;
        }
        if (prefetchColumnsScratch.size() == 0) {
            return;
        }
        if (targetScanCols != null) {
            coord.setPrimaryColumnSet(prefetchColumnsScratch);
        }
        final int effectiveLookahead = index != null ? 0 : lookaheadRgs;
        final long effectiveBudget = index != null ? 0L : budgetBytes;
        final int prefetched;
        if (!isAdoptedCoordinator
                && effectiveLookahead > 0
                && effectiveBudget > 0L
                && openCursor instanceof TablePageFrameCursor table
                && !table.isExternal()
                && (table.hasActivePushdownFilter() || table.hasIntervalFilter())
                && decoder instanceof ParquetPartitionDecoder partDecoder) {
            final int maxRequested = Math.min(Math.min(effectiveLookahead, MmapPrefetchCoordinator.DEFAULT_MAX_LOOKAHEAD_RGS), partDecoder.getRowGroupCount());
            final int survivingCount = table.collectPrefetchRowGroups(partDecoder.metadata(), isBackward, rg, maxRequested, initialPrefetchRgsScratch);
            if (survivingCount > 0) {
                markPrunedRowGroups(coord, partDecoder.getRowGroupCount(), isBackward, rg, maxRequested, initialPrefetchRgsScratch);
                prefetched = coord.prefetchRowGroups(decoder, prefetchColumnsScratch, initialPrefetchRgsScratch, effectiveBudget);
            } else if (survivingCount == 0) {
                prefetched = coord.prefetchForDecode(decoder, prefetchColumnsScratch, rg, 0, 0L);
            } else {
                prefetched = coord.prefetchForDecode(decoder, prefetchColumnsScratch, rg, effectiveLookahead, effectiveBudget);
            }
        } else {
            prefetched = coord.prefetchForDecode(decoder, prefetchColumnsScratch, rg, effectiveLookahead, effectiveBudget);
        }
        if (prefetched > 0) {
            GLOBAL_INITIAL_PARTITION_PREFETCH_CALLS.incrementAndGet();
            GLOBAL_INITIAL_PARTITION_PREFETCHED_RGS.addAndGet(prefetched);
        }
    }

    /**
     * Selects the exact Phase-1 scan columns to prefetch when a new mmap-backed Parquet partition is
     * first claimed, avoiding over-prefetching unprojected or filtered-out payload columns.
     * Returns {@code null} to indicate all projected scan columns, or an empty set to skip prefetch.
     */
    private @Nullable IntHashSet selectInitialPrefetchScanColumns(ParquetDecoder decoder, MorselSource target, int scanColCount) {
        final boolean isDictWindowed = index == null && !target.isWholeFrameRequired() && target.windows.isLimited()
                && decoder.isDecodeProgressSupported();
        if (isDictWindowed) {
            if (target.dictionaries != null && target.dictionaries.collectActiveFilterColumns(prefetchScanColsScratch)) {
                return prefetchScanColsScratch;
            }
            if (target.secondaryDictionaries != null
                    && !(target.secondaryDictionaries.isLateSplit() && target.lateFilter != null)
                    && target.secondaryDictionaries.collectActiveFilterColumns(prefetchScanColsScratch)) {
                return prefetchScanColsScratch;
            }
        }
        if (target.lateFilter != null && target.lateFilter.columns.size() > 0) {
            return target.lateFilter.columns;
        }
        final @Nullable IntHashSet early = earlyColumns();
        final ScanPrefilter prefilter = scanPrefilter;
        if (prefilter != null) {
            final int col = prefilter.columnIndex();
            if (col >= 0 && col < scanColCount && (early == null || early.contains(col))) {
                prefetchScanColsScratch.clear();
                prefetchScanColsScratch.add(col);
                return prefetchScanColsScratch;
            }
        }
        if (isTopKPrefilterEligible() && topKScanColumn >= 0 && topKScanColumn < scanColCount) {
            prefetchScanColsScratch.clear();
            prefetchScanColsScratch.add(topKScanColumn);
            return prefetchScanColsScratch;
        }
        return early;
    }

    private boolean canSkipByTopKBar(PageFrame next) {
        final long orderBy = topKOrderBy;
        final int scanCol = topKScanColumn;
        final int scanColType = topKScanColumnType;
        if (orderBy == 0 || scanCol < 0 || tailCursor != null || index != null || skipLeft != 0 || rowLo != 0
                || rowHi != Long.MAX_VALUE || requestedRowIds == RowIds.ORDINAL || next.getPartitionFrameState() != 0) {
            return false;
        }
        final int rg = next.getParquetRowGroup();
        if (rg < 0) {
            return false;
        }
        final int partIdx = next.getPartitionIndex();
        if (partIdx == lastTopKSkippedPartition && rg == lastTopKSkippedRowGroup) {
            return true;
        }
        final ParquetDecoder decoder = next.getParquetDecoder();
        final ParquetRowGroupSkipper skipper;
        final int pqColIdx;
        final int pqColType;
        if (decoder instanceof ParquetFileDecoder fileDecoder) {
            if (rg >= fileDecoder.metadata().getRowGroupCount()) {
                return false;
            }
            final int colIdx = openCursor.getColumnMapping().getColumnIndex(scanCol);
            if (colIdx < 0 || colIdx >= fileDecoder.getColumnCount()) {
                return false;
            }
            skipper = fileDecoder;
            pqColIdx = colIdx;
            pqColType = fileDecoder.getColumnType(colIdx);
        } else if (decoder instanceof ParquetPartitionDecoder partDecoder) {
            final ParquetMetaFileReader meta = partDecoder.metadata();
            if (rg >= meta.getRowGroupCount()) {
                return false;
            }
            final ColumnMapping mapping = openCursor.getColumnMapping();
            final int writerIdx = mapping.getWriterIndex(scanCol);
            final int origIdx = mapping.getOriginalWriterIndex(scanCol);
            int found = -1;
            for (int f = 0, metaCols = meta.getColumnCount(); f < metaCols; f++) {
                final int colId = meta.getColumnId(f);
                if (colId == writerIdx || (origIdx >= 0 && colId == origIdx)) {
                    found = f;
                    break;
                }
            }
            if (found < 0) {
                return false;
            }
            skipper = meta;
            pqColIdx = found;
            pqColType = meta.getColumnType(found);
        } else {
            return false;
        }
        if (ColumnType.setDesignatedTimestampBit(pqColType, false) != ColumnType.setDesignatedTimestampBit(scanColType, false)) {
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
        final boolean isSkipped = evalTopKBarSkip(
                orderBy,
                pqColIdx,
                scanColType,
                rg,
                skipper,
                topKBoundScratch,
                topKFilterList,
                true
        );
        if (isSkipped) {
            lastTopKSkippedPartition = partIdx;
            lastTopKSkippedRowGroup = rg;
            if (analysis != null) {
                analyzedSkippedRowGroups++;
            }
        }
        return isSkipped;
    }

    static boolean evalTopKBarSkip(
            long orderBy,
            int pqColIdx,
            int scanColumnType,
            int rg,
            ParquetRowGroupSkipper skipper,
            DirectLongList boundScratch,
            DirectLongList filterList,
            boolean isCounted
    ) {
        final long scratchAddr = boundScratch.getAddress();
        if (!NativeOrderBy.barBound(orderBy, scratchAddr)) {
            return false;
        }
        final int opFlags = (int) Unsafe.getLong(scratchAddr);
        final int baseOp = opFlags & ~ParquetRowGroupFilter.NULL_MATCHING_OP_FLAG;
        final int count = baseOp == PushdownFilterCondition.OP_IS_NULL ? 0 : 1;
        final long valuesPtr = count == 0 ? 0 : scratchAddr + Long.BYTES;
        final long bufEnd = count == 0 ? 0 : scratchAddr + 2L * Long.BYTES;
        if (count > 0) {
            final int tag = ColumnType.tagOf(scanColumnType);
            if (tag == ColumnType.INT || tag == ColumnType.SHORT || tag == ColumnType.BYTE || tag == ColumnType.IPv4) {
                Unsafe.putInt(valuesPtr, (int) Unsafe.getLong(valuesPtr));
            }
        }
        filterList.clear();
        filterList.add(ParquetRowGroupFilter.encodeColumnCountAndOp(pqColIdx, count, opFlags));
        filterList.add(valuesPtr);
        filterList.add(scanColumnType);
        if (isCounted) {
            return ParquetRowGroupFilter.canSkipRowGroup(rg, skipper, filterList, bufEnd);
        }
        try {
            return skipper.canSkipRowGroup(rg, filterList, bufEnd);
        } catch (CairoException ignored) {
            return false;
        }
    }

    @Override
    public boolean supportsScanPrefilter() {
        if (index != null || isUpdate || liveView != null || retainer != null || isFrameRead || tailCursor != null) {
            return false;
        }
        if (openCursor instanceof ReadParquetPageFrameCursor) {
            return true;
        }
        if (openCursor instanceof TablePageFrameCursor tableCursor) {
            final TableReader reader = tableCursor.getTableReader();
            return reader != null && !reader.hasAnyDelta();
        }
        return false;
    }

    @Override
    public void rewind() {
        resetScanPrefilter();
        admittingClaimedRows = 0;
        if (analysis != null && openCursor != null) {
            analyzedSkippedRowGroups += openCursor.getSkippedRowGroups();
        }
        openCursor.toTop();
        frameSerial = 0;
        if (index != null && isIndexOpen) {
            index.rewind();
        }
        resetClaims();
    }

    private static long prorateBytes(long totalBytes, long partRows, long totalRows) {
        if (partRows >= totalRows) {
            return totalBytes;
        }
        return (totalBytes / totalRows) * partRows
                + (long) (((double) (totalBytes % totalRows) * partRows) / totalRows);
    }

    private void recordKeyOrderAnalyzedFrame(int frameIdx) {
        final long bytes = keyOrderAnalyzedFrameBytes.getQuick(frameIdx);
        if (bytes <= 0) {
            return;
        }
        keyOrderAnalyzedFrameBytes.setQuick(frameIdx, 0);
        final long parquetKey = keyOrderAnalyzedParquetKeys.getQuick(frameIdx);
        if (parquetKey >= 0) {
            if (keyOrderCountedParquetGroups == null) {
                keyOrderCountedParquetGroups = new LongHashSet(8);
            }
            if (!keyOrderCountedParquetGroups.add(parquetKey)) {
                return;
            }
        }
        analyzedBytesRead += bytes;
    }

    private void countAnalyzedMorselBytes(PageFrame frame, boolean isParquet, int lo, int hi) {
        hasAnalyzedClaim = true;
        if (isParquet) {
            final int partitionIndex = frame.getPartitionIndex();
            final int rowGroup = frame.getParquetRowGroup();
            if (partitionIndex == analyzedLastParquetPartition && rowGroup == analyzedLastParquetRowGroup) {
                return;
            }
            analyzedLastParquetPartition = partitionIndex;
            analyzedLastParquetRowGroup = rowGroup;
        }
        analyzedBytesRead += computeAnalyzedMorselBytes(frame, isParquet, lo, hi);
    }

    private long computeAnalyzedMorselBytes(PageFrame frame, boolean isParquet, int lo, int hi) {
        if (isParquet) {
            final int rowGroup = frame.getParquetRowGroup();
            final ParquetDecoder decoder = frame.getParquetDecoder();
            if (decoder instanceof ParquetPartitionDecoder partDecoder) {
                final ParquetMetaFileReader meta = partDecoder.metadata();
                if (rowGroup >= 0 && rowGroup < meta.getRowGroupCount()) {
                    long bytes = 0;
                    final ColumnMapping mapping = openCursor.getColumnMapping();
                    final int metaCols = meta.getColumnCount();
                    for (int c = 0, n = mapping.getColumnCount(); c < n; c++) {
                        final int writerIdx = mapping.getWriterIndex(c);
                        final int origIdx = mapping.getOriginalWriterIndex(c);
                        for (int f = 0; f < metaCols; f++) {
                            final int colId = meta.getColumnId(f);
                            if (colId == writerIdx || (origIdx >= 0 && colId == origIdx)) {
                                bytes += meta.getChunkSize(rowGroup, f);
                                break;
                            }
                        }
                    }
                    return bytes;
                }
            } else if (decoder instanceof ParquetFileDecoder fileDecoder) {
                if (rowGroup >= 0 && rowGroup < fileDecoder.metadata().getRowGroupCount()) {
                    final long totalRows = fileDecoder.metadata().getRowCount();
                    final long fileSize = fileDecoder.getFileSize();
                    final long rgRows = fileDecoder.metadata().getRowGroupSize(rowGroup);
                    if (totalRows > 0 && fileSize > 0 && rgRows > 0) {
                        return prorateBytes(fileSize, rgRows, totalRows);
                    }
                }
            }
            return 0;
        }
        final int rowCount = hi - lo;
        if (rowCount <= 0) {
            return 0;
        }
        final int colCount = metadata.getColumnCount();
        if (frame.getPartitionFrameState() != 0) {
            final long frameRows = frame.getPartitionHi() - frame.getPartitionLo();
            if (frameRows > 0) {
                long frameBytes = 0;
                for (int c = 0; c < colCount; c++) {
                    final long pageAddr = frame.getPageAddress(c);
                    final long auxAddr = frame.getAuxPageAddress(c);
                    if (pageAddr != 0 || auxAddr != 0) {
                        final int type = metadata.getColumnType(c);
                        if (ColumnType.isVarSize(type)) {
                            final long auxSize = frame.getAuxPageSize(c);
                            if (auxSize > 0) {
                                frameBytes += auxSize;
                            }
                            if (pageAddr != 0) {
                                long dataBytes = frame.getPageSize(c);
                                if (auxAddr != 0 && auxSize > 0) {
                                    dataBytes -= ColumnType.getDriver(type).getDataVectorOffset(auxAddr, 0);
                                }
                                if (dataBytes > 0) {
                                    frameBytes += dataBytes;
                                }
                            }
                        } else {
                            final long pageSize = frame.getPageSize(c);
                            final long auxSize = frame.getAuxPageSize(c);
                            if (pageSize > 0) {
                                frameBytes += pageSize;
                            }
                            if (auxSize > 0) {
                                frameBytes += auxSize;
                            }
                        }
                    }
                }
                return prorateBytes(frameBytes, rowCount, frameRows);
            }
            return 0;
        }
        long bytes = 0;
        for (int c = 0; c < colCount; c++) {
            final int type = metadata.getColumnType(c);
            if (ColumnType.isVarSize(type)) {
                final long auxAddr = frame.getAuxPageAddress(c);
                if (auxAddr != 0) {
                    final ColumnTypeDriver driver = ColumnType.getDriver(type);
                    bytes += driver.getAuxVectorOffset(hi) - driver.getAuxVectorOffset(lo);
                    if (frame.getPageAddress(c) != 0) {
                        final long dataBytes = driver.getDataVectorSizeAt(auxAddr, hi - 1) - driver.getDataVectorOffset(auxAddr, lo);
                        if (dataBytes > 0) {
                            bytes += dataBytes;
                        }
                    }
                }
            } else if (frame.getPageAddress(c) != 0) {
                final int size = ColumnType.sizeOf(type);
                if (size > 0) {
                    bytes += (long) rowCount * size;
                }
            }
        }
        return bytes;
    }

    /**
     * The ids a scan gives the rows it publishes, see {@link #rowIds()}.
     */
    public enum RowIds {
        NONE,
        /**
         * The frame row id of the row with the frame's position in the scan counted from one, which
         * {@link RetainedRows#LOCATOR_OFFSET} turns into the frame row id of the scan's frames.
         */
        FRAME,
        /**
         * The position of the row among the rows the scan claims, see {@link #claimedScanRows()}.
         */
        ORDINAL,
        /**
         * The row id of the table, valid in the transaction of the scan's snapshot, which an UPDATE writes.
         */
        TABLE
    }

    /**
     * The page frames of a scan of something other than a table.
     */
    public interface PageFrames extends QuietCloseable {

        /**
         * Opens the frames of one execution; they stay valid until {@link #release()}.
         */
        public PageFrameCursor open(SqlExecutionContext executionContext) throws SqlException;

        void release();
    }

    /**
     * Partition frame cursor adapter for dynamic Level 1 runtime-filter interval pruning that borrows the scan's
     * {@link TableReader} without taking ownership of {@link TableReader#releaseFrameCursor()}.
     */
    private interface DynamicIntervalCursor extends PartitionFrameCursor {
        void bind(TableReader reader, @Nullable SqlExecutionContext context) throws SqlException;

        void detach();
    }

    private static final class DynamicIntervalBwdCursor extends IntervalBwdPartitionFrameCursor implements DynamicIntervalCursor {
        DynamicIntervalBwdCursor(CairoConfiguration configuration, RuntimeIntrinsicIntervalModel intervalModel, int timestampIndex) {
            super(configuration, intervalModel, timestampIndex);
        }

        @Override
        public void bind(TableReader reader, @Nullable SqlExecutionContext context) throws SqlException {
            of(reader, context);
        }

        @Override
        public void close() {
            reader = null;
            super.close();
        }

        @Override
        public void detach() {
            detachResources();
        }
    }

    private static final class DynamicIntervalFwdCursor extends IntervalFwdPartitionFrameCursor implements DynamicIntervalCursor {
        DynamicIntervalFwdCursor(CairoConfiguration configuration, RuntimeIntrinsicIntervalModel intervalModel, int timestampIndex) {
            super(configuration, intervalModel, timestampIndex);
        }

        @Override
        public void bind(TableReader reader, @Nullable SqlExecutionContext context) throws SqlException {
            of(reader, context);
        }

        @Override
        public void close() {
            reader = null;
            super.close();
        }

        @Override
        public void detach() {
            detachResources();
        }
    }

    /**
     * Lightweight {@link RuntimeIntrinsicIntervalModel} exposing dynamically intersected runtime-filter timestamp
     * intervals without touching legacy planning structures.
     */
    private static final class DynamicIntervalModel implements RuntimeIntrinsicIntervalModel {
        private TimestampDriver driver;
        private LongList intervals;

        DynamicIntervalModel(LongList intervals, TimestampDriver driver) {
            this.intervals = intervals;
            this.driver = driver;
        }

        @Override
        public boolean allIntervalsHitOnePartition() {
            return false;
        }

        @Override
        public LongList calculateIntervals(SqlExecutionContext sqlExecutionContext) {
            return intervals;
        }

        @Override
        public void close() {
        }

        @Override
        public TimestampDriver getTimestampDriver() {
            return driver;
        }

        @Override
        public boolean isNonDeterministic() {
            return false;
        }

        @Override
        public boolean isStatic() {
            return false;
        }

        void of(LongList intervals, TimestampDriver driver) {
            this.intervals = intervals;
            this.driver = driver;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("dynamic-runtime-filter");
        }
    }
}
