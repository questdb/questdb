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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.functions.table.ReadParquetPageFrameCursor;
import io.questdb.griffin.engine.functions.table.ReadParquetRecordCursor;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Explicit {@code io} / {@code direct_io} batch scan for external Parquet files ({@code read_parquet()}).
 * Opens the file via {@link IoParquetFile} without calling {@code mmap}, reads only the Parquet footer
 * asynchronously during resumable {@link #open}, claims row groups in parallel across drivers, overlaps
 * async read-ahead of the next row group with CPU decoding of the current one, and decodes columns
 * directly in place from pooled aligned {@code FileExtents} without intermediate copies.
 */
public final class IoParquetScan extends AbstractTableScan implements ChunkScanHost {
    private static final int EXECUTION_GEN_MASK = 0x7FFF;
    private static final int HELD_BYTES_BITS = 48;
    private static final long HELD_BYTES_MASK = (1L << HELD_BYTES_BITS) - 1L;
    // Avoid slicing a row group across multiple drivers when a dictionary-filtered column carries
    // a large dictionary page (>= 32 KiB compressed), which each driver would otherwise decompress
    // and evaluate independently.
    private static final long LARGE_DICT_NO_SLICE_BYTES = 32L << 10;
    // Skip explicit-IO page-index tail reads for tiny row groups (< 128 KiB projected)
    // unless intra-RG slicing is active or the file's tail buffer is already cached in memory.
    private static final long MIN_IO_PAGE_INDEX_RG_BYTES = 128L << 10;
    // Adaptive late-read collapse: after sampling at least LATE_COLLAPSE_MIN_RGS full row groups,
    // collapse two-phase late materialization into single-pass coalesced reads when late columns
    // end up reading > 80% of their compressed bytes anyway.
    private static final int LATE_COLLAPSE_MIN_RGS = 8;
    // Bounded multi-RG async read-ahead ring: saturates I/O queue depth on narrow columns while
    // capping total prefetched bytes so wide row groups stay bounded to 1-2 slots.
    private static final long MAX_AHEAD_BYTES = 16L << 20;
    private static final int MAX_AHEAD_SLOTS = 16;
    private static final int PREFETCH_ALL = 2;
    private static final int PREFETCH_NONE = 0;
    private static final int PREFETCH_SUBSET = 1;

    private final AtomicInteger activeLateFilterCount = new AtomicInteger();
    private final IntHashSet aheadColumns = new IntHashSet();
    private final long[] aheadEstBytes = new long[MAX_AHEAD_SLOTS];
    private final long[] aheadHeldBytes = new long[MAX_AHEAD_SLOTS];
    private final FileWindow.Listener aheadListener = window -> wakeReaders();
    private final int[] aheadRowGroups = new int[MAX_AHEAD_SLOTS];
    private final ObjList<ChunkStorage> aheadStorages = new ObjList<>(MAX_AHEAD_SLOTS);
    private final MorselStoragePool<ChunkStorage> chunkStorages;
    private final ColumnMapping columnMapping = new ColumnMapping();
    private final @Nullable ObjList<PushdownFilterCondition> conditions;
    private final CairoConfiguration configuration;
    private final RecordCursorFactory factory;
    private final @Nullable DirectLongList filterList;
    private final @Nullable MemoryCARWImpl filterValues;
    private final long gapBytes;
    private final AtomicLong heldRowGroupState = new AtomicLong();
    private final boolean isBinaryAsString;
    private final boolean isDirectIo;
    private final boolean isExplicitIo;
    private final boolean isFrameScanAllowed;
    private final boolean isLateRead;
    private final AtomicLong lateReadPossibleBytes = new AtomicLong();
    private final AtomicLong lateReadSampledBytes = new AtomicLong();
    private final AtomicInteger lateReadSampledRgs = new AtomicInteger();
    private final AtomicInteger openReaderCount = new AtomicInteger();
    private final ExplicitReadWait openWait = new ExplicitReadWait();
    private final Path path;
    private final LongList pendingSlices = new LongList();
    private final IntHashSet prefetchColumns = new IntHashSet();
    private final CopyOnWriteArrayList<IoParquetMorselReader> readers = new CopyOnWriteArrayList<>();
    private final AtomicInteger waitingClaims = new AtomicInteger();
    private final IntHashSet dictFilterColumns = new IntHashSet();
    private int aheadCount;
    private int aheadHead;
    private long aheadReadBytes;
    private long aheadTotalBytes;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private @Nullable ObjList<PushdownFilterCondition> combinedConditions;
    private @Nullable DirectLongList combinedFilterList;
    private @Nullable MemoryCARWImpl combinedFilterValues;
    private long currentRgStartRow;
    private @Nullable IntList dynamicConditionIndexes;
    private long dynamicFilterBufEnd;
    private @Nullable DirectLongList dynamicSingleFilterScratch;
    private int dynamicStaticConditionCount;
    private int dynamicStaticEntryCount;
    private long filterBufEnd;
    private long footerReadBytes;
    private @Nullable TableScan frameScan;
    private int frameSplitDrivers;
    private @Nullable IoParquetFile.PageIndexTask indexTask;
    private @Nullable IoParquetFile ioFile;
    private boolean isBloomCheckedForRg;
    private boolean isDynamicFilterListPrepared;
    private boolean isEmptyByRuntimeFilter;
    private boolean isFilterListPrepared;
    private volatile boolean isLateReadCollapsed;
    private boolean isLoadingBloom;
    private boolean isLoadingPageIndex;
    private boolean isNonBlockingReadAllowed;
    private boolean isOpen;
    private boolean isOpening;
    private boolean isPageIndexOom;
    private boolean isPrefetchAllColumns;
    private boolean isSlicingActive;
    private @Nullable PlanAnalysis metrics;
    private long pageIndexReadBytes;
    private @Nullable Runnable pageWaitObserver;
    private int parquetPageIndexMinSliceRows;
    private int pendingSliceCursor;
    private int pendingSliceRg = -1;
    private long pendingSliceRgStart;
    private @Nullable DirectIntList projectedParquetCols;
    private volatile @Nullable FileReadQueue queue;
    private @Nullable IoRetainedRows.ParquetFileRetainedRows retainer;
    private @Nullable DirectIntList rfBloomCols;
    private @Nullable DirectLongList rfPageFilterStubs;
    private @Nullable DirectLongList rfPageFilters;
    private int rfPageInputCount;
    private @Nullable IntList rfPageSourceIndexes;
    private @Nullable DirectLongList rfPageStatsBuf;
    private long rowCount;
    private volatile long rowGroupBytes;
    private int rowGroupCount;
    private int rowGroupCursor;
    private long skippedRowGroups;
    private @Nullable DirectLongList syncBufMeta;
    private @Nullable DirectLongList syncPlannedRanges;
    private @Nullable DirectLongList tmpBloomRanges;
    private @Nullable DirectLongList tmpCachedBloomMeta;
    private @Nullable DirectLongList tmpPruneRanges;
    private @Nullable DirectLongList tmpSliceRanges;
    private @Nullable DirectLongList topKBoundScratch;
    private @Nullable DirectLongList topKFilterList;
    private volatile @Nullable MemoryTracker tracker;

    public IoParquetScan(
            CairoConfiguration configuration,
            RecordCursorFactory factory,
            Path path,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> conditions,
            boolean isBinaryAsString
    ) {
        this(
                configuration,
                factory,
                path,
                metadata,
                conditions,
                isBinaryAsString,
                false,
                false,
                configuration.isBatchReadLateMaterializationEnabled(),
                configuration.isSqlParallelReadParquetEnabled()
        );
    }

    public IoParquetScan(
            ReadPathPolicy.ReadPath readPath,
            CairoConfiguration configuration,
            RecordCursorFactory factory,
            Path path,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> conditions,
            boolean isBinaryAsString
    ) {
        this(
                configuration,
                factory,
                path,
                metadata,
                conditions,
                isBinaryAsString,
                true,
                readPath.isDirectIo(),
                readPath.isLateRead(),
                false
        );
        readPath.onBuild(ReadPathPolicy.Path.EXPLICIT);
    }

    private IoParquetScan(
            CairoConfiguration configuration,
            RecordCursorFactory factory,
            Path path,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> conditions,
            boolean isBinaryAsString,
            boolean isExplicitIo,
            boolean isDirectIo,
            boolean isLateRead,
            boolean isFrameScanAllowed
    ) {
        super(metadata, null, false, false);
        this.configuration = configuration;
        this.factory = factory;
        this.path = path;
        this.conditions = conditions;
        this.isBinaryAsString = isBinaryAsString;
        this.isExplicitIo = isExplicitIo;
        this.isDirectIo = isDirectIo;
        this.isFrameScanAllowed = isFrameScanAllowed;
        this.isLateRead = isLateRead;
        this.gapBytes = configuration.getBatchReadLateGapBytes();
        this.chunkStorages = new MorselStoragePool<>(this::newChunkStorage);
        for (int i = 0; i < MAX_AHEAD_SLOTS; i++) {
            this.aheadStorages.add(null);
            this.aheadRowGroups[i] = -1;
        }
        if (conditions != null && conditions.size() > 0) {
            final DirectLongList list = new DirectLongList(
                    (long) conditions.size() * ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                    true
            );
            try {
                this.filterValues = new MemoryCARWImpl(
                        ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE,
                        ParquetRowGroupFilter.FILTER_BUFFER_MAX_PAGES,
                        MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                );
            } catch (Throwable th) {
                Misc.free(list, th);
                throw th;
            }
            this.filterList = list;
        } else {
            this.filterList = null;
            this.filterValues = null;
        }
    }

    @Override
    public synchronized boolean applyRuntimeFilters() {
        final int l1 = runtimeFilters.applyLevel1(null, null, false);
        if (l1 == ScanRuntimeFilters.LEVEL1_EMPTY) {
            markEmptyByRuntimeFilter();
            return false;
        }
        if (l1 == ScanRuntimeFilters.LEVEL1_DONE) {
            return true;
        }
        if (!runtimeFilters.buildLevel2ForFile(metadata)) {
            markEmptyByRuntimeFilter();
            return false;
        }
        boolean isRewindNeeded = false;
        final ObjList<PushdownFilterCondition> dynamicConditions = runtimeFilters.getDynamicConditions();
        if (dynamicConditions != null && dynamicConditions.size() > 0 && ioFile != null) {
            prepareDynamicConditions(dynamicConditions);
            isRewindNeeded = true;
        }
        if (runtimeFilters.hasDynamicPageFilters() && ioFile != null) {
            prepareDynamicPageFilters(
                    runtimeFilters.getRfPageWriterIndexes(),
                    runtimeFilters.getRfPageColumnTypes(),
                    runtimeFilters.getRfPageHandles()
            );
            isRewindNeeded = true;
        }
        if (isRewindNeeded) {
            rewind();
        }
        return true;
    }

    @Override
    public long calculateSize() {
        if (!isOpen) {
            return -1;
        }
        if (isEmptyByRuntimeFilter) {
            return 0;
        }
        return hasRuntimeFilters() || isStaticPruning() ? -1 : limit(rowCount);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, retainer);
        retainer = null;
        if (ioFile != null) {
            try {
                ioFile.closePath();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            ioFile = null;
        }
        failure = Misc.freeBestEffort(failure, filterList);
        failure = Misc.freeBestEffort(failure, filterValues);
        failure = Misc.freeBestEffort(failure, combinedFilterList);
        combinedFilterList = null;
        failure = Misc.freeBestEffort(failure, combinedFilterValues);
        combinedFilterValues = null;
        failure = Misc.freeBestEffort(failure, dynamicSingleFilterScratch);
        dynamicSingleFilterScratch = null;
        failure = Misc.freeBestEffort(failure, indexTask);
        indexTask = null;
        failure = Misc.freeBestEffort(failure, projectedParquetCols);
        projectedParquetCols = null;
        failure = Misc.freeBestEffort(failure, rfBloomCols);
        rfBloomCols = null;
        failure = Misc.freeBestEffort(failure, rfPageFilters);
        rfPageFilters = null;
        failure = Misc.freeBestEffort(failure, rfPageFilterStubs);
        rfPageFilterStubs = null;
        failure = Misc.freeBestEffort(failure, rfPageStatsBuf);
        rfPageStatsBuf = null;
        failure = Misc.freeBestEffort(failure, syncBufMeta);
        syncBufMeta = null;
        failure = Misc.freeBestEffort(failure, syncPlannedRanges);
        syncPlannedRanges = null;
        failure = Misc.freeBestEffort(failure, tmpBloomRanges);
        tmpBloomRanges = null;
        failure = Misc.freeBestEffort(failure, tmpCachedBloomMeta);
        tmpCachedBloomMeta = null;
        failure = Misc.freeBestEffort(failure, tmpPruneRanges);
        tmpPruneRanges = null;
        failure = Misc.freeBestEffort(failure, tmpSliceRanges);
        tmpSliceRanges = null;
        failure = Misc.freeBestEffort(failure, topKBoundScratch);
        topKBoundScratch = null;
        failure = Misc.freeBestEffort(failure, topKFilterList);
        topKFilterList = null;
        failure = Misc.freeBestEffort(failure, frameScan);
        frameScan = null;
        failure = Misc.freeObjListBestEffort(failure, conditions);
        failure = Misc.freeBestEffort(failure, factory);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public @Nullable IntHashSet decidedEarlyColumns() {
        return retainer != null ? retainer.getDecidedReadColumns() : earlyColumns();
    }

    @Override
    public @Nullable IntHashSet earlyColumns() {
        return retainer != null && !retainer.isReadingEveryColumn() ? retainer.getReadColumns() : null;
    }

    @Override
    public long estimateRows() {
        if (!isOpen) {
            return -1;
        }
        return isEmptyByRuntimeFilter ? 0 : limit(rowCount);
    }

    @Override
    public ColumnMapping getColumnMapping() {
        return columnMapping;
    }

    @Override
    public int getExecutionGeneration() {
        return (int) (heldRowGroupState.get() >>> HELD_BYTES_BITS);
    }

    @Override
    public @Nullable TableScan getFrameScan() {
        if (!isFrameScanAllowed) {
            return null;
        }
        if (frameScan == null) {
            frameScan = new TableScan(metadata, new BorrowedReadParquetFrames(path, metadata, conditions, isBinaryAsString));
        }
        return frameScan;
    }

    @Override
    public long getGapBytes() {
        return gapBytes;
    }

    @Override
    public long getMaxTimestamp() {
        if (!isOpen || isEmptyByRuntimeFilter || rowCount == 0) {
            return Long.MIN_VALUE;
        }
        return Long.MAX_VALUE;
    }

    @Override
    public FileReadQueue getQueue() {
        assert queue != null;
        return queue;
    }

    @Override
    public @Nullable TableReaderSnapshot getSnapshot() {
        return null;
    }

    @Override
    public long getUpdateTxn() {
        return -1;
    }

    @Override
    public boolean hasMappedPages() {
        return false;
    }

    @Override
    public long holdRowGroup(long bytes) {
        rowGroupBytes = bytes;
        if (!isMemoryLimited()) {
            if (bytes > (8L << 20)) {
                chunkStorages.setByteLimit(Math.min(128L << 20, bytes * 2));
            }
            return 0L;
        }
        if (bytes > 0L) {
            addHeldRowGroupBytes(bytes);
            return bytes;
        }
        return 0L;
    }

    @Override
    public boolean isExternal() {
        return true;
    }

    @Override
    public boolean isIndexed() {
        return false;
    }

    @Override
    public boolean isRowGroupMemoryTight(long bytes) {
        return waitingClaims.get() > 0 || !hasRoomForRowGroups(bytes * openReaderCount.get());
    }

    @Override
    public boolean isUsingIndex() {
        return false;
    }

    @Override
    public void leaveRowGroup(long bytes) {
        leaveRowGroup(bytes, -1);
    }

    @Override
    public void leaveRowGroup(long bytes, int generation) {
        if (bytes <= 0) {
            return;
        }
        while (true) {
            final long cur = heldRowGroupState.get();
            if (generation >= 0 && (int) (cur >>> HELD_BYTES_BITS) != generation) {
                return;
            }
            final long genBits = cur & ~HELD_BYTES_MASK;
            final long curBytes = cur & HELD_BYTES_MASK;
            assert curBytes >= bytes : "heldRowGroupBytes underflow: " + curBytes + " < " + bytes;
            final long nextBytes = Math.max(0L, curBytes - bytes);
            if (heldRowGroupState.compareAndSet(cur, genBits | nextBytes)) {
                break;
            }
        }
        if (waitingClaims.get() > 0) {
            wakeReaders();
        }
    }

    @Override
    public void limitRows(long lo, long hi) {
        assert lo >= 0 && hi >= lo;
        rowLo = lo;
        rowHi = hi;
        rewind();
    }

    @Override
    public MorselReader newReader(CairoConfiguration configuration, int batchRowCount, @Nullable BatchLatestPredicate predicate, boolean isFirst) {
        assert predicate == null;
        final IoParquetMorselReader reader = new IoParquetMorselReader(configuration, this, batchRowCount, isFirst);
        readers.add(reader);
        return reader;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public void open(SqlExecutionContext executionContext) throws SqlException {
        try {
            openWait.endPending();
            if (!isOpening) {
                clearTopKPruner();
                final SqlExecutionCircuitBreaker breaker = executionContext.getCircuitBreaker();
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                circuitBreaker = breaker;
                tracker = executionContext.getMemoryTracker();
                final FileReadPool pool = executionContext.getCairoEngine().getFileReadPool();
                final ParquetFooterCache footerCache = executionContext.getCairoEngine().getParquetFooterCache();
                isNonBlockingReadAllowed = isNonBlockingReadCandidate(executionContext, pool);
                queue = acquireConfiguredQueue(pool);
                if (ioFile == null || !ioFile.open(path, isDirectIo, queue, footerCache)) {
                    if (ioFile != null) {
                        ioFile.closePath();
                    }
                    ioFile = new IoParquetFile(configuration.getFilesFacade(), openWait::wake);
                    final boolean isOpened = ioFile.open(path, isDirectIo, queue, footerCache);
                    assert isOpened;
                }
                isOpening = true;
            }
            final FileTask pendingOpen = ioFile.getPendingOpen();
            if (pendingOpen != null) {
                while (pendingOpen.isPending()) {
                    openWait.observe();
                    if (!pendingOpen.isPending()) {
                        break;
                    }
                    openWait.await(executionContext);
                }
            }
            finishOpen(executionContext);
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable th) {
            final Throwable cleanup = release(th);
            if (cleanup == th) {
                throw th;
            }
            CairoException.rethrowCleanupFailure(cleanup);
        }
    }

    @Override
    public boolean openTail(SqlExecutionContext context) {
        return false;
    }

    @Override
    public long preDynamicFilterReportedSize() {
        if (!isOpen) {
            return -1;
        }
        return isStaticPruning() ? -1 : limit(rowCount);
    }

    @Override
    public void recordFullyReadColumns(int fileIndex, boolean isAllRead, IntHashSet columns) {
        synchronized (prefetchColumns) {
            if (isLateReadCollapsed) {
                isPrefetchAllColumns = true;
                prefetchColumns.clear();
                return;
            }
            if (hasActiveLateFilter() && isAllRead) {
                // While two-phase late materialization is still active and sampling, never
                // promote to PREFETCH_ALL from a single row group that happened to read late
                // columns; recordFullRowGroupFallbackPrefetch prefetches only the early filter
                // columns until adaptive collapse confirms >80% late bytes across multiple RGs.
                isPrefetchAllColumns = false;
                prefetchColumns.clear();
                return;
            }
            isPrefetchAllColumns = isAllRead;
            prefetchColumns.clear();
            if (!isAllRead && columns.size() > 0) {
                prefetchColumns.addAll(columns);
            }
        }
    }

    @Override
    public void release() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public long reportedSize() {
        if (!isOpen) {
            return -1;
        }
        if (isEmptyByRuntimeFilter) {
            return 0;
        }
        return hasRuntimeFilters() || isStaticPruning() ? -1 : limit(rowCount);
    }

    @Override
    public RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, Publishing publishing) {
        return retainRows(columns, earlyColumns, null, publishing, null);
    }

    @Override
    public RetainedRows retainRows(
            @Nullable IntList columns,
            @Nullable IntHashSet earlyColumns,
            @Nullable IntHashSet decidedEarlyColumns,
            Publishing publishing,
            @Nullable IntHashSet toldColumns
    ) {
        if (retainer != null) {
            throw new IllegalStateException("parquet scan rows are retained already");
        }
        retainer = IoRetainedRows.forParquetScan(this, configuration, columns, earlyColumns, decidedEarlyColumns, publishing, toldColumns);
        return retainer;
    }

    @Override
    public synchronized void rewind() {
        resetScanPrefilter();
        if (indexTask != null && !indexTask.release(false)) {
            indexTask = null;
        }
        isLoadingBloom = false;
        isBloomCheckedForRg = false;
        isLoadingPageIndex = false;
        pendingSlices.clear();
        pendingSliceCursor = 0;
        pendingSliceRg = -1;
        pendingSliceRgStart = 0;
        releaseAllAhead(null);
        resetLateReadCollapseState();
        rowGroupCursor = 0;
        currentRgStartRow = 0;
        resetCommonState(rowHi - rowLo);
    }

    @Override
    public TableScan.RowIds rowIds() {
        return retainer != null && retainer.hasLocatedColumns() ? TableScan.RowIds.TABLE : TableScan.RowIds.NONE;
    }

    @Override
    public RowRetention rowRetention() {
        return this;
    }

    @Override
    public boolean supportsComputedColumns() {
        return true;
    }

    @Override
    public void setScanPrefilter(@Nullable ScanPrefilter prefilter) {
        super.setScanPrefilter(prefilter);
        if (prefilter != null) {
            synchronized (prefetchColumns) {
                prefetchColumns.clear();
                isPrefetchAllColumns = false;
            }
        }
    }

    @Override
    public boolean supportsFilteredRewind() {
        return true;
    }

    @Override
    public boolean supportsScanPrefilter() {
        return true;
    }

    @Override
    public ChunkStorage takeChunkStorage() {
        final ChunkStorage storage = chunkStorages.take(true);
        storage.acquire();
        storage.open(tracker);
        return storage;
    }

    @Override
    public boolean tryReadParquetColumnStats(
            ParquetStatsRequest request,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        if (!isOpen || ioFile == null
                || hasRuntimeFilters() || isFilterListPrepared || isDynamicFilterListPrepared || hasRfPageFilters()
                || isEmptyByRuntimeFilter
                || rowLo != 0 || rowHi != Long.MAX_VALUE
                || rowGroupCursor != 0 || pendingSlices.size() > 0
                || topKOrderBy != 0 || scanPrefilter != null
                || (conditions != null && conditions.size() > 0)) {
            return false;
        }
        circuitBreaker.statefulThrowExceptionIfTripped();
        final ParquetFileDecoder decoder = ioFile.getDecoder();
        if (!request.readFromFileDecoder(decoder, columnMapping, metadata, tracker)) {
            return false;
        }
        ioFile.verifyUnchanged();
        hasAnalyzedClaim = true;
        hasAnalyzedParquet = true;
        return true;
    }

    @Override
    public boolean waitsAtOpen() {
        return isExplicitIo;
    }

    @Override
    public long workBound() {
        return -1;
    }

    void addOpenReader() {
        openReaderCount.incrementAndGet();
    }

    void cancelRowGroupMemoryWait(IoParquetMorselReader target) {
        if (target.isWaitingRowGroupMemory()) {
            target.setWaitingRowGroupMemory(false);
            final int remaining = waitingClaims.decrementAndGet();
            assert remaining >= 0;
        }
    }

    ChunkStorage openRetainedRowGroup(FileWindow.Listener listener, int rowGroup, ParquetColumnResolver resolver) {
        assert ioFile != null;
        final ChunkStorage storage = takeChunkStorage();
        try {
            storage.openRowGroup(listener, ioFile, rowGroup, resolver, null, -1);
            return storage;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(storage.letGo(th));
            throw th;
        }
    }

    void decrementActiveLateFilter() {
        while (true) {
            final int cur = activeLateFilterCount.get();
            if (cur <= 0) {
                return;
            }
            if (activeLateFilterCount.compareAndSet(cur, cur - 1)) {
                return;
            }
        }
    }

    boolean hasActiveLateFilter() {
        return isLateRead && activeLateFilterCount.get() > 0 && !isLateReadCollapsed;
    }

    void incrementActiveLateFilter() {
        activeLateFilterCount.incrementAndGet();
    }

    boolean isLateRead() {
        return isLateRead;
    }

    void recordLateReadSample(
            int rowGroup,
            IntHashSet filterColumns,
            long rgReadBytes,
            boolean hadAnyBatch,
            boolean hadCollect,
            boolean hadPayloadRead
    ) {
        if (isLateReadCollapsed || !isLateRead || ioFile == null || retainer != null || rgReadBytes <= 0) {
            return;
        }
        if (rowGroup < 0 || rowGroup >= rowGroupCount) {
            return;
        }
        final ParquetFileDecoder decoder = ioFile.getDecoder();
        long filterBytes = 0;
        long lateBytes = 0;
        final int colCount = columnMapping.getColumnCount();
        for (int i = 0; i < colCount; i++) {
            final int pqCol = columnMapping.getColumnIndex(i);
            if (pqCol < 0) {
                continue;
            }
            final long chunkSize = decoder.getChunkSize(rowGroup, pqCol);
            if (chunkSize <= 0) {
                continue;
            }
            if (filterColumns.contains(i)) {
                filterBytes += chunkSize;
            } else {
                lateBytes += chunkSize;
            }
        }
        if (lateBytes <= 0) {
            return;
        }
        final long effectiveLateRead;
        if ((!hadAnyBatch && !hadPayloadRead) || (hadCollect && !hadPayloadRead)) {
            effectiveLateRead = 0;
        } else {
            final long extra = rgReadBytes - filterBytes;
            effectiveLateRead = extra <= 0 ? 0 : Math.min(extra, lateBytes);
        }
        final long totalRead = lateReadSampledBytes.addAndGet(effectiveLateRead);
        final long totalPossible = lateReadPossibleBytes.addAndGet(lateBytes);
        final int sampled = lateReadSampledRgs.incrementAndGet();
        if (sampled >= LATE_COLLAPSE_MIN_RGS && totalPossible > 0 && totalRead * 5L > totalPossible * 4L) {
            isLateReadCollapsed = true;
            synchronized (prefetchColumns) {
                isPrefetchAllColumns = true;
                prefetchColumns.clear();
            }
        }
    }

    /**
     * Populates cross-RG read-ahead column sets after a full row group finishes when dictionary
     * filtering or packed row-list decoding bypassed {@link ChunkStorage#listFullyReadColumns}.
     * When late-read is inactive or has collapsed and the row group read &gt;80% of all projected
     * column bytes, prefetches all projected columns; while two-phase late-read is active,
     * prefetches only the early filter columns so selective queries never over-read late payload.
     */
    void recordFullRowGroupFallbackPrefetch(
            int rowGroup,
            long rgReadBytes,
            @Nullable IntHashSet lateFilterCols
    ) {
        if (ioFile == null || retainer != null || rowGroup < 0 || rowGroup >= rowGroupCount || rgReadBytes <= 0) {
            return;
        }
        final ParquetFileDecoder decoder = ioFile.getDecoder();
        synchronized (prefetchColumns) {
            if (isPrefetchAllColumns || prefetchColumns.size() > 0) {
                return;
            }
            final long projectedBytes = projectedRowGroupBytes(decoder, rowGroup);
            if (projectedBytes <= 0) {
                return;
            }
            if (isLateReadCollapsed || (!hasActiveLateFilter() && rgReadBytes * 5L > projectedBytes * 4L)) {
                isPrefetchAllColumns = true;
                prefetchColumns.clear();
                return;
            }
            final int colCount = decoder.getColumnCount();
            if (lateFilterCols != null) {
                for (int i = 0, n = lateFilterCols.size(); i < n; i++) {
                    final int pqCol = columnMapping.getColumnIndex(lateFilterCols.get(i));
                    if (pqCol >= 0 && pqCol < colCount) {
                        prefetchColumns.add(pqCol);
                    }
                }
            }
            if (isFilterListPrepared && filterList != null && filterList.size() > 0) {
                final int count = (int) (filterList.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
                for (int i = 0; i < count; i++) {
                    final int pqCol = (int) (filterList.get((long) i * ParquetRowGroupFilter.LONGS_PER_FILTER) & 0xFFFF_FFFFL);
                    if (pqCol >= 0 && pqCol < colCount) {
                        prefetchColumns.add(pqCol);
                    }
                }
            }
            if (prefetchColumns.size() > 0 && subsetRowGroupBytes(decoder, rowGroup, prefetchColumns) <= 0) {
                prefetchColumns.clear();
            }
        }
    }

    private void resetLateReadCollapseState() {
        isLateReadCollapsed = false;
        lateReadSampledRgs.set(0);
        lateReadSampledBytes.set(0);
        lateReadPossibleBytes.set(0);
    }

    void verifyFileUnchanged() {
        final IoParquetFile file = ioFile;
        if (file != null) {
            file.verifyUnchanged();
        }
    }

    synchronized boolean nextMorsel(IoParquetMorselReader target, int maxRows) {
        if (circuitBreaker != null) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        if (!isOpen || ioFile == null || isEmptyByRuntimeFilter || rowsLeft <= 0) {
            cancelRowGroupMemoryWait(target);
            releaseAllAhead(target);
            if (isOpen && ioFile != null && !isEmptyByRuntimeFilter) {
                ioFile.verifyUnchanged();
            }
            return false;
        }
        final ParquetFileDecoder decoder = ioFile.getDecoder();
        while (true) {
            if (pendingSliceCursor < pendingSlices.size()) {
                if (claimNextPendingSlice(target, decoder)) {
                    return true;
                }
                continue;
            }
            if (rowGroupCursor >= rowGroupCount) {
                cancelRowGroupMemoryWait(target);
                releaseAllAhead(target);
                ioFile.verifyUnchanged();
                return false;
            }
            final int rg = rowGroupCursor;
            final int rgSize = decoder.metadata().getRowGroupSize(rg);
            if (isLoadingBloom) {
                if (!completeBloomCheck(target, decoder, rg)) {
                    skippedRowGroups++;
                    rowGroupCursor++;
                    currentRgStartRow += rgSize;
                    isBloomCheckedForRg = false;
                    releaseAheadExact(rg, target);
                    continue;
                }
                isBloomCheckedForRg = true;
                if (skipLeft >= rgSize) {
                    skipLeft -= rgSize;
                    rowGroupCursor++;
                    currentRgStartRow += rgSize;
                    isBloomCheckedForRg = false;
                    releaseAheadExact(rg, target);
                    continue;
                }
            } else if (!isLoadingPageIndex) {
                releaseAheadBefore(rg, target);
                if (rgSize <= 0) {
                    rowGroupCursor++;
                    isBloomCheckedForRg = false;
                    continue;
                }
                if (!isBloomCheckedForRg) {
                    if (canSkipRowGroupOrStartBloom(target, decoder, rg)) {
                        skippedRowGroups++;
                        rowGroupCursor++;
                        currentRgStartRow += rgSize;
                        isBloomCheckedForRg = false;
                        releaseAheadExact(rg, target);
                        continue;
                    }
                    isBloomCheckedForRg = true;
                }
                if (skipLeft >= rgSize) {
                    skipLeft -= rgSize;
                    rowGroupCursor++;
                    currentRgStartRow += rgSize;
                    isBloomCheckedForRg = false;
                    releaseAheadExact(rg, target);
                    continue;
                }
            }
            final DirectLongList activeFilters = isDynamicFilterListPrepared
                    ? combinedFilterList
                    : (isFilterListPrepared ? filterList : null);
            final long activeBufEnd = isDynamicFilterListPrepared ? dynamicFilterBufEnd : filterBufEnd;
            final boolean hasFilters = (activeFilters != null && activeFilters.size() > 0) || hasRfPageFilters();
            final boolean sliceRg = isSlicingActive && !hasLargeFilteredDictionary(decoder, rg);
            final boolean isSliceNeeded = sliceRg && rgSize >= 2L * parquetPageIndexMinSliceRows;
            final boolean isPageIndexWanted = hasFilters || hasActiveLateFilter() || isSliceNeeded
                    || scanPrefilter != null
                    || isTopKPrefilterEligible()
                    || skipLeft > 0 || rowsLeft < rgSize;
            final boolean isPageIndexNeeded = isSliceNeeded || (isPageIndexWanted
                    && (ioFile.hasCachedTail() || projectedRowGroupBytes(decoder, rg) >= MIN_IO_PAGE_INDEX_RG_BYTES));
            if (isLoadingPageIndex || (!isPageIndexOom && decoder.hasPageIndex() && isPageIndexNeeded)) {
                if (!isLoadingPageIndex) {
                    releaseAheadBefore(rg, target);
                }
                if (!prepareRowGroupSlices(target, decoder, rg, rgSize, activeFilters, activeBufEnd)) {
                    skippedRowGroups++;
                    rowGroupCursor++;
                    currentRgStartRow += rgSize;
                    isBloomCheckedForRg = false;
                    releaseAheadExact(rg, target);
                    continue;
                }
                rowGroupCursor++;
                isBloomCheckedForRg = false;
                pendingSliceRg = rg;
                pendingSliceRgStart = currentRgStartRow;
                currentRgStartRow += rgSize;
                continue;
            }
            releaseAheadBefore(rg, target);
            if (!hasAheadFor(rg)) {
                awaitRowGroupMemory(target);
            } else {
                cancelRowGroupMemoryWait(target);
            }
            rowGroupCursor++;
            isBloomCheckedForRg = false;
            final long rgStart = currentRgStartRow;
            currentRgStartRow += rgSize;

            final int sliceLo = (int) skipLeft;
            skipLeft = 0;
            final int avail = rgSize - sliceLo;
            final int sliceRows = (int) Math.min(avail, rowsLeft);
            final int sliceHi = sliceLo + sliceRows;
            rowsLeft -= sliceRows;

            final ChunkStorage prepared = hasAheadFor(rg) ? takeAheadHead() : null;
            ioFile.acquire();
            hasAnalyzedClaim = true;
            hasAnalyzedParquet = true;
            target.claimRowGroup(ioFile, rg, prepared, sliceLo, sliceHi, Rows.toRowID(1, rgStart + sliceLo));
            if (rowsLeft > 0) {
                prefetchNext(target, decoder);
            }
            return true;
        }
    }

    private boolean claimNextPendingSlice(IoParquetMorselReader target, ParquetFileDecoder decoder) {
        final int sLo = (int) pendingSlices.getQuick(pendingSliceCursor);
        final int sHi = (int) pendingSlices.getQuick(pendingSliceCursor + 1);
        final int sliceLen = sHi - sLo;
        if (sliceLen <= 0) {
            advancePendingSliceCursor();
            return false;
        }
        if (skipLeft >= sliceLen) {
            skipLeft -= sliceLen;
            advancePendingSliceCursor();
            return false;
        }
        final int rg = pendingSliceRg;
        releaseAheadBefore(rg, target);
        final boolean isSingleSlice = pendingSlices.size() == 2;
        if (!isSingleSlice || !hasAheadFor(rg)) {
            awaitRowGroupMemory(target);
        } else {
            cancelRowGroupMemoryWait(target);
        }
        final long rgStart = pendingSliceRgStart;
        advancePendingSliceCursor();

        final int adjLo = sLo + (int) skipLeft;
        skipLeft = 0;
        final int avail = sHi - adjLo;
        final int sliceRows = (int) Math.min(avail, rowsLeft);
        final int adjHi = adjLo + sliceRows;
        rowsLeft -= sliceRows;

        final ChunkStorage prepared;
        if (isSingleSlice && hasAheadFor(rg)) {
            prepared = takeAheadHead();
        } else {
            prepared = null;
            if (!isSingleSlice) {
                releaseAheadExact(rg, target);
            }
        }
        ioFile.acquire();
        hasAnalyzedClaim = true;
        hasAnalyzedParquet = true;
        target.claimRowGroup(ioFile, rg, prepared, adjLo, adjHi, Rows.toRowID(1, rgStart + adjLo));
        if (pendingSliceCursor >= pendingSlices.size() && rowsLeft > 0) {
            prefetchNext(target, decoder);
        }
        return true;
    }

    private void advancePendingSliceCursor() {
        pendingSliceCursor += 2;
        if (pendingSliceCursor >= pendingSlices.size()) {
            pendingSlices.clear();
            pendingSliceCursor = 0;
            pendingSliceRg = -1;
            pendingSliceRgStart = 0;
        }
    }

    private boolean prepareRowGroupSlices(
            IoParquetMorselReader target,
            ParquetFileDecoder decoder,
            int rg,
            int rgSize,
            @Nullable DirectLongList activeFilters,
            long activeBufEnd
    ) {
        final boolean hasRf = hasRfPageFilters();
        final boolean hasFilters = (activeFilters != null && activeFilters.size() > 0) || hasRf;
        final DirectLongList submitStubs = hasRf ? rfPageFilterStubs : (hasFilters ? activeFilters : null);
        if (!isLoadingPageIndex) {
            pendingSlices.clear();
            pendingSliceCursor = 0;
            // Synchronous warm fast path: when all required OffsetIndex/ColumnIndex bytes are
            // already resident in memory (cached tail buffer or already loaded), avoid submitting
            // an async PageIndexTask and suspending the driver.
            if (!queue.hasReleaseObservers()) {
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
                    final int syncBufs = ioFile.tryLoadRgIndexBuffersSync(
                            rg,
                            submitStubs,
                            projectedParquetCols,
                            gapBytes,
                            hasFilters,
                            syncPlannedRanges,
                            syncBufMeta
                    );
                    if (syncBufs >= 0) {
                        final int syncPruneCount;
                        try {
                            syncPruneCount = hasFilters && syncBufs > 0
                                    ? pruneRowGroupPagesFromBuffers(decoder, rg, syncBufMeta, syncBufs, activeFilters, activeBufEnd, hasRf)
                                    : -1;
                        } finally {
                            syncBufMeta.clear();
                        }
                        return buildRowGroupSlices(decoder, rg, rgSize, syncPruneCount, hasFilters);
                    }
                } catch (CairoException e) {
                    if (syncBufMeta != null) {
                        syncBufMeta.clear();
                    }
                    if (e.isOutOfMemory()) {
                        isPageIndexOom = true;
                        pendingSlices.clear();
                        pendingSliceCursor = 0;
                        pendingSlices.add(0);
                        pendingSlices.add(rgSize);
                        return true;
                    }
                    throw e;
                }
            }
            if (indexTask == null) {
                indexTask = new IoParquetFile.PageIndexTask(this::wakeReaders);
            }
            try {
                indexTask.submit(
                        queue,
                        ioFile,
                        rg,
                        submitStubs,
                        projectedParquetCols,
                        gapBytes,
                        hasFilters,
                        tracker
                );
            } catch (CairoException e) {
                if (e.isOutOfMemory()) {
                    isPageIndexOom = true;
                    indexTask.finish();
                    pendingSlices.add(0);
                    pendingSlices.add(rgSize);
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
            if (bytes > 0) {
                pageIndexReadBytes += bytes;
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, bytes);
                    metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, bytes);
                }
            }
            indexTask.check();
            if (indexTask.hasOom()) {
                isPageIndexOom = true;
            }
            if (hasFilters && indexTask.getValidBufs() > 0) {
                pruneCount = pruneRowGroupPagesFromBuffers(
                        decoder,
                        rg,
                        indexTask.getBufMeta(),
                        indexTask.getValidBufs(),
                        activeFilters,
                        activeBufEnd,
                        hasRf
                );
            }
        } finally {
            indexTask.finish();
        }
        return buildRowGroupSlices(decoder, rg, rgSize, pruneCount, hasFilters);
    }

    private int pruneRowGroupPagesFromBuffers(
            ParquetFileDecoder decoder,
            int rg,
            DirectLongList bufMeta,
            int validBufs,
            @Nullable DirectLongList activeFilters,
            long activeBufEnd,
            boolean hasRf
    ) {
        if (tmpPruneRanges == null) {
            tmpPruneRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (hasRf) {
            final DirectLongList staticList = isFilterListPrepared ? filterList : null;
            final long staticEnd = isFilterListPrepared ? filterBufEnd : 0;
            final int pruneCount = decoder.pruneRowGroupPagesWithRf(
                    rg,
                    ioFile.getFileSize(),
                    0,
                    bufMeta,
                    validBufs,
                    staticList,
                    staticEnd,
                    rfPageFilters,
                    rfPageStatsBuf,
                    tmpPruneRanges
            );
            reportDynamicPageStats();
            return pruneCount;
        }
        return decoder.pruneRowGroupPagesFromBuffers(
                rg,
                ioFile.getFileSize(),
                bufMeta,
                validBufs,
                activeFilters,
                activeBufEnd,
                tmpPruneRanges
        );
    }

    private boolean buildRowGroupSlices(
            ParquetFileDecoder decoder,
            int rg,
            int rgSize,
            int pruneCount,
            boolean hasFilters
    ) {
        if (pruneCount == 0) {
            return false;
        }
        final int minSlice = parquetPageIndexMinSliceRows;
        final boolean sliceRg = isSlicingActive && !hasLargeFilteredDictionary(decoder, rg);
        if (pruneCount < 0) {
            if (!hasFilters && (skipLeft > 0 || rowsLeft < rgSize)) {
                final long lo = skipLeft;
                final long hi = Math.min(rgSize, lo + rowsLeft);
                if (lo < hi) {
                    appendSliceInterval(decoder, rg, lo, hi, sliceRg, minSlice);
                }
                skipLeft = 0;
            } else {
                appendSliceInterval(decoder, rg, 0, rgSize, sliceRg, minSlice);
            }
        } else {
            for (int i = 0; i < pruneCount; i++) {
                final long lo = Math.max(0L, tmpPruneRanges.get(2L * i));
                final long hi = Math.min(rgSize, tmpPruneRanges.get(2L * i + 1));
                if (lo < hi) {
                    appendSliceInterval(decoder, rg, lo, hi, sliceRg, minSlice);
                }
            }
        }
        return pendingSlices.size() > 0;
    }

    void registerDictionaryFilterColumns(@Nullable IntHashSet columns) {
        if (columns == null || columns.size() == 0) {
            return;
        }
        synchronized (dictFilterColumns) {
            dictFilterColumns.addAll(columns);
        }
    }

    private boolean hasLargeFilteredDictionary(ParquetFileDecoder decoder, int rg) {
        synchronized (dictFilterColumns) {
            if (dictFilterColumns.size() == 0) {
                return false;
            }
            final int colCount = columnMapping.getColumnCount();
            for (int i = 0, n = dictFilterColumns.size(); i < n; i++) {
                final int scanCol = dictFilterColumns.get(i);
                if (scanCol >= 0 && scanCol < colCount) {
                    final int pqCol = columnMapping.getColumnIndex(scanCol);
                    if (pqCol >= 0 && decoder.getDictionaryPageSize(rg, pqCol) >= LARGE_DICT_NO_SLICE_BYTES) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private long projectedRowGroupBytes(ParquetFileDecoder decoder, int rg) {
        if (projectedParquetCols == null) {
            return 0;
        }
        long total = 0;
        for (long i = 0, n = projectedParquetCols.size(); i < n; i++) {
            final int col = projectedParquetCols.get(i);
            if (col >= 0) {
                total += decoder.getChunkSize(rg, col);
            }
        }
        return total;
    }

    private long subsetRowGroupBytes(ParquetFileDecoder decoder, int rg, IntHashSet fileCols) {
        long total = 0;
        final int colCount = decoder.getColumnCount();
        for (int i = 0, n = fileCols.size(); i < n; i++) {
            final int col = fileCols.get(i);
            if (col >= 0 && col < colCount) {
                total += decoder.getChunkSize(rg, col);
            }
        }
        return total;
    }

    private void appendSliceInterval(
            ParquetFileDecoder decoder,
            int rg,
            long ivLo,
            long ivHi,
            boolean canSlice,
            int minSlice
    ) {
        final long span = ivHi - ivLo;
        if (canSlice && minSlice > 0 && span >= 2L * minSlice) {
            final int targetSlices = (int) Math.min(frameSplitDrivers * 2L, span / minSlice);
            if (targetSlices > 1) {
                if (tmpSliceRanges == null) {
                    tmpSliceRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                }
                final int sliceCount = decoder.computeRgPageSlices(
                        rg,
                        projectedParquetCols,
                        (int) ivLo,
                        (int) ivHi,
                        targetSlices,
                        minSlice,
                        tmpSliceRanges
                );
                if (sliceCount > 0) {
                    for (int s = 0; s < sliceCount; s++) {
                        pendingSlices.add(tmpSliceRanges.get(2L * s));
                        pendingSlices.add(tmpSliceRanges.get(2L * s + 1));
                    }
                    return;
                }
            }
        }
        pendingSlices.add(ivLo);
        pendingSlices.add(ivHi);
    }

    private FileReadQueue acquireConfiguredQueue(FileReadPool pool) {
        final FileReadQueue q = pool.acquireQueue();
        q.setTryNonBlocking(isNonBlockingReadAllowed);
        return q;
    }

    private void addHeldRowGroupBytes(long bytes) {
        while (true) {
            final long cur = heldRowGroupState.get();
            final long genBits = cur & ~HELD_BYTES_MASK;
            final long curBytes = cur & HELD_BYTES_MASK;
            final long nextBytes = bytes >= HELD_BYTES_MASK - curBytes ? HELD_BYTES_MASK : curBytes + bytes;
            if (heldRowGroupState.compareAndSet(cur, genBits | nextBytes)) {
                return;
            }
        }
    }

    private void awaitRowGroupMemory(IoParquetMorselReader target) {
        target.observeReads();
        if (!target.isWaitingRowGroupMemory()) {
            target.setWaitingRowGroupMemory(true);
            waitingClaims.incrementAndGet();
        }
        if (lacksRowGroupMemory()) {
            target.freeSpareMemory();
            if (lacksRowGroupMemory()) {
                if (pageWaitObserver != null) {
                    pageWaitObserver.run();
                }
                target.suspend();
                throw QueryPendingException.INSTANCE;
            }
        }
        cancelRowGroupMemoryWait(target);
    }

    private boolean hasRfPageFilters() {
        return rfPageFilters != null && rfPageFilters.size() > 0;
    }

    private boolean canSkipRowGroupOrStartBloom(IoParquetMorselReader target, ParquetFileDecoder decoder, int rowGroupIndex) {
        final boolean hasRf = hasRfPageFilters();
        if (!hasRf && !isFilterListPrepared) {
            return canSkipRowGroup(rowGroupIndex, decoder, true);
        }
        final DirectLongList staticList = isFilterListPrepared ? filterList : null;
        final long staticEnd = isFilterListPrepared ? filterBufEnd : 0;
        if (hasRf) {
            final int code = decoder.canSkipRowGroupWithRf(rowGroupIndex, null, 0, staticList, staticEnd, rfPageFilters);
            if (code == -1) {
                ParquetRowGroupFilter.recordRowGroupSkipped();
                return true;
            }
            if (code >= 0) {
                if (rfPageSourceIndexes != null && code < rfPageSourceIndexes.size()) {
                    runtimeFilters.onDynamicRowGroupByRfIndex(rfPageSourceIndexes.getQuick(code));
                }
                return true;
            }
        } else if (ParquetRowGroupFilter.canSkipRowGroup(rowGroupIndex, decoder, filterList, filterBufEnd)) {
            return true;
        }
        if (!isPageIndexOom && decoder.hasBloomFilters() && rfBloomCols != null && rfBloomCols.size() > 0) {
            if (tmpBloomRanges == null) {
                tmpBloomRanges = new DirectLongList(8, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            }
            tmpBloomRanges.reopen();
            tmpBloomRanges.clear();
            final int planned = decoder.planRgBloomRanges(rowGroupIndex, rfBloomCols, ioFile.getFileSize(), gapBytes, tmpBloomRanges);
            if (planned > 0) {
                if (tmpCachedBloomMeta == null) {
                    tmpCachedBloomMeta = new DirectLongList(3, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                }
                tmpCachedBloomMeta.reopen();
                tmpCachedBloomMeta.clear();
                if (ioFile.tryCachedTailCoverage(tmpBloomRanges, planned, tmpCachedBloomMeta)) {
                    final int bloomCode = decoder.canSkipRowGroupWithRf(
                            rowGroupIndex, tmpCachedBloomMeta, 1, staticList, staticEnd, hasRf ? rfPageFilters : null
                    );
                    if (bloomCode == -1) {
                        ParquetRowGroupFilter.recordRowGroupSkipped();
                        return true;
                    }
                    if (bloomCode >= 0) {
                        if (rfPageSourceIndexes != null && bloomCode < rfPageSourceIndexes.size()) {
                            runtimeFilters.onDynamicRowGroupByRfIndex(rfPageSourceIndexes.getQuick(bloomCode));
                        }
                        return true;
                    }
                } else {
                    if (indexTask == null) {
                        indexTask = new IoParquetFile.PageIndexTask(this::wakeReaders);
                    }
                    try {
                        indexTask.submitBloom(queue, ioFile, rowGroupIndex, rfBloomCols, gapBytes, tracker);
                        isLoadingBloom = true;
                    } catch (CairoException e) {
                        if (e.isOutOfMemory()) {
                            isPageIndexOom = true;
                            indexTask.finish();
                        } else {
                            throw e;
                        }
                    }
                    if (isLoadingBloom) {
                        return !completeBloomCheck(target, decoder, rowGroupIndex);
                    }
                }
            }
        }
        return finishRowGroupSurvivedStatsAndBloom(rowGroupIndex, decoder);
    }

    private boolean completeBloomCheck(IoParquetMorselReader target, ParquetFileDecoder decoder, int rowGroupIndex) {
        target.observeReads();
        if (indexTask.isInFlight()) {
            throw target.suspend();
        }
        isLoadingBloom = false;
        final boolean hasRf = hasRfPageFilters();
        int bloomCode = -2;
        try {
            final long bytes = indexTask.getReadBytes();
            if (bytes > 0) {
                pageIndexReadBytes += bytes;
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, bytes);
                    metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, bytes);
                }
            }
            indexTask.check();
            if (indexTask.hasOom()) {
                isPageIndexOom = true;
            }
            if (indexTask.getValidBufs() > 0) {
                final DirectLongList staticList = isFilterListPrepared ? filterList : null;
                final long staticEnd = isFilterListPrepared ? filterBufEnd : 0;
                bloomCode = decoder.canSkipRowGroupWithRf(
                        rowGroupIndex,
                        indexTask.getBufMeta(),
                        indexTask.getValidBufs(),
                        staticList,
                        staticEnd,
                        hasRf ? rfPageFilters : null
                );
            }
        } finally {
            indexTask.finish();
        }
        if (bloomCode == -1) {
            ParquetRowGroupFilter.recordRowGroupSkipped();
            return false;
        }
        if (bloomCode >= 0) {
            if (rfPageSourceIndexes != null && bloomCode < rfPageSourceIndexes.size()) {
                runtimeFilters.onDynamicRowGroupByRfIndex(rfPageSourceIndexes.getQuick(bloomCode));
            }
            return false;
        }
        return !finishRowGroupSurvivedStatsAndBloom(rowGroupIndex, decoder);
    }

    private boolean finishRowGroupSurvivedStatsAndBloom(int rowGroupIndex, ParquetFileDecoder decoder) {
        if (hasRfPageFilters()) {
            final boolean hasUnmatchedDynamic = isDynamicFilterListPrepared
                    && (rfPageSourceIndexes == null || rfPageSourceIndexes.size() < rfPageInputCount);
            if (hasUnmatchedDynamic) {
                if (ParquetRowGroupFilter.canSkipRowGroupWithDynamic(
                        rowGroupIndex,
                        decoder,
                        combinedFilterList,
                        dynamicFilterBufEnd,
                        dynamicStaticEntryCount,
                        dynamicConditionIndexes,
                        dynamicStaticConditionCount,
                        dynamicSingleFilterScratch,
                        runtimeFilters
                )) {
                    return true;
                }
            } else {
                runtimeFilters.onDynamicRowGroupByRfIndex(-1);
            }
        } else if (isDynamicFilterListPrepared) {
            if (ParquetRowGroupFilter.canSkipRowGroupWithDynamic(
                    rowGroupIndex,
                    decoder,
                    combinedFilterList,
                    dynamicFilterBufEnd,
                    dynamicStaticEntryCount,
                    dynamicConditionIndexes,
                    dynamicStaticConditionCount,
                    dynamicSingleFilterScratch,
                    runtimeFilters
            )) {
                return true;
            }
        }
        return canSkipByTopKBar(rowGroupIndex, decoder, true);
    }

    private void reportDynamicPageStats() {
        if (rfPageSourceIndexes != null && rfPageStatsBuf != null) {
            final int m = rfPageSourceIndexes.size();
            if (rfPageStatsBuf.size() >= 2L * m) {
                for (int k = 0; k < m; k++) {
                    final long pruned = rfPageStatsBuf.get(2L * k);
                    final long total = rfPageStatsBuf.get(2L * k + 1);
                    if (total > 0) {
                        runtimeFilters.onDynamicPageStats(rfPageSourceIndexes.getQuick(k), pruned, total);
                    }
                }
            }
        }
    }

    private boolean canSkipRowGroup(int rowGroupIndex, ParquetFileDecoder decoder, boolean notifyDynamicListener) {
        if (!notifyDynamicListener) {
            try {
                if (hasRfPageFilters()) {
                    final DirectLongList staticList = isFilterListPrepared ? filterList : null;
                    final long staticEnd = isFilterListPrepared ? filterBufEnd : 0;
                    if (decoder.canSkipRowGroupWithRf(rowGroupIndex, null, 0, staticList, staticEnd, rfPageFilters) != -2) {
                        return true;
                    }
                }
                if (isDynamicFilterListPrepared && decoder.canSkipRowGroup(rowGroupIndex, combinedFilterList, dynamicFilterBufEnd)) {
                    return true;
                }
                if (isFilterListPrepared && decoder.canSkipRowGroup(rowGroupIndex, filterList, filterBufEnd)) {
                    return true;
                }
            } catch (CairoException ignored) {
                return false;
            }
            return canSkipByTopKBar(rowGroupIndex, decoder, false);
        }
        if (isDynamicFilterListPrepared) {
            if (ParquetRowGroupFilter.canSkipRowGroupWithDynamic(
                    rowGroupIndex,
                    decoder,
                    combinedFilterList,
                    dynamicFilterBufEnd,
                    dynamicStaticEntryCount,
                    dynamicConditionIndexes,
                    dynamicStaticConditionCount,
                    dynamicSingleFilterScratch,
                    runtimeFilters
            )) {
                return true;
            }
            return canSkipByTopKBar(rowGroupIndex, decoder, true);
        }
        if (isFilterListPrepared) {
            if (ParquetRowGroupFilter.canSkipRowGroup(rowGroupIndex, decoder, filterList, filterBufEnd)) {
                return true;
            }
        }
        return canSkipByTopKBar(rowGroupIndex, decoder, true);
    }

    private boolean canSkipByTopKBar(int rowGroupIndex, ParquetFileDecoder decoder, boolean isCounted) {
        final long orderBy = topKOrderBy;
        final int scanCol = topKScanColumn;
        final int scanColType = topKScanColumnType;
        if (orderBy == 0 || scanCol < 0 || skipLeft != 0 || rowLo != 0 || rowHi != Long.MAX_VALUE
                || rowGroupIndex < 0 || rowGroupIndex >= decoder.metadata().getRowGroupCount()) {
            return false;
        }
        final int colIdx = columnMapping.getColumnIndex(scanCol);
        if (colIdx < 0 || colIdx >= decoder.getColumnCount()) {
            return false;
        }
        if (ColumnType.setDesignatedTimestampBit(decoder.getColumnType(colIdx), false)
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
        return TableScan.evalTopKBarSkip(orderBy, colIdx, scanColType, rowGroupIndex, decoder, topKBoundScratch, topKFilterList, isCounted);
    }

    private int copyPrefetchColumns(IntHashSet target) {
        synchronized (prefetchColumns) {
            final boolean isTopKPrefilter = isTopKPrefilterEligible();
            if (isPrefetchAllColumns) {
                return scanPrefilter != null || isTopKPrefilter ? PREFETCH_NONE : PREFETCH_ALL;
            }
            if (prefetchColumns.size() > 0) {
                if (isTopKPrefilter) {
                    // Suppress ahead prefetch when the subset includes any wide variable-size column
                    // (e.g. WHERE URL LIKE read before the bar tightened); keep narrow fixed-width
                    // prefetch (such as the Top-K key column) active for overlapped async I/O.
                    final ParquetFileDecoder decoder = ioFile != null ? ioFile.getDecoder() : null;
                    if (decoder == null || containsVarSizeFileColumn(decoder, prefetchColumns)) {
                        return PREFETCH_NONE;
                    }
                }
                target.clear();
                target.addAll(prefetchColumns);
                return PREFETCH_SUBSET;
            }
            return PREFETCH_NONE;
        }
    }

    private static boolean containsVarSizeFileColumn(ParquetFileDecoder decoder, IntHashSet fileCols) {
        final int colCount = decoder.getColumnCount();
        for (int i = 0, n = fileCols.size(); i < n; i++) {
            final int colIdx = fileCols.get(i);
            if (colIdx >= 0 && colIdx < colCount && ColumnType.isVarSize(decoder.getColumnType(colIdx))) {
                return true;
            }
        }
        return false;
    }

    private void finishOpen(SqlExecutionContext executionContext) throws SqlException {
        assert ioFile != null;
        ioFile.checkOpen();
        footerReadBytes = ioFile.getFooterReadBytes();
        metrics = PlanAnalysis.metricsOf(executionContext);
        if (metrics != null && footerReadBytes > 0) {
            metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, footerReadBytes);
            metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, ioFile.getFooterNeededBytes());
        }
        final ParquetFileDecoder decoder = ioFile.getDecoder();
        columnMapping.clear();
        if (!ReadParquetRecordCursor.canProjectMetadata(metadata, decoder, null, columnMapping, isBinaryAsString)) {
            throw TableReferenceOutOfDateException.of(path);
        }
        rowCount = decoder.metadata().getRowCount();
        rowGroupCount = decoder.metadata().getRowGroupCount();
        skippedRowGroups = 0;
        aheadReadBytes = 0;
        pageIndexReadBytes = 0;
        isEmptyByRuntimeFilter = false;
        isFilterListPrepared = false;
        isDynamicFilterListPrepared = false;
        isLoadingBloom = false;
        isBloomCheckedForRg = false;
        isLoadingPageIndex = false;
        isPageIndexOom = false;
        clearRfPageBuffers();
        filterBufEnd = 0;
        dynamicFilterBufEnd = 0;
        if (retainer != null) {
            retainer.bind(ioFile, columnMapping);
        }
        if (projectedParquetCols == null) {
            projectedParquetCols = new DirectIntList(
                    Math.max(16, columnMapping.getColumnCount()),
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                    true
            );
        } else {
            projectedParquetCols.clear();
        }
        final IntHashSet early = earlyColumns();
        for (int i = 0, n = columnMapping.getColumnCount(); i < n; i++) {
            if (early != null && !early.contains(i)) {
                continue;
            }
            final int pqCol = columnMapping.getColumnIndex(i);
            if (pqCol >= 0) {
                projectedParquetCols.add(pqCol);
            }
        }
        frameSplitDrivers = BatchRuntime.executionDriverCount(executionContext);
        parquetPageIndexMinSliceRows = configuration.getParquetPageIndexMinSliceRows();
        isSlicingActive = frameSplitDrivers > 1 && rowGroupCount < frameSplitDrivers * 2;
        if (conditions != null) {
            for (int i = 0, n = conditions.size(); i < n; i++) {
                conditions.getQuick(i).init(executionContext);
            }
            isFilterListPrepared = filterList != null && ParquetRowGroupFilter.prepareFilterList(
                    decoder.metadata(),
                    conditions,
                    filterList,
                    filterValues,
                    false,
                    null,
                    isBinaryAsString
            );
            if (isFilterListPrepared) {
                filterBufEnd = filterValues.getAddress() + filterValues.getAppendOffset();
                populateStaticBloomCols();
            }
        }
        runtimeFilters.resetForOpen(true);
        pageWaitObserver = executionContext.getCairoEngine().getBatchTestHooks().getPageWaitObserver();
        waitingClaims.set(0);
        openReaderCount.set(0);
        activeLateFilterCount.set(0);
        rowGroupBytes = 0;
        resetHeldRowGroupState();
        chunkStorages.open(tracker);
        final MemoryTracker activeTracker = tracker;
        final long limit = activeTracker != null ? activeTracker.getEffectiveLimit() : 0;
        chunkStorages.setByteLimit(limit > 0 ? Math.min(16L << 20, limit >>> 4) : (16L << 20));
        synchronized (prefetchColumns) {
            prefetchColumns.clear();
            isPrefetchAllColumns = false;
        }
        synchronized (dictFilterColumns) {
            dictFilterColumns.clear();
        }
        resetScanPrefilter();
        beginAnalysis(PlanAnalysis.of(executionContext), 0);
        isOpen = true;
        resetBounds();
        rewind();
    }

    private long getHeldRowGroupBytes() {
        return heldRowGroupState.get() & HELD_BYTES_MASK;
    }

    private boolean hasRoomForRowGroups(long bytes) {
        final MemoryTracker t = tracker;
        if (t == null) {
            return true;
        }
        final long limit = t.getEffectiveLimit();
        if (limit <= 0) {
            return true;
        }
        final long spare = t.getBudget().availableAheadBytes() + getHeldRowGroupBytes();
        return bytes <= Math.min(limit / 4, spare / 2);
    }

    private boolean isMemoryLimited() {
        final MemoryTracker t = tracker;
        return t != null && t.getEffectiveLimit() > 0;
    }

    private boolean isNonBlockingReadCandidate(SqlExecutionContext executionContext, FileReadPool pool) {
        if (isDirectIo || pool.getWorkerCount() == 0 || !configuration.getFilesFacade().isCachingSafe()) {
            return false;
        }
        final BatchTestHooks hooks = executionContext.getCairoEngine().getBatchTestHooks();
        return hooks.getReadAheadObserver() == null
                && hooks.getPageWaitObserver() == null
                && hooks.getPendingInjection() == null
                && !pool.hasReleaseObservers();
    }

    private boolean isStaticPruning() {
        return isFilterListPrepared;
    }

    private boolean lacksRowGroupMemory() {
        final long held = isMemoryLimited() ? getHeldRowGroupBytes() : 0;
        return held > 0 && !hasRoomForRowGroups(held + rowGroupBytes);
    }

    private void markEmptyByRuntimeFilter() {
        isEmptyByRuntimeFilter = true;
        rowGroupCursor = rowGroupCount;
        releaseAllAhead(null);
    }

    private void prefetchNext(IoParquetMorselReader target, ParquetFileDecoder decoder) {
        final FileReadQueue activeQueue = queue;
        if (ioFile == null || activeQueue == null || !activeQueue.isAsync()
                || activeQueue.isWarmInlineConfirmed()
                || isSlicingActive || pendingSliceCursor < pendingSlices.size()
                || target.isBriefConsumer() || rowHi != Long.MAX_VALUE || skipLeft > 0
                || retainer != null || isMemoryLimited() || isEmptyByRuntimeFilter || isSinkAdmitting) {
            return;
        }
        final boolean hasActiveBloom = !isPageIndexOom && decoder.hasBloomFilters()
                && rfBloomCols != null && rfBloomCols.size() > 0;
        final int maxSlots = hasActiveBloom ? 1 : MAX_AHEAD_SLOTS;
        if (aheadCount >= maxSlots) {
            return;
        }
        final int prefetchMode = copyPrefetchColumns(aheadColumns);
        if (prefetchMode == PREFETCH_NONE) {
            return;
        }
        int candidate = aheadCount > 0 ? Math.max(rowGroupCursor, lastAheadRowGroup() + 1) : rowGroupCursor;
        while (aheadCount < maxSlots && candidate < rowGroupCount) {
            final int rg = candidate++;
            if (decoder.metadata().getRowGroupSize(rg) <= 0) {
                continue;
            }
            if (canSkipRowGroup(rg, decoder, false)) {
                continue;
            }
            final long projectedBytes = Math.max(4096L, projectedRowGroupBytes(decoder, rg));
            if (aheadCount > 0 && aheadTotalBytes + projectedBytes > MAX_AHEAD_BYTES) {
                break;
            }
            ChunkStorage storage = null;
            try {
                storage = takeChunkStorage();
                storage.openRowGroup(aheadListener, ioFile, rg, target.getColumnResolver(), null, -1);
                final long capacityBytes = storage.window.getCapacity();
                final long slotBytes = Math.max(4096L, capacityBytes);
                if (aheadCount > 0 && aheadTotalBytes + slotBytes > MAX_AHEAD_BYTES) {
                    final ChunkStorage toRelease = storage;
                    storage = null;
                    CairoException.rethrowCleanupFailure(toRelease.letGo(null));
                    break;
                }
                storage.readAhead(prefetchMode == PREFETCH_ALL ? null : aheadColumns);
                recordIoRowGroupPrefetch();
                final long held = holdRowGroup(capacityBytes);
                pushAhead(storage, rg, held, slotBytes);
            } catch (Throwable th) {
                final boolean isOom = th instanceof CairoException e && e.isOutOfMemory();
                Throwable failure = isOom ? null : th;
                if (storage != null) {
                    failure = storage.letGo(failure);
                }
                if (failure != null) {
                    CairoException.rethrowCleanupFailure(failure);
                }
                break;
            }
        }
    }

    private void clearRfPageBuffers() {
        if (rfPageFilters != null) {
            rfPageFilters.clear();
        }
        if (rfPageFilterStubs != null) {
            rfPageFilterStubs.clear();
        }
        if (rfPageStatsBuf != null) {
            rfPageStatsBuf.clear();
        }
        if (rfPageSourceIndexes != null) {
            rfPageSourceIndexes.clear();
        }
        if (rfBloomCols != null) {
            rfBloomCols.clear();
        }
        rfPageInputCount = 0;
    }

    private void populateStaticBloomCols() {
        if (!isFilterListPrepared || filterList == null || filterList.size() == 0) {
            return;
        }
        final int count = (int) (filterList.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
        if (rfBloomCols == null) {
            rfBloomCols = new DirectIntList(Math.max(4, count), MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        rfBloomCols.reopen();
        rfBloomCols.clear();
        for (int i = 0; i < count; i++) {
            final long packed = filterList.get((long) i * ParquetRowGroupFilter.LONGS_PER_FILTER);
            if (((packed >>> 56) & 0x7FL) == PushdownFilterCondition.OP_EQ) {
                addUniqueBloomCol((int) (packed & 0xFFFF_FFFFL));
            }
        }
    }

    private void addUniqueBloomCol(int pqCol) {
        if (pqCol < 0 || rfBloomCols == null) {
            return;
        }
        for (long i = 0, n = rfBloomCols.size(); i < n; i++) {
            if (rfBloomCols.get(i) == pqCol) {
                return;
            }
        }
        rfBloomCols.add(pqCol);
    }

    private void prepareDynamicPageFilters(
            @Nullable IntList scanCols,
            @Nullable IntList columnTypes,
            @Nullable LongList rfHandles
    ) {
        releaseAllAhead(null);
        if (scanCols == null || scanCols.size() == 0 || columnTypes == null || rfHandles == null || ioFile == null) {
            clearRfPageBuffers();
            populateStaticBloomCols();
            return;
        }
        final int n = scanCols.size();
        if (rfPageFilters == null) {
            rfPageFilters = new DirectLongList(2L * n, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        rfPageFilters.reopen();
        rfPageFilters.clear();
        if (rfPageFilterStubs == null) {
            rfPageFilterStubs = new DirectLongList((long) (n + 4) * ParquetRowGroupFilter.LONGS_PER_FILTER, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        rfPageFilterStubs.reopen();
        rfPageFilterStubs.clear();
        if (rfPageStatsBuf == null) {
            rfPageStatsBuf = new DirectLongList(2L * n, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        rfPageStatsBuf.reopen();
        rfPageStatsBuf.clear();
        rfPageStatsBuf.ensureCapacity(2L * n);
        if (rfPageSourceIndexes == null) {
            rfPageSourceIndexes = new IntList(n);
        } else {
            rfPageSourceIndexes.clear();
        }
        if (rfBloomCols == null) {
            rfBloomCols = new DirectIntList(Math.max(4, n), MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        rfBloomCols.reopen();
        rfBloomCols.clear();
        if (isFilterListPrepared && filterList != null && filterList.size() > 0) {
            for (long k = 0, len = filterList.size(); k < len; k++) {
                rfPageFilterStubs.add(filterList.get(k));
            }
            final int staticCount = (int) (filterList.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
            for (int i = 0; i < staticCount; i++) {
                final long packed = filterList.get((long) i * ParquetRowGroupFilter.LONGS_PER_FILTER);
                if (((packed >>> 56) & 0x7FL) == PushdownFilterCondition.OP_EQ) {
                    addUniqueBloomCol((int) (packed & 0xFFFF_FFFFL));
                }
            }
        }
        rfPageInputCount = n;
        final ParquetFileDecoder decoder = ioFile.getDecoder();
        final int parquetColCount = decoder.getColumnCount();
        for (int i = 0; i < n; i++) {
            final int scanCol = scanCols.getQuick(i);
            final int pqCol = scanCol >= 0 && scanCol < columnMapping.getColumnCount()
                    ? columnMapping.getColumnIndex(scanCol)
                    : -1;
            if (pqCol < 0 || pqCol >= parquetColCount) {
                continue;
            }
            final int scanType = ColumnType.setDesignatedTimestampBit(columnTypes.getQuick(i), false);
            final int pqType = ColumnType.setDesignatedTimestampBit(decoder.getColumnType(pqCol), false);
            final int effectiveType = isBinaryAsString && pqType == ColumnType.BINARY && scanType == ColumnType.VARCHAR
                    ? ColumnType.VARCHAR
                    : pqType;
            if (!ParquetFilterState.isRfStatsTypeCompatible(effectiveType, scanType)) {
                continue;
            }
            rfPageFilters.add((pqCol & 0xFFFF_FFFFL) | ((long) effectiveType << 32));
            rfPageFilters.add(rfHandles.getQuick(i));
            rfPageSourceIndexes.add(i);
            rfPageFilterStubs.add(pqCol & 0xFFFF_FFFFL);
            rfPageFilterStubs.add(0);
            rfPageFilterStubs.add(effectiveType);
            addUniqueBloomCol(pqCol);
        }
    }

    private void prepareDynamicConditions(ObjList<PushdownFilterCondition> dynamicConditions) {
        releaseAllAhead(null);
        final int staticCount = conditions != null ? conditions.size() : 0;
        final int totalCount = staticCount + dynamicConditions.size();
        if (combinedConditions == null) {
            combinedConditions = new ObjList<>(totalCount);
        } else {
            combinedConditions.clear();
        }
        if (staticCount > 0) {
            combinedConditions.addAll(conditions);
        }
        combinedConditions.addAll(dynamicConditions);
        if (combinedFilterList == null) {
            combinedFilterList = new DirectLongList(
                    (long) totalCount * ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                    true
            );
        }
        if (combinedFilterValues == null) {
            combinedFilterValues = new MemoryCARWImpl(
                    ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE,
                    ParquetRowGroupFilter.FILTER_BUFFER_MAX_PAGES,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
            );
        }
        if (dynamicConditionIndexes == null) {
            dynamicConditionIndexes = new IntList(totalCount);
        }
        if (dynamicSingleFilterScratch == null) {
            dynamicSingleFilterScratch = new DirectLongList(
                    ParquetRowGroupFilter.LONGS_PER_FILTER,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                    true
            );
        }
        dynamicStaticConditionCount = staticCount;
        assert ioFile != null;
        isDynamicFilterListPrepared = ParquetRowGroupFilter.prepareFilterList(
                ioFile.getDecoder().metadata(),
                combinedConditions,
                combinedFilterList,
                combinedFilterValues,
                false,
                dynamicConditionIndexes,
                isBinaryAsString
        );
        if (isDynamicFilterListPrepared) {
            dynamicFilterBufEnd = combinedFilterValues.getAddress() + combinedFilterValues.getAppendOffset();
            int staticEntries = 0;
            for (int i = 0, n = dynamicConditionIndexes.size(); i < n; i++) {
                if (dynamicConditionIndexes.getQuick(i) < staticCount) {
                    staticEntries++;
                }
            }
            dynamicStaticEntryCount = staticEntries;
        } else {
            dynamicFilterBufEnd = 0;
            dynamicStaticEntryCount = 0;
        }
    }

    private @Nullable Throwable release(@Nullable Throwable primary) {
        final PlanAnalysis activeAnalysis = analysis;
        analysis = null;
        final long skippedRgs = activeAnalysis != null ? skippedRowGroups : 0;
        Throwable failure = primary;
        try {
            openWait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (indexTask != null) {
            try {
                if (!indexTask.release(true)) {
                    indexTask = null;
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        isLoadingBloom = false;
        isBloomCheckedForRg = false;
        isLoadingPageIndex = false;
        isPageIndexOom = false;
        clearRfPageBuffers();
        isSlicingActive = false;
        synchronized (dictFilterColumns) {
            dictFilterColumns.clear();
        }
        pendingSlices.clear();
        pendingSliceCursor = 0;
        pendingSliceRg = -1;
        pendingSliceRgStart = 0;
        failure = releaseAllAhead(null, failure);
        resetLateReadCollapseState();
        activeLateFilterCount.set(0);
        waitingClaims.set(0);
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.get(i).setWaitingRowGroupMemory(false);
        }
        if (retainer != null) {
            // Release retained fetches before releasing chunkStorages, ioFile, and queue so in-flight
            // fetch windows return storages cleanly to the pool.
            failure = retainer.release(failure);
        }
        if (activeAnalysis != null) {
            long bytesRead = footerReadBytes + aheadReadBytes + pageIndexReadBytes;
            for (int i = 0, n = readers.size(); i < n; i++) {
                bytesRead += readers.get(i).getReadBytes();
            }
            if (retainer != null) {
                bytesRead += retainer.getReadBytes();
            }
            recordFrameAnalysis(activeAnalysis, isDirectIo ? "direct_io" : "io", bytesRead, skippedRgs);
        }
        if (syncBufMeta != null) {
            syncBufMeta.close();
            syncBufMeta.setMemoryTracker(null);
        }
        if (syncPlannedRanges != null) {
            syncPlannedRanges.close();
            syncPlannedRanges.setMemoryTracker(null);
        }
        failure = chunkStorages.release(failure);
        resetHeldRowGroupState();
        metrics = null;
        tracker = null;
        circuitBreaker = null;
        pageWaitObserver = null;
        runtimeFilters.clearApplied();
        isDynamicFilterListPrepared = false;
        isFilterListPrepared = false;
        isEmptyByRuntimeFilter = false;
        clearTopKPruner();
        filterBufEnd = 0;
        dynamicFilterBufEnd = 0;
        footerReadBytes = 0;
        aheadReadBytes = 0;
        pageIndexReadBytes = 0;
        rowCount = 0;
        rowGroupCount = 0;
        rowGroupCursor = 0;
        currentRgStartRow = 0;
        isOpen = false;
        resetScanPrefilter();
        if (isOpening) {
            isOpening = false;
            if (ioFile != null) {
                try {
                    ioFile.release();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        isNonBlockingReadAllowed = false;
        final FileReadQueue released = queue;
        if (released != null) {
            queue = null;
            released.close();
        }
        return failure;
    }

    private boolean hasAheadFor(int rg) {
        return aheadCount > 0 && aheadRowGroups[aheadHead] == rg;
    }

    private int lastAheadRowGroup() {
        assert aheadCount > 0;
        return aheadRowGroups[(aheadHead + aheadCount - 1) % MAX_AHEAD_SLOTS];
    }

    private void pushAhead(ChunkStorage storage, int rg, long heldBytes, long estBytes) {
        assert aheadCount < MAX_AHEAD_SLOTS;
        final int tail = (aheadHead + aheadCount) % MAX_AHEAD_SLOTS;
        aheadStorages.setQuick(tail, storage);
        aheadRowGroups[tail] = rg;
        aheadHeldBytes[tail] = heldBytes;
        aheadEstBytes[tail] = estBytes;
        aheadCount++;
        aheadTotalBytes += estBytes;
    }

    private void releaseAheadBefore(int rg, @Nullable IoParquetMorselReader target) {
        Throwable failure = null;
        while (aheadCount > 0 && aheadRowGroups[aheadHead] < rg) {
            failure = releaseAheadHead(target, failure);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    private void releaseAheadExact(int rg, @Nullable IoParquetMorselReader target) {
        Throwable failure = null;
        while (aheadCount > 0 && aheadRowGroups[aheadHead] <= rg) {
            failure = releaseAheadHead(target, failure);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    private @Nullable Throwable releaseAheadHead(@Nullable IoParquetMorselReader target, @Nullable Throwable failure) {
        assert aheadCount > 0;
        final int slot = aheadHead;
        final ChunkStorage released = aheadStorages.getQuick(slot);
        final long held = aheadHeldBytes[slot];
        final long est = aheadEstBytes[slot];
        aheadStorages.setQuick(slot, null);
        aheadRowGroups[slot] = -1;
        aheadHeldBytes[slot] = 0;
        aheadEstBytes[slot] = 0;
        aheadHead = (slot + 1) % MAX_AHEAD_SLOTS;
        aheadCount--;
        aheadTotalBytes = Math.max(0L, aheadTotalBytes - est);
        if (aheadCount == 0) {
            aheadHead = 0;
            aheadTotalBytes = 0;
        }
        if (held > 0) {
            leaveRowGroup(held);
        }
        if (released != null) {
            released.window.dropQueuedReads();
            if (target != null) {
                target.countReads(released);
            } else {
                final long bytes = released.window.getReadBytes();
                aheadReadBytes += bytes;
                if (metrics != null && bytes > 0) {
                    metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, bytes);
                }
            }
            failure = released.letGo(failure);
        }
        return failure;
    }

    private void releaseAllAhead(@Nullable IoParquetMorselReader target) {
        CairoException.rethrowCleanupFailure(releaseAllAhead(target, null));
    }

    private @Nullable Throwable releaseAllAhead(@Nullable IoParquetMorselReader target, @Nullable Throwable failure) {
        while (aheadCount > 0) {
            failure = releaseAheadHead(target, failure);
        }
        aheadHead = 0;
        aheadTotalBytes = 0;
        return failure;
    }

    private void resetHeldRowGroupState() {
        while (true) {
            final long cur = heldRowGroupState.get();
            final int nextGen = ((int) (cur >>> HELD_BYTES_BITS) + 1) & EXECUTION_GEN_MASK;
            if (heldRowGroupState.compareAndSet(cur, ((long) nextGen) << HELD_BYTES_BITS)) {
                return;
            }
        }
    }

    private ChunkStorage takeAheadHead() {
        assert aheadCount > 0;
        final int slot = aheadHead;
        final ChunkStorage prepared = aheadStorages.getQuick(slot);
        assert prepared != null;
        final long held = aheadHeldBytes[slot];
        final long est = aheadEstBytes[slot];
        aheadStorages.setQuick(slot, null);
        aheadRowGroups[slot] = -1;
        aheadHeldBytes[slot] = 0;
        aheadEstBytes[slot] = 0;
        aheadHead = (slot + 1) % MAX_AHEAD_SLOTS;
        aheadCount--;
        aheadTotalBytes = Math.max(0L, aheadTotalBytes - est);
        if (aheadCount == 0) {
            aheadHead = 0;
            aheadTotalBytes = 0;
        }
        if (held > 0) {
            leaveRowGroup(held);
        }
        return prepared;
    }

    private ChunkStorage newChunkStorage() {
        return new ChunkStorage(this, chunkStorages);
    }

    private void wakeReaders() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.get(i).wake();
        }
    }

    /**
     * Lazy page-frame adapter for {@link #getFrameScan()} consumers (such as {@code touch()}) over
     * small external Parquet files; borrows {@code path} and {@code conditions} owned by the parent
     * {@link IoParquetScan} and opens {@link ReadParquetPageFrameCursor} only if frames are requested.
     */
    private static final class BorrowedReadParquetFrames implements TableScan.PageFrames {
        private final @Nullable ObjList<PushdownFilterCondition> conditions;
        private final boolean isBinaryAsString;
        private final RecordMetadata metadata;
        private final Path path;
        private @Nullable ReadParquetPageFrameCursor cursor;

        BorrowedReadParquetFrames(
                Path path,
                RecordMetadata metadata,
                @Nullable ObjList<PushdownFilterCondition> conditions,
                boolean isBinaryAsString
        ) {
            this.path = path;
            this.metadata = metadata;
            this.conditions = conditions;
            this.isBinaryAsString = isBinaryAsString;
        }

        @Override
        public void close() {
            final ReadParquetPageFrameCursor c = cursor;
            cursor = null;
            Misc.free(c);
        }

        @Override
        public PageFrameCursor open(SqlExecutionContext executionContext) throws SqlException {
            if (cursor == null) {
                cursor = new ReadParquetPageFrameCursor(
                        executionContext.getCairoEngine().getConfiguration().getFilesFacade(),
                        metadata,
                        conditions,
                        isBinaryAsString
                );
            }
            try {
                cursor.of(path.$(), executionContext, false);
            } catch (Throwable th) {
                Misc.free(cursor, th);
                throw th;
            }
            return cursor;
        }

        @Override
        public void release() {
            if (cursor != null) {
                cursor.close();
            }
        }
    }
}
