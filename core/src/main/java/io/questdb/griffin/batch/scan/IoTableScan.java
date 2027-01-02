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

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.read.ParquetFile;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.FwdTableReaderPageFrameCursor;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.mp.continuation.Fiber;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The scan of the partitions of a table that reads their column files, or the file of a Parquet partition, with explicit
 * reads rather than through the mappings of the table reader. It takes the reader of the execution from its frames, which
 * authorize the read and join the execution's snapshot, and opens no partition of it: the {@link IoTableReader} starts to
 * open the files of a partition as its rows are first claimed, on a thread of the read pool, and closes them once the last
 * morsel of the partition has been read. A morsel waits for the open before it reads, and a claim of the rows of an
 * interval waits for their search, both with saved state: no driver holds its thread for the disk, and the other drivers
 * claim on while a partition opens. The reads and tasks of an execution share a queue of the read pool, see
 * {@link FileReadQueue}. A morsel lies in one piece of a composite partition and, for every column, entirely below or
 * above the column's top. It also lies in one page frame of the partition, sized as the execution sizes those of a scan
 * of mapped frames, so that both split a partition into the same morsels. A morsel of a Parquet partition is a row group,
 * see {@link IoRowGroups}, which no two drivers share, as they would read its pages twice.
 * <p>
 * A consumer may keep the rows of the scan by locator, see {@link #retainRows}: the batches the scan serves then carry
 * the row id of each row, its partition counted from one and its row there, and the consumer reads the columns it does
 * not copy back from the files of the execution's snapshot, see {@link IoRetainedRows}.
 */
final class IoTableScan extends AbstractTableScan implements SymbolTableSource, ChunkScanHost {
    // cross-row-group read-ahead modes, learned from finished row groups
    static final int PREFETCH_ALL = 2;
    static final int PREFETCH_NONE = 0;
    static final int PREFETCH_SUBSET = 1;
    // bit layout of heldRowGroupState: top 20 bits execution generation, bottom 44 bits held bytes (up to 16 TiB)
    private static final int HELD_BYTES_BITS = 44;
    private static final long HELD_BYTES_MASK = (1L << HELD_BYTES_BITS) - 1L;
    private static final int EXECUTION_GEN_MASK = (1 << (Long.SIZE - HELD_BYTES_BITS)) - 1;
    // the rows of a row group that one morsel holds at most, as a frame of a mapped scan does
    private static final long ROW_GROUP_FRAME_ROWS = Map.BATCH_ROW_INDEX_MASK + 1;
    // the claims of the drivers and the read-backs of retained rows bind partitions to the snapshot under it, one at a
    // time, as the snapshot builds some of what a bind reads as it is first asked for
    private final Object bindLock = new Object();
    // the storages of the row groups the drivers and the read-backs of retained rows read. A driver keeps the memory of its
    // own for its next row group, so none waits here with memory
    private final MorselStoragePool<ChunkStorage> chunkStorages;
    private final ColumnMapping columnMapping = new ColumnMapping();
    private final CairoConfiguration configuration;
    private final IntList deltaColumnIndexes = new IntList();
    private final ParquetFilterState deltaFilterState = new ParquetFilterState();
    private final IntHashSet deltaReadColumns = new IntHashSet();
    private final AbstractPartitionFrameCursorFactory frames;
    // packs (executionGeneration << HELD_BYTES_BITS) | heldRowGroupBytes so late ChunkStorage releases from a prior
    // execution cannot disturb the current execution's accounting
    private final AtomicLong heldRowGroupState = new AtomicLong();
    private final @Nullable RuntimeIntrinsicIntervalModel intervalModel;
    private final IoTableReader ioReader;
    private final boolean isDirectIo;
    private final boolean isLateRead;
    // coordinates oversized native read windows (single rows exceeding a driver's window byteLimit) under a memory limit
    private final LongList heldOversizedOrders = new LongList();
    private final Object oversizedLock = new Object();
    // file columns read whole by the last finished row group of prefetchPartitionIndex, or all columns when
    // isPrefetchAllColumns is true (guarded by prefetchColumns)
    private final IntHashSet prefetchColumns = new IntHashSet();
    // the readers of the drivers, which the completion of an open or a search wakes on another thread, also while the
    // consumer takes one more
    private final CopyOnWriteArrayList<IoMorselReader> readers = new CopyOnWriteArrayList<>();
    private final IoRowGroups rowGroups;
    private long cachedIntervalRows = -1;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private long claimOrderCounter;
    private boolean hasClaimedPartition;
    private long heldOversizedBytes;
    private long deltaBaseRowOffset;
    private long deltaIntervalHi = Long.MAX_VALUE;
    private long deltaIntervalLo = Long.MIN_VALUE;
    private @Nullable IoTableReader deltaIoReader;
    private long deltaPartitionState;
    private int deltaWindowCursor;
    private int deltaWindowCursorHi;
    private long directEndpointReadBytes;
    private @Nullable Path endpointPath;
    private boolean hasAnalyzedDirectIo;
    private @Nullable PlanAnalysis metrics;
    private boolean isAwaitingDeltaOpen;
    private boolean isIntervalRowsComputed;
    private boolean isNonBlockingReadAllowed;
    // the far end, in claim order, of the page frame the next morsel lies in
    private long frameEdge;
    private long frameRowLimit;
    private int frameSplitDrivers;
    // the next interval of the scan, in claim order
    private int intervalCursor;
    private @Nullable LongList intervals;
    // the direction of the claims: the scan's, or the other one while the scan serves its tail, see openTail
    private boolean isClaimBackward;
    private boolean isPrefetchAllColumns;
    private int pageFrameMaxRows;
    private int pageFrameMinRows;
    // a test hook, see BatchTestHooks#setPageWaitObserver
    private @Nullable Runnable pageWaitObserver;
    // the partition whose rows the scan hands out, which it holds a reference to, and those rows, rangeLo to rangeHi
    private @Nullable IoPartition partition;
    // the partitions of the current interval the scan has yet to visit
    private int partitionCursor;
    private int partitionCursorHi;
    private int prefetchPartitionIndex = -1;
    // the queue of the reads and tasks of the execution
    private volatile @Nullable FileReadQueue queue;
    private long rangeHi;
    private long rangeLo;
    // the partition of the range the scan hands out, or whose range it searches
    private int rangePartitionIndex;
    private TableReader reader;
    // the rows of the scan a consumer keeps by locator, or null
    private final IntHashSet decidedReadColumns = new IntHashSet();
    private @Nullable IntList retainedColumns;
    private @Nullable IntHashSet retainedDecidedEarlyColumns;
    private @Nullable IntHashSet retainedToldColumns;
    private @Nullable IoRetainedRows retainer;
    // the memory of the row group claimed last, which tells what the next one takes
    private long rowGroupBytes;
    // the claims of row groups currently waiting for the memory that other drivers hold, see #awaitRowGroupMemory
    private final AtomicInteger waitingClaims = new AtomicInteger();
    // the readers that the execution opened
    private volatile int openReaderCount;
    private int oversizedGeneration = 1;
    private volatile int oversizedWaiters;
    // the search of the rows of the interval in the partition of the next range, which the claim waits for, or null
    private @Nullable FileTask search;
    private volatile @Nullable MemoryTracker tracker;

    /**
     * The scan of the {@code metadata} columns, whose indexes in the table are {@code columnIndexes}, of the partitions
     * of {@code frames}, which the scan owns, from the last row to the first when {@code isBackward}, that
     * {@code readPath} reads explicitly, see {@link ReadPathPolicy}. Where the read path reads late, the scan's readers
     * read the columns of the filter of the first predicate over the scan first, see {@link IoMorselSource#openLateFilter}.
     * {@code isFrameSplitFixed}: see {@link PhysicalTableScan#fixFrames}.
     */
    IoTableScan(ReadPathPolicy.ReadPath readPath, CairoConfiguration configuration, RecordMetadata metadata, AbstractPartitionFrameCursorFactory frames,
                IntList columnIndexes, boolean isBackward, boolean isFrameSplitFixed) {
        super(metadata, columnIndexes, isBackward, isFrameSplitFixed);
        readPath.onBuild(ReadPathPolicy.Path.EXPLICIT);
        this.configuration = configuration;
        this.frames = frames;
        this.isDirectIo = readPath.isDirectIo();
        this.isLateRead = readPath.isLateRead();
        this.isClaimBackward = isBackward;
        this.intervalModel = frames instanceof IntervalPartitionFrameCursorFactory intervalFrames ? intervalFrames.getIntervalModel() : null;
        this.ioReader = new IoTableReader(configuration, this::wakeReaders);
        this.ioReader.setBindLock(bindLock);
        this.rowGroups = new IoRowGroups(this, configuration);
        this.chunkStorages = new MorselStoragePool<>(this::newChunkStorage);
        // the scan reads the execution's snapshot of the table, which copies of its symbols pin to keep their keys
        frames.setSnapshotColumns(columnIndexes, true);
    }

    @Override
    public boolean applyRuntimeFilters() {
        final boolean isPartitionPruningAllowed = reader != null && reader.getMetadata().getTimestampIndex() >= 0;
        final int rc = runtimeFilters.applyLevel1(reader, intervals, isPartitionPruningAllowed);
        syncAnalyzedSkippedPartitions();
        if (rc == ScanRuntimeFilters.LEVEL1_EMPTY) {
            rowsLeft = 0;
            return false;
        }
        if (rc == ScanRuntimeFilters.LEVEL1_DONE) {
            return true;
        }

        boolean isRewindNeeded = false;
        if (runtimeFilters.hasDynamicIntervals()) {
            intervals = runtimeFilters.getDynamicIntervals();
            cachedIntervalRows = -1;
            isIntervalRowsComputed = false;
            isRewindNeeded = true;
        }

        // Level 2A Parquet row-group / inline Bloom pushdown + Level 2C Page Index RF pruning.
        if (reader != null) {
            if (!runtimeFilters.buildLevel2(reader.getMetadata(), reader.getMetadata())) {
                rowsLeft = 0;
                return false;
            }
            final boolean isDelta = reader.getTxFile().hasDeltaState();
            if (runtimeFilters.hasDynamicConditions()) {
                rowGroups.setDynamicPushdownConditions(runtimeFilters.getDynamicConditions(), runtimeFilters);
                if (isDelta) {
                    deltaFilterState.setDynamicPushdownConditions(runtimeFilters.getDynamicConditions(), runtimeFilters);
                }
                isRewindNeeded = true;
            }
            if (runtimeFilters.hasDynamicPageFilters()) {
                rowGroups.setDynamicPageFilters(
                        runtimeFilters.getRfPageWriterIndexes(),
                        runtimeFilters.getRfPageColumnTypes(),
                        runtimeFilters.getRfPageHandles(),
                        runtimeFilters
                );
                if (isDelta) {
                    deltaFilterState.setDynamicPageFilters(
                            runtimeFilters.getRfPageWriterIndexes(),
                            runtimeFilters.getRfPageColumnTypes(),
                            runtimeFilters.getRfPageHandles(),
                            runtimeFilters,
                            false
                    );
                }
                isRewindNeeded = true;
            }
        }

        if (isRewindNeeded) {
            rewind();
        }
        return true;
    }

    @Override
    public long calculateSize() {
        if (hasRuntimeFilters()) {
            return -1;
        }
        // the search of the intervals' rows shares the state of the reader's searches with the claims
        assert partition == null && rowsLeft == rowHi - rowLo : "the size is counted before the first claim";
        if (reader.getTxFile().hasDeltaState()) {
            return intervals != null ? -1 : reportedSize();
        }
        if (intervals == null) {
            return reportedSize();
        }
        long rows = 0;
        for (int i = 0, n = intervals.size() / 2; i < n; i++) {
            final long intervalLo = intervals.getQuick(2 * i);
            final long intervalHi = intervals.getQuick(2 * i + 1);
            for (int p = firstPartition(i), last = lastPartition(i); p <= last; p++) {
                final long rowCount = reader.getPartitionRowCountFromMetadata(p);
                if (rowCount <= 0) {
                    continue;
                }
                if (isPartitionInsideInterval(p, intervalLo, intervalHi)) {
                    rows += rowCount;
                } else if (isParquet(p)) {
                    // its file tells the rows of the interval, which nothing has opened
                    return -1;
                } else {
                    rows += ioReader.findRow(p, intervalHi, 0, rowCount, false)
                            - ioReader.findRow(p, intervalLo, 0, rowCount, true);
                }
            }
        }
        return limit(rows);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, retainer);
        retainer = null;
        failure = Misc.freeBestEffort(failure, frames);
        failure = Misc.freeBestEffort(failure, rowGroups);
        failure = Misc.freeBestEffort(failure, deltaFilterState);
        failure = Misc.freeBestEffort(failure, deltaIoReader);
        deltaIoReader = null;
        failure = Misc.freeBestEffort(failure, endpointPath);
        endpointPath = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, ioReader));
    }

    @Override
    public @Nullable IntHashSet decidedEarlyColumns() {
        return retainer != null && retainedDecidedEarlyColumns != null ? decidedReadColumns : earlyColumns();
    }

    /**
     * The scan columns the windows of the open execution read, all but those a consumer keeps by locator and reads back
     * itself, see {@link IoRetainedRows#getReadColumns()}, or null when they read every column.
     */
    @Override
    public @Nullable IntHashSet earlyColumns() {
        return retainer != null && !retainer.isReadingEveryColumn() ? retainer.getReadColumns() : null;
    }

    @Override
    public ColumnMapping getColumnMapping() {
        return columnMapping;
    }

    @Override
    public boolean canLimitRows() {
        return reader == null || !reader.getTxFile().hasDeltaState();
    }

    @Override
    public long estimateRows() {
        if (reader == null || reader.getTxFile().hasDeltaState()) {
            return -1;
        }
        if (intervals != null) {
            final long intervalRows = intervalRowCount();
            return intervalRows < 0 ? -1 : limit(intervalRows);
        }
        long rows = 0;
        for (int p = 0, n = ioReader.getPartitionCount(); p < n; p++) {
            rows += Math.max(0, reader.getPartitionRowCountFromMetadata(p));
        }
        return limit(rows);
    }

    @Override
    public long fallingRowIdBits() {
        return isBackward ? -1L : 0L;
    }

    @Override
    public @Nullable TableScan getFrameScan() {
        return null;
    }

    @Override
    public long getMaxTimestamp() {
        return MorselScan.maxTimestamp(reader, intervals);
    }

    @Override
    public long getMinTimestamp() {
        return MorselScan.minTimestamp(reader, intervals);
    }

    @Override
    public TableReaderSnapshot getSnapshot() {
        return reader.getSharedPartitions();
    }

    /**
     * The symbol table of the reader of the scan's table, which every execution over the reader shares.
     */
    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return reader.getSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    /**
     * None: the ids of rows that a consumer keeps by locator name no transaction.
     */
    @Override
    public long getUpdateTxn() {
        return -1;
    }

    @Override
    public boolean hasMappedPages() {
        return false;
    }

    @Override
    public boolean isIndexed() {
        return false;
    }

    @Override
    public int morselCount(int morselRowLimit) {
        final long rows = workBound();
        if (rows < 0) {
            return Integer.MAX_VALUE;
        }
        if (rows == 0) {
            return 0;
        }
        final long limit = Math.max(1, morselRowLimit);
        final long frameLimit = pageFrameMaxRows > 0
                ? FwdTableReaderPageFrameCursor.calculatePageFrameRowLimit(0, rows, pageFrameMinRows, pageFrameMaxRows, frameSplitDrivers)
                : limit;
        final long minMorsel = Math.min(limit, SegmentInput.MIN_MORSEL_ROWS);
        final long effective = Math.min(limit, Math.max(minMorsel, frameLimit));
        return (int) Math.min(Numbers.ceilDiv(rows, effective), Integer.MAX_VALUE);
    }

    @Override
    public boolean hasIntervals() {
        return intervals != null;
    }

    @Override
    public boolean isUsingIndex() {
        return false;
    }

    @Override
    public void limitRows(long lo, long hi) {
        assert 0 <= lo && lo <= hi;
        assert canLimitRows();
        rowLo = lo;
        rowHi = hi;
        rewind();
    }

    @Override
    public MorselReader newReader(CairoConfiguration configuration, int batchRowCount, @Nullable BatchLatestPredicate predicate, boolean isFirst) {
        assert predicate == null;
        final IoMorselReader morselReader = new IoMorselReader(configuration, this, batchRowCount, isFirst);
        readers.add(morselReader);
        return morselReader;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return reader.newSymbolTable(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public void open(SqlExecutionContext executionContext) throws SqlException {
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = frames.getSnapshot();
        final boolean isFreshSnapshot = snapshot != null && !snapshot.isOpen();
        reader = frames.openReader(executionContext, columnIndexes);
        try {
            // a table that has gained a partition that only frames read plans again
            if (reader.hasCatalogPartitions() && !reader.supportsExplicitCatalogRead()) {
                throw TableReferenceOutOfDateException.of(reader.getTableToken());
            }
            // the conditions rule out row groups of Parquet partitions, and publish the bounds of sub-queries that the
            // filters over the scan read, as a frame cursor's open does
            final ObjList<PushdownFilterCondition> conditions = frames.getPushdownFilterConditions();
            if (conditions != null) {
                for (int i = 0, n = conditions.size(); i < n; i++) {
                    conditions.getQuick(i).init(executionContext);
                }
            }
            intervals = intervalModel != null ? intervalModel.calculateIntervals(executionContext) : null;
            cachedIntervalRows = -1;
            isIntervalRowsComputed = false;
            circuitBreaker = executionContext.getCircuitBreaker();
            runtimeFilters.resetForOpen(true);
            final FileReadPool pool = executionContext.getCairoEngine().getFileReadPool();
            isNonBlockingReadAllowed = isNonBlockingReadCandidate(executionContext, pool);
            queue = acquireConfiguredQueue(pool);
            final boolean isSearching = intervals != null || (runtimeFilters.hasPartitionFilter() && reader.getMetadata().getTimestampIndex() > -1);
            ioReader.of(reader, columnIndexes, isSearching, isDirectIo, queue);
            ioReader.setAuxOnlyColumns(auxOnlyColumns);
            TablePageFrameCursor.buildColumnMapping(columnMapping, columnIndexes, reader.getMetadata());
            tracker = executionContext.getMemoryTracker();
            pageWaitObserver = executionContext.getCairoEngine().getBatchTestHooks().getPageWaitObserver();
            waitingClaims.set(0);
            openReaderCount = 0;
            rowGroupBytes = 0;
            resetHeldRowGroupState();
            resetOversizedState();
            rowGroups.open(reader, conditions, tracker, PlanAnalysis.metricsOf(executionContext));
            chunkStorages.open(tracker);
            final MemoryTracker activeTracker = tracker;
            final long limit = activeTracker != null ? activeTracker.getEffectiveLimit() : 0;
            chunkStorages.setByteLimit(limit > 0 ? Math.min(16L << 20, limit >>> 4) : (16L << 20));
            synchronized (prefetchColumns) {
                prefetchColumns.clear();
                prefetchPartitionIndex = -1;
                isPrefetchAllColumns = false;
            }
            decidedReadColumns.clear();
            if (retainer != null) {
                // before the drivers read: the retainer decides which columns the scan's batches leave to it, whose
                // files the partitions then leave closed
                retainer.bind(reader, executionContext);
                final IntHashSet early = earlyColumns();
                ioReader.setReadColumns(early);
                if (retainedDecidedEarlyColumns != null) {
                    for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                        if ((early == null || early.contains(i)) && retainedDecidedEarlyColumns.contains(i)) {
                            decidedReadColumns.add(i);
                        }
                    }
                    final int pubCount = retainedColumns != null ? retainedColumns.size() : metadata.getColumnCount();
                    for (int i = 0; i < pubCount; i++) {
                        final int scanCol = retainedColumns != null ? retainedColumns.getQuick(i) : i;
                        if (scanCol >= 0 && !retainer.isLocated(i)
                                && !(retainedToldColumns != null && retainedToldColumns.contains(i))
                                && (early == null || early.contains(scanCol))) {
                            decidedReadColumns.add(scanCol);
                        }
                    }
                }
            }
            if (reader.getTxFile().hasDeltaState()) {
                reader.prepareDeltaExplicitIo();
                buildDeltaColumnIndexes(reader.getMetadata());
                if (deltaIoReader == null) {
                    deltaIoReader = new IoTableReader(configuration, this::wakeReaders);
                    deltaIoReader.setBindLock(bindLock);
                }
                deltaIoReader.of(reader, deltaColumnIndexes, false, isDirectIo, queue);
                if (retainer != null && earlyColumns() != null) {
                    deltaReadColumns.clear();
                    deltaReadColumns.addAll(earlyColumns());
                    deltaIoReader.setReadColumns(deltaReadColumns);
                } else {
                    deltaReadColumns.clear();
                    for (int i = 0, n = columnIndexes.size(); i < n; i++) {
                        deltaReadColumns.add(i);
                    }
                    deltaIoReader.setReadColumns(deltaReadColumns);
                }
                deltaFilterState.open(conditions, tracker);
            }
            pageFrameMinRows = executionContext.getPageFrameMinRows();
            pageFrameMaxRows = executionContext.getPageFrameMaxRows();
            frameSplitDrivers = isFrameSplitFixed ? 1 : BatchRuntime.executionDriverCount(executionContext);
            final PlanAnalysis activeAnalysis = PlanAnalysis.of(executionContext);
            metrics = PlanAnalysis.metricsOf(executionContext);
            directEndpointReadBytes = 0;
            isSinkAdmitting = false;
            scanPrefilter = null;
            clearTopKPruner();
            if (activeAnalysis != null) {
                hasAnalyzedDirectIo = false;
            }
            beginAnalysis(activeAnalysis, activeAnalysis != null && intervals != null ? MorselScan.countPrunedPartitions(reader, intervals) : 0);
        } catch (Throwable th) {
            try {
                release(th);
            } finally {
                if (isFreshSnapshot && th instanceof QueryPendingException) {
                    Misc.free(snapshot);
                }
            }
            throw th;
        }
        resetBounds();
        rewind();
    }

    /**
     * The claims run from the other end of the scan, as those of a {@link TableScan} over its tail cursor do: the
     * partitions in reverse, each cut into page frames from that end, and the morsels of a frame in reverse, while each
     * morsel reads its rows in scan order.
     */
    @Override
    public boolean openTail(SqlExecutionContext context) {
        if (rowLo != 0 || rowHi != Long.MAX_VALUE || hasRuntimeFilters()) {
            return false;
        }
        assert partition == null && isClaimBackward == isBackward;
        isClaimBackward = !isBackward;
        rewind();
        return true;
    }

    @Override
    public long peekFirstTimestamp() {
        if (hasRuntimeFilters() || isBackward || isClaimBackward || rowLo != 0 || rowHi <= 0 || reader == null
                || rowGroups.isPruning() || reader.getTxFile().hasDeltaState() || reader.hasCatalogPartitions()) {
            return Numbers.LONG_NULL;
        }
        return peekFirstTimestampTier1(reader, intervals != null, intervals);
    }

    @Override
    public void release() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return (rowGroups.isPruning() && reader.hasParquetPartitions()) || reader.getTxFile().hasDeltaState() ? -1 : estimateRows();
    }

    @Override
    public long reportedSize() {
        return hasRuntimeFilters() || intervals != null || (rowGroups.isPruning() && reader.hasParquetPartitions()) || reader.getTxFile().hasDeltaState() ? -1 : estimateRows();
    }

    @Override
    public long rowBound() {
        return preDynamicFilterReportedSize();
    }

    /**
     * Keeps the rows of the scan for one consumer by locator, see {@link IoRetainedRows}, which the scan owns; a second
     * consumer that asks fails.
     */
    @Override
    public RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, Publishing publishing) {
        return retainRows(columns, earlyColumns, null, publishing, null);
    }

    @Override
    public RetainedRows retainRows(@Nullable IntList columns, @Nullable IntHashSet earlyColumns, @Nullable IntHashSet decidedEarlyColumns,
                                   Publishing publishing, @Nullable IntHashSet toldColumns) {
        if (retainer != null) {
            throw new IllegalStateException("table scan rows are retained already");
        }
        retainedColumns = columns;
        retainedDecidedEarlyColumns = decidedEarlyColumns;
        retainedToldColumns = toldColumns;
        retainer = new IoRetainedRows(this, configuration, columns, earlyColumns, publishing);
        return retainer;
    }

    @Override
    public boolean supportsComputedColumns() {
        return true;
    }

    @Override
    public void rewind() {
        assert search == null : "rewind while a claim waits for a search";
        rowGroups.reset();
        releasePartition();
        hasClaimedPartition = false;
        waitingClaims.set(0);
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.get(i).setWaitingRowGroupMemory(false);
        }
        resetOversizedState();
        rangeLo = rangeHi = 0;
        deltaPartitionState = 0;
        deltaWindowCursor = 0;
        deltaWindowCursorHi = 0;
        deltaBaseRowOffset = 0;
        deltaIntervalLo = Long.MIN_VALUE;
        deltaIntervalHi = Long.MAX_VALUE;
        deltaFilterState.resetIteration(false);
        isAwaitingDeltaOpen = false;
        isSinkAdmitting = false;
        scanPrefilter = null;
        resetCommonState(rowHi - rowLo);
        if (intervals != null) {
            intervalCursor = isClaimBackward ? intervals.size() / 2 - 1 : 0;
            partitionCursor = partitionCursorHi = 0;
        } else {
            final int partitionCount = reader != null ? ioReader.getPartitionCount() : 0;
            partitionCursor = isClaimBackward ? partitionCount - 1 : 0;
            partitionCursorHi = isClaimBackward ? -1 : partitionCount;
        }
    }

    @Override
    public TableScan.RowIds rowIds() {
        return isServingRowIds() ? TableScan.RowIds.TABLE : TableScan.RowIds.NONE;
    }

    @Override
    public RowRetention rowRetention() {
        return this;
    }

    @Override
    public boolean tryReadParquetColumnStats(
            ParquetStatsRequest request,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        if (hasRuntimeFilters() || isClaimBackward != isBackward
                || intervals != null
                || rowLo != 0 || rowHi != Long.MAX_VALUE
                || partition != null || search != null || hasClaimedPartition
                || reader == null || reader.hasAnyDelta() || reader.getTxFile().hasDeltaState()
                || reader.hasCatalogPartitions()
                || rowGroups.isPruning()) {
            return false;
        }
        final ObjList<PushdownFilterCondition> pushdown = frames.getPushdownFilterConditions();
        if (pushdown != null && pushdown.size() > 0) {
            return false;
        }
        circuitBreaker.statefulThrowExceptionIfTripped();
        final long readerRows = reader.size();
        if (readerRows < 0) {
            return false;
        }
        final int partCount = ioReader.getPartitionCount();
        final TxReader txFile = reader.getTxFile();
        long totalExpectedRows = 0;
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
                final long next = totalExpectedRows + partRows;
                if (next < totalExpectedRows) {
                    return false;
                }
                totalExpectedRows = next;
            }
        }
        if (totalExpectedRows != readerRows) {
            return false;
        }
        if (!request.verifyTableColumns(reader.getMetadata(), columnIndexes)) {
            return false;
        }
        if (totalExpectedRows == 0) {
            request.setEmptyResult();
            return true;
        }
        final FilesFacade ff = configuration.getFilesFacade();
        final Path path = getEndpointPath();
        final ParquetFile pq = new ParquetFile(ff);
        Throwable failure = null;
        try {
            for (int p = 0; p < partCount; p++) {
                circuitBreaker.statefulThrowExceptionIfTripped();
                final long partRows = txFile.getPartitionSize(p);
                if (partRows == 0) {
                    continue;
                }
                readParquetEndpointMetadata(path, pq, p);
                final boolean folded = request.foldPartitionMeta(pq.getMetadata(), reader.getMetadata(), columnIndexes, partRows);
                final CairoException closeErr = pq.close();
                if (closeErr != null) {
                    throw closeErr;
                }
                if (!folded) {
                    return false;
                }
            }
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            Throwable cleanup = failure;
            final CairoException pqErr = pq.close();
            if (pqErr != null) {
                cleanup = Misc.foldCleanupFailure(cleanup, pqErr);
            }
            if (failure == null && cleanup != null) {
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
        return request.getTotalRows() == totalExpectedRows;
    }

    @Override
    public boolean tryReadTimestampEndpoints(
            long[] out,
            TableScan.ParquetSliceScratch sliceScratch,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        if (hasRuntimeFilters() || isClaimBackward != isBackward
                || rowLo != 0 || rowHi != Long.MAX_VALUE
                || partition != null || search != null || hasClaimedPartition
                || reader == null || reader.hasAnyDelta() || reader.getTxFile().hasDeltaState()
                || reader.hasCatalogPartitions()
                || rowGroups.isPruning()) {
            return false;
        }
        final ObjList<PushdownFilterCondition> pushdown = frames.getPushdownFilterConditions();
        if (pushdown != null && pushdown.size() > 0) {
            return false;
        }
        final int tableTsIdx = reader.getMetadata().getTimestampIndex();
        if (tableTsIdx < 0) {
            return false;
        }
        circuitBreaker.statefulThrowExceptionIfTripped();
        final int tsType = reader.getMetadata().getColumnType(tableTsIdx);
        if (intervals == null) {
            return tryReadUnfilteredTimestampEndpoints(tableTsIdx, tsType, out, circuitBreaker, tracker);
        }
        return tryReadIntervalTimestampEndpoints(tableTsIdx, tsType, out, circuitBreaker, tracker);
    }

    private boolean canReadNativeTimestampFile(int partitionIndex, long partRows, int tableTsIdx) {
        if (reader.getTxFile().isPartitionComposite(partitionIndex)) {
            return false;
        }
        final long fileRowCount = reader.getFileRowCount(partitionIndex, partRows);
        final long partTs = reader.getPartitionTimestampByIndex(partitionIndex);
        return reader.getColumnFileTop(partTs, tableTsIdx, fileRowCount) == 0;
    }

    private Path getEndpointPath() {
        if (endpointPath == null) {
            endpointPath = new Path();
        }
        return endpointPath;
    }

    private long openNativeTimestampFile(FilesFacade ff, Path path, int partitionIndex, int tableTsIdx) {
        final long partTs = reader.getPartitionTimestampByIndex(partitionIndex);
        path.of(configuration.getDbRoot()).concat(reader.getTableToken().getDirName());
        TableUtils.setPathForNativePartition(path, reader.getMetadata().getTimestampType(), reader.getPartitionedBy(),
                partTs, reader.getTxFile().getPartitionNameTxn(partitionIndex));
        final int partitionPathLen = path.size();
        TableUtils.dFile(path, reader.getMetadata().getColumnName(tableTsIdx), reader.getColumnFileTxn(partTs, tableTsIdx));
        try {
            return IoTableReader.open(ff, path.$(), isDirectIo);
        } catch (CairoException e) {
            throw IoTableReader.missingPartitionOrRethrow(
                    ff,
                    path,
                    partitionPathLen,
                    reader.getTableToken().getTableName(),
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    partTs,
                    e
            );
        }
    }

    private void recordEndpointRead(long readBytes, long neededBytes, boolean isParquet) {
        directEndpointReadBytes += readBytes;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, readBytes);
            metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, neededBytes);
        }
        if (analysis != null) {
            hasAnalyzedClaim = true;
            if (isParquet) {
                hasAnalyzedParquet = true;
            } else {
                hasAnalyzedNative = true;
            }
        }
    }

    private static long readParquetTimestampEndpoint(ParquetMetaFileReader meta, int tsType, boolean isLast) {
        final int parquetTsIdx = meta.getDesignatedTimestampColumnIndex();
        final int rgCount = meta.getRowGroupCount();
        if (parquetTsIdx < 0 || rgCount <= 0
                || ColumnType.setDesignatedTimestampBit(meta.getColumnType(parquetTsIdx), false) != tsType) {
            return Numbers.LONG_NULL;
        }
        if (isLast) {
            for (int rg = rgCount - 1; rg >= 0; rg--) {
                if (meta.getRowGroupSize(rg) > 0) {
                    return meta.hasInlinedMaxStat(rg, parquetTsIdx)
                            ? meta.getRowGroupMaxTimestamp(rg, parquetTsIdx)
                            : Numbers.LONG_NULL;
                }
            }
        } else {
            for (int rg = 0; rg < rgCount; rg++) {
                if (meta.getRowGroupSize(rg) > 0) {
                    return meta.hasInlinedMinStat(rg, parquetTsIdx)
                            ? meta.getRowGroupMinTimestamp(rg, parquetTsIdx)
                            : Numbers.LONG_NULL;
                }
            }
        }
        return Numbers.LONG_NULL;
    }

    private void readParquetEndpointMetadata(Path path, ParquetFile pq, int partitionIndex) {
        final long partTs = reader.getPartitionTimestampByIndex(partitionIndex);
        path.of(configuration.getDbRoot()).concat(reader.getTableToken().getDirName());
        TableUtils.setPathForNativePartition(path, reader.getMetadata().getTimestampType(), reader.getPartitionedBy(),
                partTs, reader.getTxFile().getPartitionNameTxn(partitionIndex));
        final int partitionPathLen = path.size();
        path.concat(TableUtils.PARQUET_METADATA_FILE_NAME);
        try {
            pq.readMetadata(path.$(), reader.getTxFile().getPartitionParquetFileSize(partitionIndex));
        } catch (CairoException e) {
            throw IoTableReader.missingPartitionOrRethrow(
                    configuration.getFilesFacade(),
                    path,
                    partitionPathLen,
                    reader.getTableToken().getTableName(),
                    reader.getMetadata().getTimestampType(),
                    reader.getPartitionedBy(),
                    partTs,
                    e
            );
        }
        final long metaBytes = pq.getMetadataSize();
        if (metaBytes > 0) {
            recordEndpointRead(metaBytes, metaBytes, true);
        }
    }

    private long readSingleNativeTimestamp(FilesFacade ff, long fd, long bufAddr, int partitionIndex, long row) {
        final long offset = row << 3;
        final long readOffset = isDirectIo ? (offset & -Files.DIRECT_IO_ALIGNMENT) : offset;
        final long readLen = isDirectIo ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
        final long bytes = ff.read(fd, bufAddr, readLen, readOffset);
        final long required = offset - readOffset + Long.BYTES;
        if (bytes < required) {
            throw CairoException.critical(bytes < 0 ? ff.errno() : 0)
                    .put("could not read designated timestamp [table=").put(reader.getTableToken().getTableName())
                    .put(", partitionIndex=").put(partitionIndex)
                    .put(", offset=").put(readOffset)
                    .put(", size=").put(readLen)
                    .put(", read=").put(bytes)
                    .put(']');
        }
        recordEndpointRead(bytes, Long.BYTES, false);
        return Unsafe.getLong(bufAddr + (offset - readOffset));
    }

    private boolean tryReadUnfilteredTimestampEndpoints(
            int tableTsIdx,
            int tsType,
            long[] out,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        final long readerRows = reader.size();
        if (readerRows < 0) {
            return false;
        }
        final int partCount = ioReader.getPartitionCount();
        final TxReader txFile = reader.getTxFile();
        long totalRows = 0;
        int pFirst = -1;
        long pFirstRows = 0;
        int pLast = -1;
        long pLastRows = 0;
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
                    pFirstRows = partRows;
                }
                pLast = p;
                pLastRows = partRows;
                final long next = totalRows + partRows;
                if (next < totalRows) {
                    return false;
                }
                totalRows = next;
            }
        }
        // Fall back to scanning all partitions when _txn rowCount disagrees with attached partition
        // sizes (for example after TableWriter.repairDataGaps detects a missing interior partition).
        if (totalRows != readerRows) {
            return false;
        }
        if (totalRows == 0) {
            out[0] = 0;
            out[1] = Numbers.LONG_NULL;
            out[2] = Numbers.LONG_NULL;
            out[3] = isBackward ? 1L : 0L;
            return true;
        }
        final byte firstFmt = reader.getPartitionFormatFromMetadata(pFirst);
        final byte lastFmt = reader.getPartitionFormatFromMetadata(pLast);
        if ((firstFmt != PartitionFormat.NATIVE && firstFmt != PartitionFormat.PARQUET)
                || (lastFmt != PartitionFormat.NATIVE && lastFmt != PartitionFormat.PARQUET)) {
            return false;
        }
        if (firstFmt == PartitionFormat.NATIVE && !canReadNativeTimestampFile(pFirst, pFirstRows, tableTsIdx)) {
            return false;
        }
        if (pLast != pFirst && lastFmt == PartitionFormat.NATIVE && !canReadNativeTimestampFile(pLast, pLastRows, tableTsIdx)) {
            return false;
        }
        final FilesFacade ff = configuration.getFilesFacade();
        final Path path = getEndpointPath();
        final boolean hasNative = firstFmt == PartitionFormat.NATIVE || lastFmt == PartitionFormat.NATIVE;
        final long bufSize = hasNative ? (isDirectIo ? 2L * Files.DIRECT_IO_ALIGNMENT : Long.BYTES) : 0;
        long rawBuf = 0;
        long openFd = -1;
        ParquetFile pq = null;
        Throwable failure = null;
        final long minTs;
        final long maxTs;
        try {
            final long bufAddr;
            if (bufSize > 0) {
                rawBuf = Unsafe.malloc(bufSize, MemoryTag.NATIVE_TABLE_READER, tracker);
                bufAddr = isDirectIo ? ((rawBuf + Files.DIRECT_IO_ALIGNMENT - 1) & -Files.DIRECT_IO_ALIGNMENT) : rawBuf;
            } else {
                bufAddr = 0;
            }
            if (pFirst == pLast) {
                if (firstFmt == PartitionFormat.NATIVE) {
                    openFd = openNativeTimestampFile(ff, path, pFirst, tableTsIdx);
                    if (isDirectIo) {
                        final long lastRow = pFirstRows - 1;
                        final long lastOffset = lastRow << 3;
                        final long bytes = ff.read(openFd, bufAddr, Files.DIRECT_IO_ALIGNMENT, 0);
                        if (bytes < Long.BYTES) {
                            throw CairoException.critical(bytes < 0 ? ff.errno() : 0)
                                    .put("could not read designated timestamp [table=").put(reader.getTableToken().getTableName())
                                    .put(", partitionIndex=").put(pFirst)
                                    .put(", offset=0, size=").put(Files.DIRECT_IO_ALIGNMENT)
                                    .put(", read=").put(bytes)
                                    .put(']');
                        }
                        minTs = Unsafe.getLong(bufAddr);
                        if (lastRow == 0) {
                            recordEndpointRead(bytes, Long.BYTES, false);
                            maxTs = minTs;
                        } else if ((lastOffset & -Files.DIRECT_IO_ALIGNMENT) == 0) {
                            if (bytes < lastOffset + Long.BYTES) {
                                throw CairoException.critical(0)
                                        .put("could not read designated timestamp [table=").put(reader.getTableToken().getTableName())
                                        .put(", partitionIndex=").put(pFirst)
                                        .put(", offset=0, size=").put(Files.DIRECT_IO_ALIGNMENT)
                                        .put(", read=").put(bytes)
                                        .put(']');
                            }
                            recordEndpointRead(bytes, 2L * Long.BYTES, false);
                            maxTs = Unsafe.getLong(bufAddr + lastOffset);
                        } else {
                            recordEndpointRead(bytes, Long.BYTES, false);
                            maxTs = readSingleNativeTimestamp(ff, openFd, bufAddr, pFirst, lastRow);
                        }
                    } else {
                        minTs = readSingleNativeTimestamp(ff, openFd, bufAddr, pFirst, 0);
                        maxTs = pFirstRows == 1 ? minTs : readSingleNativeTimestamp(ff, openFd, bufAddr, pFirst, pFirstRows - 1);
                    }
                    final long closed = openFd;
                    openFd = -1;
                    if (!ff.close(closed)) {
                        throw CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']');
                    }
                } else {
                    pq = new ParquetFile(ff);
                    readParquetEndpointMetadata(path, pq, pFirst);
                    final ParquetMetaFileReader meta = pq.getMetadata();
                    minTs = readParquetTimestampEndpoint(meta, tsType, false);
                    maxTs = readParquetTimestampEndpoint(meta, tsType, true);
                }
            } else {
                if (firstFmt == PartitionFormat.NATIVE) {
                    openFd = openNativeTimestampFile(ff, path, pFirst, tableTsIdx);
                    minTs = readSingleNativeTimestamp(ff, openFd, bufAddr, pFirst, 0);
                    final long closed = openFd;
                    openFd = -1;
                    if (!ff.close(closed)) {
                        throw CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']');
                    }
                } else {
                    pq = new ParquetFile(ff);
                    readParquetEndpointMetadata(path, pq, pFirst);
                    minTs = readParquetTimestampEndpoint(pq.getMetadata(), tsType, false);
                    final CairoException closeErr = pq.close();
                    if (closeErr != null) {
                        throw closeErr;
                    }
                }
                if (minTs == Numbers.LONG_NULL) {
                    return false;
                }
                circuitBreaker.statefulThrowExceptionIfTripped();
                if (lastFmt == PartitionFormat.NATIVE) {
                    openFd = openNativeTimestampFile(ff, path, pLast, tableTsIdx);
                    maxTs = readSingleNativeTimestamp(ff, openFd, bufAddr, pLast, pLastRows - 1);
                    final long closed = openFd;
                    openFd = -1;
                    if (!ff.close(closed)) {
                        throw CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']');
                    }
                } else {
                    if (pq == null) {
                        pq = new ParquetFile(ff);
                    }
                    readParquetEndpointMetadata(path, pq, pLast);
                    maxTs = readParquetTimestampEndpoint(pq.getMetadata(), tsType, true);
                }
            }
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            Throwable cleanup = failure;
            if (openFd != -1) {
                final long closed = openFd;
                openFd = -1;
                if (!ff.close(closed)) {
                    cleanup = Misc.foldCleanupFailure(
                            cleanup,
                            CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']')
                    );
                }
            }
            if (pq != null) {
                final CairoException pqErr = pq.close();
                if (pqErr != null) {
                    cleanup = Misc.foldCleanupFailure(cleanup, pqErr);
                }
            }
            if (rawBuf != 0) {
                Unsafe.free(rawBuf, bufSize, MemoryTag.NATIVE_TABLE_READER, tracker);
            }
            if (failure == null && cleanup != null) {
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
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
            int tableTsIdx,
            int tsType,
            long[] out,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        assert intervals != null;
        final int intervalCount = intervals.size() / 2;
        final int partCount = ioReader.getPartitionCount();
        if (intervalCount == 0 || partCount == 0) {
            out[0] = 0;
            out[1] = Numbers.LONG_NULL;
            out[2] = Numbers.LONG_NULL;
            out[3] = isBackward ? 1L : 0L;
            return true;
        }
        final long readerRows = reader.size();
        if (readerRows < 0) {
            return false;
        }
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
            final long next = partitionRowsSum + partRows;
            if (next < partitionRowsSum) {
                return false;
            }
            partitionRowsSum = next;
        }
        // Fall back to scanning all partitions when _txn rowCount disagrees with attached partition
        // sizes (for example after TableWriter.repairDataGaps detects a missing interior partition).
        if (partitionRowsSum != readerRows) {
            return false;
        }
        // Require strictly ascending, non-overlapping valid intervals so rows are never double-counted.
        boolean hasPrev = false;
        long prevHi = Long.MIN_VALUE;
        for (int i = 0; i < intervalCount; i++) {
            final long lo = intervals.getQuick(2 * i);
            final long hi = intervals.getQuick(2 * i + 1);
            if (lo > hi) {
                continue;
            }
            if (hasPrev && lo <= prevHi) {
                return false;
            }
            hasPrev = true;
            prevHi = hi;
        }
        final boolean isPartitioned = PartitionBy.isPartitioned(reader.getPartitionedBy());
        final FilesFacade ff = configuration.getFilesFacade();
        final Path path = getEndpointPath();
        final long blockBufSize = 2L * Files.DIRECT_IO_ALIGNMENT;
        long rawBuf = 0;
        long rawBufSize = 0;
        long bufAddr = 0;
        long openFd = -1;
        int openNativePart = -1;
        long cachedBlockOff = -1;
        long cachedBlockBytes = 0;
        ParquetFile openPq = null;
        int openPqPart = -1;
        Throwable failure = null;
        long totalRows = 0;
        boolean hasRows = false;
        long minTs = Numbers.LONG_NULL;
        long maxTs = Numbers.LONG_NULL;
        int deferredMinPart = -1;
        long deferredMinPartRows = 0;
        int deferredMaxPart = -1;
        long deferredMaxPartRows = 0;
        int checked = 0;
        try {
            for (int i = 0; i < intervalCount; i++) {
                final long intervalLo = intervals.getQuick(2 * i);
                final long intervalHi = intervals.getQuick(2 * i + 1);
                if (intervalLo > intervalHi) {
                    continue;
                }
                final int pLo = firstPartition(i);
                final int pHi = lastPartition(i);
                if (pLo > pHi) {
                    continue;
                }
                for (int p = pLo; p <= pHi; p++) {
                    if ((++checked & 1023) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTripped();
                    }
                    final long partRows = txFile.getPartitionSize(p);
                    if (partRows < 0) {
                        return false;
                    }
                    if (partRows == 0) {
                        continue;
                    }
                    if (isPartitioned) {
                        final long partMaxBound = Math.min(reader.getPartitionMaxTimestampFromMetadata(p), reader.getMaxTimestamp());
                        if (partMaxBound < intervalLo) {
                            continue;
                        }
                    }
                    if (isPartitionInsideInterval(p, intervalLo, intervalHi)) {
                        totalRows += partRows;
                        if (!hasRows) {
                            hasRows = true;
                            deferredMinPart = p;
                            deferredMinPartRows = partRows;
                        }
                        deferredMaxPart = p;
                        deferredMaxPartRows = partRows;
                        continue;
                    }
                    final byte fmt = reader.getPartitionFormatFromMetadata(p);
                    if (fmt == PartitionFormat.NATIVE) {
                        if (!canReadNativeTimestampFile(p, partRows, tableTsIdx)) {
                            return false;
                        }
                        if (rawBuf == 0) {
                            rawBuf = Unsafe.malloc(blockBufSize, MemoryTag.NATIVE_TABLE_READER, tracker);
                            rawBufSize = blockBufSize;
                            bufAddr = (rawBuf + Files.DIRECT_IO_ALIGNMENT - 1) & -Files.DIRECT_IO_ALIGNMENT;
                        }
                        if (openNativePart != p) {
                            if (openFd != -1) {
                                final long closed = openFd;
                                openFd = -1;
                                openNativePart = -1;
                                cachedBlockOff = -1;
                                if (!ff.close(closed)) {
                                    throw CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']');
                                }
                            }
                            openFd = openNativeTimestampFile(ff, path, p, tableTsIdx);
                            openNativePart = p;
                            cachedBlockOff = -1;
                            cachedBlockBytes = 0;
                        }
                        // Binary search [lo, hi) on the single open timestamp file using the cached aligned block.
                        long sLo = 0;
                        long sHi = partRows;
                        while (sLo < sHi) {
                            final long mid = (sLo + sHi) >>> 1;
                            final long off = mid << 3;
                            final long alignedOff = off & -Files.DIRECT_IO_ALIGNMENT;
                            if (cachedBlockOff != alignedOff) {
                                cachedBlockOff = -1;
                                cachedBlockBytes = readNativeAlignedBlock(ff, openFd, bufAddr, p, alignedOff, off - alignedOff + Long.BYTES);
                                cachedBlockOff = alignedOff;
                            } else if (cachedBlockBytes < off - alignedOff + Long.BYTES) {
                                throw shortTimestampRead(p, alignedOff, cachedBlockBytes);
                            }
                            final long val = Unsafe.getLong(bufAddr + (off - alignedOff));
                            if (val < intervalLo) {
                                sLo = mid + 1;
                            } else {
                                sHi = mid;
                            }
                        }
                        final long matchLo = sLo;
                        long eLo = matchLo;
                        long eHi = partRows;
                        while (eLo < eHi) {
                            final long mid = (eLo + eHi) >>> 1;
                            final long off = mid << 3;
                            final long alignedOff = off & -Files.DIRECT_IO_ALIGNMENT;
                            if (cachedBlockOff != alignedOff) {
                                cachedBlockOff = -1;
                                cachedBlockBytes = readNativeAlignedBlock(ff, openFd, bufAddr, p, alignedOff, off - alignedOff + Long.BYTES);
                                cachedBlockOff = alignedOff;
                            } else if (cachedBlockBytes < off - alignedOff + Long.BYTES) {
                                throw shortTimestampRead(p, alignedOff, cachedBlockBytes);
                            }
                            final long val = Unsafe.getLong(bufAddr + (off - alignedOff));
                            if (val <= intervalHi) {
                                eLo = mid + 1;
                            } else {
                                eHi = mid;
                            }
                        }
                        final long matchHi = eLo;
                        if (matchLo < matchHi) {
                            final long loOff = matchLo << 3;
                            final long loAligned = loOff & -Files.DIRECT_IO_ALIGNMENT;
                            if (cachedBlockOff != loAligned) {
                                cachedBlockOff = -1;
                                cachedBlockBytes = readNativeAlignedBlock(ff, openFd, bufAddr, p, loAligned, loOff - loAligned + Long.BYTES);
                                cachedBlockOff = loAligned;
                            } else if (cachedBlockBytes < loOff - loAligned + Long.BYTES) {
                                throw shortTimestampRead(p, loAligned, cachedBlockBytes);
                            }
                            final long loTs = Unsafe.getLong(bufAddr + (loOff - loAligned));
                            final long hiTs;
                            if (matchHi - matchLo == 1) {
                                hiTs = loTs;
                            } else {
                                final long hiOff = (matchHi - 1) << 3;
                                final long hiAligned = hiOff & -Files.DIRECT_IO_ALIGNMENT;
                                if (cachedBlockOff != hiAligned) {
                                    cachedBlockOff = -1;
                                    cachedBlockBytes = readNativeAlignedBlock(ff, openFd, bufAddr, p, hiAligned, hiOff - hiAligned + Long.BYTES);
                                    cachedBlockOff = hiAligned;
                                } else if (cachedBlockBytes < hiOff - hiAligned + Long.BYTES) {
                                    throw shortTimestampRead(p, hiAligned, cachedBlockBytes);
                                }
                                hiTs = Unsafe.getLong(bufAddr + (hiOff - hiAligned));
                            }
                            if (loTs == Numbers.LONG_NULL || hiTs == Numbers.LONG_NULL || loTs > hiTs) {
                                return false;
                            }
                            totalRows += matchHi - matchLo;
                            if (!hasRows) {
                                hasRows = true;
                                minTs = loTs;
                                deferredMinPart = -1;
                            }
                            maxTs = hiTs;
                            deferredMaxPart = -1;
                        }
                    } else if (fmt == PartitionFormat.PARQUET) {
                        if (openPqPart != p) {
                            if (openPq != null) {
                                final CairoException closeErr = openPq.close();
                                openPqPart = -1;
                                if (closeErr != null) {
                                    throw closeErr;
                                }
                            } else {
                                openPq = new ParquetFile(ff);
                            }
                            readParquetEndpointMetadata(path, openPq, p);
                            openPqPart = p;
                        }
                        final ParquetMetaFileReader meta = openPq.getMetadata();
                        final int parquetTsIdx = meta.getDesignatedTimestampColumnIndex();
                        final int rgCount = meta.getRowGroupCount();
                        if (parquetTsIdx < 0 || rgCount <= 0
                                || ColumnType.setDesignatedTimestampBit(meta.getColumnType(parquetTsIdx), false) != tsType) {
                            return false;
                        }
                        for (int rg = 0; rg < rgCount; rg++) {
                            final long rgRows = meta.getRowGroupSize(rg);
                            if (rgRows <= 0) {
                                continue;
                            }
                            if (!meta.hasInlinedMinStat(rg, parquetTsIdx) || !meta.hasInlinedMaxStat(rg, parquetTsIdx)) {
                                return false;
                            }
                            final long rgMin = meta.getRowGroupMinTimestamp(rg, parquetTsIdx);
                            final long rgMax = meta.getRowGroupMaxTimestamp(rg, parquetTsIdx);
                            if (rgMin == Numbers.LONG_NULL || rgMax == Numbers.LONG_NULL || rgMin > rgMax) {
                                return false;
                            }
                            if (rgMax < intervalLo || rgMin > intervalHi) {
                                continue;
                            }
                            if (rgMin >= intervalLo && rgMax <= intervalHi) {
                                totalRows += rgRows;
                                if (!hasRows) {
                                    hasRows = true;
                                    minTs = rgMin;
                                    deferredMinPart = -1;
                                }
                                maxTs = rgMax;
                                deferredMaxPart = -1;
                            } else {
                                // Straddling Parquet row group: fall back to full scan to avoid decoding data pages here.
                                return false;
                            }
                        }
                    } else {
                        return false;
                    }
                }
            }
            if (!hasRows) {
                out[0] = 0;
                out[1] = Numbers.LONG_NULL;
                out[2] = Numbers.LONG_NULL;
                out[3] = isBackward ? 1L : 0L;
                return true;
            }
            // Resolve at most 2 deferred completely-inside endpoint partitions (never opens interior partitions).
            if (deferredMinPart >= 0) {
                final byte fmt = reader.getPartitionFormatFromMetadata(deferredMinPart);
                if (fmt == PartitionFormat.NATIVE) {
                    if (!canReadNativeTimestampFile(deferredMinPart, deferredMinPartRows, tableTsIdx)) {
                        return false;
                    }
                    if (rawBuf == 0) {
                        rawBufSize = isDirectIo ? blockBufSize : Long.BYTES;
                        rawBuf = Unsafe.malloc(rawBufSize, MemoryTag.NATIVE_TABLE_READER, tracker);
                        bufAddr = isDirectIo ? ((rawBuf + Files.DIRECT_IO_ALIGNMENT - 1) & -Files.DIRECT_IO_ALIGNMENT) : rawBuf;
                    }
                    if (openNativePart != deferredMinPart) {
                        if (openFd != -1) {
                            final long closed = openFd;
                            openFd = -1;
                            openNativePart = -1;
                            cachedBlockOff = -1;
                            if (!ff.close(closed)) {
                                throw CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']');
                            }
                        }
                        openFd = openNativeTimestampFile(ff, path, deferredMinPart, tableTsIdx);
                        openNativePart = deferredMinPart;
                        cachedBlockOff = -1;
                    }
                    if (deferredMinPart == deferredMaxPart && isDirectIo) {
                        final long lastRow = deferredMaxPartRows - 1;
                        final long lastOffset = lastRow << 3;
                        final long bytes = ff.read(openFd, bufAddr, Files.DIRECT_IO_ALIGNMENT, 0);
                        if (bytes < Long.BYTES) {
                            throw shortTimestampRead(deferredMinPart, 0, bytes);
                        }
                        minTs = Unsafe.getLong(bufAddr);
                        if (lastRow == 0) {
                            recordEndpointRead(bytes, Long.BYTES, false);
                            maxTs = minTs;
                            deferredMaxPart = -1;
                        } else if ((lastOffset & -Files.DIRECT_IO_ALIGNMENT) == 0) {
                            if (bytes < lastOffset + Long.BYTES) {
                                throw shortTimestampRead(deferredMinPart, 0, bytes);
                            }
                            recordEndpointRead(bytes, 2L * Long.BYTES, false);
                            maxTs = Unsafe.getLong(bufAddr + lastOffset);
                            deferredMaxPart = -1;
                        } else {
                            recordEndpointRead(bytes, Long.BYTES, false);
                        }
                    } else {
                        minTs = readSingleNativeTimestamp(ff, openFd, bufAddr, deferredMinPart, 0);
                    }
                } else if (fmt == PartitionFormat.PARQUET) {
                    if (openPqPart != deferredMinPart) {
                        if (openPq != null) {
                            final CairoException closeErr = openPq.close();
                            openPqPart = -1;
                            if (closeErr != null) {
                                throw closeErr;
                            }
                        } else {
                            openPq = new ParquetFile(ff);
                        }
                        readParquetEndpointMetadata(path, openPq, deferredMinPart);
                        openPqPart = deferredMinPart;
                    }
                    minTs = readParquetTimestampEndpoint(openPq.getMetadata(), tsType, false);
                } else {
                    return false;
                }
                if (minTs == Numbers.LONG_NULL) {
                    return false;
                }
            }
            if (deferredMaxPart >= 0) {
                final byte fmt = reader.getPartitionFormatFromMetadata(deferredMaxPart);
                if (fmt == PartitionFormat.NATIVE) {
                    if (!canReadNativeTimestampFile(deferredMaxPart, deferredMaxPartRows, tableTsIdx)) {
                        return false;
                    }
                    if (rawBuf == 0) {
                        rawBufSize = isDirectIo ? blockBufSize : Long.BYTES;
                        rawBuf = Unsafe.malloc(rawBufSize, MemoryTag.NATIVE_TABLE_READER, tracker);
                        bufAddr = isDirectIo ? ((rawBuf + Files.DIRECT_IO_ALIGNMENT - 1) & -Files.DIRECT_IO_ALIGNMENT) : rawBuf;
                    }
                    if (openNativePart != deferredMaxPart) {
                        if (openFd != -1) {
                            final long closed = openFd;
                            openFd = -1;
                            openNativePart = -1;
                            cachedBlockOff = -1;
                            if (!ff.close(closed)) {
                                throw CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']');
                            }
                        }
                        openFd = openNativeTimestampFile(ff, path, deferredMaxPart, tableTsIdx);
                        openNativePart = deferredMaxPart;
                        cachedBlockOff = -1;
                    }
                    maxTs = (deferredMaxPart == deferredMinPart && deferredMaxPartRows == 1)
                            ? minTs
                            : readSingleNativeTimestamp(ff, openFd, bufAddr, deferredMaxPart, deferredMaxPartRows - 1);
                } else if (fmt == PartitionFormat.PARQUET) {
                    if (openPqPart != deferredMaxPart) {
                        if (openPq != null) {
                            final CairoException closeErr = openPq.close();
                            openPqPart = -1;
                            if (closeErr != null) {
                                throw closeErr;
                            }
                        } else {
                            openPq = new ParquetFile(ff);
                        }
                        readParquetEndpointMetadata(path, openPq, deferredMaxPart);
                        openPqPart = deferredMaxPart;
                    }
                    maxTs = readParquetTimestampEndpoint(openPq.getMetadata(), tsType, true);
                } else {
                    return false;
                }
                if (maxTs == Numbers.LONG_NULL) {
                    return false;
                }
            }
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            Throwable cleanup = failure;
            if (openFd != -1) {
                final long closed = openFd;
                openFd = -1;
                if (!ff.close(closed)) {
                    cleanup = Misc.foldCleanupFailure(
                            cleanup,
                            CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']')
                    );
                }
            }
            if (openPq != null) {
                final CairoException pqErr = openPq.close();
                if (pqErr != null) {
                    cleanup = Misc.foldCleanupFailure(cleanup, pqErr);
                }
            }
            if (rawBuf != 0) {
                Unsafe.free(rawBuf, rawBufSize, MemoryTag.NATIVE_TABLE_READER, tracker);
            }
            if (failure == null && cleanup != null) {
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
        if (minTs == Numbers.LONG_NULL || maxTs == Numbers.LONG_NULL || minTs > maxTs) {
            return false;
        }
        out[0] = totalRows;
        out[1] = minTs;
        out[2] = maxTs;
        out[3] = isBackward ? 1L : 0L;
        return true;
    }

    private long readNativeAlignedBlock(FilesFacade ff, long fd, long bufAddr, int partitionIndex, long alignedOffset, long requiredBytes) {
        final long bytes = ff.read(fd, bufAddr, Files.DIRECT_IO_ALIGNMENT, alignedOffset);
        if (bytes < requiredBytes) {
            throw shortTimestampRead(partitionIndex, alignedOffset, bytes);
        }
        recordEndpointRead(bytes, Long.BYTES, false);
        return bytes;
    }

    private CairoException shortTimestampRead(int partitionIndex, long offset, long bytesRead) {
        return CairoException.critical(bytesRead < 0 ? configuration.getFilesFacade().errno() : 0)
                .put("could not read designated timestamp [table=").put(reader.getTableToken().getTableName())
                .put(", partitionIndex=").put(partitionIndex)
                .put(", offset=").put(offset)
                .put(", size=").put(Files.DIRECT_IO_ALIGNMENT)
                .put(", read=").put(bytesRead)
                .put(']');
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
    public boolean isExplicitIo() {
        return true;
    }

    @Override
    public boolean supportsFilteredRewind() {
        return true;
    }

    @Override
    public boolean waitsAtOpen() {
        return false;
    }

    @Override
    public long workBound() {
        // A single native partition splits into morsels by row count alone; multi-partition native scans with more
        // than one batch, Parquet scans, or >4 partitions share opens and reads across workers.
        if (reader == null || reader.hasParquetPartitions() || reader.getTxFile().hasDeltaState()) {
            return -1;
        }
        final int partitions = ioReader.getPartitionCount();
        final long bound = rowBound();
        if (partitions <= 1) {
            return BatchRuntime.isSmall(bound) || bound <= pageFrameMaxRows ? bound : -1;
        }
        return partitions <= 4 && BatchRuntime.isSmall(bound) ? bound : -1;
    }

    /**
     * Takes a reference to partition {@code partitionIndex} of {@code reader}, a reader of the execution's snapshot,
     * binding it as a claim binds the partitions of the scan, see {@link IoTableReader#acquirePartition}.
     */
    IoPartition acquireRetained(IoTableReader reader, int partitionIndex) {
        synchronized (bindLock) {
            return reader.acquirePartition(partitionIndex);
        }
    }

    Object getBindLock() {
        return bindLock;
    }

    /**
     * The indexes of the columns of the scan in the table.
     */
    IntList getColumnIndexes() {
        return columnIndexes;
    }

    IntList getDeltaColumnIndexes() {
        return deltaColumnIndexes;
    }

    IoTableReader getDeltaIoReader() {
        assert deltaIoReader != null;
        return deltaIoReader;
    }

    int getFrameSplitDrivers() {
        return frameSplitDrivers;
    }

    @Nullable LongList getIntervals() {
        return intervals;
    }

    @Override
    public long getGapBytes() {
        return ioReader.getGapBytes();
    }

    IoTableReader getIoReader() {
        return ioReader;
    }

    /**
     * The bytes a row of the columns the windows of the open execution read takes on average, as the retainer of the
     * scan's rows measured them, see {@link IoRetainedRows#getReadRowBytes()}; -1 without a retainer or a measure.
     */
    long getReadRowBytes() {
        return retainer != null ? retainer.getReadRowBytes() : -1;
    }

    @Override
    public FileReadQueue getQueue() {
        return queue;
    }

    /**
     * The table reader of the open execution, whose snapshot the scan reads.
     */
    TableReader getTableReader() {
        return reader;
    }

    /**
     * Copies the columns to prefetch for {@code partitionIndex} into {@code target}, returning {@link #PREFETCH_NONE},
     * {@link #PREFETCH_SUBSET}, or {@link #PREFETCH_ALL}.
     */
    int copyPrefetchColumns(int partitionIndex, ParquetMetaFileReader meta, IntHashSet target) {
        synchronized (prefetchColumns) {
            if (prefetchPartitionIndex != partitionIndex) {
                return PREFETCH_NONE;
            }
            final boolean isTopKPrefilter = isTopKPrefilterEligible();
            if (isPrefetchAllColumns) {
                return scanPrefilter != null || isTopKPrefilter ? PREFETCH_NONE : PREFETCH_ALL;
            }
            if (prefetchColumns.size() > 0) {
                if (isTopKPrefilter && containsVarSizeFileColumn(meta, prefetchColumns)) {
                    return PREFETCH_NONE;
                }
                target.clear();
                target.addAll(prefetchColumns);
                return PREFETCH_SUBSET;
            }
            return PREFETCH_NONE;
        }
    }

    private static boolean containsVarSizeFileColumn(ParquetMetaFileReader meta, IntHashSet fileCols) {
        final int colCount = meta.getColumnCount();
        for (int i = 0, n = fileCols.size(); i < n; i++) {
            final int colIdx = fileCols.get(i);
            if (colIdx >= 0 && colIdx < colCount && ColumnType.isVarSize(meta.getColumnType(colIdx))) {
                return true;
            }
        }
        return false;
    }

    @Override
    public int getExecutionGeneration() {
        return (int) (heldRowGroupState.get() >>> HELD_BYTES_BITS);
    }

    long getLastRowGroupBytes() {
        return rowGroupBytes;
    }

    boolean hasRoomForAheadRowGroup(long bytes) {
        if (!isMemoryLimited()) {
            return true;
        }
        return waitingClaims.get() == 0 && hasRoomForRowGroups(getHeldRowGroupBytes() + 2 * bytes);
    }

    /**
     * Counts the {@code bytes} of memory of the row group that a driver claimed under a memory limit, returning the
     * held byte count ({@code 0} when unlimited so unlimited scans avoid cross-thread CAS traffic).
     */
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
    public void recordFullyReadColumns(int partitionIndex, boolean isAllRead, IntHashSet columns) {
        synchronized (prefetchColumns) {
            isPrefetchAllColumns = isAllRead;
            prefetchPartitionIndex = partitionIndex;
            prefetchColumns.clear();
            if (!isAllRead && columns.size() > 0) {
                prefetchColumns.addAll(columns);
            }
        }
    }

    boolean hasRowBounds() {
        return skipLeft != 0 || rowLo != 0 || rowHi != Long.MAX_VALUE;
    }

    boolean isDirectIo() {
        return isDirectIo;
    }

    boolean isAuxOnly(int columnIndex) {
        return auxOnlyColumns != null && auxOnlyColumns.contains(columnIndex);
    }

    boolean isLateRead() {
        return isLateRead;
    }

    boolean isLateMaterializationEnabled() {
        return configuration.isBatchReadLateMaterializationEnabled();
    }

    /**
     * Whether a claim waits for the memory of a row group, or the memory limit of the query has no room for one of
     * {@code bytes} for every driver. A driver then keeps no memory for its next morsel: it may wait itself, behind the
     * claim, and the claim, or a consumer that keeps the rows, may lack what it keeps.
     */
    @Override
    public boolean isRowGroupMemoryTight(long bytes) {
        return waitingClaims.get() > 0 || !hasRoomForRowGroups(bytes * openReaderCount);
    }

    /**
     * Whether the batches the scan serves carry the row id of each row, its partition counted from one and its row
     * there: a consumer keeps rows of the scan by locator, see {@link IoRetainedRows#hasLocatedColumns()}.
     */
    boolean isServingRowIds() {
        return retainer != null && retainer.hasLocatedColumns();
    }

    /**
     * Lets go of the {@code bytes} of a row group, see {@link #holdRowGroup}, as its driver has read it and freed or kept
     * its memory, and wakes the claim that may wait for them.
     */
    @Override
    public void leaveRowGroup(long bytes) {
        leaveRowGroup(bytes, -1);
    }

    /**
     * Releases {@code bytes} held by a {@link ChunkStorage} of execution {@code generation} (or unconditionally when
     * {@code generation < 0}), ignoring late releases after the scan moved past that execution.
     */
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

    /**
     * Hands the next morsel to {@code target}, at most {@code maxRows} rows of a native partition, or a row group; false
     * when the scan has no more rows. Claims are serialized by the caller. A claim that needs the search of the rows of an
     * interval in the next partition, or the metadata of a Parquet one, waits for it through {@code target}, with saved
     * state under a task wait, and claims again as it is there; so does the claim of a row group that the memory limit of
     * the query has no room for beside those the drivers read.
     */
    boolean nextMorsel(IoMorselReader target, int maxRows) {
        while (true) {
            if (rowsLeft == 0) {
                cancelRowGroupMemoryWait(target);
                return false;
            }
            if (rangeLo == rangeHi) {
                cancelRowGroupMemoryWait(target);
                if (!nextRange(target)) {
                    return false;
                }
            }
            final IoPartition claimed = partition;
            if (claimed.isDelta()) {
                final int w = deltaWindowCursor;
                final long winBaseRows = PartitionFrameState.getBaseRowCount(deltaPartitionState, w);
                final boolean isBaseOnly = !PartitionFrameState.requiresMaterialization(deltaPartitionState, w);
                if (isBaseOnly && (winBaseRows == 0
                        || (claimed.isParquet() && canSkipDeltaBaseRowGroup(claimed.getParquetFile().getMetadata(), w)))) {
                    advanceDeltaWindowCursor(winBaseRows);
                    continue;
                }
                if (isMemoryLimited()) {
                    awaitRowGroupMemory(target);
                } else {
                    cancelRowGroupMemoryWait(target);
                }
                assert !target.isWaitingRowGroupMemory();
                final long winBaseOffset = advanceDeltaWindowCursor(winBaseRows);
                synchronized (bindLock) {
                    deltaIoReader.acquirePartition(claimed.getPartitionIndex());
                }
                if (analysis != null) {
                    hasAnalyzedClaim = true;
                    if (claimed.isDirect()) {
                        hasAnalyzedDirectIo = true;
                    }
                    if (claimed.isParquet()) {
                        hasAnalyzedParquet = true;
                    } else {
                        hasAnalyzedNative = true;
                    }
                }
                target.claimDeltaWindow(claimed, deltaPartitionState, w, winBaseOffset, deltaIntervalLo, deltaIntervalHi);
                return true;
            }
            if (claimed.isParquet() && !rowGroups.hasPrepared()) {
                awaitRowGroupMemory(target);
            } else {
                cancelRowGroupMemoryWait(target);
            }
            assert !target.isWaitingRowGroupMemory();
            if ((isClaimBackward ? rangeHi : rangeLo) == frameEdge) {
                frameEdge = nextFrameEdge(claimed);
            }
            final long lo;
            final long hi;
            final long rowLimit = claimed.isParquet() ? rowsLeft : Math.min(maxRows, rowsLeft);
            if (isClaimBackward) {
                hi = rangeHi;
                lo = hi - Math.min(hi - frameEdge, rowLimit);
                rangeHi = lo;
            } else {
                lo = rangeLo;
                hi = lo + Math.min(frameEdge - lo, rowLimit);
                rangeLo = hi;
            }
            rowsLeft -= hi - lo;
            synchronized (bindLock) {
                ioReader.acquirePartition(claimed.getPartitionIndex());
            }
            if (claimed.isParquet()) {
                if (analysis != null) {
                    hasAnalyzedClaim = true;
                    hasAnalyzedParquet = true;
                }
                target.claimRowGroup(claimed, rowGroups, lo, hi);
                if (!target.isBriefConsumer() && !isMemoryLimited() && !isSinkAdmitting && rowsLeft > 0 && skipLeft == 0
                        && rangeLo == rangeHi && !rowGroups.hasPendingSlices()) {
                    rowGroups.prefetchNext(target);
                }
            } else {
                if (analysis != null) {
                    hasAnalyzedClaim = true;
                    hasAnalyzedNative = true;
                }
                target.claimRows(claimed, lo, hi, claimOrderCounter++);
            }
            return true;
        }
    }

    /**
     * Takes a storage and makes it hold row group {@code rowGroup} of {@code partition}, a partition of {@code reader}, see
     * {@link ChunkStorage#openRowGroup}. The caller holds the reference of its reader.
     */
    ChunkStorage openRowGroup(IoTableReader reader, FileWindow.Listener listener, IoPartition partition, int rowGroup, ParquetColumnResolver resolver,
                              @Nullable IntHashSet columns, int extraFileColumn) {
        final ChunkStorage storage = takeChunkStorage();
        try {
            storage.openRowGroup(reader, queue, listener, partition, rowGroup, resolver, columns, extraFileColumn);
        } catch (Throwable th) {
            storage.letGo(th);
            throw th;
        }
        return storage;
    }

    /**
     * Takes a storage for the column chunks of a row group, of which the caller holds the reference of its reader.
     */
    @Override
    public ChunkStorage takeChunkStorage() {
        final ChunkStorage storage = chunkStorages.take(true);
        storage.acquire();
        storage.open(tracker);
        return storage;
    }

    /**
     * Wakes the readers of the drivers as an open or a search of the scan completes, on the thread that ran it: each
     * that waits for one checks whether its own completed.
     */
    void wakeReaders() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.get(i).wake();
        }
    }

    /**
     * Counts a reader that opened: only the drivers that the execution runs open theirs.
     */
    void addOpenReader() {
        openReaderCount++;
    }

    /**
     * Has the claim of a row group wait while those the drivers read leave it no room in their share of the memory limit.
     * It waits for morsels claimed before it alone, whose drivers have the memory they need, so they end. Meanwhile
     * neither its driver nor those that end their morsels keep memory for their next ones.
     */
    void awaitRowGroupMemory(IoMorselReader target) {
        target.observeReads();
        // increment before the test: a driver that lets go of a row group after it sees a waiting claim wakes it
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
        if (target.isWaitingRowGroupMemory()) {
            target.setWaitingRowGroupMemory(false);
            final int remaining = waitingClaims.decrementAndGet();
            assert remaining >= 0;
        }
    }

    void cancelRowGroupMemoryWait(IoMorselReader target) {
        if (target.isWaitingRowGroupMemory()) {
            target.setWaitingRowGroupMemory(false);
            final int remaining = waitingClaims.decrementAndGet();
            assert remaining >= 0;
        }
    }

    void cancelOversizedWait(IoMorselSource source) {
        if (!source.isWaitingOversized()) {
            return;
        }
        synchronized (oversizedLock) {
            if (source.isWaitingOversized()) {
                source.setWaitingOversized(false);
                oversizedWaiters--;
            }
        }
    }

    void onMorselOrderCleared() {
        if (oversizedWaiters > 0) {
            wakeReaders();
        }
    }

    void releaseOversizedWindow(long bytes, long order, int generation) {
        if (bytes <= 0) {
            return;
        }
        final boolean shouldWake;
        synchronized (oversizedLock) {
            if (generation != oversizedGeneration) {
                return;
            }
            heldOversizedBytes = Math.max(0L, heldOversizedBytes - bytes);
            for (int i = 0, n = heldOversizedOrders.size(); i < n; i++) {
                if (heldOversizedOrders.getQuick(i) == order) {
                    final int last = n - 1;
                    if (i != last) {
                        heldOversizedOrders.setQuick(i, heldOversizedOrders.getQuick(last));
                    }
                    heldOversizedOrders.setPos(last);
                    break;
                }
            }
            shouldWake = oversizedWaiters > 0;
        }
        if (shouldWake) {
            wakeReaders();
        }
    }

    /**
     * Admits an oversized native read window ({@code dataBytes > windowByteLimit}) under a query memory limit so
     * multiple drivers do not simultaneously allocate {@code ReadMemory} for huge rows and starve downstream operators.
     * Always admits the earliest active or still-retained native morsel ({@code isCurrentWindow && myOrder <= minOrder})
     * to guarantee deadlock freedom. Returns the current execution's oversized generation when admitted, or {@code -1}
     * when the caller must wait.
     */
    int tryAcquireOversizedWindow(IoMorselSource source, long dataBytes, boolean isCurrentWindow) {
        final MemoryTracker t = tracker;
        if (t == null) {
            return 0;
        }
        final long limit = t.getEffectiveLimit();
        if (limit <= 0) {
            return 0;
        }
        final long cap = limit >>> 3;
        synchronized (oversizedLock) {
            // Publish waiter presence before reading peer claim orders (Dekker store-load ordering with
            // activeClaimOrder = Long.MAX_VALUE -> oversizedWaiters check in onMorselOrderCleared).
            if (!source.isWaitingOversized()) {
                source.setWaitingOversized(true);
                oversizedWaiters++;
            }
            final long myOrder = source.getActiveClaimOrder();
            long minOrder = myOrder;
            for (int i = 0, n = readers.size(); i < n; i++) {
                final long ord = readers.get(i).getActiveClaimOrder();
                if (ord < minOrder) {
                    minOrder = ord;
                }
            }
            for (int i = 0, n = heldOversizedOrders.size(); i < n; i++) {
                final long ord = heldOversizedOrders.getQuick(i);
                if (ord < minOrder) {
                    minOrder = ord;
                }
            }
            final boolean isAdmitted = (isCurrentWindow && myOrder <= minOrder)
                    || (dataBytes <= (cap >>> 1) && heldOversizedBytes <= cap - 2L * dataBytes);
            if (isAdmitted) {
                source.setWaitingOversized(false);
                oversizedWaiters--;
                heldOversizedBytes += dataBytes;
                heldOversizedOrders.add(myOrder);
                return oversizedGeneration;
            }
            return -1;
        }
    }

    private void resetOversizedState() {
        synchronized (oversizedLock) {
            oversizedGeneration = oversizedGeneration == Integer.MAX_VALUE ? 1 : oversizedGeneration + 1;
            claimOrderCounter = 0;
            heldOversizedBytes = 0;
            heldOversizedOrders.clear();
            oversizedWaiters = 0;
            for (int i = 0, n = readers.size(); i < n; i++) {
                readers.get(i).resetOversizedWait();
            }
        }
    }

    private FileReadQueue acquireConfiguredQueue(FileReadPool pool) {
        final FileReadQueue q = pool.acquireQueue();
        q.setTryNonBlocking(isNonBlockingReadAllowed);
        return q;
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

    private long getHeldRowGroupBytes() {
        return heldRowGroupState.get() & HELD_BYTES_MASK;
    }

    /**
     * Whether the drivers may hold {@code bytes} in row groups at once: any number without a memory limit, and otherwise a
     * quarter of it, and half of what the query has to spare beside the row groups they hold, as its consumers may keep the
     * rows. So fewer drivers read as the memory fills up.
     */
    private boolean hasRoomForRowGroups(long bytes) {
        final MemoryTracker t = tracker;
        if (t == null) {
            return true;
        }
        final long limit = t.getEffectiveLimit();
        if (limit <= 0) {
            return true;
        }
        // what is spare has no part of the row groups already
        final long spare = t.getBudget().availableAheadBytes() + getHeldRowGroupBytes();
        return bytes <= Math.min(limit / 4, spare / 2);
    }

    /**
     * Whether a row group like the last one has no room beside those that the drivers read.
     */
    private boolean lacksRowGroupMemory() {
        final long held = isMemoryLimited() ? getHeldRowGroupBytes() : 0;
        return held > 0 && !hasRoomForRowGroups(held + rowGroupBytes);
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

    /**
     * The first partition that interval {@code interval} reaches within the timestamps of the table; past
     * {@link #lastPartition} when it reaches none. The one partition of a table that is not partitioned, which records
     * no bounds of its timestamps, holds the rows of every interval, which the search of its timestamps finds.
     */
    private int firstPartition(int interval) {
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return 0;
        }
        final long timestampLo = Math.max(intervals.getQuick(2 * interval), reader.getMinTimestamp());
        return timestampLo > reader.getMaxTimestamp() ? Integer.MAX_VALUE : Math.max(0, reader.getPartitionIndexByTimestamp(timestampLo));
    }

    boolean isMemoryLimited() {
        final MemoryTracker t = tracker;
        return t != null && t.getEffectiveLimit() > 0;
    }

    private long intervalRowCount() {
        if (isIntervalRowsComputed) {
            return cachedIntervalRows;
        }
        if (partition != null || search != null || rowsLeft != rowHi - rowLo
                || reader == null || intervals == null || reader.getTxFile().hasDeltaState()) {
            return -1;
        }
        if (circuitBreaker != null) {
            circuitBreaker.statefulThrowExceptionIfTripped();
        }
        // Only sum intervals whose matching partitions are completely covered in metadata.
        // Never call ioReader.findRow() synchronously here: boundary timestamp searches must
        // stay asynchronous on FileReadPool (searchInterval / calculateSize) without double-opening ts.d.
        long rows = 0;
        int checked = 0;
        for (int i = 0, n = intervals.size() / 2; i < n; i++) {
            final long intervalLo = intervals.getQuick(2 * i);
            final long intervalHi = intervals.getQuick(2 * i + 1);
            if (intervalLo > intervalHi) {
                continue;
            }
            for (int p = firstPartition(i), last = lastPartition(i); p <= last; p++) {
                if ((++checked & 1023) == 0 && circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTripped();
                }
                final long rowCount = reader.getPartitionRowCountFromMetadata(p);
                if (rowCount <= 0) {
                    continue;
                }
                if (isPartitionInsideInterval(p, intervalLo, intervalHi)) {
                    rows += rowCount;
                } else {
                    cachedIntervalRows = -1;
                    isIntervalRowsComputed = true;
                    return -1;
                }
            }
        }
        cachedIntervalRows = rows;
        isIntervalRowsComputed = true;
        return rows;
    }

    private boolean isPartitionInsideInterval(int partitionIndex, long intervalLo, long intervalHi) {
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return false;
        }
        final long partMin = reader.getPartitionMinTimestampFromMetadata(partitionIndex);
        final long partMax = Math.min(reader.getPartitionMaxTimestampFromMetadata(partitionIndex), reader.getMaxTimestamp());
        return partMin <= partMax && partMin >= intervalLo && partMax <= intervalHi;
    }

    private boolean isParquet(int partitionIndex) {
        return reader.getTxFile().isPartitionParquet(partitionIndex);
    }

    private int lastPartition(int interval) {
        if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return ioReader.getPartitionCount() - 1;
        }
        final long timestampHi = Math.min(intervals.getQuick(2 * interval + 1), reader.getMaxTimestamp());
        return timestampHi < reader.getMinTimestamp() ? -1 : Math.min(ioReader.getPartitionCount() - 1, reader.getPartitionIndexByTimestamp(timestampHi));
    }

    private ChunkStorage newChunkStorage() {
        return new ChunkStorage(this, chunkStorages);
    }

    /**
     * The far end, in claim order, of the page frame that starts at the next row of the range, which ends where the
     * piece of a composite partition or the rows below a column's top end, as a frame of a mapped scan does. A row group is
     * one frame but for one of more rows than a batched GROUP BY addresses in a frame.
     */
    private long nextFrameEdge(IoPartition claimed) {
        if (claimed.isParquet()) {
            return isClaimBackward ? Math.max(rangeLo, rangeHi - ROW_GROUP_FRAME_ROWS) : Math.min(rangeHi, rangeLo + ROW_GROUP_FRAME_ROWS);
        }
        if (isClaimBackward) {
            final long hi = rangeHi;
            final int piece = ioReader.findPiece(claimed, hi - 1);
            long lo = Math.max(Math.max(rangeLo, hi - frameRowLimit), ioReader.getPieceRowLo(claimed, piece));
            final long shift = ioReader.getPieceShift(claimed, piece);
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                final long top = claimed.getTop(i) - shift;
                if (lo < top && top < hi) {
                    lo = top;
                }
            }
            return lo;
        }
        final long lo = rangeLo;
        final int piece = ioReader.findPiece(claimed, lo);
        long hi = Math.min(Math.min(rangeHi, lo + frameRowLimit), ioReader.getPieceRowHi(claimed, piece));
        final long shift = ioReader.getPieceShift(claimed, piece);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final long top = claimed.getTop(i) - shift;
            if (lo < top && top < hi) {
                hi = top;
            }
        }
        return hi;
    }

    /**
     * The index of the next partition of the scan, of the next interval that reaches it when the scan has intervals,
     * or -1 at the end of the scan.
     */
    private int nextPartition() {
        if (intervals == null) {
            if (partitionCursor == partitionCursorHi) {
                return -1;
            }
            final int partitionIndex = partitionCursor;
            partitionCursor += isClaimBackward ? -1 : 1;
            return partitionIndex;
        }
        while (partitionCursor == partitionCursorHi) {
            if (intervalCursor < 0 || intervalCursor == intervals.size() / 2) {
                return -1;
            }
            final int interval = intervalCursor;
            intervalCursor += isClaimBackward ? -1 : 1;
            final int partitionLo = firstPartition(interval);
            final int partitionHi = lastPartition(interval);
            if (partitionLo > partitionHi) {
                continue;
            }
            partitionCursor = isClaimBackward ? partitionHi : partitionLo;
            partitionCursorHi = isClaimBackward ? partitionLo - 1 : partitionHi + 1;
        }
        final int partitionIndex = partitionCursor;
        partitionCursor += isClaimBackward ? -1 : 1;
        return partitionIndex;
    }

    /**
     * Moves to the next range of rows of a partition in claim order, holding the partition; false at the end of the
     * scan. The rows of a Parquet partition come in the ranges of its row groups. Rows that the scan skips for its limit
     * are passed over here. The range of an interval waits for the search of its rows through {@code target}, see
     * {@link IoMorselReader#await}, which a claim that resumes the wait finds where it left it, and the first range of a
     * Parquet partition for the metadata of its file. The scan takes a native partition, whose files start to open, once its
     * range holds rows.
     */
    private boolean nextRange(IoMorselReader target) {
        while (true) {
            if (!isAwaitingDeltaOpen && partition != null && !partition.isDelta() && partition.isParquet()) {
                if (!rowGroups.next(target)) {
                    releasePartition();
                    continue;
                }
                rangeLo = rowGroups.getRowLo();
                rangeHi = rowGroups.getRowHi();
                if (passSkippedRows()) {
                    return true;
                }
                continue;
            }
            boolean isDeltaFallbackToNonDelta = false;
            if (isAwaitingDeltaOpen) {
                final FileTask pendingOpen = partition.getPendingOpen();
                if (pendingOpen != null) {
                    target.await(pendingOpen);
                }
                isAwaitingDeltaOpen = false;
                partition.checkFiles();
                final long pState = partition.getDeltaState();
                if (pState != 0) {
                    final int windowCount = PartitionFrameState.getWindowCount(pState);
                    if (windowCount <= 0 || PartitionFrameState.getLogicalPartitionRowCount(pState) <= 0) {
                        releasePartition();
                        continue;
                    }
                    final int interval = isClaimBackward ? intervalCursor + 1 : intervalCursor - 1;
                    final long intLo = intervals != null ? intervals.getQuick(2 * interval) : Long.MIN_VALUE;
                    final long intHi = intervals != null ? intervals.getQuick(2 * interval + 1) : Long.MAX_VALUE;
                    final boolean isInsideInterval = intervals == null || isPartitionInsideInterval(rangePartitionIndex, intLo, intHi);
                    deltaPartitionState = pState;
                    deltaWindowCursor = isClaimBackward ? windowCount - 1 : 0;
                    deltaWindowCursorHi = isClaimBackward ? -1 : windowCount;
                    deltaBaseRowOffset = isClaimBackward ? PartitionFrameState.getBasePartitionRowCount(pState) : 0;
                    deltaIntervalLo = isInsideInterval ? Long.MIN_VALUE : intLo;
                    deltaIntervalHi = isInsideInterval ? Long.MAX_VALUE : intHi;
                    if (partition.isParquet()) {
                        deltaFilterState.prepareForPartition(partition.getParquetFile().getMetadata(), false);
                    } else {
                        deltaFilterState.resetIteration(false);
                    }
                    rangeLo = 0;
                    rangeHi = windowCount;
                    return true;
                }
                // Delta-active partition with no initialized catalog yet: read as standard non-Delta partition.
                releasePartition();
                isDeltaFallbackToNonDelta = true;
            }
            if (search == null) {
                if (!isDeltaFallbackToNonDelta) {
                    releasePartition();
                    rangePartitionIndex = nextPartition();
                    if (rangePartitionIndex < 0) {
                        return false;
                    }
                    if (isDeltaCandidate(rangePartitionIndex)) {
                        synchronized (bindLock) {
                            partition = deltaIoReader.acquirePartition(rangePartitionIndex);
                        }
                        isAwaitingDeltaOpen = true;
                        continue;
                    }
                }
                final long rowCount = reader.getPartitionRowCountFromMetadata(rangePartitionIndex);
                if (rowCount <= 0) {
                    continue;
                }
                final int interval = isClaimBackward ? intervalCursor + 1 : intervalCursor - 1;
                final long intervalLo = intervals != null ? intervals.getQuick(2 * interval) : Long.MIN_VALUE;
                final long intervalHi = intervals != null ? intervals.getQuick(2 * interval + 1) : Long.MAX_VALUE;
                final boolean isInsideInterval = intervals == null || isPartitionInsideInterval(rangePartitionIndex, intervalLo, intervalHi);
                if (isParquet(rangePartitionIndex)) {
                    if (isInsideInterval && skipLeft >= rowCount) {
                        // the file stays closed
                        skipLeft -= rowCount;
                        continue;
                    }
                    partition = acquireNextPartition(rangePartitionIndex);
                    rowGroups.of(partition, isClaimBackward, isInsideInterval ? Long.MIN_VALUE : intervalLo,
                            isInsideInterval ? Long.MAX_VALUE : intervalHi);
                    continue;
                }
                if (!isInsideInterval) {
                    synchronized (bindLock) {
                        search = ioReader.searchInterval(rangePartitionIndex, rowCount, intervalLo, intervalHi);
                    }
                } else {
                    rangeLo = 0;
                    rangeHi = rowCount;
                }
            }
            if (search != null) {
                target.await(search);
                search = null;
                rangeLo = ioReader.getSearchRowLo();
                rangeHi = ioReader.getSearchRowHi();
            }
            frameRowLimit = FwdTableReaderPageFrameCursor.calculatePageFrameRowLimit(rangeLo, rangeHi, pageFrameMinRows, pageFrameMaxRows,
                    frameSplitDrivers);
            // a partition whose rows the interval leaves out or the limit skips whole stays closed
            if (passSkippedRows()) {
                partition = acquireNextPartition(rangePartitionIndex);
                return true;
            }
        }
    }

    /**
     * Passes over the rows of the range that the scan skips for its limit, and returns whether it has others. The next
     * claim begins a frame.
     */
    private boolean passSkippedRows() {
        final long skipped = Math.min(skipLeft, rangeHi - rangeLo);
        skipLeft -= skipped;
        if (isClaimBackward) {
            rangeHi -= skipped;
            frameEdge = rangeHi;
        } else {
            rangeLo += skipped;
            frameEdge = rangeLo;
        }
        return rangeLo < rangeHi;
    }

    /**
     * Lets go of the partition and the reader of the execution, also when a step fails, and returns the failure, which
     * folds onto {@code primary} when it is not null.
     */
    private @Nullable Throwable release(@Nullable Throwable primary) {
        final PlanAnalysis activeAnalysis = analysis;
        analysis = null;
        final long skippedRgs = activeAnalysis != null ? rowGroups.getSkippedRowGroups() + deltaFilterState.getSkippedRowGroups() : 0;
        Throwable failure = rowGroups.release(primary);
        failure = deltaFilterState.releaseExecution(failure, true);
        try {
            releasePartition();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        hasClaimedPartition = false;
        waitingClaims.set(0);
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.get(i).setWaitingRowGroupMemory(false);
        }
        if (retainer != null) {
            // the read-back lets go of its partitions before the reader of the scan forgets the snapshot and the queue
            // closes
            failure = retainer.release(failure);
        }
        decidedReadColumns.clear();
        if (activeAnalysis != null) {
            long bytesRead = directEndpointReadBytes;
            for (int i = 0, n = readers.size(); i < n; i++) {
                bytesRead += readers.get(i).getReadBytes();
            }
            if (retainer != null) {
                bytesRead += retainer.getReadBytes();
            }
            recordFrameAnalysis(activeAnalysis, isDirectIo() || hasAnalyzedDirectIo ? "direct_io" : "io", bytesRead, skippedRgs);
        }
        metrics = null;
        directEndpointReadBytes = 0;
        isSinkAdmitting = false;
        scanPrefilter = null;
        clearTopKPruner();
        failure = chunkStorages.release(failure);
        resetHeldRowGroupState();
        resetOversizedState();
        tracker = null;
        circuitBreaker = null;
        isClaimBackward = isBackward;
        isAwaitingDeltaOpen = false;
        intervals = null;
        cachedIntervalRows = -1;
        isIntervalRowsComputed = false;
        runtimeFilters.clearApplied();
        search = null;
        if (reader != null) {
            final TableReader released = reader;
            reader = null;
            if (deltaIoReader != null) {
                try {
                    deltaIoReader.clear();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            try {
                ioReader.clear();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                released.releaseFrameCursor();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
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

    private IoPartition acquireNextPartition(int partitionIndex) {
        hasClaimedPartition = true;
        synchronized (bindLock) {
            return ioReader.acquirePartition(partitionIndex);
        }
    }

    private long advanceDeltaWindowCursor(long winBaseRows) {
        deltaWindowCursor += isClaimBackward ? -1 : 1;
        final long winBaseOffset;
        if (isClaimBackward) {
            deltaBaseRowOffset -= winBaseRows;
            winBaseOffset = deltaBaseRowOffset;
        } else {
            winBaseOffset = deltaBaseRowOffset;
            deltaBaseRowOffset += winBaseRows;
        }
        if (deltaWindowCursor == deltaWindowCursorHi) {
            rangeLo = rangeHi = 0;
        }
        return winBaseOffset;
    }

    private boolean canSkipDeltaBaseRowGroup(ParquetMetaFileReader pqMeta, int rg) {
        if (rg < 0 || rg >= pqMeta.getRowGroupCount()) {
            return false;
        }
        if (deltaIntervalLo != Long.MIN_VALUE || deltaIntervalHi != Long.MAX_VALUE) {
            final int tsCol = pqMeta.getDesignatedTimestampColumnIndex();
            if (tsCol >= 0 && pqMeta.hasInlinedMinStat(rg, tsCol) && pqMeta.hasInlinedMaxStat(rg, tsCol)) {
                final long minTs = pqMeta.getRowGroupMinTimestamp(rg, tsCol);
                final long maxTs = pqMeta.getRowGroupMaxTimestamp(rg, tsCol);
                if (maxTs < deltaIntervalLo || minTs > deltaIntervalHi) {
                    return true;
                }
            }
        }
        if (deltaFilterState.canSkipRowGroup(partition.getPartitionIndex(), rg, pqMeta)) {
            return true;
        }
        return deltaFilterState.pruneRowGroupPagesEmpty(pqMeta, rg);
    }

    private void buildDeltaColumnIndexes(TableReaderMetadata tableMeta) {
        deltaColumnIndexes.clear();
        deltaColumnIndexes.addAll(columnIndexes);
        for (int c = 0, n = tableMeta.getColumnCount(); c < n; c++) {
            if (deltaColumnIndexes.indexOf(c, 0, deltaColumnIndexes.size()) < 0) {
                deltaColumnIndexes.add(c);
            }
        }
    }

    private boolean isDeltaCandidate(int partitionIndex) {
        return reader.getTxFile().getPartitionHasDelta(partitionIndex)
                || reader.getTxFile().isPartitionDeltaActive(partitionIndex);
    }

    private void releasePartition() {
        if (partition != null) {
            final IoPartition released = partition;
            partition = null;
            released.release();
        }
    }
}
