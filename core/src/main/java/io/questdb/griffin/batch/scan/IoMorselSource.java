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

import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.read.ColumnWindow;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the morsels of native partitions that one driver of an {@link IoTableScan} claims, see {@link IoMorselReader}: it
 * reads the rows of a morsel in windows, each into storage of its own, and serves the batches of a window while the next
 * one is read. The driver admits each window before the source starts to read it. A driver whose window has not been read
 * yet waits with saved state: the completion of the reads wakes it, so no thread waits for the disk but the pool's. The
 * batches of a window keep its storage, whose last release returns it to the source. The source keeps the window it served
 * until the next is ready, as the next copies the blocks of the files they share from it. A window the source lets go of
 * while its reads are in flight, as a morsel ends early, belongs to those reads, and the last of them returns its storage
 * to the source, see {@link FileWindow#release}: no thread waits for a read, not even to close or cancel the query.
 * <p>
 * The source keeps every storage it built, for later windows and executions, but keeps the memory of a storage only
 * for a window of the same execution, while the execution has morsels for it to read and as far as the window budget
 * holds it: any other storage frees its memory at its last release, and the end of the execution frees the memory of
 * the storages the source kept.
 * <p>
 * A scan planned to read late, see {@link IoTableScan#isLateRead()}, reads a window in two phases for the filter of the
 * first predicate over it: the batches of the window hold the filter's columns, and the payload window holds the other
 * columns of the rows the filter keeps of the window, which the filter emits through the source, see
 * {@link LateFilterSource}. The batches it emits read the filter's columns in the window and the other columns in the
 * payload window, whose storage they keep.
 */
final class IoMorselSource extends MorselReaderBase implements FileWindow.Listener {
    // the storage a column's buffer takes at most past the bytes of its rows: the aligned blocks a read past the page
    // cache adds at both ends and to align the buffer, and the granule of its size, see ColumnWindow
    private static final long COLUMN_SLACK_BYTES = 3L * Files.DIRECT_IO_ALIGNMENT + 4096;
    // the aligned blocks of its narrowest column a first window of columns of fixed size reads at least, so that the
    // alignment adds at most about a sixteenth to each read
    private static final int FIRST_WINDOW_BLOCKS = 16;
    // the weight of the payload fraction of the last window in the average of those of the windows before it
    private static final double FRACTION_WEIGHT = 0.3;
    // L2-cache-friendly window byte target for single-column frozen prefilter scans (stays <= 2 MiB inline warm cap)
    private static final long PREFILTER_MAX_WINDOW_BYTES = 512L << 10;
    private static final int PREFILTER_EMIT_FULL = 2;
    private static final int PREFILTER_EMIT_SPARSE = 1;
    private static final int PREFILTER_NONE = 0;
    // L2-friendly target window size for warm synchronous page-cache reads so copied bytes remain cache-hot
    static final long WARM_WINDOW_TARGET_BYTES = 512L << 10;
    private final BatchView batch;
    // the window budget (minFloor = 2 so halfBudget() is >= 1 whenever bounded)
    private final WindowBudget budget;
    // the bytes a row of each column takes: the width of a column of fixed size, and what the last window that read a
    // column of variable size measured, 0 until one has
    private final LongList columnRowBytes = new LongList();
    // the bytes of a row and of its narrowest value when every column has a fixed size, 0 otherwise
    private final long fixedRowBytes;
    // the payload fraction below which the source reads a window in two phases, see isNextWindowLate
    private final double lateFractionLimit;
    private final int narrowestValueBytes;
    // estimates the payload of the next payload window of the window the source serves
    private final PayloadExtents nextPayload = new PayloadExtents();
    // the columns other than those of the late filter, which a payload window reads
    private final IntHashSet payloadColumns = new IntHashSet();
    // the bytes a row takes of each file of the payload columns, as the estimates of a payload take them
    private final LongList payloadWidths = new LongList();
    // single-element column set for sink-pushed frozen prefilter scans
    private final IntHashSet prefilterColumns = new IntHashSet();
    // remaining early columns loaded on demand only for rows surviving activePrefilter
    private final IntHashSet prefilterPayloadColumns = new IntHashSet();
    // ascending row offsets [0, windowRows) surviving activePrefilter in current window
    private final DirectIntList prefilterRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the wait of the driver's reader for the reads and opens the source started, whose completion wakes the driver
    private final ExplicitReadWait readWait;
    // what the window ahead may copy of the one before it, whose memory it took, see startWindow
    private final ColumnWindow rest = new ColumnWindow();
    private final IoTableScan scan;
    // estimates the payload of the rows the late filter keeps of the window the source serves
    private final PayloadExtents servedPayload = new PayloadExtents();
    // the storages of the windows, which the source keeps for later windows and executions, see MorselStoragePool
    private final MorselStoragePool<WindowStorage> storages = new MorselStoragePool<>(() -> new WindowStorage(this));
    // monotonic claim order of the active native morsel, or Long.MAX_VALUE when none is held
    private volatile long activeClaimOrder = Long.MAX_VALUE;
    // immutable single-column prefilter pushed down from a frozen admission-capped sink, or null
    private @Nullable ScanPrefilter activePrefilter;
    // the window read after the one the source serves
    private @Nullable WindowStorage ahead;
    // a second prefetched window in flight behind ahead on cold/async fixed-width scans
    private @Nullable WindowStorage ahead2;
    private long claimedHi;
    private long claimedLo;
    private SqlExecutionContext context;
    // the window whose rows the source serves
    private @Nullable WindowStorage current;
    // the bytes a row of the window after the one the source serves takes, as planned, see planFollowingWindow
    private long followingRowBytes;
    // whether the window after the one the source serves reads in two phases, see planFollowingWindow
    private boolean isFollowingLate;
    // whether the window the source serves tells the payload fraction: the source knew the widths of its payload
    private boolean isSamplingPayload;
    // whether high prefilter hit rate or column mismatch fell back to single-phase all-column reads
    private boolean isPrefilterDense;
    // snapshotted per window so pendingWindowRows(), isWindowDue(), and startWindow() stay consistent
    private boolean isWarmWindow;
    // whether this source is currently counted in IoTableScan.oversizedWaiters (guarded by IoTableScan.oversizedLock)
    private boolean isWaitingOversized;
    private @Nullable PlanAnalysis metrics;
    private @Nullable IoPartition partition;
    // the window of the other columns of the rows the late filter kept of the window the source serves, or null
    private @Nullable WindowStorage payload;
    // the share of the bytes of the payload of a window that the rows the late filter keeps need, as estimated, see
    // PayloadExtents, averaged over the windows with the weight of the last; negative before the first
    private double payloadFraction;
    // the rows the payload window holds, as indexes into the list of the rows the late filter kept
    private int payloadHi;
    private int payloadLo;
    private int prefilterCol = -1;
    private long prefilterColWidth;
    private int prefilterEmitted;
    private long prefilterFullHi;
    private long prefilterFullLo;
    private int prefilterFullServed;
    private double prefilterHitFraction = -1;
    private int prefilterState = PREFILTER_NONE;
    // a test hook, see BatchTestHooks#setReadAheadObserver
    private @Nullable Runnable readAheadObserver;
    private long readBytes;
    // the rows of the claimed morsel not read into a window yet
    private long readHi;
    private long readLo;
    private int served;
    // row boundary after the window currently being served (next unread row in scan order if ahead is dropped)
    private long servedEnd;
    private @Nullable MemoryTracker tracker;
    // the bytes of the rows the admission of the driver granted the next window, 0 for none
    private long windowByteGrant;
    private long windowRowBytes;
    private int windowRowLimit;

    IoMorselSource(IoTableScan scan, ExplicitReadWait readWait, int batchRowCount, long maxWindowBytes, double lateFractionLimit) {
        super(scan.getMetadata(), batchRowCount);
        this.scan = scan;
        this.readWait = readWait;
        this.budget = new WindowBudget(maxWindowBytes, 2L);
        this.lateFractionLimit = lateFractionLimit;
        this.batch = new BatchView(metadata.getColumnCount());
        long rowBytes = 0;
        int narrowest = Integer.MAX_VALUE;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int type = metadata.getColumnType(i);
            final int size;
            if (!ColumnType.isVarSize(type)) {
                size = ColumnType.sizeOf(type);
            } else if (scan.isAuxOnly(i)) {
                size = (int) ColumnType.getDriver(type).auxRowsToBytes(1);
            } else {
                size = 0;
            }
            columnRowBytes.add(size);
            rowBytes += size;
            narrowest = Math.min(narrowest, size);
        }
        // a column of variable size leaves the bytes of a row unknown until a window measures them
        this.fixedRowBytes = narrowest > 0 ? rowBytes : 0;
        this.narrowestValueBytes = narrowest;
    }

    long getReadBytes() {
        return readBytes;
    }

    /**
     * The byte limit of the window the source reads ahead: the driver asks for the window after it as soon as the
     * source served the one before, while its reads may still run.
     */
    @Override
    public long aheadWindowBytes() {
        return (ahead != null ? ahead.window.getByteLimit() : 0)
                + (ahead2 != null ? ahead2.window.getByteLimit() : 0);
    }

    @Override
    public boolean claimNext(int phase, int maxRows) {
        throw new UnsupportedOperationException("the reader of the scan claims for its sources");
    }

    @Override
    public int claimedRows() {
        return (int) (claimedHi - claimedLo);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        try {
            prefilterRows.close();
            prefilterRows.setMemoryTracker(null);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = Misc.freeBestEffort(failure, batch);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Emits the next batch of the rows the late filter kept of the window the source serves, once the payload window
     * that reads their other columns is ready: the columns of the filter map the rows in the window, and the other
     * columns their slots in the payload window. A sparse window, see {@link LateFilterRows#isSparseWindow}, copies the
     * filter values of the rows of each batch into the batch, so the rows a consumer keeps hold the payload window alone
     * and not the window, whose storage the source then takes for the windows after it. A driver whose payload window
     * has not been read yet waits with saved state, and the filter emits again as it resumes.
     */
    @Override
    public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
        final boolean isBackward = scan.isBackward();
        final int size = (int) rows.size();
        final int first = isBackward ? size - 1 - offset : offset;
        // without payload columns, every column of a batch is the filter's or one a consumer reads back
        final ColumnWindow window = payloadColumns.size() > 0 ? advancePayload(rows, first) : null;
        int count = Math.min(batchRows, isBackward ? first - payloadLo + 1 : payloadHi - first);
        if (scan.isFrameSplitFixed && count > 1) {
            count = fixedBatchBucketCount(rows, first, count, isBackward);
        }
        final long copied = lateFilter.mapFilterColumns(output, batch, metadata, first, isBackward ? -1 : 1, count,
                LateFilterRows.isSparseWindow(size, current.window.getRowCount()), payloadColumns);
        if (copied > 0 && metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES, copied);
        }
        for (int i = 0, n = metadata.getColumnCount(), mappings = 1; i < n; i++) {
            final ColumnView view = output.getColumn(i);
            if (payloadColumns.contains(i)) {
                if (window.isAbsent(i)) {
                    clearAbsentView(view);
                } else {
                    viewColumn(view, payload, i);
                    // the slot of the row the filter kept at index k of its list is at index k - payloadLo
                    final long slots = window.getSlotAddress(i) + (long) (first - payloadLo) * Integer.BYTES;
                    mappings += mapBackwardSlots(view, slots, count, isBackward, payload, output, mappings);
                }
            }
        }
        clearUnreadColumns(output, scan.earlyColumns());
        if (scan.isServingRowIds()) {
            // the rows of the window the filter kept, which mapFilterColumns listed
            output.setRowIds(Rows.toRowID(partition.getPartitionIndex() + 1, current.window.getRowLo()), -1).mapIndexed(output.getIntList(0));
        } else {
            output.clearRowIds();
        }
        output.setRowCount(count);
        return count;
    }

    /**
     * Ends the morsel: the windows its batches read stay with them, and the files of the partition close once no morsel
     * reads them. A driver's pipeline ends a morsel once the source returned no batch, which leaves no read in flight; a
     * driver that fails ends it early, and may leave reads of its windows in flight, which free the windows as they
     * complete, see {@link #endMorsel()}.
     */
    @Override
    public void finishFrame() {
        endMorsel();
    }

    @Override
    public void forgetPages() {
        if (ahead == null && ahead2 == null) {
            return;
        }
        Throwable failure = null;
        if (ahead2 != null) {
            final WindowStorage dropped2 = ahead2;
            ahead2 = null;
            if (partition != null && ahead != null) {
                if (scan.isBackward()) {
                    readHi = ahead.window.getRowLo();
                } else {
                    readLo = ahead.window.getRowLo() + ahead.window.getRowCount();
                }
            }
            failure = releaseWindow(dropped2, null);
        }
        // Only drop ahead when it is a speculative prefetch behind an active current window with unserved rows.
        // When current is null or fully served, ahead is the primary window required for forward progress;
        // dropping it on a non-FOR_READ wait would rewind readLo/readHi and livelock re-reading the same window.
        if (ahead != null && current != null && served < current.window.getRowCount()) {
            scan.cancelOversizedWait(this);
            failure = releaseWindow(ahead, failure);
            ahead = null;
            rest.close();
            if (partition != null) {
                if (scan.isBackward()) {
                    readHi = servedEnd;
                } else {
                    readLo = servedEnd;
                }
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public boolean isHeld() {
        return partition != null;
    }

    @Override
    public boolean isLastFilterInput() {
        return served == current.window.getRowCount();
    }

    /**
     * Lowers the rows of the next window to {@code rows}, at least a batch, which the admission of the driver granted
     * the bytes of, as {@link #windowRowBytes()} tells them: the window holds no more bytes than those but for a batch.
     */
    @Override
    public void limitWindow(int rows) {
        windowRowLimit = Math.max(batchRows, rows / batchRows * batchRows);
        windowByteGrant = windowRowLimit * windowRowBytes();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return scan.newSymbolTable(columnIndex);
    }

    /**
     * Serves the next batch of the morsel. A call starts at most one window, the one its driver admitted, see
     * {@link #pendingWindowRows()}: a window the call starts before it has one to serve it serves once its reads
     * complete, at once when they have, and the window after it starts in a later call, which the driver admits first.
     */
    @Override
    public @Nullable BatchView next() {
        if (prefilterState != PREFILTER_NONE) {
            if (emitPrefilterBatch()) {
                return batch;
            }
        }
        boolean isWindowDue = isWindowDue();
        boolean isAheadStarted = false;
        long startVersion = 0;
        if (isWindowDue && ahead == null) {
            awaitFiles();
            startVersion = readWait.getVersion();
            startWindow();
            isWindowDue = false;
            isAheadStarted = true;
        }
        while (current == null || served == current.window.getRowCount()) {
            if (ahead == null) {
                if (readLo < readHi) {
                    awaitFiles();
                    startVersion = readWait.getVersion();
                    startWindow();
                    isAheadStarted = true;
                    continue;
                }
                // a window due starts before the loop: the morsel has no rows left to read
                assert readLo == readHi;
                releaseCurrent();
                return null;
            }
            if (current != null && (isMemoryLimited() || current.oversizedBytes > 0 || (payload != null && payload.oversizedBytes > 0))) {
                releaseCurrentBeforeAdvanceAhead();
            }
            if (isAheadStarted) {
                isAheadStarted = false;
                awaitStartedAhead(startVersion);
                continue;
            }
            if (!advanceAhead()) {
                awaitAhead();
                continue;
            }
            releaseCurrent();
            rest.close();
            current = ahead;
            ahead = ahead2;
            ahead2 = null;
            served = 0;
            servedEnd = scan.isBackward() ? current.window.getRowLo() : current.window.getRowLo() + current.window.getRowCount();
            prefilterState = PREFILTER_NONE;
            measure(current);
            if (current.isPrefilter) {
                beginPrefilterWindow();
                planFollowingWindow();
                final boolean isWarmInline = scan.getQueue().isWarmNonBlocking();
                if (!isWarmInline && !isMemoryLimited() && !scan.isSinkAdmitting() && prefilterState != PREFILTER_EMIT_FULL) {
                    if (ahead == null && readLo < readHi && hasRoomAhead()) {
                        startWindow();
                    }
                    if (ahead != null && ahead2 == null && readLo < readHi && canPrefetchSecondAhead()) {
                        startSecondAhead();
                    }
                }
                if (served == current.window.getRowCount()) {
                    if (ahead == null) {
                        releaseCurrent();
                    }
                    BatchDriver.throwIfCancelled(context.getCircuitBreaker());
                    continue;
                }
                if (emitPrefilterBatch()) {
                    return batch;
                }
                continue;
            }
            if (lateFilter != null) {
                beginLateWindow();
            }
            planFollowingWindow();
            if (ahead == null && isWindowDue && readLo < readHi && !isWarmWindow && hasRoomAhead() && !scan.isSinkAdmitting()) {
                // the window ahead may give rows back but takes none: the rows due as the call began are still unread
                startWindow();
            }
            if (ahead != null && ahead2 == null && readLo < readHi && canPrefetchSecondAhead()) {
                startSecondAhead();
            }
        }
        if (ahead != null && ahead2 == null && readLo < readHi && canPrefetchSecondAhead()) {
            startSecondAhead();
        }
        if (ahead != null && !isMemoryLimited()) {
            // starts the data reads of a window ahead whose aux reads have completed; under a memory limit defer until
            // current is served and released so peak memory does not depend on read-pool completion timing
            advanceAhead();
        }
        publish(Math.min(batchRows, (int) (current.window.getRowCount() - served)));
        return batch;
    }

    @Override
    public void onReadsComplete(FileWindow window) {
        readWait.wake();
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        context = executionContext;
        metrics = PlanAnalysis.metricsOf(executionContext);
        readBytes = 0;
        payloadFraction = -1;
        activePrefilter = null;
        prefilterCol = -1;
        prefilterColWidth = 0;
        prefilterEmitted = 0;
        prefilterFullLo = 0;
        prefilterFullHi = 0;
        prefilterFullServed = 0;
        prefilterHitFraction = -1;
        isPrefilterDense = false;
        prefilterState = PREFILTER_NONE;
        prefilterColumns.clear();
        prefilterPayloadColumns.clear();
        windowRowBytes = 0;
        windowRowLimit = 0;
        windowByteGrant = 0;
        isWarmWindow = false;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (isVariableWidth(i)) {
                columnRowBytes.setQuick(i, 0);
            }
        }
        openReader(scan.getIoReader().getTableReader().getSharedPartitions());
        readAheadObserver = executionContext.getCairoEngine().getBatchTestHooks().getReadAheadObserver();
        tracker = executionContext.getMemoryTracker();
        if (tracker != null) {
            prefilterRows.close();
            batch.release(false);
        }
        prefilterRows.setMemoryTracker(tracker);
        batch.open(tracker);
        storages.open(tracker, metrics);
    }

    /**
     * Has the filter collect the rows it keeps of the windows that the source reads in two phases.
     */
    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        lateFilter = filter;
        buildPayloadColumns(filter.columns, scan.earlyColumns(), payloadColumns);
        if (filter.auxOnlyColumns != null) {
            final IntHashSet early = scan.earlyColumns();
            for (int i = 0, n = filter.auxOnlyColumns.size(); i < n; i++) {
                final int col = filter.auxOnlyColumns.get(i);
                if (!scan.isAuxOnly(col) && (early == null || early.contains(col))) {
                    payloadColumns.add(col);
                }
            }
        }
    }

    @Override
    public void openMorsel(int ordinal) {
    }

    @Override
    public long pendingPageBytes(int rows) {
        return 0;
    }

    /**
     * The rows of the window the next call of {@link #next()} starts to read, see {@link #isWindowDue()}, which the
     * driver admits before the call, 0 when it starts none. The rows of a window after the one ahead follow the bytes of
     * a row the window ahead measures as it becomes the one the source serves, which an earlier window or the widths of
     * the columns tell before. A grant of an earlier admission that no window took does not lower them.
     */
    @Override
    public int pendingWindowRows() {
        if (!isWindowDue()) {
            return 0;
        }
        if (isNextWindowPrefiltered()) {
            return nextPrefilterWindowRows();
        }
        return nextWindowRows(ahead == null ? nextPlannedRowBytes() : windowRowBytes(), 0);
    }

    /**
     * Starts the payload window, which reads the other columns of {@code rows}, those the late filter kept of the window
     * the source serves, offsets from the window's first row, from the first in the order of the scan, see
     * {@link #startPayload}.
     */
    @Override
    public void readFilterPayload(DirectLongList rows) {
        assert payload == null : "window read its payload twice";
        if (payloadColumns.size() == 0) {
            // a consumer reads every payload column back itself: the rows the filter kept need no payload window
            payloadLo = 0;
            payloadHi = (int) rows.size();
            return;
        }
        startPayload(rows, scan.isBackward() ? (int) rows.size() - 1 : 0);
    }

    /**
     * The windows the source holds at once under a memory limit: the one it serves and the one it reads ahead, which the
     * budget holds together, or one of a batch when a batch takes more, see {@link #hasRoomAhead}. A storage it keeps
     * spare is one of these, as it takes a new storage only when it keeps none, and a consumer that keeps no batch past
     * the driver's step returns each storage as the source lets go of it. A batch of columns of variable size takes what their values hold: a row takes the bytes the retainer of
     * the scan's rows measured it takes on average, see {@link IoTableScan#getReadRowBytes}, and -1 without that
     * measure.
     */
    @Override
    public long readWindowBytes(long windowBytes) {
        final long rowBytes = fixedRowBytes > 0 ? fixedRowBytes : scan.getReadRowBytes();
        if (rowBytes < 0) {
            return -1;
        }
        final long batchBytes = batchRowCount * rowBytes;
        return Math.max(windowBytes, batchBytes) + 2 * metadata.getColumnCount() * COLUMN_SLACK_BYTES;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            endMorsel();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (tracker != null) {
            try {
                prefilterRows.close();
                prefilterRows.setMemoryTracker(null);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            failure = batch.release(false, failure);
        } else {
            prefilterRows.clear();
            failure = batch.release(false, failure);
        }
        activePrefilter = null;
        prefilterCol = -1;
        prefilterColWidth = 0;
        prefilterHitFraction = -1;
        isPrefilterDense = false;
        prefilterState = PREFILTER_NONE;
        prefilterColumns.clear();
        prefilterPayloadColumns.clear();
        failure = storages.release(failure);
        failure = releaseReader(failure);
        readLo = readHi = claimedLo = claimedHi = 0;
        context = null;
        metrics = null;
        readAheadObserver = null;
        tracker = null;
        return failure;
    }

    /**
     * Frees the memory the source keeps for its next windows.
     */
    void freeSpareMemory() {
        CairoException.rethrowCleanupFailure(storages.freeWarm(null));
    }

    @Override
    public void freeWarmStorages() {
        CairoException.rethrowCleanupFailure(storages.freeWarm(null));
    }

    @Override
    public boolean hasSpareMemory() {
        return true;
    }

    @Override
    public void releaseSpareMemory() {
        CairoException.rethrowCleanupFailure(storages.stopKeepingMemory(null));
    }

    @Override
    public boolean isSamplingFilterRows() {
        return lateFilter != null && isSamplingPayload;
    }

    /**
     * Samples the payload fraction of the window the source serves from the rows the late filter keeps of it, see
     * {@link PayloadExtents}, and, at its last batch, averages it into the fraction that decides whether the source
     * reads the windows after it in two phases, see {@link #isNextWindowLate()}. A window whose payload holds a column
     * of variable size that no window has measured tells none.
     */
    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        if (!isSamplingFilterRows()) {
            return;
        }
        final ColumnView column = input.getColumn(lateFilter.columns.get(0));
        final int start = column.getIdentityStart();
        final int step = column.getIdentityStep();
        for (int i = 0, n = (int) selection.size(); i < n; i++) {
            servedPayload.add(start + step * selection.get(i));
        }
        // a filter that fails ends the query, and its next execution begins the average again
        final long windowRows = current.window.getRowCount();
        if (served == windowRows) {
            final long windowBytes = servedPayload.getWindowBytes(windowRows);
            final double fraction = windowBytes > 0 ? (double) servedPayload.getBytes() / windowBytes : 0;
            payloadFraction = payloadFraction < 0 ? fraction : FRACTION_WEIGHT * fraction + (1 - FRACTION_WEIGHT) * payloadFraction;
        }
    }

    @Override
    public void setBatchRows(int rows) {
        assert rows > 0;
        batchRows = Math.min(rows, batchRowCount);
    }

    @Override
    public void limitWindowBytes(long bytes) {
        final long raw = budget.limit(bytes);
        if (raw >= 0L) {
            storages.setByteLimit(warmStorageByteLimit(raw));
        }
    }

    @Override
    public void setWindowByteLimit(long bytes) {
        storages.setByteLimit(warmStorageByteLimit(budget.setBase(bytes)));
    }

    @Override
    public long windowByteLimit(BufferOwner owner) {
        return owner == current ? current.window.getByteLimit() : 0;
    }

    /**
     * Whether the source reads the window after the one it serves ahead: under a memory limit only where the window budget
     * holds both, as a window has a batch of rows however wide they are.
     */
    private boolean hasRoomAhead() {
        if (!isMemoryLimited() || !budget.isLimited()) {
            return true;
        }
        final boolean isNextPrefilter = isNextWindowPrefiltered();
        final long prefilterRowBytes = prefilterColWidth + Integer.BYTES;
        final long nextRowBytes = isNextPrefilter ? prefilterRowBytes : nextPlannedRowBytes();
        final long curRowBytes = current != null && current.isPrefilter ? prefilterRowBytes : nextRowBytes;
        final long curBytes = current != null ? current.window.getRowCount() * curRowBytes : 0;
        final long nextRows = isNextPrefilter ? nextPrefilterWindowRows() : nextWindowRows(nextRowBytes, windowRowLimit);
        return curBytes + nextRows * nextRowBytes <= budget.effective();
    }

    /**
     * The bytes a row of the next window is expected to take: what the window before it in the morsel measured, or,
     * for the first window of a morsel, the bytes of every column, a guess for one of variable size no window measured.
     */
    @Override
    public long windowRowBytes() {
        if (windowRowBytes > 0) {
            return plannedRowBytes(windowRowBytes);
        }
        long bytes = 0;
        for (int i = 0, n = columnRowBytes.size(); i < n; i++) {
            bytes += estimatedRowBytes(i);
        }
        return plannedRowBytes(Math.max(1, bytes));
    }

    /**
     * Forgets the payload fraction of the windows of the count, so that the read reads its first window in two phases,
     * as an execution does.
     */
    @Override
    protected void forgetLateDecision() {
        payloadFraction = -1;
        prefilterHitFraction = -1;
        isPrefilterDense = false;
        activePrefilter = null;
        prefilterCol = -1;
        prefilterColWidth = 0;
    }

    /**
     * Takes rows {@code [lo, hi)} of {@code partition}, whose reference the morsel now holds. Claims are serialized by
     * the caller.
     */
    void claim(IoPartition partition, long lo, long hi, long claimOrder) {
        assert this.partition == null && current == null && ahead == null && ahead2 == null;
        this.partition = partition;
        claimedLo = readLo = lo;
        claimedHi = readHi = hi;
        servedEnd = scan.isBackward() ? hi : lo;
        activeClaimOrder = claimOrder;
        if (windowRowBytes > 0) {
            // the windows of the morsel may read columns that those before them found absent
            windowRowBytes = measuredRowBytes();
        }
        isWarmWindow = isWarmL2WindowActive();
    }

    long getActiveClaimOrder() {
        return activeClaimOrder;
    }

    boolean isWaitingOversized() {
        return isWaitingOversized;
    }

    void resetOversizedWait() {
        isWaitingOversized = false;
        activeClaimOrder = Long.MAX_VALUE;
    }

    void setWaitingOversized(boolean waiting) {
        isWaitingOversized = waiting;
    }

    /**
     * Advances the reads of the window ahead, which, once its aux entries tell the bytes of its data, may hold fewer
     * rows than it was asked for to keep its bytes within those it may take, see {@link #nextWindowBytes()}: the rows it
     * gave up are the next to read. Whether the window holds its rows.
     */
    private boolean advanceAhead() {
        final boolean isReady = advanceOversizedWindow(ahead, current == null || served == current.window.getRowCount());
        if (ahead2 == null) {
            if (scan.isBackward()) {
                readHi = ahead.window.getRowLo();
            } else {
                readLo = ahead.window.getRowLo() + ahead.window.getRowCount();
            }
        }
        return isReady;
    }

    private boolean advanceOversizedWindow(WindowStorage storage, boolean isCurrentWindow) {
        if (storage.oversizedBytes == 0 && isMemoryLimited()) {
            final long oversized = storage.window.pendingOversizedDataBytes();
            if (oversized > 0) {
                final int gen = scan.tryAcquireOversizedWindow(this, oversized, isCurrentWindow);
                if (gen < 0) {
                    return false;
                }
                if (gen > 0) {
                    storage.oversizedBytes = oversized;
                    storage.oversizedOrder = activeClaimOrder;
                    storage.oversizedGen = gen;
                }
            }
        }
        return storage.window.advance();
    }

    /**
     * Whether a second window ahead may be prefetched into {@link #ahead2}: only for fixed-width
     * unbounded scans executing asynchronously on the file read pool (cold/direct I/O), where
     * {@link #ahead} cannot shrink its row range after aux reads.
     */
    private boolean canPrefetchSecondAhead() {
        final boolean isFixedOrPrefilter = fixedRowBytes > 0
                || (ahead != null && ahead.isPrefilter && isNextWindowPrefiltered());
        return isFixedOrPrefilter
                && windowRowLimit == 0
                && !isMemoryLimited()
                && lateFilter == null
                && readAheadObserver == null
                && !scan.isSinkAdmitting()
                && scan.getQueue().isAsync()
                && !scan.getQueue().isWarmNonBlocking();
    }

    /**
     * Waits for the reads of the window ahead with saved state, unless they have completed: the completion of the reads
     * fires the driver's task wait.
     */
    private void awaitAhead() {
        readWait.observe();
        if (advanceAhead()) {
            return;
        }
        throw readWait.suspend(context);
    }

    /**
     * Waits for the open of the files of the partition of the morsel, which its claim started, with saved state; throws
     * what failed the open.
     */
    private void awaitFiles() {
        final FileTask open = partition.getPendingOpen();
        if (open != null) {
            readWait.await(open, context);
        }
        partition.checkFiles();
    }

    /**
     * The payload window that holds the payload of the rows the late filter kept from the one at index {@code first} of
     * {@code rows} on, once its reads complete: the one that holds the rows before, or the next one, which starts. A
     * driver whose payload window has not been read yet waits with saved state.
     */
    private ColumnWindow advancePayload(DirectLongList rows, int first) {
        final boolean isBackward = scan.isBackward();
        if (first < payloadLo || first >= payloadHi) {
            // the payload window held fewer rows than the filter kept, whose next ones a payload window reads now
            final WindowStorage finished = payload;
            payload = null;
            CairoException.rethrowCleanupFailure(releaseWindow(finished, null));
            startPayload(rows, first);
        }
        final ColumnWindow window = payload.window;
        // a read that completes once the version is observed fires the wait
        readWait.observe();
        if (!advanceOversizedWindow(payload, true)) {
            throw readWait.suspend(context);
        }
        if (first == (isBackward ? payloadHi - 1 : payloadLo)) {
            measurePayload(window);
        }
        // the window holds the rows it reads from the first in the order of the scan
        if (isBackward) {
            payloadLo = payloadHi - (int) window.getRowCount();
        } else {
            payloadHi = payloadLo + (int) window.getRowCount();
        }
        return window;
    }

    /**
     * Waits for the reads of the window ahead, which this call started, unless they have completed and the call serves
     * the window at once, with saved state: the reads that complete after {@code startVersion} fire the driver's task
     * wait. The window after it starts in a later call, which the driver admits first.
     */
    private void awaitStartedAhead(long startVersion) {
        if (readAheadObserver != null) {
            readAheadObserver.run();
        }
        if (advanceAhead()) {
            return;
        }
        readWait.observe(startVersion);
        throw readWait.suspend(context);
    }

    /**
     * Begins the window the source now serves for the late filter, which collects the rows it keeps of a window the
     * source reads in two phases, and whose payload the source estimates in either.
     */
    private void beginLateWindow() {
        lateFilter.beginWindow(current.isLate, current.window.getRowCount());
        isSamplingPayload = fillPayloadWidths();
        servedPayload.of(payloadWidths, scan.getIoReader().getReadAlignment(), scan.getIoReader().getGapBytes());
    }

    /**
     * Ends the morsel, which a driver that fails or the release of the source may end before the source has served
     * every row: the reads of its windows that no thread has started never run, and those in progress keep their
     * windows and the files of the partition until the last completes, which returns each storage to the source, see
     * {@link #releaseWindow}. No thread waits for them.
     */
    private void endMorsel() {
        scan.cancelOversizedWait(this);
        activeClaimOrder = Long.MAX_VALUE;
        Throwable failure = releaseWindow(ahead2, null);
        ahead2 = null;
        failure = releaseWindow(ahead, failure);
        ahead = null;
        failure = releaseWindow(payload, failure);
        payload = null;
        failure = releaseWindow(current, failure);
        current = null;
        prefilterState = PREFILTER_NONE;
        prefilterEmitted = 0;
        prefilterFullLo = 0;
        prefilterFullHi = 0;
        prefilterFullServed = 0;
        rest.close();
        readLo = readHi;
        try {
            releasePartition();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        scan.onMorselOrderCleared();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The bytes a row of column {@code columnIndex} takes as the source estimates them: its width, or what the last
     * window that read it measured of a column of variable size, {@link #VAR_VALUE_BYTES} before one has.
     */
    private long estimatedRowBytes(int columnIndex) {
        if (isUnread(columnIndex)) {
            return 0;
        }
        final long columnBytes = columnRowBytes.getQuick(columnIndex);
        return columnBytes > 0 ? columnBytes : VAR_VALUE_BYTES;
    }

    /**
     * Fills the bytes a row takes of each file of the payload columns, as the estimates of a payload take them: the
     * width of a column of fixed size; the aux entry of one of variable size, and the bytes of its data a window last
     * measured, or {@link #VAR_VALUE_BYTES} before one has. A column the window the source serves finds absent takes
     * none. Returns whether every width is known: a window has measured each column of variable size that is not absent.
     */
    private boolean fillPayloadWidths() {
        payloadWidths.clear();
        boolean isKnown = true;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (payloadColumns.contains(i)) {
                final boolean isAbsent = current.window.isAbsent(i);
                final int columnType = metadata.getColumnType(i);
                final long columnBytes = columnRowBytes.getQuick(i);
                if (!isVariableWidth(i)) {
                    payloadWidths.add(isAbsent ? 0 : columnBytes);
                } else {
                    final long auxBytes = ColumnType.getDriver(columnType).auxRowsToBytes(1);
                    payloadWidths.add(isAbsent ? 0 : auxBytes);
                    payloadWidths.add(isAbsent ? 0 : columnBytes > 0 ? Math.max(0, columnBytes - auxBytes) : VAR_VALUE_BYTES);
                    isKnown &= isAbsent || columnBytes > 0;
                }
            }
        }
        return isKnown;
    }

    /**
     * Bounds a late-filtered emission batch to the morsel-relative {@code batchRows} bucket of {@code rows.get(first)}
     * when {@link AbstractTableScan#isFrameSplitFixed} is set, so rounded floating-point aggregates observe identical
     * batch boundaries whether a window runs in two-phase late mode or raw mode across any driver count.
     */
    private int fixedBatchBucketCount(DirectLongList rows, int first, int maxCount, boolean isBackward) {
        final long windowLo = current.window.getRowLo();
        if (isBackward) {
            final long firstFileRow = windowLo + rows.get(first);
            final long distFromTop = (claimedHi - 1L) - firstFileRow;
            final long bucketLo = (claimedHi - ((distFromTop / batchRows) + 1L) * batchRows) - windowLo;
            if (rows.get(first - (maxCount - 1)) >= bucketLo) {
                return maxCount;
            }
            int lo = 1;
            int hi = maxCount - 1;
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                if (rows.get(first - mid) >= bucketLo) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            return lo;
        }
        final long windowOffset = windowLo - claimedLo;
        final long firstMorselRow = windowOffset + rows.get(first);
        final long bucketEnd = ((firstMorselRow / batchRows) + 1L) * batchRows - windowOffset;
        if (rows.get(first + maxCount - 1) < bucketEnd) {
            return maxCount;
        }
        int lo = 1;
        int hi = maxCount - 1;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (rows.get(first + mid) < bucketEnd) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private int fixedBatchBucketCount(DirectIntList rows, int first, int maxCount, boolean isBackward) {
        final long windowLo = current.window.getRowLo();
        if (isBackward) {
            final long firstFileRow = windowLo + rows.get(first);
            final long distFromTop = (claimedHi - 1L) - firstFileRow;
            final long bucketLo = (claimedHi - ((distFromTop / batchRows) + 1L) * batchRows) - windowLo;
            if (rows.get(first - (maxCount - 1)) >= bucketLo) {
                return maxCount;
            }
            int lo = 1;
            int hi = maxCount - 1;
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                if (rows.get(first - mid) >= bucketLo) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            return lo;
        }
        final long windowOffset = windowLo - claimedLo;
        final long firstMorselRow = windowOffset + rows.get(first);
        final long bucketEnd = ((firstMorselRow / batchRows) + 1L) * batchRows - windowOffset;
        if (rows.get(first + maxCount - 1) < bucketEnd) {
            return maxCount;
        }
        int lo = 1;
        int hi = maxCount - 1;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (rows.get(first + mid) < bucketEnd) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /**
     * The rows of a first window of columns of fixed size, in whole batches: those that read
     * {@link #FIRST_WINDOW_BLOCKS} aligned blocks of the narrowest column, as far as half the window budget holds them.
     * Through the page cache, whose reads align to a long, that is a batch.
     */
    private long firstWindowRows() {
        final long alignment = scan.getIoReader().getReadAlignment();
        final long blockRows = (FIRST_WINDOW_BLOCKS * alignment + narrowestValueBytes - 1) / narrowestValueBytes;
        final long batches = (blockRows + batchRows - 1) / batchRows;
        if (!budget.isLimited()) {
            return batches * batchRows;
        }
        return Math.min(batches, budget.halfBudget() / fixedRowBytes / batchRows) * batchRows;
    }

    private long effectiveHalfBudget() {
        final long halfBudget = budget.halfBudget();
        if (isWarmWindow) {
            return halfBudget == 0 ? WARM_WINDOW_TARGET_BYTES : Math.min(halfBudget, WARM_WINDOW_TARGET_BYTES);
        }
        return halfBudget;
    }

    private boolean isWarmL2WindowActive() {
        return !scan.isDirectIo()
                && lateFilter == null
                && scan.getQueue().isWarmNonBlocking();
    }

    private boolean isMemoryLimited() {
        return tracker != null && tracker.getEffectiveLimit() > 0;
    }

    private boolean isVariableWidth(int columnIndex) {
        return ColumnType.isVarSize(metadata.getColumnType(columnIndex)) && !scan.isAuxOnly(columnIndex);
    }

    /**
     * Whether the source reads the next window in two phases: the rows the late filter kept of the windows before took
     * less than {@link #lateFractionLimit} of the bytes of their payload, as estimated, and the payload columns take no
     * fewer bytes than the filter's, see {@link #isPayloadWide()}. The first window does, as no window has told the
     * fraction yet.
     */
    private boolean isNextWindowLate() {
        return lateFilter != null && payloadFraction < lateFractionLimit && isPayloadWide();
    }

    /**
     * Whether a row of the payload columns takes at least half as many bytes as one of the columns of the late filter
     * (saving at least a third of total read bytes when selective); the bytes of a column of variable size no window
     * has measured are unknown, and pass. A column the windows leave unread, see {@link #isUnread}, takes none.
     */
    private boolean isPayloadWide() {
        if (payloadColumns.size() == 0) {
            return false;
        }
        long filterBytes = 0;
        long payloadBytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (isUnread(i)) {
                continue;
            }
            final long columnBytes = columnRowBytes.getQuick(i);
            if (!payloadColumns.contains(i)) {
                filterBytes += columnBytes;
            } else {
                if (lateFilter != null && lateFilter.isAuxOnly(i)) {
                    filterBytes += ColumnType.getDriver(metadata.getColumnType(i)).auxRowsToBytes(1);
                }
                if (columnBytes == 0) {
                    return true;
                }
                payloadBytes += columnBytes;
            }
        }
        return payloadBytes * 2 >= filterBytes;
    }

    /**
     * Whether the windows of the open execution leave column {@code columnIndex} unread, as a consumer reads it back
     * itself, see {@link IoTableScan#earlyColumns()}.
     */
    private boolean isUnread(int columnIndex) {
        final IntHashSet readColumns = scan.earlyColumns();
        return readColumns != null && !readColumns.contains(columnIndex);
    }

    /**
     * Whether the next call of {@link #next()} starts a window: the next one when the source reads none ahead and may, see
     * {@link #hasRoomAhead}, or has served the window before; and, once it has served the window before the one it reads
     * ahead, the window after that one, which it starts as the window ahead becomes the one it serves.
     */
    private boolean isWindowDue() {
        return readLo < readHi
                && (current == null || served == current.window.getRowCount()
                || (ahead == null && !isWarmWindow && hasRoomAhead() && !scan.isSinkAdmitting()));
    }

    /**
     * Measures the bytes a row of the window the source now serves takes: those of the columns it read, and, for the
     * columns a payload window reads for the rows the late filter keeps, the bytes a row of each took last.
     */
    private void measure(WindowStorage storage) {
        final ColumnWindow window = storage.window;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.DECODE_WINDOWS, 1);
            if (storage.isLate || storage.isPrefilter) {
                metrics.addMetric(PlanAnalysis.Metric.LATE_WINDOWS, 1);
            }
        }
        final long rows = window.getRowCount();
        long bytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (isUnread(i)) {
                // a consumer reads the column back itself: the partition opened no file of it, and its view is absent
                continue;
            }
            if (window.isRead(i)) {
                final long columnBytes = window.getDataSize(i) + window.getAuxSize(i);
                bytes += columnBytes;
                if (isVariableWidth(i) && !window.isAuxOnly(i)) {
                    columnRowBytes.setQuick(i, Math.max(1, (columnBytes + rows - 1) / rows));
                } else if (storage.isLate && window.isAuxOnly(i) && !window.isAbsent(i) && payloadColumns.contains(i)) {
                    final long auxBytes = ColumnType.getDriver(metadata.getColumnType(i)).auxRowsToBytes(1);
                    bytes += rows * Math.max(0, estimatedRowBytes(i) - auxBytes);
                }
            } else if (!window.isAbsent(i)) {
                bytes += rows * estimatedRowBytes(i);
            }
        }
        // the windows of a morsel lie on one side of the top of each column: those after this one read its columns
        windowRowBytes = Math.max(1, bytes / rows);
    }

    /**
     * Measures the bytes a row of each column of variable size of the payload window takes, those of its value and its
     * aux entry, which size the windows after the one the source serves.
     */
    private void measurePayload(ColumnWindow window) {
        final long rows = window.getRowCount();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (payloadColumns.contains(i) && !window.isAbsent(i) && isVariableWidth(i)) {
                columnRowBytes.setQuick(i, Math.max(1, (window.getNeededBytes(i) + rows - 1) / rows));
            }
        }
    }

    /**
     * The bytes a row of every column the windows read takes once windows have measured each such column of variable
     * size, 0 before. A column a consumer reads back itself takes none, see {@link #isUnread}.
     */
    private long measuredRowBytes() {
        long bytes = 0;
        for (int i = 0, n = columnRowBytes.size(); i < n; i++) {
            if (isUnread(i)) {
                continue;
            }
            final long columnBytes = columnRowBytes.getQuick(i);
            if (columnBytes == 0) {
                return 0;
            }
            bytes += columnBytes;
        }
        return Math.max(1, bytes);
    }

    /**
     * The bytes a row of the next window takes as the source plans it, see {@link #plannedRowBytes}: for a window after
     * the one the source serves, as the source planned it when it began to serve that one, see
     * {@link #planFollowingWindow()}.
     */
    private long nextPlannedRowBytes() {
        return current != null ? followingRowBytes : plannedRowBytes(windowRowBytes);
    }

    /**
     * The bytes the next window takes at most, but for a batch: half the window budget, as the window the source serves
     * and the one it reads ahead share it, or the grant of the admission of the driver when that is less; 0 for any.
     */
    private long nextWindowBytes(int rows) {
        final long halfBudget = isWarmWindow && rows >= 2 * batchRows ? effectiveHalfBudget() : budget.halfBudget();
        return windowByteGrant > 0 && (halfBudget == 0 || windowByteGrant < halfBudget) ? windowByteGrant : halfBudget;
    }

    /**
     * The rows of the next window, of rows of {@code rowBytes} bytes: what half the window budget holds, as the window
     * the source serves and the one it reads ahead share the budget. Before a window has measured the bytes of a row,
     * {@code rowBytes} 0, a batch, which brings the first batch soon, but for columns of fixed size, whose bytes are
     * known, of full batches: their first window reads enough blocks that the alignment adds little. The admission of
     * the driver may lower them to {@code rowLimit}, none when 0. The rest of the morsel when the rows after the window
     * would not fill a batch, and half the window budget holds them or the query has no memory limit.
     */
    private int nextWindowRows(long rowBytes, int rowLimit) {
        final long unread = readHi - readLo;
        if (scan.isSinkAdmitting()) {
            return (int) Math.min(unread, batchRows);
        }
        final long halfBudget = effectiveHalfBudget();
        int rows = batchRows;
        if (rowBytes > 0 && budget.isLimited()) {
            rows = WindowBudget.alignedRows(halfBudget, rowBytes, batchRows);
        } else if (fixedRowBytes > 0 && batchRows == batchRowCount) {
            rows = (int) Math.max(batchRows, firstWindowRows());
        }
        if (rowLimit > 0) {
            rows = Math.min(rows, rowLimit);
        }
        final boolean isRestSmall = unread - rows < batchRows && (unread <= rows || !isMemoryLimited() || halfBudget == 0
                || unread * (rowBytes > 0 ? rowBytes : fixedRowBytes) <= halfBudget);
        return (int) (isRestSmall ? unread : rows);
    }

    /**
     * Plans the window after the one the source begins to serve from what the windows before told: whether it reads in
     * two phases and the bytes of its rows. The window starts in this call, after a wait for the reads of the one the
     * source now serves, or in the next, when those reads completed before the call looked, by which time the late
     * filter may have sampled the one the source serves. Either way it follows this plan, so the windows of the scan,
     * and the batches it serves, do not depend on when its reads complete.
     */
    private void planFollowingWindow() {
        isFollowingLate = isNextWindowLate();
        followingRowBytes = plannedRowBytes(windowRowBytes);
        isWarmWindow = isWarmL2WindowActive();
    }

    /**
     * The bytes a row of the next window of rows of {@code rowBytes} bytes takes as the source plans it: all of them for
     * a window it reads in one phase, and, for one it reads in two once a window has told the payload fraction, those
     * of the columns of the late filter and the fraction of those of the others, as the source estimates the bytes of
     * each column, see {@link #estimatedRowBytes}, but no fewer than those of the late filter: the rows of the window
     * then leave at least half of its byte limit to its payload, which, when it takes more than estimated, the source
     * reads in fewer payload windows. 0 while unknown.
     */
    private long plannedRowBytes(long rowBytes) {
        if (rowBytes == 0 || payloadFraction < 0 || !isNextWindowLate()) {
            return rowBytes;
        }
        long filterBytes = 0;
        long payloadBytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (payloadColumns.contains(i)) {
                payloadBytes += estimatedRowBytes(i);
                if (lateFilter != null && lateFilter.isAuxOnly(i)) {
                    filterBytes += ColumnType.getDriver(metadata.getColumnType(i)).auxRowsToBytes(1);
                }
            } else {
                filterBytes += estimatedRowBytes(i);
            }
        }
        return filterBytes + Math.max(filterBytes, Math.round(payloadFraction * payloadBytes));
    }

    private void publish(int rowCount) {
        final ColumnWindow window = current.window;
        final int windowRows = (int) window.getRowCount();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            // the batches of a window read in two phases hold the columns of the late filter alone
            if (!window.isRead(i)) {
                view.ofUnread();
                continue;
            } else if (window.isAbsent(i)) {
                view.ofAbsent();
            } else {
                viewColumn(view, current, i);
            }
            if (scan.isBackward()) {
                view.mapIdentity(windowRows - 1 - served, -1);
            } else {
                view.mapIdentity(served);
            }
        }
        if (scan.isServingRowIds()) {
            // the id of a row is its partition, counted from one, and its row there, see IoRetainedRows
            final ColumnView ids = batch.setRowIds(Rows.toRowID(partition.getPartitionIndex() + 1, window.getRowLo()), -1);
            if (scan.isBackward()) {
                ids.mapIdentity(windowRows - 1 - served, -1);
            } else {
                ids.mapIdentity(served);
            }
        }
        batch.setRowCount(rowCount);
        served += rowCount;
    }

    private void releaseCurrentBeforeAdvanceAhead() {
        final ColumnWindow before = current.window;
        if (ahead.window.isPrevious(before)) {
            final long restBytes = before.keepRestBytes();
            if (restBytes > 0 && (!isMemoryLimited() || restBytes <= tracker.getAvailableBytes())) {
                rest.of(scan.getIoReader(), scan.getQueue(), tracker, this, scan.isBackward(), 0, 0);
                try {
                    rest.keepRest(before);
                    ahead.window.replacePrevious(rest);
                } catch (CairoException e) {
                    if (isMemoryLimited() && e.isOutOfMemory()) {
                        rest.close();
                        ahead.window.replacePrevious(null);
                    } else {
                        throw e;
                    }
                }
            } else {
                rest.close();
                ahead.window.replacePrevious(null);
            }
        }
        releaseCurrent();
        if (isMemoryLimited()) {
            CairoException.rethrowCleanupFailure(storages.freeWarm(null));
        }
    }

    /**
     * Lets go of the window the source served, once the window after it is ready or the morsel has no more.
     */
    private void releaseCurrent() {
        final WindowStorage finished = current;
        final WindowStorage finishedPayload = payload;
        current = null;
        payload = null;
        prefilterState = PREFILTER_NONE;
        prefilterEmitted = 0;
        prefilterFullLo = 0;
        prefilterFullHi = 0;
        prefilterFullServed = 0;
        CairoException.rethrowCleanupFailure(releaseWindow(finished, releaseWindow(finishedPayload, null)));
    }

    private void releasePartition() {
        if (partition != null) {
            final IoPartition released = partition;
            partition = null;
            released.release();
        }
    }

    /**
     * Lets go of the source's reference to {@code storage}: batches that read it keep it until their own release, and the
     * reads in flight of a window that is not ready keep it until the last completes, see {@link ReadStorage#letGo}.
     */
    private @Nullable Throwable releaseWindow(@Nullable WindowStorage storage, @Nullable Throwable failure) {
        if (storage == null) {
            return failure;
        }
        final ColumnWindow window = storage.window;
        // the reads taken back read no bytes
        window.dropQueuedReads();
        final long read = window.getReadBytes();
        readBytes += read;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, read);
            metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, window.getNeededBytes());
        }
        return storage.letGo(failure);
    }

    /**
     * Starts a payload window of the rows the late filter kept of the window the source serves, of {@code rows} from the
     * one at index {@code first} on in the order of the scan. Its reads take at most the bytes of the byte limit of the
     * window the source serves that its rows leave, see {@link ColumnWindow}; it reads the rows whose reads fit them as
     * estimated, see {@link PayloadExtents}, in whole batches when more than a batch fits but not every row, as a window
     * of every row does, and holds fewer when they take more.
     */
    private void startPayload(DirectLongList rows, int first) {
        final boolean isBackward = scan.isBackward();
        final int size = (int) rows.size();
        final ColumnWindow window = current.window;
        final long windowLimit = window.getByteLimit();
        final long byteLimit = windowLimit > 0 ? Math.max(1, windowLimit - window.getNeededBytes()) : 0;
        final int step = isBackward ? -1 : 1;
        int last = isBackward ? 0 : size - 1;
        if (byteLimit > 0) {
            fillPayloadWidths();
            nextPayload.of(payloadWidths, scan.getIoReader().getReadAlignment(), scan.getIoReader().getGapBytes());
            for (int i = first; i != last + step; i += step) {
                nextPayload.add(rows.get(i));
                if (nextPayload.getBytes() > byteLimit && i != first) {
                    final int fitting = Math.abs(i - first);
                    last = first + step * ((fitting > batchRows ? fitting / batchRows * batchRows : fitting) - 1);
                    break;
                }
            }
        }
        payloadLo = Math.min(first, last);
        payloadHi = Math.max(first, last) + 1;
        final WindowStorage storage = takeStorage(byteLimit);
        payload = storage;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS, 1);
        }
        final DirectIntList selected = storage.rows;
        selected.clear();
        if (selected.getCapacity() < payloadHi - payloadLo) {
            selected.setCapacity(payloadHi - payloadLo);
        }
        for (int i = payloadLo; i < payloadHi; i++) {
            selected.add((int) rows.get(i));
        }
        storage.window.readRows(partition, window.getRowLo(), window.getRowLo() + window.getRowCount(), payloadColumns, selected);
    }

    private void startSecondAhead() {
        final boolean isPrefilter = ahead != null && ahead.isPrefilter && isNextWindowPrefiltered();
        assert ahead != null && ahead2 == null && (fixedRowBytes > 0 || isPrefilter);
        final int rows = isPrefilter ? nextPrefilterWindowRows() : nextWindowRows(nextPlannedRowBytes(), 0);
        final long byteLimit = nextWindowBytes(isPrefilter ? 0 : rows);
        final WindowStorage storage = takeStorage(byteLimit);
        ahead2 = storage;
        final long lo;
        final long hi;
        if (scan.isBackward()) {
            hi = readHi;
            lo = hi - rows;
            readHi = lo;
        } else {
            lo = readLo;
            hi = lo + rows;
            readLo = hi;
        }
        storage.isLate = false;
        storage.isPrefilter = isPrefilter;
        storage.window.read(partition, lo, hi, isPrefilter ? prefilterColumns : scan.earlyColumns(), null);
    }

    private void startWindow() {
        final boolean isPrefilter = isNextWindowPrefiltered();
        final int rows = isPrefilter ? nextPrefilterWindowRows() : nextWindowRows(nextPlannedRowBytes(), windowRowLimit);
        final long byteLimit = nextWindowBytes(isPrefilter ? 0 : rows);
        final boolean isLate = !isPrefilter && (current != null ? isFollowingLate : isNextWindowLate());
        ColumnWindow before = current != null ? current.window : null;
        if (before != null && served == before.getRowCount() && (!hasRoomAhead() || current.oversizedBytes > 0)) {
            // the window takes the memory of the one the source served, as the budget does not hold both
            final long restBytes = before.keepRestBytes();
            if (restBytes > 0 && (!isMemoryLimited() || restBytes <= tracker.getAvailableBytes())) {
                rest.of(scan.getIoReader(), scan.getQueue(), tracker, this, scan.isBackward(), 0, 0);
                try {
                    rest.keepRest(before);
                    before = rest;
                } catch (CairoException e) {
                    if (isMemoryLimited() && e.isOutOfMemory()) {
                        rest.close();
                        before = null;
                    } else {
                        throw e;
                    }
                }
            } else {
                rest.close();
                before = null;
            }
            releaseCurrent();
        }
        final WindowStorage storage = takeStorage(byteLimit);
        windowRowLimit = 0;
        windowByteGrant = 0;
        ahead = storage;
        final long lo;
        final long hi;
        if (scan.isBackward()) {
            hi = readHi;
            lo = hi - rows;
            readHi = lo;
        } else {
            lo = readLo;
            hi = lo + rows;
            readLo = hi;
        }
        storage.isLate = isLate;
        storage.isPrefilter = isPrefilter;
        final IntHashSet cols = isPrefilter ? prefilterColumns : (isLate ? lateFilter.columns : scan.earlyColumns());
        storage.window.read(partition, lo, hi, cols, isLate ? lateFilter.auxOnlyColumns : null, before);
    }

    private boolean isNextWindowPrefiltered() {
        if (lateFilter != null || isPrefilterDense || !scan.isLateMaterializationEnabled()) {
            return false;
        }
        if (activePrefilter == null) {
            final ScanPrefilter sp = scan.getScanPrefilter();
            if (sp == null) {
                return false;
            }
            final int col = sp.columnIndex();
            if (col < 0 || col >= metadata.getColumnCount() || isUnread(col)
                    || ColumnType.isVarSize(metadata.getColumnType(col))) {
                isPrefilterDense = true;
                return false;
            }
            final long width = columnRowBytes.getQuick(col);
            if (width <= 0) {
                isPrefilterDense = true;
                return false;
            }
            prefilterColumns.clear();
            prefilterColumns.add(col);
            buildPayloadColumns(prefilterColumns, scan.earlyColumns(), prefilterPayloadColumns);
            if (prefilterPayloadColumns.size() == 0) {
                isPrefilterDense = true;
                return false;
            }
            long payloadBytes = 0;
            boolean hasUnknownVar = false;
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (prefilterPayloadColumns.contains(i)) {
                    final long cb = columnRowBytes.getQuick(i);
                    if (cb == 0) {
                        hasUnknownVar = true;
                        break;
                    }
                    payloadBytes += cb;
                }
            }
            if (!hasUnknownVar && payloadBytes < width) {
                isPrefilterDense = true;
                return false;
            }
            activePrefilter = sp;
            prefilterCol = col;
            prefilterColWidth = width;
        }
        return prefilterHitFraction < lateFractionLimit;
    }

    private int nextPrefilterWindowRows() {
        final long unread = readHi - readLo;
        long maxBytes = PREFILTER_MAX_WINDOW_BYTES;
        if (budget.isLimited()) {
            final long half = budget.halfBudget();
            if (half > 0 && half < maxBytes) {
                maxBytes = half;
            }
        }
        if (windowByteGrant > 0 && windowByteGrant < maxBytes) {
            maxBytes = windowByteGrant;
        }
        final long prefilterRowBytes = prefilterColWidth + Integer.BYTES;
        int rows = (int) Math.max(batchRows, (maxBytes / prefilterRowBytes) / batchRows * batchRows);
        if (windowRowLimit > 0) {
            rows = Math.min(rows, windowRowLimit);
        }
        final boolean isRestSmall = unread - rows < batchRows && (unread <= rows || !isMemoryLimited() || maxBytes == 0
                || unread * prefilterRowBytes <= maxBytes);
        return (int) (isRestSmall ? unread : rows);
    }

    private long nextPrefilterPayloadByteLimit() {
        final long windowLimit = current.window.getByteLimit();
        if (windowLimit > 0) {
            return Math.max(1, windowLimit - current.window.getNeededBytes());
        }
        final long halfBudget = budget.halfBudget();
        return halfBudget > 0 ? Math.max(1, halfBudget - current.window.getNeededBytes()) : 0;
    }

    private void updatePrefilterFraction(double fraction) {
        prefilterHitFraction = prefilterHitFraction < 0
                ? fraction
                : FRACTION_WEIGHT * fraction + (1.0 - FRACTION_WEIGHT) * prefilterHitFraction;
    }

    private void beginPrefilterWindow() {
        final ColumnWindow window = current.window;
        final int windowRows = (int) window.getRowCount();
        final boolean isAbsent = window.isAbsent(prefilterCol);
        final long dataAddr = isAbsent ? 0L : window.getDataAddress(prefilterCol);
        final long dataSize = isAbsent ? 0L : window.getDataSize(prefilterCol);
        final int colType = metadata.getColumnType(prefilterCol);
        if (!isAbsent && windowRows > 0) {
            final long neededCap = (long) windowRows + ScanPrefilter.OUTPUT_SLACK_INTS;
            prefilterRows.setMemoryTracker(tracker);
            if (prefilterRows.getCapacity() < neededCap) {
                prefilterRows.setCapacity(neededCap);
            }
        }
        final int matched = activePrefilter.scan(dataAddr, dataSize, colType, windowRows, isAbsent, prefilterRows);
        if (matched == 0) {
            updatePrefilterFraction(0.0);
            prefilterState = PREFILTER_NONE;
            served = windowRows;
            return;
        }
        if (matched == ScanPrefilter.UNSUPPORTED) {
            isPrefilterDense = true;
            startPrefilterFullEmit(windowRows);
            return;
        }
        if (matched == ScanPrefilter.MATCH_ALL) {
            updatePrefilterFraction(1.0);
            if (prefilterHitFraction >= lateFractionLimit) {
                isPrefilterDense = true;
            }
            startPrefilterFullEmit(windowRows);
            return;
        }
        final double frac = (double) matched / windowRows;
        updatePrefilterFraction(frac);
        if (matched == windowRows || frac >= lateFractionLimit) {
            if (prefilterHitFraction >= lateFractionLimit) {
                isPrefilterDense = true;
            }
            startPrefilterFullEmit(windowRows);
            return;
        }
        prefilterState = PREFILTER_EMIT_SPARSE;
        prefilterEmitted = 0;
        payloadLo = 0;
        payloadHi = 0;
        startPrefilterSparsePayload(scan.isBackward() ? matched - 1 : 0);
    }

    private void startPrefilterFullEmit(int windowRows) {
        prefilterState = PREFILTER_EMIT_FULL;
        prefilterFullLo = current.window.getRowLo();
        prefilterFullHi = prefilterFullLo + windowRows;
        prefilterFullServed = 0;
    }

    private boolean emitPrefilterBatch() {
        return prefilterState == PREFILTER_EMIT_SPARSE ? emitPrefilterSparseBatch() : emitPrefilterFullBatch();
    }

    private boolean emitPrefilterSparseBatch() {
        final boolean isBackward = scan.isBackward();
        final int size = (int) prefilterRows.size();
        if (prefilterEmitted >= size) {
            prefilterState = PREFILTER_NONE;
            served = (int) current.window.getRowCount();
            return false;
        }
        final int first = isBackward ? size - 1 - prefilterEmitted : prefilterEmitted;
        final ColumnWindow payloadWindow = advancePrefilterSparsePayload(first);
        int count = Math.min(batchRows, isBackward ? first - payloadLo + 1 : payloadHi - first);
        if (scan.isFrameSplitFixed && count > 1) {
            count = fixedBatchBucketCount(prefilterRows, first, count, isBackward);
        }
        final int step = isBackward ? -1 : 1;
        final BatchMapping rowIndices = batch.getIntList(0);
        rowIndices.clear();
        for (int j = 0; j < count; j++) {
            rowIndices.add(prefilterRows.get(first + j * step));
        }
        for (int i = 0, n = metadata.getColumnCount(), mappings = 1; i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (i == prefilterCol) {
                if (current.window.isAbsent(i)) {
                    clearAbsentView(view);
                } else {
                    viewColumn(view, current, i);
                    view.mapIndexed(rowIndices);
                }
            } else if (prefilterPayloadColumns.contains(i)) {
                if (payloadWindow.isAbsent(i)) {
                    clearAbsentView(view);
                } else {
                    viewColumn(view, payload, i);
                    final long slots = payloadWindow.getSlotAddress(i) + (long) (first - payloadLo) * Integer.BYTES;
                    mappings += mapBackwardSlots(view, slots, count, isBackward, payload, batch, mappings);
                }
            } else {
                view.ofUnread();
            }
        }
        if (scan.isServingRowIds()) {
            batch.setRowIds(Rows.toRowID(partition.getPartitionIndex() + 1, current.window.getRowLo()), -1).mapIndexed(rowIndices);
        } else {
            batch.clearRowIds();
        }
        batch.setRowCount(count);
        prefilterEmitted += count;
        if (prefilterEmitted == size) {
            prefilterState = PREFILTER_NONE;
            served = (int) current.window.getRowCount();
        }
        return true;
    }

    private ColumnWindow advancePrefilterSparsePayload(int first) {
        final boolean isBackward = scan.isBackward();
        if (payload == null || first < payloadLo || first >= payloadHi) {
            final WindowStorage finished = payload;
            payload = null;
            CairoException.rethrowCleanupFailure(releaseWindow(finished, null));
            startPrefilterSparsePayload(first);
        }
        final ColumnWindow window = payload.window;
        readWait.observe();
        if (!advanceOversizedWindow(payload, true)) {
            throw readWait.suspend(context);
        }
        if (first == (isBackward ? payloadHi - 1 : payloadLo)) {
            measurePrefilterPayload(window);
        }
        if (isBackward) {
            payloadLo = payloadHi - (int) window.getRowCount();
        } else {
            payloadHi = payloadLo + (int) window.getRowCount();
        }
        return window;
    }

    private void startPrefilterSparsePayload(int first) {
        final boolean isBackward = scan.isBackward();
        final int size = (int) prefilterRows.size();
        final ColumnWindow window = current.window;
        final long byteLimit = nextPrefilterPayloadByteLimit();
        final int step = isBackward ? -1 : 1;
        int last = isBackward ? 0 : size - 1;
        if (byteLimit > 0) {
            fillPrefilterPayloadWidths();
            nextPayload.of(payloadWidths, scan.getIoReader().getReadAlignment(), scan.getIoReader().getGapBytes());
            for (int i = first; i != last + step; i += step) {
                nextPayload.add(prefilterRows.get(i));
                if (nextPayload.getBytes() > byteLimit && i != first) {
                    final int fitting = Math.abs(i - first);
                    last = first + step * ((fitting > batchRows ? fitting / batchRows * batchRows : fitting) - 1);
                    break;
                }
            }
        }
        payloadLo = Math.min(first, last);
        payloadHi = Math.max(first, last) + 1;
        final WindowStorage storage = takeStorage(byteLimit);
        payload = storage;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS, 1);
        }
        final DirectIntList selected = storage.rows;
        selected.clear();
        if (selected.getCapacity() < payloadHi - payloadLo) {
            selected.setCapacity(payloadHi - payloadLo);
        }
        for (int i = payloadLo; i < payloadHi; i++) {
            selected.add(prefilterRows.get(i));
        }
        storage.window.readRows(partition, window.getRowLo(), window.getRowLo() + window.getRowCount(), prefilterPayloadColumns, selected);
    }

    private boolean emitPrefilterFullBatch() {
        final boolean isBackward = scan.isBackward();
        if (payload == null || (prefilterFullServed >= 0 && prefilterFullServed == payload.window.getRowCount())) {
            final WindowStorage finished = payload;
            payload = null;
            CairoException.rethrowCleanupFailure(releaseWindow(finished, null));
            if (prefilterFullLo == prefilterFullHi) {
                prefilterState = PREFILTER_NONE;
                served = (int) current.window.getRowCount();
                return false;
            }
            final long byteLimit = nextPrefilterPayloadByteLimit();
            final long chunkLimit = byteLimit > 0 ? byteLimit : budget.halfBudget();
            final long remaining = prefilterFullHi - prefilterFullLo;
            final long chunkRows;
            if (chunkLimit > 0) {
                long payloadRowBytes = 0;
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    if (prefilterPayloadColumns.contains(i) && !current.window.isAbsent(i)) {
                        payloadRowBytes += estimatedRowBytes(i);
                    }
                }
                final long maxChunk = Math.max(batchRows, (chunkLimit / Math.max(1L, payloadRowBytes)) / batchRows * batchRows);
                chunkRows = Math.min(remaining, maxChunk);
            } else {
                chunkRows = remaining;
            }
            final long chunkLo = isBackward ? prefilterFullHi - chunkRows : prefilterFullLo;
            final long chunkHi = isBackward ? prefilterFullHi : prefilterFullLo + chunkRows;
            final WindowStorage storage = takeStorage(byteLimit);
            payload = storage;
            if (metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS, 1);
            }
            storage.isLate = false;
            storage.isPrefilter = false;
            storage.window.read(partition, chunkLo, chunkHi, prefilterPayloadColumns, null);
            prefilterFullServed = -1;
        }
        final ColumnWindow payloadWindow = payload.window;
        if (prefilterFullServed < 0) {
            readWait.observe();
            if (!advanceOversizedWindow(payload, true)) {
                throw readWait.suspend(context);
            }
            measurePrefilterPayload(payloadWindow);
            if (isBackward) {
                prefilterFullHi = payloadWindow.getRowLo();
            } else {
                prefilterFullLo = payloadWindow.getRowLo() + payloadWindow.getRowCount();
            }
            prefilterFullServed = 0;
        }
        final int payRows = (int) payloadWindow.getRowCount();
        final int count = Math.min(batchRows, payRows - prefilterFullServed);
        final int step = isBackward ? -1 : 1;
        final int payOff = isBackward ? payRows - 1 - prefilterFullServed : prefilterFullServed;
        final int curOff = (int) (payloadWindow.getRowLo() - current.window.getRowLo()) + payOff;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (i == prefilterCol) {
                if (current.window.isAbsent(i)) {
                    clearAbsentView(view);
                } else {
                    viewColumn(view, current, i);
                    view.mapIdentity(curOff, step);
                }
            } else if (prefilterPayloadColumns.contains(i)) {
                if (payloadWindow.isAbsent(i)) {
                    clearAbsentView(view);
                } else {
                    viewColumn(view, payload, i);
                    view.mapIdentity(payOff, step);
                }
            } else {
                view.ofUnread();
            }
        }
        if (scan.isServingRowIds()) {
            batch.setRowIds(Rows.toRowID(partition.getPartitionIndex() + 1, current.window.getRowLo()), -1)
                    .mapIdentity(curOff, step);
        } else {
            batch.clearRowIds();
        }
        batch.setRowCount(count);
        prefilterFullServed += count;
        if (prefilterFullServed == payRows && prefilterFullLo == prefilterFullHi) {
            prefilterState = PREFILTER_NONE;
            served = (int) current.window.getRowCount();
        }
        return true;
    }

    private void fillPrefilterPayloadWidths() {
        payloadWidths.clear();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (prefilterPayloadColumns.contains(i)) {
                final boolean isAbsent = current.window.isAbsent(i);
                final int columnType = metadata.getColumnType(i);
                final long columnBytes = columnRowBytes.getQuick(i);
                if (!isVariableWidth(i)) {
                    payloadWidths.add(isAbsent ? 0 : columnBytes);
                } else {
                    final long auxBytes = ColumnType.getDriver(columnType).auxRowsToBytes(1);
                    payloadWidths.add(isAbsent ? 0 : auxBytes);
                    payloadWidths.add(isAbsent ? 0 : columnBytes > 0 ? Math.max(0, columnBytes - auxBytes) : VAR_VALUE_BYTES);
                }
            }
        }
    }

    private void measurePrefilterPayload(ColumnWindow window) {
        final long rows = window.getRowCount();
        if (rows <= 0) {
            return;
        }
        boolean isUpdated = false;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (prefilterPayloadColumns.contains(i) && !window.isAbsent(i) && isVariableWidth(i)) {
                columnRowBytes.setQuick(i, Math.max(1, (window.getNeededBytes(i) + rows - 1) / rows));
                isUpdated = true;
            }
        }
        if (isUpdated) {
            long bytes = 0;
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (!isUnread(i) && !current.window.isAbsent(i)) {
                    bytes += estimatedRowBytes(i);
                }
            }
            windowRowBytes = Math.max(1, bytes);
            planFollowingWindow();
        }
    }

    /**
     * Takes a storage no batch reads: one that keeps the memory of an earlier window when the source has one, or one
     * without memory, which the window allocates. A window of every row of its range takes at most {@code byteLimit}
     * bytes but for a batch, any when it is 0.
     */
    private WindowStorage takeStorage(long byteLimit) {
        final WindowStorage storage = storages.take(true);
        assert storage.oversizedBytes == 0 : "recycled oversized window storage";
        storage.acquire();
        storage.open(tracker);
        storage.window.of(scan.getIoReader(), scan.getQueue(), tracker, this, scan.isBackward(), byteLimit, batchRows);
        return storage;
    }

    private long warmStorageByteLimit(long raw) {
        if (raw <= 0L || isMemoryLimited()) {
            return raw;
        }
        // Unlimited scans can overlap three half-budget windows (current, ahead, ahead2) whose aligned buffers
        // exceed 1x raw; allow 2x raw in the warm pool so all three storages recycle without morsel-boundary thrash.
        return raw > Long.MAX_VALUE / 2L ? Long.MAX_VALUE : raw * 2L;
    }

    /**
     * Makes {@code view} read the values of column {@code columnIndex} that the window of {@code storage} holds.
     */
    private void viewColumn(ColumnView view, WindowStorage storage, int columnIndex) {
        final ColumnWindow window = storage.window;
        bindColumnView(view, columnIndex, false, window.getDataAddress(columnIndex), window.getDataSize(columnIndex),
                window.getAuxAddress(columnIndex), window.getAuxSize(columnIndex), storage);
        if (window.isAuxOnly(columnIndex)) {
            view.markAuxOnly();
        }
    }

    /**
     * The storage of one window, whose last release returns it to the source.
     */
    private static final class WindowStorage extends ReadStorage<ColumnWindow> {
        private final IoMorselSource home;
        // whether the window reads the columns of the late filter alone
        private boolean isLate;
        // whether the window reads the sink-pushed prefilter column alone
        private boolean isPrefilter;
        // oversized variable-size data bytes accounted in IoTableScan.heldOversizedBytes, or 0
        private long oversizedBytes;
        private int oversizedGen;
        private long oversizedOrder;

        private WindowStorage(IoMorselSource home) {
            super(new ColumnWindow());
            this.home = home;
        }

        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            failure = super.clear(failure);
            final long bytes = oversizedBytes;
            if (bytes > 0) {
                oversizedBytes = 0;
                home.scan.releaseOversizedWindow(bytes, oversizedOrder, oversizedGen);
            }
            return failure;
        }

        @Override
        boolean isParkable() {
            return oversizedBytes == 0;
        }

        @Override
        public void onHandOff(FileWindow released) {
            // the batches of a window read it once it is ready, when no read of it is in flight
            assert !isShared() : "batches read a window whose reads are in flight";
            super.onHandOff(released);
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            return home.storages.recycle(this, failure);
        }
    }
}
