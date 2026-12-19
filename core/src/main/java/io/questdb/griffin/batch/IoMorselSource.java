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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.read.ColumnWindow;
import io.questdb.cairo.read.FileTask;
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
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The reader of one driver of an {@link IoTableScan}: it reads the rows of the morsel it claimed in windows, each into
 * storage of its own, and serves the batches of a window while the next one is read. The driver admits each window
 * before the source starts to read it. A driver whose window has not been read yet waits with saved state: the
 * completion of the reads wakes it, so no thread waits for the disk but the pool's. The batches of a window keep its
 * storage, whose last release returns it to the source. The source keeps the window it served until the next is ready,
 * as the next copies the blocks of the files they share from it. A window the source lets go of while its reads are in
 * flight, as a morsel ends early, belongs to those reads, and the last of them returns its storage to the source, see
 * {@link ColumnWindow#release}: no thread waits for a read, not even to close or cancel the query.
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
final class IoMorselSource extends MorselReaderBase implements ColumnWindow.Listener {
    // the storage a column's buffer takes at most past the bytes of its rows: the aligned blocks a read past the page
    // cache adds at both ends and to align the buffer, and the granule of its size, see ColumnWindow
    private static final long COLUMN_SLACK_BYTES = 3L * Files.DIRECT_IO_ALIGNMENT + 4096;
    // the aligned blocks of its narrowest column a first window of columns of fixed size reads at least, so that the
    // alignment adds at most about a sixteenth to each read
    private static final int FIRST_WINDOW_BLOCKS = 16;
    // the weight of the payload fraction of the last window in the average of those of the windows before it
    private static final double FRACTION_WEIGHT = 0.3;
    private final BatchView batch;
    // the bytes a row of each column takes: the width of a column of fixed size, and what the last window that read a
    // column of variable size measured, 0 until one has
    private final LongList columnRowBytes = new LongList();
    // the bytes of a row and of its narrowest value when every column has a fixed size, 0 otherwise
    private final long fixedRowBytes;
    // the payload fraction below which the source reads a window in two phases, see isNextWindowLate
    private final double lateFractionLimit;
    // the window budget at most, 0 for none, see CairoConfiguration#getBatchReadWindowByteLimit
    private final long maxWindowBytes;
    private final int narrowestValueBytes;
    // estimates the payload of the next payload window of the window the source serves
    private final PayloadExtents nextPayload = new PayloadExtents();
    // the columns other than those of the late filter, which a payload window reads
    private final IntHashSet payloadColumns = new IntHashSet();
    // the bytes a row takes of each file of the payload columns, as the estimates of a payload take them
    private final LongList payloadWidths = new LongList();
    // the wait for the reads, opens and searches the source started, whose completion wakes the driver
    private final ExplicitReadWait readWait = new ExplicitReadWait();
    private final IoTableScan scan;
    // estimates the payload of the rows the late filter keeps of the window the source serves
    private final PayloadExtents servedPayload = new PayloadExtents();
    // the storages of the windows, which the source keeps for later windows and executions, see MorselStoragePool
    private final MorselStoragePool<WindowStorage> storages = new MorselStoragePool<>(() -> new WindowStorage(this));
    // the window read after the one the source serves
    private @Nullable WindowStorage ahead;
    private long claimedHi;
    private long claimedLo;
    private SqlExecutionContext context;
    // the window whose rows the source serves
    private @Nullable WindowStorage current;
    // the bytes a row of the window after the one the source serves takes, as planned, see planFollowingWindow
    private long followingRowBytes;
    private boolean isCurrentJitIneligible;
    // whether the window after the one the source serves reads in two phases, see planFollowingWindow
    private boolean isFollowingLate;
    // whether the window the source serves tells the payload fraction: the source knew the widths of its payload
    private boolean isSamplingPayload;
    // the windows the source served whose batches held the columns of the late filter alone
    private long lateWindows;
    // the bytes of the files the windows the source let go of needed, and those their reads asked for
    private long neededReadBytes;
    // the bytes of the filter values the batches of sparse windows copied, see emitFilterRows
    private long packedCopiedBytes;
    private @Nullable IoPartition partition;
    // the window of the other columns of the rows the late filter kept of the window the source serves, or null
    private @Nullable WindowStorage payload;
    // the share of the bytes of the payload of a window that the rows the late filter keeps need, as estimated, see
    // PayloadExtents, averaged over the windows with the weight of the last; negative before the first
    private double payloadFraction;
    // the rows the payload window holds, as indexes into the list of the rows the late filter kept
    private int payloadHi;
    private int payloadLo;
    // the payload windows the source read
    private long payloadWindows;
    // a test hook, see BatchTestHooks#setReadAheadObserver
    private @Nullable Runnable readAheadObserver;
    private long readBytes;
    // the rows of the claimed morsel not read into a window yet
    private long readHi;
    private long readLo;
    private long readWindows;
    private int served;
    private @Nullable MemoryTracker tracker;
    // the bytes of the rows the admission of the driver granted the next window, 0 for none
    private long windowByteGrant;
    private long windowByteLimit;
    private long windowRowBytes;
    private int windowRowLimit;

    IoMorselSource(IoTableScan scan, int batchRowCount, long maxWindowBytes, double lateFractionLimit) {
        super(scan.getMetadata(), batchRowCount);
        this.scan = scan;
        this.maxWindowBytes = maxWindowBytes;
        this.lateFractionLimit = lateFractionLimit;
        this.batch = new BatchView(metadata.getColumnCount());
        long rowBytes = 0;
        int narrowest = Integer.MAX_VALUE;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int type = metadata.getColumnType(i);
            final int size = ColumnType.isVarSize(type) ? 0 : ColumnType.sizeOf(type);
            columnRowBytes.add(size);
            rowBytes += size;
            narrowest = Math.min(narrowest, size);
        }
        // a column of variable size leaves the bytes of a row unknown until a window measures them
        this.fixedRowBytes = narrowest > 0 ? rowBytes : 0;
        this.narrowestValueBytes = narrowest;
    }

    @Override
    public void addDecodeEvidence(ExchangeEvidence sink) {
        sink.addDecode(readWindows, 0, packedCopiedBytes, storages.getFreshStorages(), storages.getBuiltStorages());
        sink.addReads(readBytes, neededReadBytes, lateWindows, payloadWindows);
    }

    /**
     * The byte limit of the window the source reads ahead: the driver asks for the window after it as soon as the
     * source served the one before, while its reads may still run.
     */
    @Override
    public long aheadWindowBytes() {
        return ahead != null ? ahead.window.getByteLimit() : 0;
    }

    @Override
    public boolean claimNext(int maxRows) {
        readWait.endPending();
        return scan.nextMorsel(this, maxRows);
    }

    @Override
    public int claimedRows() {
        return (int) (claimedHi - claimedLo);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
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
        readWait.endPending();
        final boolean isBackward = scan.isBackward();
        final int size = (int) rows.size();
        final int first = isBackward ? size - 1 - offset : offset;
        // without payload columns, every column of a batch is the filter's or one a consumer reads back
        final ColumnWindow window = payloadColumns.size() > 0 ? advancePayload(rows, first) : null;
        final int count = Math.min(batchRows, isBackward ? first - payloadLo + 1 : payloadHi - first);
        packedCopiedBytes += lateFilter.mapFilterColumns(output, batch, metadata, first, isBackward ? -1 : 1, count,
                LateFilterRows.isSparseWindow(size, current.window.getRowCount()));
        for (int i = 0, n = metadata.getColumnCount(), mappings = 1; i < n; i++) {
            final ColumnView view = output.getColumn(i);
            if (payloadColumns.contains(i)) {
                if (window.isAbsent(i)) {
                    view.ofAbsent();
                    view.mapIdentity(0);
                } else {
                    viewColumn(view, payload, i);
                    // the slot of the row the filter kept at index k of its list is at index k - payloadLo
                    final long slots = window.getSlotAddress(i) + (long) (first - payloadLo) * Integer.BYTES;
                    if (!isBackward) {
                        view.mapIndexed(slots, payload);
                    } else {
                        // the slots ascend with the rows, which the scan emits from the last
                        final BatchMapping mapping = output.getIntList(mappings++);
                        mapping.clear();
                        for (int j = 0; j < count; j++) {
                            mapping.add(Unsafe.getInt(slots - (long) j * Integer.BYTES));
                        }
                        view.mapIndexed(mapping);
                    }
                }
            }
            view.jitIneligible = isCurrentJitIneligible;
        }
        if (scan.isServingRowIds()) {
            // the rows of the window the filter kept, which mapFilterColumns listed
            output.setRowIds(Rows.toRowID(partition.getPartitionIndex() + 1, current.window.getRowLo()), -1).mapIndexed(output.getIntList(0));
        } else {
            output.clearRowIds();
        }
        output.setRowCount(count);
        servedRows += count;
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
    }

    @Override
    public SymbolTableSource getScanSymbols() {
        return scan;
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
        readWait.endPending();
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
                // a window due starts before the loop: the morsel has no rows left to read
                assert readLo == readHi;
                releaseCurrent();
                return null;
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
            current = ahead;
            ahead = null;
            served = 0;
            measure(current);
            if (lateFilter != null) {
                beginLateWindow();
            }
            planFollowingWindow();
            if (isWindowDue) {
                // the window ahead may give rows back but takes none: the rows due as the call began are still unread
                assert readLo < readHi;
                startWindow();
            }
        }
        if (ahead != null) {
            // starts the data reads of a window ahead whose aux reads have completed
            advanceAhead();
        }
        publish(Math.min(batchRows, (int) (current.window.getRowCount() - served)));
        return batch;
    }

    @Override
    public void onReadsComplete(ColumnWindow window) {
        wake();
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        context = executionContext;
        readWindows = 0;
        readBytes = 0;
        neededReadBytes = 0;
        lateWindows = 0;
        packedCopiedBytes = 0;
        payloadFraction = -1;
        payloadWindows = 0;
        windowRowBytes = 0;
        windowRowLimit = 0;
        windowByteGrant = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.isVarSize(metadata.getColumnType(i))) {
                columnRowBytes.setQuick(i, 0);
            }
        }
        openReader(scan.getIoReader().getTableReader().getSharedPartitions());
        readAheadObserver = executionContext.getCairoEngine().getBatchTestHooks().getReadAheadObserver();
        tracker = executionContext.getMemoryTracker();
        storages.open(tracker);
    }

    /**
     * Binds the filter, whose windows the source reads in two phases when the scan is planned to read late; the filter
     * collects no rows of a window the source reads at once.
     */
    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        filter.open(this, memoryTracker);
        if (scan.isLateRead()) {
            lateFilter = filter;
            payloadColumns.clear();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (!filter.columns.contains(i) && !isUnread(i)) {
                    payloadColumns.add(i);
                }
            }
        }
    }

    @Override
    public void openMorsel() {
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
     * The two windows the source holds at once, the one it serves and the one it reads ahead, each of at most half the
     * budget or a batch when a batch takes more, and the batch more that a window takes for the rest of its morsel,
     * see {@link #nextWindowRows()}. A storage it keeps spare is one of these, as it takes a new storage only when it
     * keeps none, and a consumer that keeps no batch past the driver's step returns each storage as the source lets go
     * of it. A batch of columns of variable size takes what their values hold: a row takes the bytes the retainer of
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
        return 2 * (Math.max(windowBytes / 2, batchBytes) + batchBytes + metadata.getColumnCount() * COLUMN_SLACK_BYTES);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            endMorsel();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        try {
            readWait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = storages.release(failure);
        failure = releaseReader(failure);
        readLo = readHi = claimedLo = claimedHi = 0;
        context = null;
        readAheadObserver = null;
        tracker = null;
        return failure;
    }

    @Override
    public void releaseSpareMemory() {
        CairoException.rethrowCleanupFailure(storages.freeWarm(null));
    }

    /**
     * Samples the payload fraction of the window the source serves from the rows the late filter keeps of it, see
     * {@link PayloadExtents}, and, at its last batch, averages it into the fraction that decides whether the source
     * reads the windows after it in two phases, see {@link #isNextWindowLate()}. A window whose payload holds a column
     * of variable size that no window has measured tells none.
     */
    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        if (lateFilter == null || !isSamplingPayload) {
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
    public void setWindowByteLimit(long bytes) {
        windowByteLimit = maxWindowBytes > 0 && (bytes == 0 || bytes > maxWindowBytes) ? maxWindowBytes : bytes;
        storages.setByteLimit(windowByteLimit);
    }

    @Override
    public long windowByteLimit(BufferOwner owner) {
        return owner == current ? current.window.getByteLimit() : 0;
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
    }

    /**
     * Waits for {@code task} of the scan with saved state, unless it completed; its completion wakes the source, see
     * {@link #wake()}.
     */
    void await(FileTask task) {
        // a task that completes once the version is observed fires the wait
        readWait.observe();
        if (task.isPending()) {
            throw readWait.suspend(context);
        }
    }

    /**
     * Takes rows {@code [lo, hi)} of {@code partition}, whose reference the morsel now holds. Claims are serialized by
     * the caller.
     */
    void claim(IoPartition partition, long lo, long hi) {
        assert this.partition == null && current == null && ahead == null;
        this.partition = partition;
        claimedLo = readLo = lo;
        claimedHi = readHi = hi;
        if (windowRowBytes > 0) {
            // the windows of the morsel may read columns that those before them found absent
            windowRowBytes = measuredRowBytes();
        }
    }

    /**
     * Wakes the driver if it waits with saved state, which then checks whether what it waits for is ready.
     */
    void wake() {
        readWait.wake();
    }

    /**
     * Advances the reads of the window ahead, which, once its aux entries tell the bytes of its data, may hold fewer
     * rows than it was asked for to keep its bytes within those it may take, see {@link #nextWindowBytes()}: the rows it
     * gave up are the next to read. Whether the window holds its rows.
     */
    private boolean advanceAhead() {
        final boolean isReady = ahead.window.advance();
        if (scan.isBackward()) {
            readHi = ahead.window.getRowLo();
        } else {
            readLo = ahead.window.getRowLo() + ahead.window.getRowCount();
        }
        return isReady;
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
            await(open);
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
        if (!window.advance()) {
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
        lateFilter.beginWindow(current.isLate);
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
        Throwable failure = releaseWindow(ahead, null);
        ahead = null;
        failure = releaseWindow(payload, failure);
        payload = null;
        failure = releaseWindow(current, failure);
        current = null;
        readLo = readHi;
        try {
            releasePartition();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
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
                if (!ColumnType.isVarSize(columnType)) {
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
     * The rows of a first window of columns of fixed size, in whole batches: those that read
     * {@link #FIRST_WINDOW_BLOCKS} aligned blocks of the narrowest column, as far as half the window budget holds them.
     * Through the page cache, whose reads align to a long, that is a batch.
     */
    private long firstWindowRows() {
        final long alignment = scan.getIoReader().getReadAlignment();
        final long blockRows = (FIRST_WINDOW_BLOCKS * alignment + narrowestValueBytes - 1) / narrowestValueBytes;
        return Math.min((blockRows + batchRows - 1) / batchRows, windowByteLimit / 2 / fixedRowBytes / batchRows) * batchRows;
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
     * Whether a row of the payload columns takes no fewer bytes than one of the columns of the late filter, as reading
     * a narrower payload apart saves at most half of a small read; the bytes of a column of variable size no window
     * has measured are unknown, and pass. A column the windows leave unread, see {@link #isUnread}, takes none.
     */
    private boolean isPayloadWide() {
        long filterBytes = 0;
        long payloadBytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (isUnread(i)) {
                continue;
            }
            final long columnBytes = columnRowBytes.getQuick(i);
            if (!payloadColumns.contains(i)) {
                filterBytes += columnBytes;
            } else if (columnBytes == 0) {
                return true;
            } else {
                payloadBytes += columnBytes;
            }
        }
        return payloadBytes >= filterBytes;
    }

    /**
     * Whether the windows of the open execution leave column {@code columnIndex} unread, as a consumer reads it back
     * itself, see {@link IoTableScan#getReadColumns()}.
     */
    private boolean isUnread(int columnIndex) {
        final IntHashSet readColumns = scan.getReadColumns();
        return readColumns != null && !readColumns.contains(columnIndex);
    }

    /**
     * Whether the next call of {@link #next()} starts a window: the next one when the source reads none ahead, or, once
     * it has served the window before the one it reads ahead, the window after that one, which it starts as the window
     * ahead becomes the one it serves.
     */
    private boolean isWindowDue() {
        return readLo < readHi && (ahead == null || current == null || served == current.window.getRowCount());
    }

    /**
     * Measures the bytes a row of the window the source now serves takes: those of the columns it read, and, for the
     * columns a payload window reads for the rows the late filter keeps, the bytes a row of each took last.
     */
    private void measure(WindowStorage storage) {
        final ColumnWindow window = storage.window;
        readWindows++;
        if (storage.isLate) {
            lateWindows++;
        }
        final long rows = window.getRowCount();
        long bytes = 0;
        isCurrentJitIneligible = false;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (isUnread(i)) {
                // a consumer reads the column back itself: the partition opened no file of it, and its view is absent
                continue;
            }
            if (window.isAbsent(i)) {
                isCurrentJitIneligible = true;
            } else if (window.isRead(i)) {
                final long columnBytes = window.getDataSize(i) + window.getAuxSize(i);
                bytes += columnBytes;
                if (ColumnType.isVarSize(metadata.getColumnType(i))) {
                    columnRowBytes.setQuick(i, Math.max(1, (columnBytes + rows - 1) / rows));
                }
            } else {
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
            if (payloadColumns.contains(i) && !window.isAbsent(i) && ColumnType.isVarSize(metadata.getColumnType(i))) {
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
    private long nextWindowBytes() {
        final long halfBudget = windowByteLimit / 2;
        return windowByteGrant > 0 && windowByteGrant < halfBudget ? windowByteGrant : halfBudget;
    }

    /**
     * The rows of the next window, of rows of {@code rowBytes} bytes: what half the window budget holds, as the window
     * the source serves and the one it reads ahead share the budget. Before a window has measured the bytes of a row,
     * {@code rowBytes} 0, a batch, which brings the first batch soon, but for columns of fixed size, whose bytes are
     * known, of full batches: their first window reads enough blocks that the alignment adds little. The admission of
     * the driver may lower them to {@code rowLimit}, none when 0. The rest of the morsel when the rows after the window
     * would not fill a batch.
     */
    private int nextWindowRows(long rowBytes, int rowLimit) {
        final long unread = readHi - readLo;
        int rows = batchRows;
        if (rowBytes > 0 && windowByteLimit > 0) {
            rows = (int) Math.max(batchRows, Math.min(Integer.MAX_VALUE, windowByteLimit / 2 / rowBytes) / batchRows * batchRows);
        } else if (fixedRowBytes > 0 && batchRows == batchRowCount) {
            rows = (int) Math.max(batchRows, firstWindowRows());
        }
        if (rowLimit > 0) {
            rows = Math.min(rows, rowLimit);
        }
        return (int) (unread - rows < batchRows ? unread : rows);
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
            if (window.isAbsent(i) || !window.isRead(i)) {
                view.ofAbsent();
            } else {
                viewColumn(view, current, i);
            }
            view.jitIneligible = isCurrentJitIneligible;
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
        // the late filter serves the rows it keeps of the window, see emitFilterRows
        if (!current.isLate) {
            servedRows += rowCount;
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
     * reads in flight of a window that is not ready keep it until the last completes, which then lets go of the
     * reference, see {@link WindowStorage#onReadsSettled}. The reads of the window that no thread of the pool has
     * started never run.
     */
    private @Nullable Throwable releaseWindow(@Nullable WindowStorage storage, @Nullable Throwable failure) {
        if (storage == null) {
            return failure;
        }
        final ColumnWindow window = storage.window;
        // the reads taken back read no bytes
        window.dropQueuedReads();
        readBytes += window.getReadBytes();
        neededReadBytes += window.getNeededBytes();
        return window.release(storage) ? storage.release(failure) : failure;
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
        // the drivers size the window budget from a share of the query's memory, which is 0 only for a limit of a few
        // bytes, under which the buffers of the first window fail the query before it reads a payload
        assert window.getByteLimit() > 0 : "late window without a byte limit";
        final long byteLimit = Math.max(1, window.getByteLimit() - window.getNeededBytes());
        fillPayloadWidths();
        nextPayload.of(payloadWidths, scan.getIoReader().getReadAlignment(), scan.getIoReader().getGapBytes());
        final int step = isBackward ? -1 : 1;
        int last = isBackward ? 0 : size - 1;
        for (int i = first; i != last + step; i += step) {
            nextPayload.add(rows.get(i));
            if (nextPayload.getBytes() > byteLimit && i != first) {
                final int fitting = Math.abs(i - first);
                last = first + step * ((fitting > batchRows ? fitting / batchRows * batchRows : fitting) - 1);
                break;
            }
        }
        payloadLo = Math.min(first, last);
        payloadHi = Math.max(first, last) + 1;
        final WindowStorage storage = takeStorage(byteLimit);
        payload = storage;
        payloadWindows++;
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

    private void startWindow() {
        final int rows = nextWindowRows(nextPlannedRowBytes(), windowRowLimit);
        final WindowStorage storage = takeStorage(nextWindowBytes());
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
        storage.isLate = current != null ? isFollowingLate : isNextWindowLate();
        storage.window.read(partition, lo, hi, storage.isLate ? lateFilter.columns : scan.getReadColumns(), current != null ? current.window : null);
    }

    /**
     * Takes a storage no batch reads: one that keeps the memory of an earlier window when the source has one, or one
     * without memory, which the window allocates. A window of every row of its range takes at most {@code byteLimit}
     * bytes but for a batch, any when it is 0.
     */
    private WindowStorage takeStorage(long byteLimit) {
        final WindowStorage storage = storages.take(true);
        storage.acquire();
        storage.open(tracker);
        storage.window.of(scan.getIoReader(), scan.getQueue(), tracker, this, scan.isBackward(), byteLimit, batchRows);
        return storage;
    }

    /**
     * Makes {@code view} read the values of column {@code columnIndex} that the window of {@code storage} holds.
     */
    private void viewColumn(ColumnView view, WindowStorage storage, int columnIndex) {
        final ColumnWindow window = storage.window;
        final int type = metadata.getColumnType(columnIndex);
        view.of(ColumnView.layoutOf(type, false), window.getDataAddress(columnIndex), window.getDataSize(columnIndex),
                window.getAuxAddress(columnIndex), window.getAuxSize(columnIndex), symbolTables.getQuick(columnIndex));
        view.setDataOwner(storage);
        view.setSymbolOwner(ColumnType.isSymbol(type) ? snapshotPages : null);
    }

    /**
     * The storage of one window, which the window's batches retain. The source holds a reference while it reads and
     * serves the window, which the reads in flight of a window the source let go of take over; the last release returns
     * it to the source.
     */
    private static final class WindowStorage extends PooledStorage implements ColumnWindow.Owner {
        private final IoMorselSource home;
        // the rows a payload window reads, offsets from the first row of the window the late filter chose them in
        private final DirectIntList rows = new DirectIntList(0, MemoryTag.NATIVE_TABLE_READER, true);
        private final ColumnWindow window = new ColumnWindow();
        // whether the window reads the columns of the late filter alone
        private boolean isLate;
        // the tracker the reads in flight of the released window keep from its provider until they settle
        private @Nullable MemoryTracker retainedTracker;

        private WindowStorage(IoMorselSource home) {
            this.home = home;
        }

        @Override
        public long getCapacity() {
            return window.getCapacity() + rows.getCapacity() * Integer.BYTES;
        }

        /**
         * Keeps the tracker that charges the storage from returning to its provider while the reads hold the storage,
         * as its owner may close it as the query ends, so that the storage is freed against it once they complete. A
         * tracker that cannot outlive its owner is credited with the bytes of the storage now instead, which the
         * storage then frees without a tracker.
         */
        @Override
        public void onHandOff(ColumnWindow released) {
            // the batches of a window read it once it is ready, when no read of it is in flight
            assert !isShared() : "batches read a window whose reads are in flight";
            if (tracker == null || tracker.tryRetain()) {
                retainedTracker = tracker;
                return;
            }
            released.untrack();
            Unsafe.releaseHeldMemory(rows.getCapacity() * Integer.BYTES, tracker);
            rows.setMemoryTracker(null);
            tracker = null;
        }

        /**
         * Lets go of the reference of the source, which the reads of the released window held, and then of the tracker
         * they kept, once the storage is freed or back with the source.
         */
        @Override
        public void onReadsSettled(ColumnWindow released) {
            final MemoryTracker retained = retainedTracker;
            retainedTracker = null;
            try {
                CairoException.rethrowCleanupFailure(release(null));
            } finally {
                if (retained != null) {
                    // a tracker that batches the charges of a thread learns of the frees of this one before its last
                    // reference may go
                    MemoryTracker.detachResourceMemoryCurrentThread();
                    retained.releaseRetained();
                }
            }
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            return home.storages.recycle(this, failure);
        }

        /**
         * Frees the memory of the window and keeps the storage, empty, for a later one.
         */
        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            try {
                window.close();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            rows.close();
            tracker = null;
            return failure;
        }

        /**
         * Nothing: the empty window keeps nothing of the execution, as it binds the files, tracker and limits of each
         * read anew, see ColumnWindow#of.
         */
        @Override
        @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
            return failure;
        }

        /**
         * The memory of the window and its rows, which the storage keeps as it is.
         */
        @Override
        long getKeptBytes() {
            return getCapacity();
        }

        @Override
        boolean isParkable() {
            return true;
        }

        /**
         * Nothing: the storage keeps the memory of the window as it is, which the next window reads into.
         */
        @Override
        @Nullable Throwable park(@Nullable Throwable failure) {
            return failure;
        }

        private void open(@Nullable MemoryTracker tracker) {
            this.tracker = tracker;
            rows.setMemoryTracker(tracker);
        }
    }
}
