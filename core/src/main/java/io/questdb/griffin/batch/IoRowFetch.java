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
import io.questdb.cairo.read.ColumnWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the located columns of rows of an {@link IoRetainedRows} back from the column files by their locators, for one
 * publishing thread. A fetch sorts its locators, groups them by partition into windows of selected rows, see
 * {@link ColumnWindow#readRows}, whose reads span the gaps between rows that the bytes of the rows bound, and, once
 * every window holds its rows, gathers each located column into the output in the order of the locators. The reads of
 * several partitions run on the read pool at once; their windows keep the rows of one fetch only, and the caller sizes
 * the fetch.
 * <p>
 * A fetch that waits for an open or a read registers its wait with the task-wait sink in scope and throws, or waits in
 * place without one, see {@link ExplicitReadWait}, and the call again with the same locators continues it. The fetch
 * keeps the partitions it read most recently open for the fetches after it, up to
 * {@link io.questdb.cairo.CairoConfiguration#getBatchReadLocatorOpenPartitions()}, the least recently read closing
 * first. A window released while its reads are in flight belongs to them, which free it as they settle, see
 * {@link ColumnWindow#release}: no thread waits for a read, not even to close or cancel the query.
 */
final class IoRowFetch implements RowFetch, ColumnWindow.Listener, QuietCloseable {
    // reads NULL of any type at every row
    private final ColumnView absent = new ColumnView();
    // the locators of the pending fetch, each followed by its index among them, sorted by locator
    private final DirectLongList pairs = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the partitions the fetch holds, from the least recently read to the most
    private final ObjList<IoPartition> partitions = new ObjList<>();
    // per locator of the pending fetch, the index of its row in the selection of its window
    private final DirectIntList rowSelections = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // per locator of the pending fetch, its window
    private final DirectIntList rowWindows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final IoRetainedRows rows;
    private final ColumnView view = new ColumnView();
    private final ExplicitReadWait wait = new ExplicitReadWait();
    private final ObjList<FetchWindow> windows = new ObjList<>();
    private SqlExecutionContext context;
    // the memory the windows and lists of the fetch held as the last fetch returned
    private long heldBytes;
    // whether a fetch waited, whose call, see pendingLocators, continues it
    private boolean isPending;
    private int maxOpenPartitions;
    private long neededBytes;
    private long partitionOpens;
    private int pendingCount;
    private int pendingLo;
    private long pendingLocators;
    private long publishedRows;
    private long readBytes;
    private @Nullable MemoryTracker tracker;
    // the windows of the pending fetch
    private int windowCount;

    IoRowFetch(IoRetainedRows rows) {
        this.rows = rows;
        absent.ofAbsent();
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        Misc.free(pairs);
        Misc.free(rowSelections);
        Misc.free(rowWindows);
    }

    @Override
    public void fetch(DirectLongList locators, int lo, int count, BatchView output, int column, int mappingSlot) {
        wait.endPending();
        // a caller calls a fetch that waited again with the same rows, see RowFetch#fetch
        assert !isPending || locators.getAddress() == pendingLocators && lo == pendingLo && count == pendingCount : "fetch of other rows while one waits";
        if (!isPending) {
            plan(locators, lo, count);
            isPending = true;
            pendingLocators = locators.getAddress();
            pendingLo = lo;
            pendingCount = count;
        }
        while (true) {
            // an open or a read that completes once the version is observed fires the wait
            wait.observe();
            if (advance()) {
                break;
            }
            wait.await(context);
        }
        gather(output, column, mappingSlot, count);
        publishedRows += count;
        heldBytes = getCapacity();
        CairoException.rethrowCleanupFailure(endFetch(null));
        closeLeastRecentPartitions();
    }

    @Override
    public long getHeldBytes() {
        return heldBytes;
    }

    @Override
    public void onReadsComplete(ColumnWindow window) {
        wake();
    }

    /**
     * Binds the execution of the consumer, once the scan is open.
     */
    void open(SqlExecutionContext executionContext) {
        context = executionContext;
        tracker = executionContext.getMemoryTracker();
        maxOpenPartitions = executionContext.getCairoEngine().getConfiguration().getBatchReadLocatorOpenPartitions();
        pairs.setMemoryTracker(tracker);
        rowSelections.setMemoryTracker(tracker);
        rowWindows.setMemoryTracker(tracker);
        for (int i = 0, n = windows.size(); i < n; i++) {
            windows.getQuick(i).rows.setMemoryTracker(tracker);
        }
        heldBytes = 0;
        neededBytes = 0;
        partitionOpens = 0;
        publishedRows = 0;
        readBytes = 0;
    }

    void readEvidence(ExchangeEvidence sink) {
        sink.addRefetch(readBytes, neededBytes, publishedRows, partitionOpens);
    }

    /**
     * Lets go of the execution: the windows of a fetch that waited, which its reads in flight keep, the partitions the
     * fetch holds, and the memory of its windows; returns the failure, folded onto {@code failure} when it is not null.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            wait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = endFetch(failure);
        for (int i = 0, n = partitions.size(); i < n; i++) {
            try {
                partitions.getQuick(i).release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        partitions.clear();
        for (int i = 0, n = windows.size(); i < n; i++) {
            failure = windows.getQuick(i).free(failure);
        }
        pairs.close();
        rowSelections.close();
        rowWindows.close();
        context = null;
        tracker = null;
        return failure;
    }

    /**
     * Wakes the publishing thread if it waits, from any thread, which then checks whether its opens and reads have
     * completed.
     */
    void wake() {
        wait.wake();
    }

    /**
     * Starts the reads of each window of the pending fetch whose partition has opened, and advances those that read;
     * whether every window holds its rows. Throws what failed an open or a read.
     */
    private boolean advance() {
        boolean isReady = true;
        for (int i = 0; i < windowCount; i++) {
            final FetchWindow window = windows.getQuick(i);
            if (!window.isStarted) {
                if (window.partition.getPendingOpen() != null) {
                    isReady = false;
                    continue;
                }
                window.partition.checkFiles();
                window.start(rows, tracker, this);
            }
            isReady &= window.window.advance();
        }
        return isReady;
    }

    /**
     * The bytes of memory the windows of the fetch and its lists hold, whose buffers stay for the fetches after it.
     */
    private long getCapacity() {
        long capacity = (pairs.getCapacity() << 3) + (rowSelections.getCapacity() + rowWindows.getCapacity()) * Integer.BYTES;
        for (int i = 0, n = windows.size(); i < n; i++) {
            final FetchWindow window = windows.getQuick(i);
            capacity += window.window.getCapacity() + window.rows.getCapacity() * Integer.BYTES;
        }
        return capacity;
    }

    /**
     * Lets go of the partitions the fetch read least recently past those it keeps open.
     */
    private void closeLeastRecentPartitions() {
        while (partitions.size() > maxOpenPartitions) {
            final IoPartition closed = partitions.getQuick(0);
            partitions.remove(0);
            closed.release();
        }
    }

    /**
     * Ends the pending fetch: each window lets go of its reads, see {@link ColumnWindow#release}; one whose reads are
     * in flight belongs to them, and the fetch takes another in its place.
     */
    private @Nullable Throwable endFetch(@Nullable Throwable failure) {
        for (int i = 0; i < windowCount; i++) {
            final FetchWindow window = windows.getQuick(i);
            window.partition = null;
            if (window.isStarted) {
                window.isStarted = false;
                final ColumnWindow columns = window.window;
                // the reads taken back read no bytes
                columns.dropQueuedReads();
                readBytes += columns.getReadBytes();
                neededBytes += columns.getNeededBytes();
                try {
                    if (!columns.release(window)) {
                        final FetchWindow replacement = new FetchWindow();
                        replacement.rows.setMemoryTracker(tracker);
                        windows.setQuick(i, replacement);
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        windowCount = 0;
        isPending = false;
        return failure;
    }

    /**
     * Gathers each located column of the {@code count} rows of the fetch into output column {@code column} on, in the
     * order of the locators, mapping the rows of each run of them that one window holds through the output's index
     * list {@code mappingSlot}.
     */
    private void gather(BatchView output, int column, int mappingSlot, int count) {
        final BatchMapping slots = output.getIntList(mappingSlot);
        for (int c = 0, n = rows.getColumnCount(); c < n; c++) {
            final int located = rows.getLocatedColumn(c);
            if (located < 0) {
                continue;
            }
            final int type = rows.getColumnType(c);
            final SymbolTable symbols = rows.getSymbolTable(c);
            final ColumnBuffer buffer = output.getBuffer(column + c, type);
            buffer.clear();
            for (int lo = 0; lo < count; ) {
                final int windowIndex = rowWindows.get(lo);
                int hi = lo + 1;
                while (hi < count && rowWindows.get(hi) == windowIndex) {
                    hi++;
                }
                final ColumnWindow window = windows.getQuick(windowIndex).window;
                if (window.isAbsent(located)) {
                    buffer.appendColumn(absent, 0, hi - lo);
                } else {
                    view.of(ColumnView.layoutOf(type, false), window.getDataAddress(located), window.getDataSize(located),
                            window.getAuxAddress(located), window.getAuxSize(located), symbols);
                    final long slotAddress = window.getSlotAddress(located);
                    slots.clear();
                    for (int i = lo; i < hi; i++) {
                        slots.add(Unsafe.getInt(slotAddress + (long) rowSelections.get(i) * Integer.BYTES));
                    }
                    view.mapIndexed(slots);
                    buffer.appendColumn(view, 0, hi - lo);
                }
                lo = hi;
            }
            buffer.publish(output.getColumn(column + c), symbols);
        }
    }

    /**
     * Plans the reads of the {@code count} locators of {@code locators} from {@code lo} on: sorts them, takes the
     * partitions of their rows, which start to open, and groups the rows of each partition into windows, each of rows
     * of one piece of the partition that lie on one side of the top of every located column, as the morsels of the
     * scan do, and within an int of rows of the first. A row that repeats reads once.
     */
    private void plan(DirectLongList locators, int lo, int count) {
        // a plan that failed part of the way leaves windows that started nothing
        windowCount = 0;
        pairs.clear();
        pairs.ensureCapacity(2L * count);
        for (int i = 0; i < count; i++) {
            pairs.add(locators.get(lo + i));
            pairs.add(i);
        }
        Vect.sortLongIndexAscInPlace(pairs.getAddress(), count);
        if (count > rowWindows.getCapacity()) {
            rowWindows.setCapacity(count);
            rowSelections.setCapacity(count);
        }
        rowWindows.setPos(count);
        rowSelections.setPos(count);
        for (int i = 0; i < count; ) {
            final long first = pairs.get(2L * i);
            final int partitionIndex = Rows.toPartitionIndex(first);
            final IoPartition partition = takePartition(partitionIndex);
            final long rowLo = Rows.toLocalRowID(first);
            final long rowHi = windowRowHi(partition, rowLo);
            final FetchWindow window = nextWindow(partition, rowLo);
            final DirectIntList selected = window.rows;
            long last = -1;
            for (; i < count; i++) {
                final long locator = pairs.get(2L * i);
                final long row = Rows.toLocalRowID(locator);
                if (Rows.toPartitionIndex(locator) != partitionIndex || row >= rowHi) {
                    break;
                }
                if (row != last) {
                    selected.add((int) (row - rowLo));
                    last = row;
                }
                final int index = (int) pairs.get(2L * i + 1);
                rowWindows.set(index, windowCount - 1);
                rowSelections.set(index, (int) selected.size() - 1);
            }
            window.rowHi = last + 1;
        }
    }

    private FetchWindow nextWindow(IoPartition partition, long rowLo) {
        if (windowCount == windows.size()) {
            final FetchWindow window = new FetchWindow();
            window.rows.setMemoryTracker(tracker);
            windows.add(window);
        }
        final FetchWindow window = windows.getQuick(windowCount++);
        window.partition = partition;
        window.rowLo = rowLo;
        window.rows.clear();
        return window;
    }

    /**
     * The partition {@code partitionIndex}, which the fetch holds from now on, or held already, as the one it read most
     * recently.
     */
    private IoPartition takePartition(int partitionIndex) {
        for (int i = partitions.size() - 1; i >= 0; i--) {
            final IoPartition held = partitions.getQuick(i);
            if (held.getPartitionIndex() == partitionIndex) {
                if (i < partitions.size() - 1) {
                    partitions.remove(i);
                    partitions.add(held);
                }
                return held;
            }
        }
        final IoPartition partition = rows.acquirePartition(partitionIndex);
        partitions.add(partition);
        partitionOpens++;
        return partition;
    }

    /**
     * The row past the last of a window of {@code partition} that starts at row {@code rowLo}: the end of the piece of
     * the row, or the top of a located column above it, whichever comes first, within an int of rows of the first.
     */
    private long windowRowHi(IoPartition partition, long rowLo) {
        final IoTableReader reader = rows.getReader();
        final int piece = reader.findPiece(partition, rowLo);
        long hi = Math.min(reader.getPieceRowHi(partition, piece), rowLo + Integer.MAX_VALUE);
        final long shift = reader.getPieceShift(partition, piece);
        for (int i = 0, n = reader.getColumnCount(); i < n; i++) {
            final long top = partition.getTop(i) - shift;
            if (rowLo < top && top < hi) {
                hi = top;
            }
        }
        return hi;
    }

    /**
     * The window of the rows of one partition that a fetch reads back, and their selection, which the window owns: the
     * reads in flight of a window the fetch let go of keep both until they settle, and then free them.
     */
    private static final class FetchWindow implements ColumnWindow.Owner {
        // the rows the window reads, ascending offsets from rowLo
        private final DirectIntList rows = new DirectIntList(0, MemoryTag.NATIVE_TABLE_READER, true);
        private final ColumnWindow window = new ColumnWindow();
        private boolean isStarted;
        private @Nullable IoPartition partition;
        // the tracker the reads in flight of the released window keep from its provider until they settle
        private @Nullable MemoryTracker retainedTracker;
        private long rowHi;
        private long rowLo;
        private @Nullable MemoryTracker tracker;

        /**
         * Keeps the tracker that charges the window from returning to its provider while the reads hold the window, so
         * that the window is freed against it once they complete; a tracker that cannot outlive its owner is credited
         * with the bytes of the window now instead, which it then frees without a tracker.
         */
        @Override
        public void onHandOff(ColumnWindow released) {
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
         * Frees the window, which the fetch took another in place of, and then lets go of the tracker its reads kept.
         */
        @Override
        public void onReadsSettled(ColumnWindow released) {
            final MemoryTracker retained = retainedTracker;
            retainedTracker = null;
            try {
                CairoException.rethrowCleanupFailure(free(null));
            } finally {
                if (retained != null) {
                    // a tracker that batches the charges of a thread learns of the frees of this one before its last
                    // reference may go
                    MemoryTracker.detachResourceMemoryCurrentThread();
                    retained.releaseRetained();
                }
            }
        }

        private @Nullable Throwable free(@Nullable Throwable failure) {
            try {
                window.close();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            rows.close();
            return failure;
        }

        /**
         * Starts the reads of the located columns of the selected rows, whose gaps the bytes of the rows bound, as the
         * partition has opened.
         */
        private void start(IoRetainedRows retained, @Nullable MemoryTracker tracker, ColumnWindow.Listener listener) {
            this.tracker = tracker;
            isStarted = true;
            window.of(retained.getReader(), retained.getScan().getQueue(), tracker, listener, false, 0, 1, true);
            window.readRows(partition, rowLo, rowHi, null, rows);
        }
    }
}
