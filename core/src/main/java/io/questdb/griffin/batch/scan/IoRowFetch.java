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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.read.ColumnWindow;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the located columns of rows of an {@link IoRetainedRows} back from the files by their locators, for one
 * publishing thread. A fetch lists its rows by their partitions, those of a native partition in windows of selected rows,
 * see {@link ColumnWindow#readRows}, whose reads span the gaps between rows that the bytes of the rows bound, and those of a
 * Parquet one by row group, see {@link IoFetchedRowGroups}. Once it holds the values of every row, they go where the batch
 * has the rows, see {@link FetchedRows#read}. The reads of several partitions run on the read pool at once; their windows
 * keep the rows of one fetch only, and the caller sizes the fetch.
 * <p>
 * A fetch that waits for an open or a read registers its wait with the task-wait sink in scope and throws, or waits in
 * place without one, see {@link ExplicitReadWait}, and the call again continues it. The fetch keeps the partitions it read
 * most recently open for the fetches after it, up to
 * {@link io.questdb.cairo.CairoConfiguration#getBatchReadLocatorOpenPartitions()}, the least recently read closing
 * first. A window released while its reads are in flight belongs to them, which free it as they settle, see
 * {@link ColumnWindow#release}: no thread waits for a read, not even to close or cancel the query.
 */
final class IoRowFetch implements RowFetch, FileWindow.Listener, QuietCloseable {
    // the bytes that the row groups of a fetch take, unless its consumer allows more, see keepRowGroups
    private static final long MAX_ROW_GROUP_BYTES = 64 * 1024 * 1024;
    private static final int PART_DELTA_RUN = 2;
    private static final int PART_NATIVE = 0;
    private static final int PART_PARQUET = 1;
    private final ColumnView column = new ColumnView();
    private final CairoConfiguration configuration;
    private final FetchedRows fetched;
    // what holds the rows of the pending fetch, in the order of their places
    private final IntList partKinds = new IntList();
    private final IntList parts = new IntList();
    // the partitions the fetch holds, from the least recently read to the most
    private final ObjList<IoPartition> partitions = new ObjList<>();
    private final IoFetchedRowGroups rowGroups;
    private final IoRetainedRows rows;
    private final ExplicitReadWait wait = new ExplicitReadWait();
    private final ObjList<FetchWindow> windows = new ObjList<>();
    private SqlExecutionContext context;
    private @Nullable IoDeltaRowFetch deltaFetch;
    // the memory the windows and lists of the fetch held as the last fetch returned
    private long heldBytes;
    private boolean isPending;
    // whether the pending fetch grouped its rows, for which the files of its Parquet partitions have to be open
    private boolean isPlanned;
    private int maxOpenPartitions;
    private @Nullable PlanAnalysis metrics;
    private long readBytes;
    private @Nullable MemoryTracker tracker;
    // the windows of the pending fetch
    private int windowCount;

    IoRowFetch(CairoConfiguration configuration, IoRetainedRows rows, boolean isAppending, @Nullable ExecutionMemory memory) {
        this.configuration = configuration;
        this.rows = rows;
        this.fetched = new FetchedRows(isAppending, memory);
        this.rowGroups = new IoFetchedRowGroups(rows, fetched);
    }

    @Override
    public void add(ColumnView ids, long offset, int from, int count) {
        fetched.add(ids, offset, from, count);
    }

    @Override
    public void close() {
        Throwable failure = releaseResources(null);
        failure = Misc.freeBestEffort(failure, deltaFetch);
        deltaFetch = null;
        failure = Misc.freeBestEffort(failure, fetched);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, rowGroups));
    }

    @Override
    public void fetch(BatchView output) {
        wait.endPending();
        if (!isPending) {
            begin();
            isPending = true;
        }
        while (true) {
            // an open or a read that completes once the version is observed fires the wait
            wait.observe();
            if (advance()) {
                break;
            }
            wait.await(context);
        }
        fetched.setOutput(output);
        gather();
        fetched.end(output);
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.REFETCHED_ROWS, output.getRowCount());
        }
        heldBytes = getCapacity();
        CairoException.rethrowCleanupFailure(closeLeastRecentPartitions(endFetch(null)));
    }

    /**
     * Without the row groups the fetch keeps, whose memory does not follow from the rows of a batch.
     */
    @Override
    public long getHeldBytes() {
        return heldBytes;
    }

    @Override
    public long getListBytes() {
        return FetchedRows.LIST_BYTES;
    }

    /**
     * Without mapped pages: each batch has copies, whose bytes tell those of the next one.
     */
    @Override
    public long getRowBytes() {
        return 0;
    }

    @Override
    public boolean isPending() {
        return isPending;
    }

    @Override
    public void onReadsComplete(FileWindow window) {
        wake();
    }

    @Override
    public void publish(int c, ColumnView column) {
        fetched.publish(c, column);
    }

    /**
     * Lets the fetches of the execution keep the row groups they read up to {@code maxBytes}, if that is more than they do.
     */
    void keepRowGroups(long maxBytes) {
        rowGroups.setMaxBytes(Math.max(maxBytes, rowGroupBytes()));
    }

    /**
     * Binds the execution of the consumer, once the scan is open.
     */
    void open(SqlExecutionContext executionContext) {
        context = executionContext;
        metrics = PlanAnalysis.metricsOf(executionContext);
        tracker = executionContext.getMemoryTracker();
        maxOpenPartitions = executionContext.getCairoEngine().getConfiguration().getBatchReadLocatorOpenPartitions();
        fetched.open(tracker, null, false);
        for (int i = 0, n = rows.getColumnCount(); i < n; i++) {
            final int located = rows.getLocatedColumn(i);
            if (located >= 0) {
                fetched.addColumn(i, located, rows.getColumnType(i), rows.getSymbolTable(i));
            }
        }
        for (int i = 0, n = windows.size(); i < n; i++) {
            windows.getQuick(i).open(tracker);
        }
        rowGroups.open(tracker, metrics);
        rowGroups.setMaxBytes(rowGroupBytes());
        if (rows.getScan().getTableReader().getTxFile().hasDeltaState()) {
            if (deltaFetch == null) {
                deltaFetch = new IoDeltaRowFetch(configuration, rows, fetched, this::wake);
            }
            deltaFetch.open(tracker, metrics);
        }
        heldBytes = 0;
        readBytes = 0;
    }

    long getReadBytes() {
        return readBytes + rowGroups.getReadBytes() + (deltaFetch != null ? deltaFetch.getReadBytes() : 0);
    }

    /**
     * Lets go of the execution: the windows of a fetch that waited, which its reads in flight keep, the partitions the
     * fetch holds, and the memory of its windows; returns the failure, folded onto {@code failure} when it is not null.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseResources(failure);
        try {
            fetched.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    private @Nullable Throwable releaseResources(@Nullable Throwable failure) {
        try {
            wait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = rowGroups.release(endFetch(failure));
        if (deltaFetch != null) {
            failure = deltaFetch.release(failure);
        }
        for (int i = 0, n = partitions.size(); i < n; i++) {
            try {
                partitions.getQuick(i).release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        partitions.clear();
        for (int i = 0, n = windows.size(); i < n; i++) {
            failure = windows.getQuick(i).clear(failure);
        }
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
        if (!isPlanned) {
            for (int i = 0, n = partitions.size(); i < n; i++) {
                final IoPartition partition = partitions.getQuick(i);
                if ((partition.isParquet() || partition.isPendingDelta() || partition.isDelta()) && partition.getPendingOpen() != null) {
                    return false;
                }
            }
            plan();
            isPlanned = true;
        }
        boolean isReady = rowGroups.advance(this);
        if (deltaFetch != null) {
            isReady &= deltaFetch.advance();
        }
        for (int i = 0; i < windowCount; i++) {
            final FetchWindow window = windows.getQuick(i);
            if (!window.isStarted) {
                if (window.partition.getPendingOpen() != null) {
                    isReady = false;
                    continue;
                }
                window.partition.checkFiles();
                window.start(rows, this);
            }
            isReady &= window.window.advance();
        }
        return isReady;
    }

    /**
     * Lists the rows by their partitions, and takes these, which start to open.
     */
    private void begin() {
        fetched.begin();
        for (int i = 0, n = fetched.getFrameCount(); i < n; i++) {
            takePartition(fetched.getFrame(i));
        }
    }

    /**
     * Lets go of the partitions the fetch read least recently past those it keeps open.
     */
    private @Nullable Throwable closeLeastRecentPartitions(@Nullable Throwable failure) {
        while (partitions.size() > maxOpenPartitions) {
            final IoPartition closed = partitions.getQuick(0);
            partitions.remove(0);
            if (closed.isParquet()) {
                failure = rowGroups.forget(closed, failure);
            }
            try {
                closed.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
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
                final long read = columns.getReadBytes();
                readBytes += read;
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.REFETCH_BYTES, read);
                    metrics.addMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES, columns.getNeededBytes());
                }
                try {
                    if (!columns.release(window)) {
                        windows.setQuick(i, new FetchWindow(tracker));
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        parts.clear();
        partKinds.clear();
        windowCount = 0;
        isPending = false;
        isPlanned = false;
        if (deltaFetch != null) {
            failure = deltaFetch.endFetch(failure);
        }
        return rowGroups.endFetch(failure);
    }

    /**
     * Has the batch take the values of every row from the windows, row groups, and delta run fetches
     * that hold them, which stay until all did.
     */
    private void gather() {
        int place = 0;
        for (int i = 0, n = parts.size(); i < n; i++) {
            final int part = parts.getQuick(i);
            place += switch (partKinds.getQuick(i)) {
                case PART_PARQUET -> rowGroups.read(part, place);
                case PART_DELTA_RUN -> deltaFetch.read(part, place);
                default -> readWindow(windows.getQuick(part), place);
            };
        }
    }

    /**
     * The bytes of memory the windows of the fetch and the lists of its rows hold, whose buffers stay for the fetches after
     * it.
     */
    private long getCapacity() {
        long capacity = fetched.getCapacity();
        for (int i = 0, n = windows.size(); i < n; i++) {
            capacity += windows.getQuick(i).getCapacity();
        }
        return capacity;
    }

    private FetchWindow nextWindow(IoPartition partition, long rowLo) {
        if (windowCount == windows.size()) {
            windows.add(new FetchWindow(tracker));
        }
        parts.add(windowCount);
        partKinds.add(PART_NATIVE);
        final FetchWindow window = windows.getQuick(windowCount++);
        window.partition = partition;
        window.rowLo = rowLo;
        return window;
    }

    private int findRunLocatorSplit(int placeLo, int placeHi) {
        int lo = placeLo;
        int hi = placeHi;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (DeltaLocators.isRunLocator(fetched.getRow(mid))) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        return lo;
    }

    /**
     * Plans the reads of the rows of the fetch: groups those of each native partition into windows, each of rows of one piece
     * of the partition that lie on one side of the top of every located column, as the morsels of the scan do, and within an
     * int of rows of the first, those of a Parquet partition by row group, and Delta Run locators into {@link IoDeltaRowFetch}.
     */
    private void plan() {
        for (int i = 0, n = fetched.getFrameCount(); i < n; i++) {
            final IoPartition partition = takePartition(fetched.getFrame(i));
            int place = fetched.getPlaceLo(i);
            final int placeHi = fetched.getPlaceHi(i);
            if (partition.isDelta()) {
                partition.checkFiles();
                final int runSplit = findRunLocatorSplit(place, placeHi);
                if (place < runSplit) {
                    if (partition.isParquet()) {
                        planRowGroups(partition, place, runSplit);
                    } else {
                        while (place < runSplit) {
                            final long rowLo = fetched.getRow(place);
                            final FetchWindow window = nextWindow(partition, rowLo);
                            place += fetched.take(place, runSplit, rowLo, windowRowHi(partition, rowLo), window.rows);
                            window.rowHi = fetched.getRow(place - 1) + 1;
                        }
                    }
                }
                if (runSplit < placeHi) {
                    assert deltaFetch != null;
                    final int taken = deltaFetch.take(partition.getDeltaState(), runSplit, placeHi);
                    parts.add(taken);
                    partKinds.add(PART_DELTA_RUN);
                }
                continue;
            }
            if (partition.isParquet()) {
                planRowGroups(partition, place, placeHi);
                continue;
            }
            while (place < placeHi) {
                final long rowLo = fetched.getRow(place);
                final FetchWindow window = nextWindow(partition, rowLo);
                place += fetched.take(place, placeHi, rowLo, windowRowHi(partition, rowLo), window.rows);
                window.rowHi = fetched.getRow(place - 1) + 1;
            }
        }
    }

    /**
     * Groups the rows from {@code place} on, which are those of the Parquet {@code partition} up to {@code placeHi}, by row
     * group.
     */
    private void planRowGroups(IoPartition partition, int place, int placeHi) {
        partition.checkFiles();
        final ParquetMetaFileReader metadata = partition.getParquetFile().getMetadata();
        int rowGroup = -1;
        long rowGroupLo = 0;
        long rowGroupHi = 0;
        while (place < placeHi) {
            final long row = fetched.getRow(place);
            while (row >= rowGroupHi) {
                rowGroupLo = rowGroupHi;
                rowGroupHi += metadata.getRowGroupSize(++rowGroup);
            }
            final int taken = rowGroups.take(partition, rowGroup, rowGroupLo, (int) (rowGroupHi - rowGroupLo));
            parts.add(taken);
            partKinds.add(PART_PARQUET);
            place += rowGroups.select(taken, place, placeHi);
        }
    }

    private int readWindow(FetchWindow window, int place) {
        final ColumnWindow values = window.window;
        for (int i = 0, n = fetched.getColumnCount(); i < n; i++) {
            final int located = fetched.getSourceColumn(i);
            if (values.isAbsent(located)) {
                column.ofAbsent();
            } else {
                column.of(ColumnView.layoutOf(fetched.getType(i), false), values.getDataAddress(located), values.getDataSize(located),
                        values.getAuxAddress(located), values.getAuxSize(located), null);
                column.mapIndexed(values.getSlotAddress(located));
            }
            fetched.bind(i, column);
        }
        final int count = (int) window.rows.size();
        fetched.read(place, count, true);
        return count;
    }

    private long rowGroupBytes() {
        final long share = tracker != null ? tracker.getBudget().getBatchShare() : 0;
        return share > 0 ? Math.min(share, MAX_ROW_GROUP_BYTES) : MAX_ROW_GROUP_BYTES;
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
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.REFETCH_PARTITION_OPENS, 1);
        }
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
     * The window of the rows of one partition that a fetch reads back, and their selection, which the fetch keeps for
     * its next window, or frees with the reference it holds: the reads in flight of a window the fetch let go of take
     * the reference over.
     */
    private static final class FetchWindow extends ReadStorage<ColumnWindow> {
        private boolean isStarted;
        private @Nullable IoPartition partition;
        // the rows of the partition the window spans, whose ascending offsets from the first the selection holds
        private long rowHi;
        private long rowLo;

        private FetchWindow(@Nullable MemoryTracker tracker) {
            super(new ColumnWindow());
            open(tracker);
            acquire();
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            return clear(failure);
        }

        /**
         * Starts the reads of the located columns of the selected rows, whose gaps the bytes of the rows bound, as the
         * partition has opened.
         */
        private void start(IoRetainedRows retained, FileWindow.Listener listener) {
            isStarted = true;
            window.of(retained.getReader(), retained.getScan().getQueue(), tracker, listener, false, 0, 1, true);
            window.readRows(partition, rowLo, rowHi, null, rows);
        }
    }
}
