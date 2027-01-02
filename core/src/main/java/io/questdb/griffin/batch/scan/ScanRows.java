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
import io.questdb.griffin.batch.KeptLists;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of one {@link TableScan} that its consumer keeps by frame row id and reads back later: the locators of a
 * sort, the payload of a window, the latest rows of a key, the deferred rows of an index read in key order. The scan
 * records here the frames it reads, see {@link #add}, and the fetches of the consumer read the columns of the rows from
 * those frames; no other object touches the frames. A scan keeps the rows of one consumer, see
 * {@link TableScan#retainRows}, and owns them.
 * <p>
 * Any threads read rows of native frames at once, once the scan ended. The fetches of a consumer that publishes its rows
 * in scan order each decode the Parquet frames of their rows; those of any other consumer share the decoded frames, and
 * take turns. A batch of rows of native frames may point at their pages, and holds the scan's snapshot then.
 */
final class ScanRows implements RetainedRows {
    // the bytes of a row that a copy takes from the columns and puts into the output in the time of a read in no order. The
    // read misses the cache: 80 to 100 ns, of which a core has about ten under way, so 30 cycles, or half of that where the
    // caches are large, and on small pages another access for the address. A byte takes the copy one to two cycles, as it is
    // read, written, and read again
    private static final int RANDOM_READ_BYTES = 16;
    // maximum bytes of a fixed-size sort entry kept alive when Output::WithKeys decodes told keys
    private static final int TOLD_ENTRY_BYTES = 32;
    // the scan column each published column reads, in order, null for every column of the scan
    private final @Nullable IntList columns;
    // one of each fetch for a consumer that publishes in scan order, one alone otherwise
    private final ObjList<DecodedFrames> decodedFrames = new ObjList<>(0);
    // the columns of a decoded frame the scan decodes first, the others decoding as the consumer publishes, or null
    private final @Nullable IntHashSet earlyColumns;
    // the subset of earlyColumns needed when a dictionary filter decides the segment's filter predicate, or null
    private final @Nullable IntHashSet decidedEarlyColumns;
    // the subset of decidedEarlyColumns plus copied narrow columns when isNarrowCopied is true
    private final IntHashSet decidedReadColumns = new IntHashSet();
    private final ObjList<Fetch> fetches = new ObjList<>(0);
    private final PageFrameAddressCache frames = new PageFrameAddressCache();
    private final KeptLists frameLists = new KeptLists() {
        @Override
        protected void clear() {
            frames.clear();
        }

        @Override
        protected void free() {
            frames.close();
        }

        @Override
        protected long getBytes() {
            return frames.getNativeBytes();
        }

        @Override
        protected void setTracker(@Nullable MemoryTracker tracker) {
            frames.setMemoryTracker(tracker);
        }
    };
    // the deferred rows of an index read, which a scan records only over Parquet partitions, see #bind
    private final boolean isIndexRows;
    // whether the consumer publishes its rows in scan order (one fetch per frame, unsynchronized)
    private final boolean isScanOrder;
    // the located scan columns decoded during late fetch when fewer than all scan columns are located
    private final IntHashSet locatedProjection = new IntHashSet();
    // the projection passed to PageFrameMemoryPool for the open execution, or null for every column
    private @Nullable IntHashSet fetchProjection;
    private final RowRetention.Publishing publishing;
    // the columns that the open scan decodes first where the consumer copies its narrow ones
    private final IntHashSet readColumns = new IntHashSet();
    private final TableScan scan;
    // published column indices whose values the consumer decodes from its sort entries rather than locating or copying
    private final @Nullable IntHashSet toldColumns;
    private CairoConfiguration configuration;
    // the frames of the open execution, or null
    private @Nullable PageFrameCursor cursor;
    // the open scan defers all frames (including native frames in mixed tables) through key-ordered row ids
    private boolean isAllIndexRowsDeferred;
    // the consumer copies the narrow columns of the open scan, see copiesNarrow()
    private boolean isNarrowCopied;
    // the open scan reads native partitions alone
    private boolean isNative;
    // the open scan records its frames
    private boolean isRecording;
    // the fetches of the execution return to each other's frames, see revisit()
    private boolean isRevisiting;
    // the consumer decodes told key columns from its sort entries rather than locating them
    private boolean isToldUsed;
    private long maxCachedBytes;
    private @Nullable PlanAnalysis metrics;
    // keeps the native pages that publishes map readable for the batches that outlive the execution
    private @Nullable SnapshotPages nativePages;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code columns}: the scan column each published column reads, in order, null for every column of the scan.
     * {@code earlyColumns}: those that the consumer reads to choose and order its rows. For a consumer that publishes its
     * rows in scan order, a Parquet frame decodes only the published columns, one frame at a time.
     */
    ScanRows(TableScan scan, @Nullable IntList columns, @Nullable IntHashSet earlyColumns, @Nullable IntHashSet decidedEarlyColumns,
             RowRetention.Publishing publishing, boolean isIndexRows, @Nullable IntHashSet toldColumns) {
        assert publishing != RowRetention.Publishing.SCAN_ORDER || columns != null;
        this.scan = scan;
        this.columns = columns;
        this.earlyColumns = earlyColumns;
        this.decidedEarlyColumns = decidedEarlyColumns;
        this.isIndexRows = isIndexRows;
        this.isScanOrder = publishing == RowRetention.Publishing.SCAN_ORDER;
        this.publishing = publishing;
        this.toldColumns = toldColumns;
        final int count = columnCount();
        final int scanColCount = scanColumnCount(count);
        this.isToldUsed = scanColCount > 0 && toldCount(count) == scanColCount;
        if (isScanOrder) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                final int source = columns.getQuick(i);
                if (source >= 0) {
                    locatedProjection.add(source);
                }
            }
            fetchProjection = locatedProjection.size() < scan.getMetadata().getColumnCount() ? locatedProjection : null;
        } else {
            fetchProjection = null;
        }
    }

    @Override
    public void close() {
        Throwable failure = releaseShared(null);
        for (int i = 0, n = fetches.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, fetches.getQuick(i));
        }
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, frameLists));
    }

    /**
     * The columns of a decoded frame that the scan decodes first, as a frame of rows the consumer keeps by locator
     * needs no other column until the consumer publishes them, or null for every column.
     */
    @Override
    public @Nullable IntHashSet getEarlyColumns() {
        return !isRecording ? null : isNarrowCopied ? readColumns : earlyColumns;
    }

    @Nullable IntHashSet getDecidedEarlyColumns() {
        if (!isRecording) {
            return null;
        }
        if (decidedEarlyColumns == null) {
            return getEarlyColumns();
        }
        return isNarrowCopied ? decidedReadColumns : decidedEarlyColumns;
    }

    /**
     * Every pass-through scan column, but over the Parquet frames of an index read, which decodes the rows it selects
     * alone: a publish would decode a frame again. Of rows that leave sorted, the wide ones alone where it pays to copy
     * the others, see {@link #copiesNarrow}. Computed columns ({@code scanColumn(column) < 0}) are never located.
     * Known once the open scan reads its frames.
     */
    @Override
    public boolean isLocated(int column) {
        return scanColumn(column) >= 0 && (isNative || !scan.isIndexed()) && !isTold(column) && !(isNarrowCopied && isNarrow(column));
    }

    /**
     * Whether the open scan reads native partitions alone: a row of a Parquet frame decodes again for each publish.
     */
    @Override
    public boolean isRepublishCheap() {
        return isNative;
    }

    @Override
    public RowFetch newFetch(boolean isAppending, @Nullable ExecutionMemory memory) {
        if (isScanOrder || decodedFrames.size() == 0) {
            decodedFrames.add(new DecodedFrames());
        }
        final Fetch fetch = new Fetch(decodedFrames.getLast(), isAppending, memory);
        fetches.add(fetch);
        if (cursor != null) {
            fetch.open(cursor);
        }
        return fetch;
    }

    /**
     * Binds the consumer's execution once the scan is open: the frames of later publishes come from the pool the
     * execution decodes Parquet frames in, and their native pages carry the owner of the scan's snapshot.
     */
    @Override
    public void open(SqlExecutionContext executionContext) {
        cursor = scan.getPageFrameCursor();
        final TableReaderSnapshot snapshot = cursor instanceof TablePageFrameCursor table ? table.getTableReader().getSharedPartitions() : null;
        nativePages = snapshot != null ? new SnapshotPages(snapshot) : null;
        configuration = executionContext.getCairoEngine().getConfiguration();
        tracker = executionContext.getMemoryTracker();
        metrics = PlanAnalysis.metricsOf(executionContext);
        isRevisiting = false;
        for (int i = 0, n = fetches.size(); i < n; i++) {
            fetches.getQuick(i).open(cursor);
        }
    }

    /**
     * Releases the consumer's execution.
     */
    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        cursor = null;
        for (int i = 0, n = fetches.size(); i < n; i++) {
            failure = fetches.getQuick(i).release(failure);
        }
        failure = releaseShared(failure);
        metrics = null;
        return failure;
    }

    private @Nullable Throwable releaseShared(@Nullable Throwable failure) {
        for (int i = 0, n = decodedFrames.size(); i < n; i++) {
            failure = decodedFrames.getQuick(i).release(failure);
        }
        if (nativePages != null) {
            failure = nativePages.release(failure);
            nativePages = null;
        }
        return failure;
    }

    /**
     * The fetches then decode a Parquet frame whole, for the later ones to read, while the frames kept decoded take at most
     * {@code maxCachedBytes}, rather than decode it again for the rows of each.
     */
    @Override
    public void revisit(long maxCachedBytes) {
        assert !isScanOrder : "rows in scan order return to no frame";
        isRevisiting = maxCachedBytes > 0;
        this.maxCachedBytes = Math.max(maxCachedBytes, 0L);
    }

    /**
     * Records frame {@code frame} of the scan, its {@code serial}-th, for later publishes.
     */
    void add(int serial, PageFrame frame) {
        if (isRecording) {
            synchronized (frames) {
                frames.add(serial, frame);
            }
        }
    }

    /**
     * Starts recording the frames of the scan's execution, which {@code cursor} reads: every frame, or for the rows of
     * an index read the frames of a table with Parquet partitions, see {@link #isIndexRowsDeferred()}.
     */
    void bind(PageFrameCursor cursor, RecordMetadata metadata, SqlExecutionContext executionContext) {
        final MemoryTracker tracker = executionContext.getMemoryTracker();
        isAllIndexRowsDeferred = false;
        isRevisiting = false;
        maxCachedBytes = 0;
        isNative = cursor instanceof TablePageFrameCursor table && !table.getTableReader().hasParquetPartitions();
        final int n = columnCount();
        final int scanColCount = scanColumnCount(n);
        final int toldCount = toldCount(n);
        final boolean isAllTold = scanColCount > 0 && toldCount == scanColCount;
        // Decoding told keys keeps full sort entries alive through emission (Output::WithKeys) instead
        // of releasing them into an 8-byte locator array (Output::Anywhere). Keep it whenever every
        // pass-through column is told (eliminating frame recording and late reads) or on scattered full
        // sorts where late reads cost random cache misses and memory permits.
        isToldUsed = toldCount > 0 && (isAllTold || publishing == RowRetention.Publishing.SORTED && hasRoomForTold(tracker));
        isNarrowCopied = publishing == RowRetention.Publishing.SORTED && copiesNarrow(tracker);
        if (isNarrowCopied) {
            readColumns.clear();
            if (earlyColumns != null) {
                readColumns.addAll(earlyColumns);
            }
            if (decidedEarlyColumns != null) {
                decidedReadColumns.clear();
                decidedReadColumns.addAll(decidedEarlyColumns);
            }
            for (int i = 0; i < n; i++) {
                final int source = scanColumn(i);
                if (source < 0 || isTold(i)) {
                    continue;
                }
                if (isNarrow(i)) {
                    readColumns.add(source);
                    if (decidedEarlyColumns != null) {
                        decidedReadColumns.add(source);
                    }
                }
            }
        }
        boolean hasLocated = false;
        locatedProjection.clear();
        for (int i = 0; i < n; i++) {
            if (isLocated(i)) {
                hasLocated = true;
                locatedProjection.add(scanColumn(i));
            }
        }
        fetchProjection = isIndexRows || locatedProjection.size() >= metadata.getColumnCount() ? null : locatedProjection;
        isRecording = (!isIndexRows || !isNative) && (isIndexRows || hasLocated);
        if (isRecording) {
            frameLists.open(ExecutionMemory.of(executionContext), tracker);
            frames.of(metadata, cursor);
        }
    }

    boolean isAllIndexRowsDeferred() {
        return isAllIndexRowsDeferred;
    }

    /**
     * Whether the open scan is an index read whose rows of decoded frames carry their frame row ids rather than their
     * values, for a fetch that reads them in key order: a read of a table with Parquet partitions.
     */
    boolean isIndexRowsDeferred() {
        return isIndexRows && isRecording;
    }

    void markAllIndexRowsDeferred() {
        isAllIndexRowsDeferred = true;
    }

    /**
     * Whether the frame of the row of frame row id {@code handle} is a native frame.
     */
    boolean isNativeFrame(long handle) {
        synchronized (frames) {
            return frames.getFrameFormat(Rows.toPartitionIndex(handle)) == PartitionFormat.NATIVE;
        }
    }

    /**
     * Whether the open scan records its frames, and its rows carry frame row ids: always, and for the rows of an index
     * read where they are deferred, see {@link #isIndexRowsDeferred()}.
     */
    boolean isRecording() {
        return isRecording;
    }

    /**
     * Drops the frames of the scan's execution once the scan releases it.
     */
    void unbind() {
        isAllIndexRowsDeferred = false;
        isRevisiting = false;
        maxCachedBytes = 0;
        frameLists.release();
    }

    private int columnCount() {
        return columns != null ? columns.size() : scan.getMetadata().getColumnCount();
    }

    /**
     * Whether a consumer that publishes every row once copies the narrow columns, those of up to {@link #RANDOM_READ_BYTES}
     * bytes, rather than have their values read back. A read back costs a random read for each value. A copy costs one for
     * each cache line of the row, which has the locator, too, if a column is located, and the time to copy its bytes. So it
     * pays from two or three columns on, unless the copies take much of the memory that is left.
     */
    private boolean copiesNarrow(@Nullable MemoryTracker tracker) {
        int copied = 0;
        int told = 0;
        int scanColCount = 0;
        long bytes = 0;
        final int columnCount = columnCount();
        for (int i = 0; i < columnCount; i++) {
            if (scanColumn(i) < 0) {
                continue;
            }
            scanColCount++;
            if (isTold(i)) {
                told++;
            } else if (isNarrow(i)) {
                copied++;
                bytes += ColumnType.sizeOf(columnType(i));
            }
        }
        if (copied == 0) {
            return false;
        }
        if (copied + told < scanColCount) {
            bytes += Long.BYTES;
        }
        final long lines = (bytes + Misc.CACHE_LINE_SIZE - 1) / Misc.CACHE_LINE_SIZE;
        if (lines * RANDOM_READ_BYTES + bytes > (long) copied * RANDOM_READ_BYTES) {
            return false;
        }
        final long rows = scan.rowBound();
        final long freeBytes = freeBytes(tracker);
        return freeBytes == Long.MAX_VALUE || rows >= 0 && (bytes == 0 || rows <= freeBytes / 4 / bytes);
    }

    private int columnType(int column) {
        return scan.getMetadata().getColumnType(scanColumn(column));
    }

    /**
     * The bytes that the limits of the query and of the process leave, or {@code Long.MAX_VALUE} without a limit.
     */
    private long freeBytes(@Nullable MemoryTracker tracker) {
        final long limit = Unsafe.getRssMemLimit();
        final long free = limit > 0 ? Math.max(limit - Unsafe.getRssMemUsed(), 0) : Long.MAX_VALUE;
        return tracker != null ? Math.min(Math.max(tracker.getAvailableBytes(), 0), free) : free;
    }

    private boolean hasRoomForTold(@Nullable MemoryTracker tracker) {
        final long freeBytes = freeBytes(tracker);
        if (freeBytes == Long.MAX_VALUE) {
            return true;
        }
        final long rows = scan.rowBound();
        return rows >= 0 && rows <= freeBytes / 4 / TOLD_ENTRY_BYTES;
    }

    private boolean isNarrow(int column) {
        final int source = scanColumn(column);
        if (source < 0) {
            return false;
        }
        final int size = ColumnType.sizeOf(scan.getMetadata().getColumnType(source));
        return size > 0 && size <= RANDOM_READ_BYTES;
    }

    private boolean isTold(int column) {
        return isToldUsed && toldColumns != null && toldColumns.contains(column);
    }

    private int scanColumn(int column) {
        return columns != null ? columns.getQuick(column) : column;
    }

    private int scanColumnCount(int columnCount) {
        if (columns == null) {
            return columnCount;
        }
        int count = 0;
        for (int i = 0; i < columnCount; i++) {
            if (columns.getQuick(i) >= 0) {
                count++;
            }
        }
        return count;
    }

    private int toldCount(int columnCount) {
        if (toldColumns == null || toldColumns.size() == 0) {
            return 0;
        }
        int count = 0;
        for (int i = 0; i < columnCount; i++) {
            if (scanColumn(i) >= 0 && toldColumns.contains(i)) {
                count++;
            }
        }
        return count;
    }

    /**
     * The frames that the fetches decode: those of one fetch of a consumer that publishes in scan order, or of all fetches.
     */
    private final class DecodedFrames {
        private boolean isOpen;
        private @Nullable PageFrameMemoryPool pool;

        private PageFrameMemoryPool open() {
            if (!isOpen) {
                if (pool == null) {
                    pool = new PageFrameMemoryPool(configuration);
                    pool.releaseUnreadFrames();
                }
                pool.setMemoryTracker(tracker);
                pool.of(frames, ParquetDecodeHint.MONOTONIC, fetchProjection);
                if (isScanOrder) {
                    // the rows leave in scan order, so only the current frame needs a decode buffer
                    pool.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC, 0);
                }
                isOpen = true;
            }
            return pool;
        }

        /**
         * Has the pool keep the frames that it decoded for later fetches, as many as leave the other consumers of the query
         * their memory.
         */
        private void keepFrames() {
            final PageFrameMemoryPool pool = open();
            final long freeBytes = tracker != null ? tracker.getBudget().availableAheadBytes() : Long.MAX_VALUE;
            pool.setParquetDecodeHint(ParquetDecodeHint.CYCLIC, freeBytes >= maxCachedBytes ? maxCachedBytes
                    : Math.max(0, Math.min(maxCachedBytes, pool.getCachedNativeBytes() + freeBytes)));
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            if (isOpen) {
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.FETCH_DECODES, pool.getDecodeCount());
                }
                isOpen = false;
            }
            return Misc.freeBestEffort(failure, pool);
        }
    }

    private final class Fetch implements RowFetch, QuietCloseable {
        private final ColumnView column = new ColumnView();
        private final ConvertedColumns converted = new ConvertedColumns();
        private final DecodedFrames decoded;
        // rows of a frame
        private final DirectIntList frameRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        private final FetchedRows rows;
        // rows of a frame to decode
        private final DirectLongList selected = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
        // the frames that are known to lie in mapped pages, from the first one to that before the second
        private int mappedHi;
        private int mappedLo;
        // see #getRowBytes, -1 before the first call of an execution
        private long rowBytes;
        // a frame that is known not to, or -1
        private int unmappedFrame;

        private Fetch(DecodedFrames decoded, boolean isAppending, @Nullable ExecutionMemory memory) {
            this.decoded = decoded;
            rows = new FetchedRows(isAppending, memory);
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeBestEffort(null, converted);
            failure = Misc.freeBestEffort(failure, frameRows);
            failure = Misc.freeBestEffort(failure, selected);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, rows));
        }

        @Override
        public void add(ColumnView ids, long offset, int from, int count) {
            rows.add(ids, offset, from, count);
        }

        @Override
        public void fetch(BatchView output) {
            rows.setOutput(output);
            if (isMapped()) {
                rows.readPages(frames, nativePages);
            } else if (isScanOrder) {
                readFrames();
            } else {
                // the fetches share the decoded frames, and the scan's drivers may still add others
                synchronized (frames) {
                    readFrames();
                }
            }
            rows.end(output);
        }

        @Override
        public long getHeldBytes() {
            return rows.getCapacity() + frameRows.getCapacity() * Integer.BYTES + selected.getCapacity() * Long.BYTES;
        }

        @Override
        public long getListBytes() {
            return isMapped() ? FetchedRows.MAPPED_LIST_BYTES : FetchedRows.LIST_BYTES;
        }

        @Override
        public long getRowBytes() {
            if (rowBytes < 0) {
                synchronized (frames) {
                    rowBytes = rows.getRowBytes(frames);
                }
            }
            return rowBytes;
        }

        @Override
        public boolean isPending() {
            return false;
        }

        @Override
        public void publish(int c, ColumnView column) {
            rows.publish(c, column);
        }

        @Override
        public void reset(BatchView output) {
            rows.resetRows();
            converted.of(rows.getColumnCount(), tracker);
            frameRows.close();
            selected.close();
            final Throwable releaseFailure;
            if (isScanOrder) {
                releaseFailure = decoded.release(null);
            } else {
                synchronized (frames) {
                    releaseFailure = decoded.release(null);
                }
            }
            CairoException.rethrowCleanupFailure(releaseFailure);
            output.setRowCount(0);
        }

        /**
         * Binds the column to the values that {@code memory} has of the {@code index}-th column of the rows: at those of the
         * frame from {@code first} on, or, where that is -1, at {@link #frameRows}.
         */
        private void bind(PageFrameMemory memory, int index, int first) {
            final int source = rows.getSourceColumn(index);
            final int type = rows.getType(index);
            final int sourceType = memory.getSourceColumnType(source);
            final long data = memory.getPageAddress(source);
            final long aux = memory.getAuxPageAddress(source);
            if (sourceType == -1) {
                if (column.ofPage(memory, source, type, memory.getFrameFormat() == PartitionFormat.PARQUET, null)) {
                    if (first >= 0) {
                        column.mapIdentity(first);
                    } else {
                        column.mapIndexed(frameRows.getAddress());
                    }
                }
            } else if ((sourceType < -1 ? aux : data) == 0) {
                column.ofAbsent();
            } else {
                final DirectLongList tops = memory.getColumnTopRows();
                final long top = (long) PageFrameMemory.COLUMN_TOP_ROWS_STRIDE * (memory.getColumnOffset() + source);
                converted.gather(data, aux, index, sourceType, type, tops.get(top), tops.get(top + 1), tops.get(top + 2), frameRows, column);
            }
            rows.bind(index, column);
        }

        /**
         * Whether all rows of the execution lie in mapped pages.
         */
        private boolean isMapped() {
            return isNative && !frames.hasDecodedFrames() && !frames.hasCoveredFrames();
        }

        /**
         * Whether the rows of frame {@code frame} lie in mapped pages.
         */
        private boolean isMapped(int frame) {
            return nativePages != null && frames.getFrameFormat(frame) == PartitionFormat.NATIVE && !frames.isFrameCovered(frame)
                    && !decoded.open().usesCustomDecode(frame);
        }

        /**
         * Whether the rows of the frames from {@code first} to {@code last} all lie in mapped pages. The calls of an execution
         * look at each frame about once.
         */
        private boolean isMapped(int first, int last) {
            if (first < 0) {
                return false;
            }
            if (first <= unmappedFrame && unmappedFrame <= last) {
                return false;
            }
            if (last + 1 < mappedLo || first > mappedHi) {
                mappedLo = mappedHi = first;
            }
            while (mappedLo > first) {
                if (!isMapped(mappedLo - 1)) {
                    unmappedFrame = mappedLo - 1;
                    return false;
                }
                mappedLo--;
            }
            while (mappedHi <= last) {
                if (!isMapped(mappedHi)) {
                    unmappedFrame = mappedHi;
                    return false;
                }
                mappedHi++;
            }
            return true;
        }

        private void open(PageFrameCursor cursor) {
            mappedHi = mappedLo = 0;
            rowBytes = -1;
            unmappedFrame = -1;
            rows.open(tracker, nativePages, isIndexRows);
            final RecordMetadata metadata = scan.getMetadata();
            for (int i = 0, n = columnCount(); i < n; i++) {
                if (isIndexRows || isLocated(i)) {
                    final int source = columns != null ? columns.getQuick(i) : i;
                    final int type = metadata.getColumnType(source);
                    rows.addColumn(i, source, type, ColumnType.isSymbol(type) ? cursor.getSymbolTable(source) : null);
                }
            }
            converted.of(rows.getColumnCount(), tracker);
            frameRows.setMemoryTracker(tracker);
            selected.setMemoryTracker(tracker);
        }

        /**
         * Reads the rows of the {@code index}-th frame of the batch. A frame decodes its rows, or, where these lie close to each
         * other, those between them as well; it decodes whole for fetches that return to it.
         */
        private void readFrame(int index) {
            final int frame = rows.getFrame(index);
            final int placeLo = rows.getPlaceLo(index);
            final int placeHi = rows.getPlaceHi(index);
            final int count = placeHi - placeLo;
            final int rowLo = (int) rows.getRow(placeLo);
            final int rowHi = Math.addExact((int) rows.getRow(placeHi - 1), 1);
            final boolean isRun = rowHi - rowLo == count;
            final boolean isMapped = isMapped(frame);
            final PageFrameMemoryPool pool = decoded.open();
            final PageFrameMemory memory;
            if (isRevisiting || isMapped) {
                memory = pool.navigateTo(frame);
            } else if (rowHi - rowLo <= 2L * count) {
                memory = pool.navigateTo(frame, rowLo, rowHi);
            } else {
                rows.take(placeLo, placeHi, 0, rowHi, selected);
                memory = pool.navigateToRows(frame, selected);
            }
            try {
                if (!isRun || memory.hasColumnTypeCasts()) {
                    rows.take(placeLo, placeHi, 0, rowHi, frameRows);
                }
                for (int i = 0, n = rows.getColumnCount(); i < n; i++) {
                    bind(memory, i, isRun ? rowLo : -1);
                }
                rows.read(placeLo, count, isMapped);
            } finally {
                pool.releaseFrameMemory();
            }
        }

        private void readFrames() {
            if (isMapped(rows.getFirstFrame(), rows.getLastFrame())) {
                rows.readPages(frames, nativePages);
                return;
            }
            if (isRevisiting) {
                decoded.keepFrames();
            }
            rows.begin();
            for (int i = 0, n = rows.getFrameCount(); i < n; i++) {
                readFrame(i);
            }
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            failure = Misc.freeBestEffort(failure, converted);
            failure = Misc.freeBestEffort(failure, frameRows);
            failure = Misc.freeBestEffort(failure, selected);
            try {
                rows.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            return failure;
        }
    }
}
