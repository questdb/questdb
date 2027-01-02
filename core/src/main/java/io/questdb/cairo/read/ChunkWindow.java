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

package io.questdb.cairo.read;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The bytes of column chunks of one row group of a Parquet partition, read as the decodes of the rows need them. The
 * window has a place in memory for each byte of its chunks, and the decoder takes a chunk from there as it takes one
 * from a mapping of the file: nothing copies the pages, and a decoded value may point into them. The decoder tells
 * which bytes it lacks, see {@link io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder#listMissing}, and
 * {@link #readMissing()} reads those and records them, so that the window reads no byte twice, however many decodes, of
 * whatever rows and columns, take it.
 * <p>
 * The owner calls {@link #advance()} until the reads it started have completed, lists the bytes that are missing, and
 * starts over until none is: the header of a page tells where the page after it lies, so a decode may need several
 * rounds. The reads of a round span gaps between the bytes that are missing as {@link ExtentPlan} tells, but never bytes
 * read before.
 */
public final class ChunkWindow extends FileWindow {
    // what native code reads of the window and tells it, a long each, see FileExtents in column_chunk.rs
    private static final int HEADER_EXTENTS = 0;
    private static final int HEADER_EXTENT_COUNT = 1;
    private static final int HEADER_READS = 2;
    private static final int HEADER_READ_COUNT = 3;
    private static final int HEADER_GAP_BYTES = 4;
    private static final int HEADER_MISSING = 5;
    private static final int HEADER_MISSING_COUNT = 6;
    private static final int HEADER_IS_REFERENCED = 7;
    private static final int HEADER_LONGS = 8;
    // the initial capacity of the lists of ranges and extents
    private static final int LIST_LONGS = 32;
    // a read of more bytes splits, so that several threads of the pool read them at once
    private static final long MAX_READ_BYTES = 4 * 1024 * 1024;
    // the reads of a round in flight: per read, the end of the bytes it has to return
    private final LongList dueHis = new LongList();
    // per extent, the bytes of the file it holds and its address: chunks that lie near each other share one, so two never
    // hold the same aligned block of the file
    private final DirectLongList extents = new DirectLongList(LIST_LONGS, MemoryTag.NATIVE_TABLE_READER, true);
    private final ObjList<FileRead> fileReads = new ObjList<>();
    private final DirectLongList header = new DirectLongList(HEADER_LONGS, MemoryTag.NATIVE_TABLE_READER, true);
    private final IntHashSet lastOpenedColumns = new IntHashSet();
    private final ReadMemory memory = new ReadMemory(null);
    private final ExtentPlan plan = new ExtentPlan();
    // columns read speculatively by readColumns(), counted in neededBytes only if requested for decode
    private final IntHashSet prefetchedColumns = new IntHashSet();
    private final NativeRanges ranges = new NativeRanges();
    private long gapBytes;
    private long lastOpenFileId;
    private long neededBytes;
    // the bytes of the file read so far, as ascending ranges apart from each other
    private DirectLongList readRanges = new DirectLongList(LIST_LONGS, MemoryTag.NATIVE_TABLE_READER, true);
    private int rowGroup;
    private @Nullable ChunkSource source;
    // takes the next read ranges, and the ranges of the chunks as the window opens
    private DirectLongList spareRanges = new DirectLongList(LIST_LONGS, MemoryTag.NATIVE_TABLE_READER, true);

    /**
     * Whether the reads that {@link #readMissing()} started, if any, have completed. Call it on the window's thread; it
     * throws when a read failed.
     */
    public boolean advance() {
        if (dueHis.size() == 0) {
            return true;
        }
        if (!reads.isComplete()) {
            return false;
        }
        try {
            recordReads();
        } finally {
            dueHis.clear();
        }
        return true;
    }

    @Override
    public void close() {
        assert reads.isIdle() : "window still reads";
        dueHis.clear();
        prefetchedColumns.clear();
        lastOpenedColumns.clear();
        lastOpenFileId = 0;
        memory.free();
        extents.close();
        header.close();
        readRanges.close();
        spareRanges.close();
        partition = null;
        source = null;
    }

    @Override
    @Nullable ReadFileRef getFileRef() {
        return source;
    }

    /**
     * Returns the total bytes of speculatively prefetched columns that have been requested by a data decode but not
     * yet moved into {@link #getNeededBytes()}, without mutating {@code prefetchedColumns}.
     */
    public long getRequestedPrefetchBytes(IntHashSet requestedColumns) {
        if (source == null || prefetchedColumns.size() == 0) {
            return 0;
        }
        long bytes = 0;
        for (int i = 0, n = prefetchedColumns.size(); i < n; i++) {
            final int column = prefetchedColumns.get(i);
            if (requestedColumns.contains(column)) {
                bytes += source.getChunkSize(rowGroup, column);
            }
        }
        return bytes;
    }

    /**
     * Counts into {@link #getNeededBytes()} only the speculatively prefetched columns that a decode or filter
     * actually requested, then clears the prefetched set so each column is counted at most once.
     */
    public void accountRequestedPrefetch(IntHashSet requestedColumns) {
        neededBytes += getRequestedPrefetchBytes(requestedColumns);
        prefetchedColumns.clear();
    }

    /**
     * Detaches the file/partition reference when the owning storage is parked warm so it does not pin a closed
     * {@link ParquetMetaFileReader}, {@link IoPartition}, or {@link IoParquetFile}.
     */
    public void detachPartition() {
        prefetchedColumns.clear();
        lastOpenedColumns.clear();
        lastOpenFileId = 0;
        partition = null;
        source = null;
    }

    @Override
    public void dropQueuedReads() {
        for (int i = 0, n = dueHis.size(); i < n; i++) {
            final FileRead read = fileReads.getQuick(i);
            reads.cancel(read, read.getLength());
        }
        dueHis.clear();
    }

    @Override
    public long getCapacity() {
        return memory.getCapacity() + getListBytes();
    }

    /**
     * What a decoder reads the chunks through, see
     * {@link io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder#ofExtents}, from {@link #of} on: it stays at
     * the address until the window closes.
     */
    public long getExtentsAddress() {
        return header.getAddress();
    }

    @Override
    public long getNeededBytes() {
        return neededBytes;
    }

    public int getRowGroup() {
        return rowGroup;
    }

    /**
     * Whether a decode since the last {@link #resetReferenced()} left values that point into the memory of the window.
     */
    public boolean isReferenced() {
        return header.get(HEADER_IS_REFERENCED) != 0;
    }

    /**
     * Binds the window to the partitions of {@code reader}, read through {@code queue} into memory that {@code tracker}
     * charges; {@code listener} learns when the reads of a round complete.
     */
    public void of(IoTableReader reader, FileReadQueue queue, @Nullable MemoryTracker tracker, Listener listener) {
        of(reader.getGapBytes(), queue, tracker, listener);
    }

    /**
     * Binds the window to explicit Parquet chunk reads coalescing gaps up to {@code gapBytes}, read through
     * {@code queue} into memory that {@code tracker} charges; {@code listener} learns when the reads of a round complete.
     */
    public void of(long gapBytes, FileReadQueue queue, @Nullable MemoryTracker tracker, Listener listener) {
        reads.of(queue, listener);
        if (this.tracker != tracker) {
            close();
            setMemoryTracker(tracker);
        }
        this.gapBytes = gapBytes;
        extents.reopen();
        readRanges.reopen();
        spareRanges.reopen();
        header.reopen();
        header.setPos(HEADER_LONGS);
        header.zero();
    }

    /**
     * Makes the window hold the chunks of the {@code columns}, indexes in the file, of row group {@code rowGroup} of
     * {@code partition}, whose files are open, and no byte of them yet. No read of the window may be in flight, and
     * nothing may read what it held before.
     */
    public void open(IoPartition partition, int rowGroup, IntHashSet columns) {
        this.partition = null;
        openSource(partition, rowGroup, columns);
        this.partition = partition;
    }

    /**
     * Makes the window hold the chunks of the {@code columns}, indexes in the file, of row group {@code rowGroup} of
     * external Parquet file {@code file}, which is open, and no byte of them yet.
     */
    public void open(IoParquetFile file, int rowGroup, IntHashSet columns) {
        this.partition = null;
        openSource(file, rowGroup, columns);
    }

    private void openSource(ChunkSource source, int rowGroup, IntHashSet columns) {
        assert reads.isSettled() && dueHis.size() == 0 : "window still reads";
        final long openId = source.getOpenId();
        if (this.source != null && openId != 0 && lastOpenFileId == openId && this.rowGroup == rowGroup
                && coversColumns(columns)) {
            this.source = source;
            neededBytes = 0;
            prefetchedColumns.clear();
            reads.resetReadBytes();
            header.set(HEADER_EXTENTS, extents.getAddress());
            header.set(HEADER_EXTENT_COUNT, extents.size() / NativeRanges.EXTENT_LONGS);
            header.set(HEADER_READS, readRanges.getAddress());
            header.set(HEADER_READ_COUNT, readRanges.size() / 2);
            header.set(HEADER_GAP_BYTES, gapBytes);
            header.set(HEADER_IS_REFERENCED, 0);
            header.set(HEADER_MISSING_COUNT, 0);
            return;
        }
        this.source = null;
        lastOpenFileId = 0;
        lastOpenedColumns.clear();
        neededBytes = 0;
        prefetchedColumns.clear();
        reads.resetReadBytes();
        readRanges.clear();
        extents.clear();
        header.zero();
        planExtents(source, rowGroup, columns);
        this.source = source;
        this.rowGroup = rowGroup;
        lastOpenFileId = openId;
        lastOpenedColumns.addAll(columns);
        header.set(HEADER_EXTENTS, extents.getAddress());
        header.set(HEADER_EXTENT_COUNT, extents.size() / NativeRanges.EXTENT_LONGS);
        header.set(HEADER_GAP_BYTES, gapBytes);
    }

    private boolean coversColumns(IntHashSet columns) {
        if (columns.size() > lastOpenedColumns.size()) {
            return false;
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (!lastOpenedColumns.contains(columns.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Sets {@code target} to the columns among {@code fileColumns} whose entire non-empty chunk in this row group
     * has been read into the window, and returns whether every column in {@code fileColumns} is covered.
     */
    public boolean listFullyReadColumns(IntHashSet fileColumns, IntHashSet target) {
        target.clear();
        if (source == null || readRanges.size() == 0) {
            return false;
        }
        boolean allRead = true;
        for (int i = 0, n = fileColumns.size(); i < n; i++) {
            final int column = fileColumns.get(i);
            final long lo = source.getChunkOffset(rowGroup, column);
            final long size = source.getChunkSize(rowGroup, column);
            if (size == 0) {
                continue;
            }
            if (isRangeRead(lo, lo + size)) {
                target.add(column);
            } else {
                allRead = false;
            }
        }
        return allRead && target.size() > 0;
    }

    /**
     * Starts to read the full chunks of {@code columns}, a subset of those {@link #open} laid out, before any other
     * read of the window. Used to overlap reads of the next row group with decoding the current one.
     */
    public void readColumns(IntHashSet columns) {
        assert dueHis.size() == 0 && readRanges.size() == 0 : "window already read";
        final int count = columns.size();
        if (count == 0) {
            return;
        }
        assert source != null;
        spareRanges.clear();
        int rangeCount = 0;
        for (int i = 0; i < count; i++) {
            final int column = columns.get(i);
            final long lo = source.getChunkOffset(rowGroup, column);
            final long size = source.getChunkSize(rowGroup, column);
            if (size > 0) {
                prefetchedColumns.add(column);
                spareRanges.add(lo);
                spareRanges.add(lo + size);
                rangeCount++;
            }
        }
        if (rangeCount == 0) {
            return;
        }
        Vect.sortLongIndexAscInPlace(spareRanges.getAddress(), rangeCount);
        final long alignment = source.getReadAlignment();
        final long gapBytes = this.gapBytes;
        reads.beginPhase();
        boolean isSubmitted = false;
        try {
            int extent = 0;
            for (int first = 0; first < rangeCount; ) {
                ranges.of(spareRanges.getAddress(), rangeCount);
                final long lo = ranges.lo(first);
                while (true) {
                    assert (long) extent * NativeRanges.EXTENT_LONGS < extents.size() : "chunk range outside extents";
                    if (extents.get((long) extent * NativeRanges.EXTENT_LONGS + 1) > lo) {
                        break;
                    }
                    extent++;
                }
                final long extentHi = extents.get((long) extent * NativeRanges.EXTENT_LONGS + 1);
                long prevAlignedHi = (ranges.hi(first) + alignment - 1) & -alignment;
                int next = first + 1;
                while (next < rangeCount && ranges.lo(next) < extentHi) {
                    final long nextAlignedLo = ranges.lo(next) & -alignment;
                    if (nextAlignedLo - prevAlignedHi > gapBytes) {
                        break;
                    }
                    prevAlignedHi = Math.max(prevAlignedHi, (ranges.hi(next) + alignment - 1) & -alignment);
                    next++;
                }
                plan.of(ranges.of(spareRanges.getAddress() + (long) first * NativeRanges.RANGE_BYTES, next - first), alignment, gapBytes);
                submit(extents.get((long) extent * NativeRanges.EXTENT_LONGS + 2) - extents.get((long) extent * NativeRanges.EXTENT_LONGS));
                first = next;
            }
            isSubmitted = true;
            reads.endPhaseStart();
        } finally {
            if (!isSubmitted) {
                dueHis.clear();
                reads.abortPhaseStart();
            }
        }
    }

    /**
     * Starts to read the bytes that the last call of the decoder found missing, and returns whether there are any: the
     * caller then waits for {@link #advance()} and calls the decoder again.
     */
    public boolean readMissing() {
        assert dueHis.size() == 0 : "window still reads";
        final int count = (int) header.get(HEADER_MISSING_COUNT);
        if (count == 0) {
            return false;
        }
        header.set(HEADER_MISSING_COUNT, 0);
        final long missing = header.get(HEADER_MISSING);
        assert source != null;
        final long alignment = source.getReadAlignment();
        reads.beginPhase();
        boolean isSubmitted = false;
        try {
            int extent = 0;
            int read = 0;
            for (int first = 0; first < count; ) {
                // the ranges of one extent that no byte read before lies between
                ranges.of(missing, count);
                final long lo = ranges.lo(first);
                while (true) {
                    assert (long) extent * NativeRanges.EXTENT_LONGS < extents.size() : "missing range outside extents";
                    if (extents.get((long) extent * NativeRanges.EXTENT_LONGS + 1) > lo) {
                        break;
                    }
                    extent++;
                }
                while (read < readRanges.size() && readRanges.get(read) < lo) {
                    read += 2;
                }
                final long extentHi = extents.get((long) extent * NativeRanges.EXTENT_LONGS + 1);
                final long hi = read < readRanges.size() ? Math.min(readRanges.get(read), extentHi) : extentHi;
                int next = first + 1;
                while (next < count && ranges.lo(next) < hi) {
                    next++;
                }
                plan.of(ranges.of(missing + (long) first * NativeRanges.RANGE_BYTES, next - first), alignment, gapBytes);
                neededBytes += plan.getNeededBytes();
                submit(extents.get((long) extent * NativeRanges.EXTENT_LONGS + 2) - extents.get((long) extent * NativeRanges.EXTENT_LONGS));
                first = next;
            }
            isSubmitted = true;
            reads.endPhaseStart();
        } finally {
            if (!isSubmitted) {
                dueHis.clear();
                reads.abortPhaseStart();
            }
        }
        return true;
    }

    /**
     * Has {@link #isReferenced()} tell from now on.
     */
    public void resetReferenced() {
        header.set(HEADER_IS_REFERENCED, 0);
    }

    /**
     * Makes {@code listener} learn when the reads of the current or later rounds complete, as the window goes to
     * another thread. Safe even while prefetched reads are still in flight.
     */
    public void setListener(Listener listener) {
        reads.setListener(listener);
    }

    @Override
    public void untrack() {
        if (tracker != null) {
            Unsafe.releaseHeldMemory(getListBytes(), tracker);
            memory.untrack();
            tracker = null;
            extents.setMemoryTracker(null);
            header.setMemoryTracker(null);
            readRanges.setMemoryTracker(null);
            spareRanges.setMemoryTracker(null);
        }
    }

    private static void addJoined(DirectLongList target, long lo, long hi) {
        final long last = target.size() - 1;
        if (last > 0 && target.get(last) >= lo) {
            target.set(last, Math.max(target.get(last), hi));
        } else {
            target.add(lo);
            target.add(hi);
        }
    }

    private long getListBytes() {
        return (extents.getCapacity() + header.getCapacity() + readRanges.getCapacity() + spareRanges.getCapacity()) * Long.BYTES;
    }

    private boolean isRangeRead(long lo, long hi) {
        long left = 0;
        long right = (readRanges.size() >>> 1) - 1;
        while (left <= right) {
            final long mid = (left + right) >>> 1;
            final long rLo = readRanges.get(mid << 1);
            final long rHi = readRanges.get((mid << 1) + 1);
            if (lo < rLo) {
                right = mid - 1;
            } else if (lo >= rHi) {
                left = mid + 1;
            } else {
                return hi <= rHi;
            }
        }
        return false;
    }

    private CairoException invalidChunk(ChunkSource source, int rowGroup, int column, long lo, long size) {
        final CairoException ex = CairoException.critical(0).put(source.invalidChunkPrefix());
        source.appendErrorDetails(ex);
        return ex.put(", rowGroup=").put(rowGroup)
                .put(", column=").put(column)
                .put(", offset=").put(lo)
                .put(", size=").put(size)
                .put(']');
    }

    /**
     * Gives the chunks their place in memory, those that lie near each other in one extent.
     */
    private void planExtents(ChunkSource source, int rowGroup, IntHashSet columns) {
        final long fileSize = source.getFileSize();
        spareRanges.clear();
        int count = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int column = columns.get(i);
            final long lo = source.getChunkOffset(rowGroup, column);
            final long size = source.getChunkSize(rowGroup, column);
            if (lo < 0 || size < 0 || lo > fileSize - size) {
                throw invalidChunk(source, rowGroup, column, lo, size);
            }
            if (size == 0) {
                continue;
            }
            spareRanges.add(lo);
            spareRanges.add(lo + size);
            count++;
        }
        final long alignment = source.getReadAlignment();
        if (count == 0) {
            memory.allocate(0, alignment);
            extents.clear();
            return;
        }
        Vect.sortLongIndexAscInPlace(spareRanges.getAddress(), count);
        plan.of(ranges.of(spareRanges.getAddress(), count), alignment, gapBytes);
        memory.allocate(plan.getReadBytes(), alignment);
        extents.clear();
        long address = memory.getAddress();
        for (int i = 0, n = plan.getExtentCount(); i < n; i++) {
            final long lo = plan.getAlignedLo(i);
            final long hi = plan.getAlignedHi(i);
            extents.add(lo);
            extents.add(hi);
            extents.add(address);
            address += hi - lo;
        }
    }

    private CairoException readFailure(FileRead read, long dueHi) {
        final long result = read.getResult();
        final CairoException ex = CairoException.critical(result < 0 ? read.getErrno() : 0).put("could not read parquet file [");
        assert source != null;
        source.appendErrorDetails(ex);
        return ex.put(", rowGroup=").put(rowGroup)
                .put(", offset=").put(read.getOffset())
                .put(", size=").put(dueHi - read.getOffset())
                .put(", read=").put(result)
                .put(']');
    }

    /**
     * Adds what the reads of the round returned to the bytes read so far.
     */
    private void recordReads() {
        spareRanges.clear();
        long next = 0;
        final long size = readRanges.size();
        assert source != null;
        final long fileSize = source.getFileSize();
        for (int i = 0, n = dueHis.size(); i < n; i++) {
            final FileRead read = fileReads.getQuick(i);
            final long lo = read.getOffset();
            final long result = read.getResult();
            final long hi = lo + result;
            final long expectedHi = Math.max(dueHis.getQuick(i), Math.min(lo + read.getLength(), fileSize));
            if (result < 0 || hi < expectedHi) {
                throw readFailure(read, expectedHi);
            }
            for (; next < size && readRanges.get(next) < lo; next += 2) {
                addJoined(spareRanges, readRanges.get(next), readRanges.get(next + 1));
            }
            addJoined(spareRanges, lo, hi);
        }
        for (; next < size; next += 2) {
            addJoined(spareRanges, readRanges.get(next), readRanges.get(next + 1));
        }
        final DirectLongList recorded = readRanges;
        readRanges = spareRanges;
        spareRanges = recorded;
        header.set(HEADER_READS, readRanges.getAddress());
        header.set(HEADER_READ_COUNT, readRanges.size() / 2);
    }

    private void setMemoryTracker(@Nullable MemoryTracker tracker) {
        this.tracker = tracker;
        memory.setMemoryTracker(tracker);
        extents.setMemoryTracker(tracker);
        header.setMemoryTracker(tracker);
        readRanges.setMemoryTracker(tracker);
        spareRanges.setMemoryTracker(tracker);
    }

    /**
     * Starts the reads of the plan, of bytes that lie {@code shift} from their offset in the file in memory.
     */
    private void submit(long shift) {
        assert source != null;
        final long fd = source.getFd();
        for (int i = 0, n = plan.getExtentCount(); i < n; i++) {
            final long hi = plan.getAlignedHi(i);
            for (long lo = plan.getAlignedLo(i); lo < hi; lo += MAX_READ_BYTES) {
                final int at = dueHis.size();
                if (at == fileReads.size()) {
                    fileReads.add(new FileRead());
                }
                final long length = Math.min(MAX_READ_BYTES, hi - lo);
                // counted before it starts, as a failure to start it leaves it to dropQueuedReads()
                final FileRead read = fileReads.getQuick(at).of(fd, lo + shift, length, lo, reads);
                dueHis.add(Math.min(plan.getNeededHi(i), lo + length));
                reads.submit(read, length);
            }
        }
    }

    /**
     * Ranges of a file in native memory, two longs each.
     */
    private static final class NativeRanges implements ExtentPlan.Ranges {
        private static final int EXTENT_LONGS = 3;
        private static final long RANGE_BYTES = 2 * Long.BYTES;
        private long address;
        private int count;

        @Override
        public int count() {
            return count;
        }

        @Override
        public long hi(int index) {
            return Unsafe.getLong(address + index * RANGE_BYTES + Long.BYTES);
        }

        @Override
        public long lo(int index) {
            return Unsafe.getLong(address + index * RANGE_BYTES);
        }

        private NativeRanges of(long address, int count) {
            this.address = address;
            this.count = count;
            return this;
        }
    }
}
