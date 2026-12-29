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

package io.questdb.griffin.engine.table.parquet;

import io.questdb.cairo.Reopenable;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Native output buffers for a decoded parquet row group.
 * <p>
 * For `_pm`-backed decode, a column chunk that is known to be all-null may be
 * represented without materialized data by setting both data and aux pointers
 * and sizes to {@code 0}. Consumers must treat that as a logical all-null chunk,
 * not as an invalid buffer.
 * <p>
 * The current {@code read_parquet()} direct cursor still uses {@link ParquetFileDecoder},
 * which materializes all requested chunks. If it ever switches to `_pm`, it must
 * honor the same zero-pointer convention before dereferencing these buffers.
 */
public class RowGroupBuffers implements QuietCloseable, Reopenable {
    /**
     * The native bytes of the descriptor of a decoded column chunk. The buffers keep a descriptor for each column they
     * decoded until they are closed, however many columns a later decode into them fills.
     */
    public static final long CHUNK_STRUCT_SIZE;
    private static final long CHUNKS_PTR_OFFSET;
    private static final long CHUNK_AUX_PTR_OFFSET;
    private static final long CHUNK_AUX_SIZE_OFFSET;
    private static final long CHUNK_DATA_PTR_OFFSET;
    private static final long CHUNK_DATA_SIZE_OFFSET;
    private static final long CHUNK_DICT_ID_OFFSET;
    private static final long CHUNK_IS_AUX_ONLY_OFFSET;
    private static final long CHUNK_PAGE_BUFFERS_SIZE_OFFSET;
    private static final long CHUNK_SLICE_PAGES_COUNT_OFFSET;
    private static final long CHUNK_SLICE_PAGES_PTR_OFFSET;
    private static final long CHUNK_TOP_ROWS_COUNT_OFFSET;
    private static final long CHUNK_TOP_ROWS_PTR_OFFSET;
    // bytes of one [lo, hi) run of column-top rows
    private static final long TOP_ROWS_RUN_SIZE = 2 * Long.BYTES;
    private final int memoryTag;
    // Per-query tracker, when set, charges the decoded column data against the
    // owning workload's limit in addition to the global RSS counter. The native
    // allocator is captured into the Rust RowGroupBuffers struct at create()
    // time, so the tracker must be set before the (lazy) reopen() of a
    // keepClosed instance.
    private @Nullable MemoryTracker memoryTracker;
    private long ptr;

    public RowGroupBuffers(int memoryTag) {
        this.memoryTag = memoryTag;
        this.ptr = create(Unsafe.getNativeAllocator(memoryTag, memoryTracker));
    }

    public RowGroupBuffers(int memoryTag, boolean keepClosed) {
        this.memoryTag = memoryTag;
        if (!keepClosed) {
            this.ptr = create(Unsafe.getNativeAllocator(memoryTag, memoryTracker));
        }
    }

    /**
     * Whether buffer row {@code row} is a column-top row, one of the {@code topRowCount} ascending
     * {@code [lo, hi)} runs of longs at {@code topRowsPtr} that {@link #getChunkTopRowsPtr} returns.
     */
    public static boolean isTopRow(long topRowsPtr, long topRowCount, long row) {
        long lo = 0;
        long hi = topRowCount - 1;
        while (lo <= hi) {
            final long mid = (lo + hi) >>> 1;
            final long runAddress = topRowsPtr + mid * TOP_ROWS_RUN_SIZE;
            if (row < Unsafe.getLong(runAddress)) {
                hi = mid - 1;
            } else if (row >= Unsafe.getLong(runAddress + Long.BYTES)) {
                lo = mid + 1;
            } else {
                return true;
            }
        }
        return false;
    }

    @Override
    public void close() {
        if (ptr != 0) {
            destroy(ptr);
            ptr = 0;
        }
    }

    /**
     * Copies the query tracker binding without exposing the tracker object.
     */
    public void copyMemoryTrackerFrom(RowGroupBuffers source) {
        this.memoryTracker = source.memoryTracker;
    }

    public @Nullable MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    public long getChunkAuxPtr(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_AUX_PTR_OFFSET);
    }

    public long getChunkAuxSize(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_AUX_SIZE_OFFSET);
    }

    public long getChunkDataPtr(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_DATA_PTR_OFFSET);
    }

    public long getChunkDataSize(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_DATA_SIZE_OFFSET);
    }

    /**
     * Non-zero dictionary identifier when the decoded chunk holds dictionary-coded values
     * ({@code LAYOUT_DICT}), or {@code 0} for standard decoded layouts.
     */
    public long getChunkDictId(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_DICT_ID_OFFSET);
    }

    /**
     * Whether the decoded chunk holds aux-only VARCHAR entries (16-byte aux headers with zeroed
     * data pointers and no retained page buffers).
     */
    public boolean isChunkAuxOnly(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getBool(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_IS_AUX_ONLY_OFFSET);
    }

    /**
     * Rows of the decoded chunk's leading column-top run, the column top a native column of its
     * type keeps; 0 when its first row is no column-top row. See {@link #getChunkTopRowsPtr}.
     */
    public long getChunkLeadingTopRows(int columnIndex) {
        final long topRowsPtr = getChunkTopRowsPtr(columnIndex);
        return getChunkTopRowCount(columnIndex) > 0 && Unsafe.getLong(topRowsPtr) == 0
                ? Unsafe.getLong(topRowsPtr + Long.BYTES)
                : 0;
    }

    /**
     * Total bytes retained in the chunk's {@code page_buffers} (decompressed page/dict
     * buffers that VARCHAR_SLICE aux pointers reference). Zero for non-VARCHAR_SLICE
     * columns and for VARCHAR_SLICE chunks whose bytes are borrowed from the mmap or
     * already counted by {@link #getChunkDataSize(int)} (the DeltaByteArray spill path).
     * The decode-cache byte budget adds this so VARCHAR_SLICE frames are not undercounted.
     */
    @TestOnly
    public long getChunkPageBuffersSize(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_PAGE_BUFFERS_SIZE_OFFSET);
    }

    /**
     * Number of {@code [page_start_addr, page_byte_len]} entries at {@link #getChunkSlicePagesPtr(int)}.
     */
    public long getChunkSlicePagesCount(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_SLICE_PAGES_COUNT_OFFSET);
    }

    /**
     * Address of the contiguous {@code [page_start_addr, page_byte_len]} backing page spans for a
     * decoded {@code VARCHAR_SLICE} column, or {@code 0} when unavailable.
     */
    public long getChunkSlicePagesPtr(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_SLICE_PAGES_PTR_OFFSET);
    }

    /**
     * Number of {@code [lo, hi)} runs at {@link #getChunkTopRowsPtr}.
     */
    public long getChunkTopRowCount(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_TOP_ROWS_COUNT_OFFSET);
    }

    /**
     * Address of the column-top rows of the decoded chunk, as ascending, disjoint {@code [lo, hi)}
     * runs of buffer rows, two longs each; {@link #getChunkTopRowCount} counts them. A chunk decoded
     * at the width of a type without a NULL sentinel (BOOLEAN, BYTE, SHORT, CHAR) holds 0 or false
     * in these rows: a conversion to a type with a NULL must read NULL in them rather than format
     * the in-band 0. A column top need not be the leading rows of a chunk: CONVERT TO PARQUET of a
     * split or composite partition writes a row group from several folders, each with its own top,
     * which the {@code _pm} decoder records from the definition levels. The footer decoder, which
     * serves CONVERT TO NATIVE, records them so as well for a decode to a type with a NULL, STRING
     * and VARCHAR included, and otherwise gives the leading rows of the column top that the file
     * records, for a source type with a NULL as well, which a conversion to a type without a NULL
     * keeps as the native column top. The memory stays valid until the next decode.
     */
    public long getChunkTopRowsPtr(int columnIndex) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        return Unsafe.getLong(chunksPtr + columnIndex * CHUNK_STRUCT_SIZE + CHUNK_TOP_ROWS_PTR_OFFSET);
    }

    /**
     * @return the native {@code {used, limit}} block of the bound per-query
     * memory tracker, or {@code 0} when no tracker is set. The read-side twin of
     * {@link #setMemoryTracker(MemoryTracker)}, letting a downstream native
     * allocation (e.g. cold-storage chunk buffers) charge the same workload.
     */
    public long memoryTrackerAddr() {
        return memoryTracker == null ? 0 : memoryTracker.nativeAddress();
    }

    /**
     * The memory that the buffers hold, with that of every one of their {@link #listSharedPages shared pages}.
     */
    public long getRetainedCapacity(boolean includeDescriptors) {
        return ptr == 0 ? 0 : retainedCapacity(ptr, includeDescriptors);
    }

    /**
     * The bytes the rows of the last decode take: their values and offsets, and their share of the pages their VARCHAR
     * values point into. Capacity that an earlier, larger decode left does not count.
     */
    public long getRowBytes() {
        return ptr == 0 ? 0 : rowBytes(ptr);
    }

    /**
     * Whether any column chunk in the last decode borrowed a zero-copy pointer
     * directly from the underlying mapped file or explicit-read extents.
     */
    public boolean isMmapReferenced() {
        return ptr != 0 && isMmapReferenced(ptr);
    }

    /**
     * Adds to {@code pages} the address and the capacity of each decompressed page that the VARCHAR values of the last decode
     * point into and that other buffers may hold as well, as one progress decoded both. A page stays at its address until the
     * last of them lets go of it.
     */
    public void listSharedPages(LongList pages) {
        for (int slot = 0, n = ptr != 0 ? sharedPageSlots(ptr) : 0; slot < n; slot++) {
            long page;
            for (int i = 0; (page = sharedPage(ptr, slot, i)) != 0; i++) {
                pages.add(page, sharedPageCapacity(page));
            }
        }
    }

    private static native boolean isMmapReferenced(long ptr);

    private static native long retainedCapacity(long ptr, boolean includeDescriptors);

    private static native long rowBytes(long ptr);

    private static native void reset(long impl);

    private static native void resetWithProgress(long impl, long progressPtr);

    private static native long sharedPage(long ptr, int slot, int index);

    private static native long sharedPageCapacity(long page);

    private static native int sharedPageSlots(long ptr);

    public long ptr() {
        return ptr;
    }

    /**
     * Installs {@code viewCount} non-owning four-long descriptors
     * {@code [dataPtr, dataSize, auxPtr, auxSize]}. The decoder resource handed
     * to the page-frame cache owns the addressed allocations; closing or
     * reusing this shell never frees them.
     */
    public void installExternalColumnViews(int columnOffset, long viewsAddress, int viewCount) {
        installExternalColumnViews(ptr, columnOffset, viewsAddress, viewCount);
    }

    /**
     * Forgets the decoded chunks and lets go of the pages their values point into, keeping the capacity of the values
     * and offsets for the next decode, which the query goes on paying for.
     */
    public void reset() {
        if (ptr != 0) {
            reset(ptr);
        }
    }

    /**
     * Like {@link #reset()}, recycling unique decompressed page buffers into {@code progress}'s warm pool when
     * {@code progress} is non-null.
     */
    public void reset(@Nullable ParquetDecodeProgress progress) {
        if (ptr != 0) {
            final long progressPtr = progress != null ? progress.ptr() : 0;
            if (progressPtr != 0) {
                resetWithProgress(ptr, progressPtr);
            } else {
                reset(ptr);
            }
        }
    }

    @Override
    public void reopen() {
        if (ptr == 0) {
            ptr = create(Unsafe.getNativeAllocator(memoryTag, memoryTracker));
        }
    }

    /**
     * Binds the per-query memory tracker. Takes effect on the next (re)allocation
     * of the native buffers: for a {@code keepClosed} instance the matching
     * {@link #reopen()} captures it, so callers must set the tracker before
     * reopening. A {@code null} tracker degrades to global-only accounting.
     */
    public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
        this.memoryTracker = memoryTracker;
    }

    public long sumChunkBytes(int startSlot, int slotCount) {
        final long chunksPtr = Unsafe.getLong(ptr + CHUNKS_PTR_OFFSET);
        assert chunksPtr != 0;
        long total = 0;
        for (int s = 0; s < slotCount; s++) {
            final long base = chunksPtr + (startSlot + s) * CHUNK_STRUCT_SIZE;
            total += Unsafe.getLong(base + CHUNK_DATA_SIZE_OFFSET)
                    + Unsafe.getLong(base + CHUNK_AUX_SIZE_OFFSET)
                    + Unsafe.getLong(base + CHUNK_PAGE_BUFFERS_SIZE_OFFSET)
                    + Unsafe.getLong(base + CHUNK_TOP_ROWS_COUNT_OFFSET) * TOP_ROWS_RUN_SIZE;
        }
        return total;
    }

    private static native long chunkAuxPtrOffset();

    private static native long chunkAuxSizeOffset();

    private static native long chunkDataPtrOffset();

    private static native long chunkDataSizeOffset();

    private static native long chunkDictIdOffset();

    private static native long chunkIsAuxOnlyOffset();

    private static native long chunkPageBuffersSizeOffset();

    private static native long chunkSlicePagesCountOffset();

    private static native long chunkSlicePagesPtrOffset();

    private static native long chunkTopRowsCountOffset();

    private static native long chunkTopRowsPtrOffset();

    private static native long columnBuffersPtrOffset();

    private static native long columnChunkBuffersSize();

    private static native long create(long allocator);

    private static native void destroy(long impl);

    private static native void installExternalColumnViews(
            long impl,
            int columnOffset,
            long viewsAddress,
            int viewCount
    );

    static {
        Os.init();

        CHUNKS_PTR_OFFSET = columnBuffersPtrOffset();
        CHUNK_STRUCT_SIZE = columnChunkBuffersSize();
        CHUNK_DATA_PTR_OFFSET = chunkDataPtrOffset();
        CHUNK_DATA_SIZE_OFFSET = chunkDataSizeOffset();
        CHUNK_DICT_ID_OFFSET = chunkDictIdOffset();
        CHUNK_IS_AUX_ONLY_OFFSET = chunkIsAuxOnlyOffset();
        CHUNK_PAGE_BUFFERS_SIZE_OFFSET = chunkPageBuffersSizeOffset();
        CHUNK_SLICE_PAGES_PTR_OFFSET = chunkSlicePagesPtrOffset();
        CHUNK_SLICE_PAGES_COUNT_OFFSET = chunkSlicePagesCountOffset();
        CHUNK_AUX_PTR_OFFSET = chunkAuxPtrOffset();
        CHUNK_AUX_SIZE_OFFSET = chunkAuxSizeOffset();
        CHUNK_TOP_ROWS_PTR_OFFSET = chunkTopRowsPtrOffset();
        CHUNK_TOP_ROWS_COUNT_OFFSET = chunkTopRowsCountOffset();
    }
}
