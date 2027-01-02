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

import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * Native memory of a {@link ColumnWindow} that holds ranges of one column file, each in a region of its own that starts
 * at an aligned offset of the buffer with the aligned offset of the file below the range. A read of each region fills
 * it up to an aligned end, but for the block at the near end of a window of every row that continues another, which it
 * copies from the buffer of that window. Its tracker charges its memory.
 * <p>
 * A buffer keeps its memory for reads that take about as much, see {@link ReadMemory}, as the windows of a morsel take
 * about the same bytes but for the first and the last.
 */
final class WindowBuffer {
    private static final int EXTENT_LONGS = 6;
    private static final int READ_LENGTH = 5;
    private static final int READ_OFFSET = 4;
    private static final int REGION_LO = 2;
    private static final int REGION_OFFSET = 3;
    private static final int REQUESTED_HI = 1;
    private static final int REQUESTED_LO = 0;
    // per extent: the bytes of the file it holds, the aligned offset of the file at the start of its region, the
    // offset of the region in the buffer, and the aligned bytes its read asks for, none when the length is 0
    private final LongList extents = new LongList();
    private final ObjList<FileRead> fileReads = new ObjList<>();
    private final ReadMemory memory;
    // the bytes of the file the buffer copied from the window before, an empty range when none
    private long carriedHi;
    private long carriedLo;
    // the bytes of the file a buffer of every row holds once its read has completed, which a window after it may copy
    private long heldHi;
    private long heldLo;
    // the bytes of the buffer its regions take
    private long used;

    WindowBuffer(@Nullable MemoryTracker tracker) {
        memory = new ReadMemory(tracker);
    }

    /**
     * The address of byte {@code offset} of the file in the region of {@code extent}.
     */
    long addressOf(int extent, long offset) {
        return memory.getAddress() + get(extent, REGION_OFFSET) + offset - get(extent, REGION_LO);
    }

    /**
     * Takes back the reads of the extents that no thread of the pool has started, each of which counts down.
     */
    void dropQueuedReads(WindowReads reads) {
        for (int extent = 0, n = Math.min(getExtentCount(), fileReads.size()); extent < n; extent++) {
            final long readLength = get(extent, READ_LENGTH);
            if (readLength > 0) {
                reads.cancel(fileReads.getQuick(extent), readLength);
            }
        }
    }

    /**
     * The first extent whose read did not return every byte it asks for up to the end of the bytes the extent holds,
     * as the range may cross the end of the file; -1 when there is none.
     */
    int findIncompleteRead() {
        for (int extent = 0, n = getExtentCount(); extent < n; extent++) {
            final long readLength = get(extent, READ_LENGTH);
            if (readLength > 0) {
                final long readOffset = get(extent, READ_OFFSET);
                if (readOffset + fileReads.getQuick(extent).getResult() < Math.min(readOffset + readLength, getRequestedHi(extent))) {
                    return extent;
                }
            }
        }
        return -1;
    }

    /**
     * Narrows the range of a buffer of every row, whose read has completed, to {@code [lo, hi)} of the file.
     */
    void fit(long lo, long hi) {
        assert getExtentCount() == 1 && get(0, REQUESTED_LO) <= lo && hi <= get(0, REQUESTED_HI);
        set(0, REQUESTED_LO, lo);
        set(0, REQUESTED_HI, hi);
    }

    void free() {
        memory.free();
    }

    long getAddress() {
        return memory.getAddress();
    }

    /**
     * The bytes of memory the buffer holds, which its tracker charges.
     */
    long getCapacity() {
        return memory.getCapacity();
    }

    int getExtentCount() {
        return extents.size() / EXTENT_LONGS;
    }

    FileRead getRead(int extent) {
        return fileReads.getQuick(extent);
    }

    long getReadOffset(int extent) {
        return get(extent, READ_OFFSET);
    }

    long getRequestedHi(int extent) {
        return get(extent, REQUESTED_HI);
    }

    long getRequestedLo(int extent) {
        return get(extent, REQUESTED_LO);
    }

    long getUsed() {
        return used;
    }

    /**
     * Records the bytes of the file that a buffer of every row, whose read has completed, holds, which a window that
     * continues this one may copy.
     */
    void hold() {
        if (getExtentCount() == 0) {
            return;
        }
        final long readLength = get(0, READ_LENGTH);
        if (readLength == 0) {
            heldLo = carriedLo;
            heldHi = carriedHi;
        } else {
            final long readOffset = get(0, READ_OFFSET);
            // the bytes it copied adjoin those it read
            heldLo = carriedLo < carriedHi ? Math.min(carriedLo, readOffset) : readOffset;
            heldHi = Math.max(readOffset + fileReads.getQuick(0).getResult(), carriedHi);
        }
    }

    /**
     * Takes a copy of what a window that continues the one of {@code before}, a buffer of every row, may copy from it, in
     * the place of which it then reserves its own buffer, see {@link #reserve(long, long, long, boolean, WindowBuffer, boolean)}.
     */
    void keepRest(WindowBuffer before, boolean isBackward) {
        reset();
        if (before.heldLo == before.heldHi) {
            free();
            return;
        }
        final long requestedLo = before.getRequestedLo(0);
        final long requestedHi = before.getRequestedHi(0);
        final long lo = isBackward ? before.heldLo : Math.max(before.heldLo, requestedHi);
        final long hi = isBackward ? Math.min(before.heldHi, requestedLo) : before.heldHi;
        if (lo < hi) {
            allocate(hi - lo, Long.BYTES);
            addExtent(requestedLo, requestedHi, lo, 0, lo, 0);
            Vect.memcpy(getAddress(), before.addressOf(0, lo), hi - lo);
            heldLo = lo;
            heldHi = hi;
        } else {
            free();
        }
    }

    /**
     * Returns the native bytes that {@link #keepRest(WindowBuffer, boolean)} would allocate from this buffer,
     * or {@code 0} when no trailing bytes remain to carry.
     */
    long keepRestBytes(boolean isBackward) {
        if (heldLo == heldHi) {
            return 0;
        }
        final long requestedLo = getRequestedLo(0);
        final long requestedHi = getRequestedHi(0);
        final long lo = isBackward ? heldLo : Math.max(heldLo, requestedHi);
        final long hi = isBackward ? Math.min(heldHi, requestedLo) : heldHi;
        return lo < hi ? ReadMemory.alignedSize(hi - lo, Long.BYTES) : 0;
    }

    /**
     * The address of the first byte of the range of a buffer of every row.
     */
    long payload() {
        return addressOf(0, getRequestedLo(0));
    }

    /**
     * Sizes the buffer for {@code length} bytes at {@code fileOffset}, which it reads from the offset aligned to
     * {@code alignment} below it up to an aligned end, but for the bytes it copies from {@code before}, the buffer of
     * the same file in the window this one continues, in the order of the scan, from the last row to the first when
     * {@code isBackward}: those that buffer holds as the file has them from the first byte this one needs on, as far
     * as a read of the rest may start, on an aligned offset. The bytes that window serves are not as the file has them
     * when it rewrites them in place, {@code isBeforeRewritten}.
     */
    void reserve(long fileOffset, long length, long alignment, boolean isBackward, @Nullable WindowBuffer before, boolean isBeforeRewritten) {
        reset();
        final long alignedOffset = fileOffset & -alignment;
        final long hi = fileOffset + length;
        final long alignedHi = (hi + alignment - 1) & -alignment;
        long readOffset = alignedOffset;
        long readLength = alignedHi - alignedOffset;
        allocate(readLength, alignment);
        if (before != null && before.heldLo < before.heldHi) {
            if (!isBackward) {
                final long asReadLo = isBeforeRewritten ? Math.max(before.heldLo, before.getRequestedHi(0)) : before.heldLo;
                // with the rest of the last block it copies, which a window that continues this one may need
                long carriedHi = Math.min(alignedHi, before.heldHi);
                if (carriedHi < hi) {
                    carriedHi &= -alignment;
                }
                if (asReadLo <= fileOffset && carriedHi > fileOffset) {
                    carry(before, alignedOffset, fileOffset, carriedHi);
                    readOffset = carriedHi;
                    readLength = carriedHi < hi ? alignedHi - carriedHi : 0;
                }
            } else {
                final long asReadHi = isBeforeRewritten ? Math.min(before.heldHi, before.getRequestedLo(0)) : before.heldHi;
                long carriedLo = Math.max(alignedOffset, before.heldLo);
                if (carriedLo > fileOffset) {
                    carriedLo = (carriedLo + alignment - 1) & -alignment;
                }
                if (hi <= asReadHi && carriedLo < hi) {
                    carry(before, alignedOffset, carriedLo, hi);
                    readLength = carriedLo > fileOffset ? carriedLo - alignedOffset : 0;
                }
            }
        }
        addExtent(fileOffset, hi, alignedOffset, 0, readOffset, readLength);
    }

    /**
     * Sizes the buffer for the extents of {@code plan}, each read into a region that starts at an offset aligned to
     * {@code alignment} and to {@code slotBytes}, the bytes of a slot of the file, so that every slot of a region lies
     * at a whole slot of the buffer.
     */
    void reserve(ExtentPlan plan, long slotBytes, long alignment) {
        reset();
        final long regionAlignment = Math.max(alignment, slotBytes);
        long offset = 0;
        for (int extent = 0, n = plan.getExtentCount(); extent < n; extent++) {
            offset = (offset + regionAlignment - 1) & -regionAlignment;
            final long alignedLo = plan.getAlignedLo(extent);
            final long length = plan.getAlignedHi(extent) - alignedLo;
            addExtent(plan.getNeededLo(extent), plan.getNeededHi(extent), alignedLo, offset, alignedLo, length);
            offset += length;
        }
        allocate(offset, regionAlignment);
    }

    /**
     * Resets the buffer to hold nothing of the window, which reads nothing into it.
     */
    void reset() {
        extents.clear();
        carriedLo = carriedHi = heldLo = heldHi = 0;
        used = 0;
    }

    /**
     * Binds the buffer, which holds no memory, to the tracker that charges the memory it takes from now on.
     */
    void setMemoryTracker(@Nullable MemoryTracker tracker) {
        memory.setMemoryTracker(tracker);
    }

    /**
     * Starts the reads of the extents of the buffer from {@code fd}, which {@code reads} counts down.
     */
    void submit(long fd, WindowReads reads) {
        for (int extent = 0, n = getExtentCount(); extent < n; extent++) {
            final long readLength = get(extent, READ_LENGTH);
            if (readLength > 0) {
                final long readOffset = get(extent, READ_OFFSET);
                while (fileReads.size() <= extent) {
                    fileReads.add(new FileRead());
                }
                reads.submit(fileReads.getQuick(extent).of(fd, addressOf(extent, readOffset), readLength, readOffset, reads), readLength);
            }
        }
    }

    /**
     * Credits the tracker that charges the memory of the buffer with its bytes, and frees them later without one.
     */
    void untrack() {
        memory.untrack();
    }

    private void addExtent(long requestedLo, long requestedHi, long regionLo, long regionOffset, long readOffset, long readLength) {
        extents.add(requestedLo, requestedHi, regionLo, regionOffset);
        extents.add(readOffset, readLength);
    }

    private void allocate(long bytes, long alignment) {
        used = bytes;
        memory.allocate(bytes, alignment);
    }

    private void carry(WindowBuffer before, long regionLo, long lo, long hi) {
        Vect.memcpy(memory.getAddress() + lo - regionLo, before.addressOf(0, lo), hi - lo);
        carriedLo = lo;
        carriedHi = hi;
    }

    private long get(int extent, int field) {
        return extents.getQuick(extent * EXTENT_LONGS + field);
    }

    private void set(int extent, int field, long value) {
        extents.setQuick(extent * EXTENT_LONGS + field, value);
    }
}
