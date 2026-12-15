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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.Reopenable;
import io.questdb.griffin.engine.CompressedOffsets;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Mutable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

/**
 * A native memory heap-based chain of long values. Used to store row id lists in hash joins.
 * <p>
 * For each long value also stores compressed offset for its parent (previous in the chain) value.
 * A compressed offset contains an offset to the address of the parent value in the heap memory
 * compressed to an int. Value addresses are 4-byte aligned. Compressed offsets are unsigned,
 * with {@link #CHAIN_END} reserved as the sentinel, so callers have to test the chain end as
 * {@code == CHAIN_END} and never as {@code < 0}.
 */
public class LongChain implements Closeable, Mutable, Reopenable {
    // Marks the end of a chain. Compressed offsets are unsigned, so callers test this for
    // equality: every offset from the 8GB mark upwards has its top bit set.
    private static final int CHAIN_END = -1;
    private static final long CHAIN_VALUE_SIZE = 12;
    // Upper bound enforced by the compressed-offset encoding (offsets are 4-byte-aligned and
    // stored as 32-bit ints), independent of any user-supplied byte cap.
    private static final long MAX_HEAP_SIZE_LIMIT = CompressedOffsets.MAX_ALIGNED4_HEAP_SIZE;
    private final Cursor cursor = new Cursor();
    private final long initialHeapSize;
    private final long maxHeapSize;
    private long heapLimit;
    private long heapPos;
    private long heapSize;
    private long heapStart;
    // Per-query native memory tracker bound by the owning cursor before the
    // backing heap is (re)allocated. Null when no per-query limit applies; all
    // Unsafe.{malloc,realloc,free} calls degrade to the global-only overloads.
    @Nullable
    private MemoryTracker memoryTracker;

    public LongChain(long valuePageSize, int valueMaxPages) {
        this(valuePageSize, valueMaxPages, false);
    }

    public LongChain(long valuePageSize, int valueMaxPages, boolean keepClosed) {
        assert valuePageSize >= CHAIN_VALUE_SIZE;
        this.initialHeapSize = valuePageSize;
        // Floor at one page, as both tree chains do: valueMaxPages == 0 would otherwise give a
        // zero budget while reopen() still allocates a full page.
        this.maxHeapSize = Math.min(Math.max(valuePageSize * valueMaxPages, valuePageSize), MAX_HEAP_SIZE_LIMIT);
        if (!keepClosed) {
            heapSize = initialHeapSize;
            heapStart = heapPos = Unsafe.malloc(heapSize, MemoryTag.NATIVE_DEFAULT, memoryTracker);
            heapLimit = heapStart + heapSize;
        }
    }

    @Override
    public void clear() {
        heapPos = heapStart;
        cursor.forgetCount();
    }

    @Override
    public void close() {
        if (heapStart != 0) {
            heapStart = Unsafe.free(heapStart, heapSize, MemoryTag.NATIVE_DEFAULT, memoryTracker);
            heapLimit = heapPos = 0;
            heapSize = 0;
        }
        cursor.forgetCount();
    }

    public Cursor getCursor(int tailOffset) {
        cursor.of(tailOffset);
        return cursor;
    }

    /**
     * Bytes currently backing the chain, or 0 while it is closed or has never been opened.
     * Tests assert on this rather than on the engine-wide memory counter, which moves for
     * reasons they do not control.
     */
    @TestOnly
    public long getHeapSize() {
        return heapSize;
    }

    public int put(long value, int parentOffset) {
        checkCapacity();

        final long appendRawOffset = heapPos - heapStart;
        final int appendOffset = CompressedOffsets.compressAligned4(appendRawOffset);
        Unsafe.putLong(heapPos, value);
        Unsafe.putInt(heapPos + 8, parentOffset);
        heapPos += CHAIN_VALUE_SIZE;
        return appendOffset;
    }

    @Override
    public void reopen() {
        if (heapStart == 0) {
            heapSize = initialHeapSize;
            heapStart = heapPos = Unsafe.malloc(heapSize, MemoryTag.NATIVE_DEFAULT, memoryTracker);
            heapLimit = heapStart + heapSize;
        }
    }

    public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
        if (memoryTracker != this.memoryTracker && heapStart != 0) {
            Unsafe.chargeHeldMemory(heapSize, MemoryTag.NATIVE_DEFAULT, memoryTracker);
        }
        this.memoryTracker = memoryTracker;
    }

    /**
     * The value the chain put {@code index}-th since it was last cleared, whichever chain holds it.
     */
    public long valueAt(long index) {
        return Unsafe.getLong(heapStart + index * CHAIN_VALUE_SIZE);
    }

    /**
     * The number of values the chain put since it was last cleared, see {@link #valueAt}.
     */
    public long valueCount() {
        return (heapPos - heapStart) / CHAIN_VALUE_SIZE;
    }

    private void checkCapacity() {
        if (heapPos + CHAIN_VALUE_SIZE > heapLimit) {
            grow();
        }
    }

    private void grow() {
        if (heapStart == 0) {
            // A keepClosed chain allocates nothing until reopen(), and close() zeroes the heap
            // again. Growing from that state would realloc off a null pointer and then write 12
            // bytes through address 0, so open the configured page first - which also leaves the
            // chain at its page size instead of one value wide, re-doubling from there.
            // close() and the keepClosed constructor leave heapPos and heapLimit at 0 alongside
            // heapStart, so the caller's 0 + CHAIN_VALUE_SIZE > 0 test already sends every
            // unallocated state here. Testing heapStart here rather than in checkCapacity() keeps
            // the per-row fast path to a single load-compare-branch.
            assert heapPos == 0 && heapLimit == 0;
            reopen();
            if (heapPos + CHAIN_VALUE_SIZE <= heapLimit) {
                return;
            }
        }
        final long required = heapPos - heapStart + CHAIN_VALUE_SIZE;
        if (required > maxHeapSize) {
            throw LimitOverflowException.instance().put("limit of ").put(maxHeapSize).put(" memory exceeded in LongChain");
        }
        // Doubling alone falls short whenever the heap is smaller than one value, which the
        // config floor and the constructor's assert rule out but neither runs in every
        // embedding. The tree chains carry the same guard for the same reason.
        long newHeapSize = Math.max(heapSize << 1, required);
        // Doubling overshoots a cap that is rarely a power of two, and the throw above has
        // already established that the value we have to fit does fit under the cap. Clamp
        // instead of rejecting, otherwise the largest reachable heap is the largest
        // pageSize * 2^k not exceeding the cap and part of the configured budget stays unused.
        if (newHeapSize > maxHeapSize) {
            newHeapSize = maxHeapSize;
        }
        long newHeapPos = Unsafe.realloc(heapStart, heapSize, newHeapSize, MemoryTag.NATIVE_DEFAULT, memoryTracker);

        heapSize = newHeapSize;
        long delta = newHeapPos - heapStart;
        heapPos += delta;

        this.heapStart = newHeapPos;
        this.heapLimit = newHeapPos + newHeapSize;
    }

    public class Cursor {
        // The position remaining() last counted from and the values it counted there. A value never changes its
        // parent once put, so the count holds until clear() or close() lets the heap reuse the position, and a
        // skip() over all of them that follows a count does not walk them again.
        private int countedOffset = CHAIN_END;
        private long countedValues;
        private int nextOffset;

        public boolean hasNext() {
            return nextOffset != CHAIN_END;
        }

        // Callers must check hasNext() first: compressed offsets are unsigned, so CHAIN_END
        // resolves to heapStart + 16GB and the read lands off the heap.
        public long next() {
            final long rawOffset = CompressedOffsets.uncompressAligned4(nextOffset);
            final long value = Unsafe.getLong(heapStart + rawOffset);
            nextOffset = Unsafe.getInt(heapStart + rawOffset + 8);
            return value;
        }

        /**
         * The index of the value {@link #next} returns, see {@link #valueAt}, or -1 past the last one. A chain returns
         * its values from the last put to the first, so the index only decreases.
         */
        public long nextIndex() {
            return nextOffset == CHAIN_END ? -1 : CompressedOffsets.uncompressAligned4(nextOffset) / CHAIN_VALUE_SIZE;
        }

        /**
         * The values the cursor has not returned, counted without moving the cursor.
         */
        public long remaining() {
            if (nextOffset != countedOffset) {
                long count = 0;
                for (int offset = nextOffset; offset != CHAIN_END; count++) {
                    offset = parentOf(offset);
                }
                countedOffset = nextOffset;
                countedValues = count;
            }
            return countedValues;
        }

        /**
         * Moves the cursor past at most {@code count} values without reading them.
         *
         * @return the number of values the cursor moved past
         */
        public long skip(long count) {
            if (nextOffset == countedOffset && countedValues <= count) {
                nextOffset = CHAIN_END;
                return countedValues;
            }
            long skipped = 0;
            for (; skipped < count && nextOffset != CHAIN_END; skipped++) {
                nextOffset = parentOf(nextOffset);
            }
            return skipped;
        }

        void of(int startOffset) {
            this.nextOffset = startOffset;
        }

        private void forgetCount() {
            countedOffset = CHAIN_END;
            countedValues = 0;
        }

        private int parentOf(int offset) {
            return Unsafe.getInt(heapStart + CompressedOffsets.uncompressAligned4(offset) + 8);
        }
    }
}
