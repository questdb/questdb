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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.Reopenable;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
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
    static final int CHAIN_END = -1;
    static final long CHAIN_VALUE_SIZE = 12;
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
    private ReverseExcludingCursor reverseExcludingCursor;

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
    }

    @Override
    public void close() {
        if (heapStart != 0) {
            heapStart = Unsafe.free(heapStart, heapSize, MemoryTag.NATIVE_DEFAULT, memoryTracker);
            heapLimit = heapPos = 0;
            heapSize = 0;
        }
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

    /**
     * Returns a cursor that scans all entries in reverse insertion order while skipping the
     * chain rooted at {@code excludedHead} (or none when {@code excludedHead == CHAIN_END}).
     * Because links inside a chain always point to strictly smaller offsets, a two-pointer
     * merge excludes the chain in O(1) extra memory without disturbing bucket links.
     */
    public ReverseExcludingCursor getReverseCursorExcluding(int excludedHead) {
        if (reverseExcludingCursor == null) {
            reverseExcludingCursor = new ReverseExcludingCursor();
        }
        reverseExcludingCursor.of(excludedHead);
        return reverseExcludingCursor;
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
        this.memoryTracker = memoryTracker;
    }

    public long size() {
        return (heapPos - heapStart) / CHAIN_VALUE_SIZE;
    }

    int getParentAtRawOffset(long rawOffset) {
        assert heapStart != 0 && rawOffset >= 0 && rawOffset + CHAIN_VALUE_SIZE <= heapPos - heapStart;
        return Unsafe.getInt(heapStart + rawOffset + 8);
    }

    long getUsedBytes() {
        return heapPos - heapStart;
    }

    long getValueAtRawOffset(long rawOffset) {
        assert heapStart != 0 && rawOffset >= 0 && rawOffset + CHAIN_VALUE_SIZE <= heapPos - heapStart;
        return Unsafe.getLong(heapStart + rawOffset);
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

        int getNextOffset() {
            return nextOffset;
        }

        void of(int startOffset) {
            this.nextOffset = startOffset;
        }
    }

    public class ReverseExcludingCursor {
        private long excludedRawOffset;
        private long nextRawOffset;

        public boolean hasNext(SqlExecutionCircuitBreaker circuitBreaker) {
            int skipped = 0;
            while (nextRawOffset >= 0) {
                if (nextRawOffset == excludedRawOffset) {
                    final int prev = Unsafe.getInt(heapStart + nextRawOffset + 8);
                    excludedRawOffset = prev != CHAIN_END
                            ? CompressedOffsets.uncompressAligned4(prev)
                            : -1L;
                    nextRawOffset -= CHAIN_VALUE_SIZE;
                    if ((++skipped & 1023) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    }
                    continue;
                }
                return true;
            }
            return false;
        }

        public long next() {
            final long value = Unsafe.getLong(heapStart + nextRawOffset);
            nextRawOffset -= CHAIN_VALUE_SIZE;
            return value;
        }

        void of(int excludedHead) {
            nextRawOffset = heapPos - heapStart - CHAIN_VALUE_SIZE;
            excludedRawOffset = excludedHead != CHAIN_END
                    ? CompressedOffsets.uncompressAligned4(excludedHead)
                    : -1L;
        }
    }
}
