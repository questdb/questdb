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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.CairoException;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.str.AbstractCharSequence;
import io.questdb.std.str.Utf16Sink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Specialized flyweight char sink used in {@link io.questdb.griffin.engine.functions.GroupByFunction}s.
 * <p>
 * Uses provided {@link GroupByAllocator} to allocate the underlying buffer. Grows the buffer when needed.
 * <p>
 * Buffer layout is the following:
 * <pre>
 * | capacity (in chars) | length (in chars) | char array |
 * +---------------------+-------------------+------------+
 * |       4 bytes       |      4 bytes      |     -      |
 * +---------------------+-------------------+------------+
 * </pre>
 */
public class GroupByCharSink implements Utf16Sink, CharSequence, Mutable {
    private static final long HEADER_SIZE = 2 * Integer.BYTES;
    private static final long LEN_OFFSET = Integer.BYTES;
    private static final int MIN_CAPACITY = 8;
    private GroupByAllocator allocator;
    private long ptr;
    private int[] ryuE10;

    /**
     * Returns capacity in chars.
     */
    public int capacity() {
        return ptr != 0 ? Unsafe.getInt(ptr) : 0;
    }

    @Override
    public char charAt(int index) {
        return Unsafe.getChar(ptr + HEADER_SIZE + 2L * index);
    }

    @Override
    public void clear() {
        if (ptr != 0) {
            Unsafe.putInt(ptr + LEN_OFFSET, 0);
        }
    }

    @Override
    public int length() {
        return ptr != 0 ? Unsafe.getInt(ptr + LEN_OFFSET) : 0;
    }

    public GroupByCharSink of(long ptr) {
        this.ptr = ptr;
        return this;
    }

    public long ptr() {
        return ptr;
    }

    @Override
    public GroupByCharSink put(@Nullable Utf8Sequence us) {
        throw new UnsupportedOperationException();
    }

    @Override
    public GroupByCharSink put(@Nullable CharSequence cs) {
        if (cs != null) {
            int thatLen = cs.length();
            checkCapacity(thatLen);
            int thisLen = length();
            long lo = ptr + HEADER_SIZE + 2L * thisLen;
            for (int i = 0; i < thatLen; i++) {
                Unsafe.putChar(lo + 2L * i, cs.charAt(i));
            }
            Unsafe.putInt(ptr + LEN_OFFSET, thisLen + thatLen);
        }
        return this;
    }

    @Override
    public GroupByCharSink put(char c) {
        checkCapacity(1);
        int len = length();
        long lo = ptr + HEADER_SIZE + 2L * len;
        Unsafe.putChar(lo, c);
        Unsafe.putInt(ptr + LEN_OFFSET, len + 1);
        return this;
    }

    @Override
    public GroupByCharSink putAscii(char c) {
        return put(c);
    }

    @Override
    public GroupByCharSink putAscii(@Nullable CharSequence cs) {
        return put(cs);
    }

    @Override
    public GroupByCharSink putNonAscii(long lo, long hi) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int[] ryuScratch() {
        if (ryuE10 == null) {
            ryuE10 = new int[1];
        }
        return ryuE10;
    }

    public void setAllocator(GroupByAllocator allocator) {
        this.allocator = allocator;
    }

    @Override
    public @NotNull CharSequence subSequence(int start, int end) {
        throw new UnsupportedOperationException();
    }

    @NotNull
    @Override
    public String toString() {
        return AbstractCharSequence.getString(this);
    }

    private void checkCapacity(int nChars) {
        final int capacity = capacity();
        final long required = (long) length() + nChars;
        if (capacity > 0 && required <= capacity) {
            return;
        }
        if (required > Integer.MAX_VALUE) {
            throw CairoException.nonCritical().put("string aggregation buffer capacity exceeded");
        }
        final int newCapacity = (int) Math.min(Integer.MAX_VALUE, Numbers.ceilPow2(Math.max(MIN_CAPACITY, required)));
        long newSize = ((long) newCapacity << 1) + HEADER_SIZE;
        if (ptr == 0) {
            ptr = allocator.malloc(newSize);
            Unsafe.putInt(ptr, newCapacity);
            Unsafe.putInt(ptr + LEN_OFFSET, 0);
        } else {
            ptr = allocator.realloc(ptr, ((long) capacity << 1) + HEADER_SIZE, newSize);
            Unsafe.putInt(ptr, newCapacity);
        }
    }
}
