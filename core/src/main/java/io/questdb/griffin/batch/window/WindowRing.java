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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;

/**
 * The ring of a streamed partition's recent entries, kept in {@link #SIZE} bytes of the partition's state record: the
 * entries of the consecutive positions {@code [base, base + size)} in a buffer of a power-of-two capacity from the
 * window's arena, which doubles as the entries outgrow it. A kernel numbers the positions itself, by rows or by
 * qualifying values, appends the next one and drops the oldest it no longer reads, so a ring holds at most the entries
 * of one frame, and no more than its partition's rows.
 */
final class WindowRing {
    static final int SIZE = 4 * Long.BYTES;
    private static final int ADDRESS = 0;
    private static final int BASE = 3 * Long.BYTES;
    private static final int CAPACITY = Long.BYTES;
    private static final int HEAD = 2 * Long.BYTES;
    private static final long INITIAL_CAPACITY = 4;

    private WindowRing() {
    }

    /**
     * The address of the entry of {@code position}, which the ring holds.
     */
    static long addressOf(long ring, int entrySize, long position) {
        final long base = Unsafe.getLong(ring + BASE);
        assert position >= base;
        final long capacity = Unsafe.getLong(ring + CAPACITY);
        return Unsafe.getLong(ring + ADDRESS) + ((Unsafe.getLong(ring + HEAD) + position - base) & (capacity - 1)) * entrySize;
    }

    /**
     * The address of the entry of {@code position}, the position after the ring's last, which the ring now holds.
     */
    static long append(long ring, GroupByAllocator heap, int entrySize, long position) {
        final long base = Unsafe.getLong(ring + BASE);
        final long capacity = Unsafe.getLong(ring + CAPACITY);
        final long size = position - base;
        if (size == capacity) {
            final long grown = capacity == 0 ? INITIAL_CAPACITY : capacity << 1;
            final long buffer = heap.malloc(grown * entrySize);
            if (capacity > 0) {
                final long old = Unsafe.getLong(ring + ADDRESS);
                final long head = Unsafe.getLong(ring + HEAD);
                final long tail = (capacity - head) * entrySize;
                Vect.memcpy(buffer, old + head * entrySize, tail);
                Vect.memcpy(buffer + tail, old, head * entrySize);
                heap.free(old, capacity * entrySize);
            }
            Unsafe.putLong(ring + ADDRESS, buffer);
            Unsafe.putLong(ring + CAPACITY, grown);
            Unsafe.putLong(ring + HEAD, 0);
        }
        return addressOf(ring, entrySize, position);
    }

    /**
     * The first position the ring holds.
     */
    static long baseOf(long ring) {
        return Unsafe.getLong(ring + BASE);
    }

    /**
     * Copies the sole entry to {@code previous} and replaces it with {@code value} at {@code position}.
     */
    static void replaceSingleEntry(long ring, int entrySize, long position, long value, long previous) {
        assert Unsafe.getLong(ring + BASE) == position - 1;
        final long address = Unsafe.getLong(ring + ADDRESS);
        final long capacity = Unsafe.getLong(ring + CAPACITY);
        final long head = Unsafe.getLong(ring + HEAD);
        assert capacity > 1;
        final long next = (head + 1) & (capacity - 1);
        WindowValues.copy(entrySize, address + head * entrySize, previous);
        WindowValues.copy(entrySize, value, address + next * entrySize);
        Unsafe.putLong(ring + HEAD, next);
        Unsafe.putLong(ring + BASE, position);
    }

    /**
     * Drops the entries of the positions before {@code position}.
     */
    static void dropBefore(long ring, long position) {
        final long base = Unsafe.getLong(ring + BASE);
        if (position > base) {
            final long capacity = Unsafe.getLong(ring + CAPACITY);
            Unsafe.putLong(ring + HEAD, (Unsafe.getLong(ring + HEAD) + position - base) & (capacity - 1));
            Unsafe.putLong(ring + BASE, position);
        }
    }

    static boolean isAllocated(long ring) {
        return Unsafe.getLong(ring + CAPACITY) != 0;
    }

    /**
     * Reuses this ring's buffer for a new sequence starting at {@code base}.
     */
    static void rewind(long ring, long base) {
        Unsafe.putLong(ring + HEAD, 0);
        Unsafe.putLong(ring + BASE, base);
    }

    /**
     * Writes an empty ring whose first position is 0.
     */
    static void initialize(long ring) {
        initialize(ring, 0);
    }

    static void initialize(long ring, long base) {
        Unsafe.putLong(ring + ADDRESS, 0);
        Unsafe.putLong(ring + CAPACITY, 0);
        rewind(ring, base);
    }
}
