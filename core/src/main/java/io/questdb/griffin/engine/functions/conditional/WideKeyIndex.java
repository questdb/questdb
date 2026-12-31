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

package io.questdb.griffin.engine.functions.conditional;

import io.questdb.std.Hash;
import io.questdb.std.LongList;

import java.util.Arrays;

/**
 * Finds the key with the bits of a value in constant time, for keys and values of up to four
 * longs that pass the longs they do not use as 0. switch() uses it for an operand type whose
 * values '=' finds equal exactly when they have the same bits.
 */
public final class WideKeyIndex {
    private static final int LONGS_PER_KEY = 4;
    private final LongList keys = new LongList();
    private int mask;
    // a slot holds the index of its key plus one, 0 when it is empty
    private int[] slots;

    public WideKeyIndex() {
        allocate(16);
    }

    /**
     * Appends a key, unless an earlier key has the same bits.
     *
     * @return the index of the earlier key with the same bits, or -1 when there is none and the
     * key was added
     */
    public int add(long l0, long l1, long l2, long l3) {
        int slot = homeSlot(l0, l1, l2, l3);
        int index;
        while ((index = slots[slot] - 1) > -1) {
            if (isKey(index, l0, l1, l2, l3)) {
                return index;
            }
            slot = (slot + 1) & mask;
        }
        keys.add(l0);
        keys.add(l1);
        keys.add(l2);
        keys.add(l3);
        final int keyCount = size();
        if (keyCount * 2 > slots.length) {
            // keep at least half of the slots empty
            allocate(slots.length * 2);
            for (int i = 0; i < keyCount; i++) {
                file(i);
            }
        } else {
            slots[slot] = keyCount;
        }
        return -1;
    }

    /**
     * Removes every key, keeping the slots allocated.
     */
    public void clear() {
        keys.clear();
        Arrays.fill(slots, 0);
    }

    /**
     * Returns the index of the key with the bits of the value, or -1 when there is none.
     */
    public int indexOf(long l0, long l1, long l2, long l3) {
        int slot = homeSlot(l0, l1, l2, l3);
        int index;
        while ((index = slots[slot] - 1) > -1) {
            if (isKey(index, l0, l1, l2, l3)) {
                return index;
            }
            slot = (slot + 1) & mask;
        }
        return -1;
    }

    public int size() {
        return keys.size() / LONGS_PER_KEY;
    }

    private void allocate(int capacity) {
        slots = new int[capacity];
        mask = capacity - 1;
    }

    private void file(int index) {
        final int offset = index * LONGS_PER_KEY;
        int slot = homeSlot(keys.getQuick(offset), keys.getQuick(offset + 1), keys.getQuick(offset + 2), keys.getQuick(offset + 3));
        while (slots[slot] != 0) {
            slot = (slot + 1) & mask;
        }
        slots[slot] = index + 1;
    }

    private int homeSlot(long l0, long l1, long l2, long l3) {
        return (int) Hash.hashLong256_64(l0, l1, l2, l3) & mask;
    }

    private boolean isKey(int index, long l0, long l1, long l2, long l3) {
        final int offset = index * LONGS_PER_KEY;
        return keys.getQuick(offset) == l0
                && keys.getQuick(offset + 1) == l1
                && keys.getQuick(offset + 2) == l2
                && keys.getQuick(offset + 3) == l3;
    }
}
