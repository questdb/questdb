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

import io.questdb.std.Unsafe;
import io.questdb.std.Vect;

import java.util.Objects;

/**
 * Zero-initialized counts storage owned by the group-by arena, including across resizes.
 */
public final class GroupByLongArray {
    private final GroupByAllocator allocator;
    private long address;
    private int length;

    public GroupByLongArray(GroupByAllocator allocator, int length) {
        this.allocator = allocator;
        resize(length);
    }

    public void clear(int lo, int hi) {
        Objects.checkFromToIndex(lo, hi, length);
        Vect.memset(address + (long) lo * Long.BYTES, (long) (hi - lo) * Long.BYTES, 0);
    }

    public long get(int index) {
        if (index < 0 || index >= length) {
            throw new ArrayIndexOutOfBoundsException(index);
        }
        return Unsafe.getLong(address + (long) index * Long.BYTES);
    }

    public int length() {
        return length;
    }

    public void move(int from, int to, int count) {
        Objects.checkFromIndexSize(from, count, length);
        Objects.checkFromIndexSize(to, count, length);
        Vect.memmove(address + (long) to * Long.BYTES, address + (long) from * Long.BYTES, (long) count * Long.BYTES);
    }

    public void release() {
        allocator.free(address, (long) length * Long.BYTES);
        address = 0;
        length = 0;
    }

    public void resize(int newLength) {
        if (newLength <= length) {
            if (newLength == length) {
                return;
            }
            throw new IllegalArgumentException("cannot shrink a histogram counts array");
        }
        final long size = (long) newLength * Long.BYTES;
        address = address == 0 ? allocator.malloc(size) : allocator.realloc(address, (long) length * Long.BYTES, size);
        final int previousLength = length;
        length = newLength;
        clear(previousLength, newLength);
    }

    public void set(int index, long value) {
        if (index < 0 || index >= length) {
            throw new ArrayIndexOutOfBoundsException(index);
        }
        Unsafe.putLong(address + (long) index * Long.BYTES, value);
    }
}
