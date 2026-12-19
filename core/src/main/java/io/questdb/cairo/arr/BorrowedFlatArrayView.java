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

package io.questdb.cairo.arr;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8Sequence;

/**
 * Immutable view over the backing native memory of an array. Does not own the memory.
 * <p>
 * It can access an array of any element type. This means that there isn't one definite
 * length of the array it represents -- it depends on the assumed element type.
 */
public final class BorrowedFlatArrayView implements FlatArrayView {
    private int length;
    private long ptr;
    private int size;
    // the element of a VARCHAR array that the last read returned, see ArrayTypeDriver for the layout
    private DirectUtf8String varchar;

    public long appendPlainDoubleValue(long addr, int offset, int length) {
        long size = (long) length * Double.BYTES;
        Vect.memcpy(addr, this.ptr + (long) offset * Double.BYTES, size);
        return addr + size;
    }

    @Override
    public void appendToMemFlat(MemoryA mem, int offset, int length) {
        assert ptr != 0;
        mem.putBlockOfBytes(ptr + (long) offset * Double.BYTES, (long) length * Double.BYTES);
    }

    @Override
    public double avgDouble(int offset, int length) {
        final long count = Vect.countDouble(this.ptr + (long) offset * Double.BYTES, length);
        if (count == 0) {
            return Double.NaN;
        }
        // the native sum skips NaN but adds +/-Infinity, which makes it non-finite
        final double sum = Vect.sumDouble(this.ptr + (long) offset * Double.BYTES, length);
        return Numbers.isFinite(sum) ? sum / count : FlatArrayView.super.avgDouble(offset, length);
    }

    @Override
    public int countDouble(int offset, int length) {
        return (int) Vect.countDouble(this.ptr + (long) offset * Double.BYTES, length);
    }

    @Override
    public double getDoubleAtAbsIndex(int elemIndex) {
        assert ptr != 0;
        assert elemIndex >= 0 && elemIndex < length;
        final long addr = ptr + ((long) elemIndex * Double.BYTES);
        return Unsafe.getDouble(addr);
    }

    @Override
    public long getLongAtAbsIndex(int elemIndex) {
        assert ptr != 0;
        assert elemIndex >= 0 && elemIndex < length;
        final long addr = ptr + ((long) elemIndex * Long.BYTES);
        return Unsafe.getLong(addr);
    }

    @Override
    public Utf8Sequence getVarcharAt(int index) {
        assert ptr != 0;
        assert index >= 0 && index < length;
        final int end = Unsafe.getInt(ptr + (long) index * Integer.BYTES);
        if (end < 0) {
            return null;
        }
        final int previous = index == 0 ? 0 : Unsafe.getInt(ptr + (long) (index - 1) * Integer.BYTES);
        final long bytes = ptr + (long) length * Integer.BYTES;
        if (varchar == null) {
            varchar = new DirectUtf8String();
        }
        return varchar.of(bytes + (previous < 0 ? ~previous : previous), bytes + end);
    }

    @Override
    public int length() {
        return length;
    }

    public BorrowedFlatArrayView of(long ptr, short elemType, int length) {
        assert ptr > 0 || length == 0 : "ptr <= 0 && length > 0";
        this.ptr = ptr;
        this.length = length;
        this.size = length * ColumnType.sizeOf(elemType);
        return this;
    }

    public BorrowedFlatArrayView of(BorrowedFlatArrayView other) {
        this.ptr = other.ptr;
        this.length = other.length;
        this.size = other.size;
        return this;
    }

    public long ptr() {
        return this.ptr;
    }

    public void reset() {
        this.ptr = 0;
        this.length = 0;
        this.size = 0;
    }

    /**
     * Subtracts the delta from the memory pointer. Called by the same-named method
     * in {@link io.questdb.cutlass.line.tcp.LineTcpParser#shl ILP parser}.
     */
    public void shl(long delta) {
        this.ptr -= delta;
    }

    public int size() {
        return this.size;
    }

    @Override
    public double sumDouble(int offset, int length) {
        // the native sum skips NaN but adds +/-Infinity, which makes it non-finite
        final double sum = Vect.sumDoubleKahan(this.ptr + (long) offset * Double.BYTES, length);
        return Numbers.isFinite(sum) ? sum : FlatArrayView.super.sumDouble(offset, length);
    }
}
