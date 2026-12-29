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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Decimals;
import io.questdb.std.Unsafe;

/**
 * A bounded preceding ROWS count, sum, compensated sum or average. Legacy stores the scalar after removing the
 * outgoing row, the next physical slot, then the fixed ring of non-null flags or input values.
 */
final class LiveViewKernelCheckpointRows implements LiveViewKernelCheckpoint {
    private static final long NULL_BITS = Double.doubleToRawLongBits(Double.NaN);
    private static final long ONE_BITS = Double.doubleToRawLongBits(1.0);
    private final long capacity;
    private final int countOffset;
    private final boolean isLoBounded;
    private final int ringOffset;
    private final int ringWidth;
    private final int rowOffset;
    private final int slotType;
    private final int slotWidth;
    private final int sumOffset;

    LiveViewKernelCheckpointRows(WindowFrameKernels.Accumulate kernel) {
        // Each admitted kernel keeps its scalar fields in legacy order, ending in a count before the row ordinal.
        this(kernel.lo != Long.MIN_VALUE, kernel.lo != Long.MIN_VALUE ? -kernel.lo : -kernel.hi,
                kernel.rowOffset, kernel.ringOffset, 0, kernel.rowOffset == Long.BYTES ? ColumnType.BOOLEAN : ColumnType.DOUBLE);
    }

    LiveViewKernelCheckpointRows(WindowDecimalKernels.Accumulate kernel) {
        this(kernel.lo != Long.MIN_VALUE, kernel.lo != Long.MIN_VALUE ? -kernel.lo : -kernel.hi,
                WindowDecimalKernels.Accumulate.ROW, WindowDecimalKernels.Accumulate.RING,
                WindowDecimalKernels.Accumulate.COUNT - kernel.sumBytes(), kernel.inputTag);
    }

    private LiveViewKernelCheckpointRows(boolean isLoBounded, long capacity, int rowOffset, int ringOffset, int sumOffset, int slotType) {
        this.isLoBounded = isLoBounded;
        this.capacity = capacity;
        this.rowOffset = rowOffset;
        this.ringOffset = ringOffset;
        this.countOffset = rowOffset - Long.BYTES;
        this.sumOffset = sumOffset;
        this.slotType = slotType;
        this.slotWidth = ColumnType.sizeOf(slotType);
        this.ringWidth = slotType == ColumnType.BOOLEAN ? Double.BYTES : slotWidth;
    }

    @Override
    public int formatVersion() {
        return 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        final long row = Unsafe.getLong(state + rowOffset);
        final long next = row % capacity;
        final long ring = state + ringOffset;
        final long base = WindowRing.baseOf(ring);
        for (int off = sumOffset; off <= countOffset; off += Long.BYTES) {
            sink.putLong(Unsafe.getLong(state + off));
        }
        sink.putLong(next);
        for (long slot = 0; slot < capacity; slot++) {
            final long position = row - next + slot - (slot >= next ? capacity : 0);
            // Legacy initializes every unused slot to NULL, including before the partition's first wrap.
            final long entry = position >= base ? WindowRing.addressOf(ring, ringWidth, position) : 0;
            switch (slotType) {
                case ColumnType.BOOLEAN -> sink.putBool(entry != 0 && Unsafe.getLong(entry) == ONE_BITS);
                case ColumnType.DOUBLE -> sink.putLong(entry == 0 ? NULL_BITS : Unsafe.getLong(entry));
                case ColumnType.DECIMAL8 -> sink.putByte(entry == 0 ? Decimals.DECIMAL8_NULL : Unsafe.getByte(entry));
                case ColumnType.DECIMAL16 ->
                        sink.putShort(entry == 0 ? Decimals.DECIMAL16_NULL : Unsafe.getShort(entry));
                case ColumnType.DECIMAL32 -> sink.putInt(entry == 0 ? Decimals.DECIMAL32_NULL : Unsafe.getInt(entry));
                case ColumnType.DECIMAL64 -> sink.putLong(entry == 0 ? Decimals.DECIMAL64_NULL : Unsafe.getLong(entry));
                case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> {
                    if (entry != 0) {
                        for (int limb = 0; limb < slotWidth; limb += Long.BYTES) {
                            sink.putLong(Unsafe.getLong(entry + limb));
                        }
                    } else if (slotType == ColumnType.DECIMAL128) {
                        sink.putDecimal128(Decimals.DECIMAL128_HI_NULL, Decimals.DECIMAL128_LO_NULL);
                    } else {
                        sink.putDecimal256(Decimals.DECIMAL256_HH_NULL, Decimals.DECIMAL256_HL_NULL, Decimals.DECIMAL256_LH_NULL, Decimals.DECIMAL256_LL_NULL);
                    }
                }
                default -> throw new AssertionError(slotType);
            }
        }
    }

    @Override
    public boolean isDirtyTracked() {
        return false;
    }

    @Override
    public void relocate(long source, long target, GroupByAllocator heap) {
        final long ring = source + ringOffset;
        final long base = WindowRing.baseOf(ring);
        final long row = Unsafe.getLong(source + rowOffset);
        final long targetRing = target + ringOffset;
        WindowRing.initialize(targetRing, base);
        for (long i = base; i < row; i++) {
            WindowValues.copy(ringWidth, WindowRing.addressOf(ring, ringWidth, i), WindowRing.append(targetRing, heap, ringWidth, i));
        }
        for (int off = 0; off <= countOffset; off += Long.BYTES) {
            Unsafe.putLong(target + off, Unsafe.getLong(source + off));
        }
        Unsafe.putLong(target + rowOffset, row);
    }

    @Override
    public void reset(long state) {
        for (int off = 0; off <= countOffset; off += Long.BYTES) {
            Unsafe.putLong(state + off, 0);
        }
        Unsafe.putLong(state + rowOffset, 0);
        WindowRing.rewind(state + ringOffset, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        if (sumOffset > 0) {
            // Widen the stored signed DECIMAL sum into the kernel's 256-bit accumulator.
            final long sign = source.getLong(offset) >> 63;
            for (int off = 0; off < sumOffset; off += Long.BYTES) {
                Unsafe.putLong(state + off, sign);
            }
        }
        for (int off = sumOffset; off < countOffset; off += Long.BYTES) {
            Unsafe.putLong(state + off, source.getLong(offset));
            offset += Long.BYTES;
        }
        final long count = source.getLong(offset);
        final long next = source.getLong(offset + Long.BYTES);
        offset += 2 * Long.BYTES;
        if (count < 0 || isLoBounded && count > capacity || next < 0 || next >= capacity
                || capacity * slotWidth > source.size() - offset) {
            throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                    .put("invalid live view ROWS count or ring position");
        }
        final long ring = state + ringOffset;
        WindowRing.initialize(ring, next);
        // Restore all slots from the oldest. Unused and NULL slots have the same initialized contents.
        // Keeping the rotation allows the next seal to write the same physical order without the original ordinal.
        final long row = next + capacity;
        for (long i = next; i < row; i++) {
            final long slot = i < capacity ? i : i - capacity;
            final long entry = WindowRing.append(ring, heap, ringWidth, i);
            final long sourceOffset = offset + slot * slotWidth;
            switch (slotType) {
                case ColumnType.BOOLEAN -> Unsafe.putLong(entry, source.getBool(sourceOffset) ? ONE_BITS : NULL_BITS);
                case ColumnType.DOUBLE -> Unsafe.putLong(entry, source.getLong(sourceOffset));
                case ColumnType.DECIMAL8 -> Unsafe.putByte(entry, source.getByte(sourceOffset));
                case ColumnType.DECIMAL16 -> Unsafe.putShort(entry, source.getShort(sourceOffset));
                case ColumnType.DECIMAL32 -> Unsafe.putInt(entry, source.getInt(sourceOffset));
                case ColumnType.DECIMAL64 -> Unsafe.putLong(entry, source.getLong(sourceOffset));
                case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> {
                    for (int limb = 0; limb < slotWidth; limb += Long.BYTES) {
                        Unsafe.putLong(entry + limb, source.getLong(sourceOffset + limb));
                    }
                }
                default -> throw new AssertionError(slotType);
            }
        }
        Unsafe.putLong(state + countOffset, count);
        Unsafe.putLong(state + rowOffset, row);
        return offset + capacity * slotWidth;
    }
}
