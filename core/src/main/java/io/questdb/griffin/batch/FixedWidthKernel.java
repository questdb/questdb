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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.std.DirectIntList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

@FunctionalInterface
public interface FixedWidthKernel extends BatchKernel {
    @Override
    default void append(int row, ColumnBuffer output) {
        output.appendFixedBits(get(row));
    }

    /**
     * The current batch's borrowed, error-free physical column in the requested SQL type, when available.
     */
    default @Nullable ColumnView column(int expectedType) {
        return null;
    }

    default long flatAddress(int expectedType) {
        final ColumnView column = column(expectedType);
        return column != null ? column.contiguousAddress(ColumnType.pow2SizeOf(expectedType)) : 0;
    }

    /**
     * May materialize the first {@code count} logical rows. Use only when all of them are required by the current batch.
     */
    default FixedWidthKernel forBatch(int count) {
        return this;
    }

    long get(int row);

    default double getDouble(int row) {
        return Double.longBitsToDouble(get(row));
    }

    default boolean isConstant() {
        return false;
    }

    /**
     * Filters the suffix in place, preserving logical row order, duplicates and the prefix before a failing row.
     */
    default void filterSelected(DirectIntList rows, long from) {
        long kept = from;
        try {
            for (long i = from, n = rows.size(); i < n; i++) {
                final int row = rows.get(i);
                if (get(row) != 0) {
                    rows.set(kept++, row);
                }
            }
        } finally {
            rows.setPos(kept);
        }
    }

    default void select(int count, DirectIntList matches) {
        final ColumnView values = column(ColumnType.BOOLEAN);
        if (values == null || values.getDataAddress() == 0) {
            for (int row = 0; row < count; row++) {
                if (get(row) != 0) {
                    matches.add(row);
                }
            }
        } else if (values.isIdentity() && !values.hasRowErrors()) {
            long address = values.getDataAddress() + values.getIdentityStart();
            final int step = values.getIdentityStep();
            for (int row = 0; row < count; row++, address += step) {
                if (Unsafe.getByte(address) == 1) {
                    matches.add(row);
                }
            }
        } else {
            final long data = values.getDataAddress();
            for (int row = 0; row < count; row++) {
                if (Unsafe.getByte(data + values.physicalRow(row)) == 1) {
                    matches.add(row);
                }
            }
        }
    }

    @Override
    default int write(int count, ColumnBuffer output, @Nullable AsyncQueryErrorState error) {
        if (count == 0) {
            return 0;
        }
        if (error != null) {
            return BatchKernel.super.write(count, output, error);
        }
        writeFixed(output.getType(), count, output.appendFixedRows(count));
        return count;
    }

    /**
     * Writes the logical rows in order into caller-owned storage of the resolved SQL type.
     */
    default void writeFixed(int type, int count, long output) {
        if (count == 0) {
            return;
        }
        final int shift = ColumnType.pow2SizeOf(type);
        if (isConstant()) {
            final long bits = get(0);
            switch (shift) {
                case 0 -> Vect.memset(output, count, (byte) bits);
                case 1 -> Vect.setMemoryShort(output, (short) bits, count);
                case 2 -> Vect.setMemoryInt(output, (int) bits, count);
                case 3 -> Vect.setMemoryLong(output, bits, count);
                default -> throw new AssertionError(ColumnType.nameOf(type));
            }
            return;
        }
        final long input = flatAddress(type);
        if (input != 0) {
            Vect.memcpy(output, input, (long) count << shift);
        } else {
            switch (shift) {
                case 0 -> {
                    for (int row = 0; row < count; row++) {
                        Unsafe.putByte(output + row, (byte) get(row));
                    }
                }
                case 1 -> {
                    for (int row = 0; row < count; row++) {
                        Unsafe.putShort(output + ((long) row << 1), (short) get(row));
                    }
                }
                case 2 -> {
                    for (int row = 0; row < count; row++) {
                        Unsafe.putInt(output + ((long) row << 2), (int) get(row));
                    }
                }
                case 3 -> {
                    for (int row = 0; row < count; row++) {
                        Unsafe.putLong(output + ((long) row << 3), get(row));
                    }
                }
                default -> throw new AssertionError(ColumnType.nameOf(type));
            }
        }
    }
}
