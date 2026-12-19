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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

record BatchJitColumn(int index, int layout, int shift) {

    static @Nullable BatchJitColumn of(int index, int type) {
        final int layout = ColumnView.layoutOf(type, false);
        return switch (layout) {
            case ColumnView.LAYOUT_FIXED -> {
                final int shift = ColumnType.pow2SizeOf(type);
                yield shift >= 0 && shift <= 4 ? new BatchJitColumn(index, layout, shift) : null;
            }
            case ColumnView.LAYOUT_STRING -> new BatchJitColumn(index, layout, 2);
            case ColumnView.LAYOUT_BINARY -> new BatchJitColumn(index, layout, 3);
            case ColumnView.LAYOUT_VARCHAR -> new BatchJitColumn(index, layout, 4);
            default -> null;
        };
    }

    long bind(ColumnView column, int count, long dataSlot, long auxSlot, long scratch) {
        final long source = column.getDataAddress();
        final long aux = column.getAuxAddress();
        if (isDense(column)) {
            final long row = column.getIdentityStart();
            Unsafe.putLong(dataSlot, layout == ColumnView.LAYOUT_FIXED ? source + (row << shift) : source);
            if (needsTerminalOffset(column, count)) {
                // Table frames expose one offset per row. The native NULL check also reads the next offset.
                final long offsets = aux + (row << 3);
                final long last = Unsafe.getLong(offsets + ((long) count - 1) * Long.BYTES);
                final long headerSize = 1L << shift;
                if (last < 0 || last > column.getDataSize() - headerSize) {
                    throw invalidData();
                }
                final long length = layout == ColumnView.LAYOUT_STRING
                        ? 2L * Math.max(0, Unsafe.getInt(source + last)) : Math.max(0, Unsafe.getLong(source + last));
                if (length > column.getDataSize() - last - headerSize) {
                    throw invalidData();
                }
                Unsafe.copyMemory(offsets, scratch, (long) count * Long.BYTES);
                Unsafe.putLong(scratch + (long) count * Long.BYTES, last + headerSize + length);
                Unsafe.putLong(auxSlot, scratch);
                return scratch + ((long) count + 1) * Long.BYTES;
            }
            Unsafe.putLong(auxSlot, layout == ColumnView.LAYOUT_FIXED ? 0 : aux + (row << auxShift()));
            return scratch;
        }
        final long end = scratch + alignedSize(count);
        final long sourceRows = rowCapacity(column);
        Unsafe.putLong(dataSlot, scratch);
        Unsafe.putLong(auxSlot, switch (layout) {
            case ColumnView.LAYOUT_FIXED -> 0;
            case ColumnView.LAYOUT_VARCHAR -> scratch;
            default -> end;
        });
        for (int row = 0; row < count; row++) {
            final long physical = column.physicalRow(row);
            if (physical < 0 || physical >= sourceRows) {
                throw invalidData();
            }
            final long offset = (long) row << shift;
            switch (layout) {
                case ColumnView.LAYOUT_FIXED -> Unsafe.copyMemory(source + (physical << shift), scratch + offset, 1L << shift);
                case ColumnView.LAYOUT_VARCHAR -> {
                    final int flags = Unsafe.getInt(aux + (physical << 4));
                    Unsafe.putLong(scratch + offset, (flags & VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL) != 0 ? VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL : 1);
                }
                default -> {
                    final long sourceOffset = Unsafe.getLong(aux + (physical << 3));
                    if (sourceOffset < 0 || sourceOffset > column.getDataSize() - (1L << shift)) {
                        throw invalidData();
                    }
                    // The IR admits only NULL checks on these headers. No payload enters the gather.
                    Unsafe.putLong(end + ((long) row << 3), offset);
                    if (layout == ColumnView.LAYOUT_STRING) {
                        Unsafe.putInt(scratch + offset, Unsafe.getInt(source + sourceOffset) == TableUtils.NULL_LEN ? TableUtils.NULL_LEN : 0);
                    } else {
                        Unsafe.putLong(scratch + offset, Unsafe.getLong(source + sourceOffset) == TableUtils.NULL_LEN ? TableUtils.NULL_LEN : 0);
                    }
                }
            }
        }
        if (layout == ColumnView.LAYOUT_STRING || layout == ColumnView.LAYOUT_BINARY) {
            Unsafe.putLong(end + ((long) count << 3), (long) count << shift);
            return end + ((long) count + 1) * Long.BYTES;
        }
        return end;
    }

    long scratchSize(ColumnView column, int count) {
        if ((layout != ColumnView.LAYOUT_VARCHAR && column.getDataAddress() == 0)
                || (layout != ColumnView.LAYOUT_FIXED && column.getAuxAddress() == 0)) {
            throw invalidData();
        }
        if (isDense(column)) {
            if (column.getIdentityStart() + (long) count > rowCapacity(column)) {
                throw invalidData();
            }
            return needsTerminalOffset(column, count) ? ((long) count + 1) * Long.BYTES : 0;
        }
        final long size = alignedSize(count);
        return layout == ColumnView.LAYOUT_STRING || layout == ColumnView.LAYOUT_BINARY ? size + ((long) count + 1) * Long.BYTES : size;
    }

    boolean supports(ColumnView column) {
        return !column.isJitIneligible() && (column.getLayout() == layout
                || layout == ColumnView.LAYOUT_VARCHAR && column.getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE);
    }

    private long alignedSize(int count) {
        return (((long) count << shift) + 7) & ~7L;
    }

    private int auxShift() {
        return layout == ColumnView.LAYOUT_VARCHAR ? 4 : 3;
    }

    private CairoException invalidData() {
        return CairoException.critical(0).put("invalid column data for JIT filter [column=").put(index).put(']');
    }

    private static boolean isDense(ColumnView column) {
        return column.isIdentity() && column.getIdentityStart() >= 0 && column.getIdentityStep() == 1
                && column.getLayout() != ColumnView.LAYOUT_VARCHAR_SLICE;
    }

    private boolean needsTerminalOffset(ColumnView column, int count) {
        return (layout == ColumnView.LAYOUT_STRING || layout == ColumnView.LAYOUT_BINARY)
                && column.getIdentityStart() + (long) count == (column.getAuxSize() >> 3);
    }

    private long rowCapacity(ColumnView column) {
        return switch (layout) {
            case ColumnView.LAYOUT_FIXED -> column.getDataSize() >> shift;
            case ColumnView.LAYOUT_VARCHAR -> column.getAuxSize() >> 4;
            default -> column.getAuxSize() >> 3;
        };
    }
}
