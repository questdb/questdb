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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;

/**
 * The ORDER BY keys of a window as its ranking functions compare them to tell peers, with the comparison legacy's
 * function of each path makes (design R13): its compiled comparator treats a FLOAT or DOUBLE within 1e-10, or two
 * values that are not finite, as equal ({@link Numbers#equals}), and the unpartitioned streamed function compares the
 * keys' bytes, so -0.0 and 0.0 differ there. Every other key is equal when its value is. A streamed function keeps the
 * fixed-width keys of its partition's last row, see {@link #store}; a materialized one compares retained rows.
 */
final class WindowPeerKeys {
    private final IntList columns;
    private final boolean isExact;
    private final IntList types;
    private final int width;

    /**
     * The keys of the input columns {@code columns} of {@code metadata}; {@code isExact}: compare their bytes.
     */
    WindowPeerKeys(IntList columns, RecordMetadata metadata, boolean isExact) {
        this.columns = columns;
        this.isExact = isExact;
        this.types = new IntList(columns.size());
        int width = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int type = metadata.getColumnType(columns.getQuick(i));
            types.add(type);
            if (ColumnType.isFixedSize(type) || ColumnType.isSymbol(type)) {
                width += ColumnType.sizeOf(type);
            }
        }
        this.width = width;
    }

    IntList getColumns() {
        return columns;
    }

    /**
     * The bytes {@link #store} writes, the keys' widths together.
     */
    int getWidth() {
        return width;
    }

    /**
     * Whether row {@code row} of {@code input} has the keys {@link #store} wrote at {@code stored}.
     */
    boolean isPeer(BatchView input, int row, long stored) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ColumnView view = input.getColumn(columns.getQuick(i));
            final int type = types.getQuick(i);
            final int size = ColumnType.sizeOf(type);
            if (ColumnType.isSymbol(type)
                    ? symbolKey(view, row) != Unsafe.getInt(stored)
                    : !isEqual(type, view.getDataAddress() + view.mappedRow(row) * size, stored)) {
                return false;
            }
            stored += size;
        }
        return true;
    }

    /**
     * Whether the retained rows {@code a} and {@code b} of {@code rows}, which {@code recordA} and {@code recordB}
     * read, have the same keys.
     */
    boolean isPeer(BatchView rows, BatchRecord recordA, BatchRecord recordB, int a, int b) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int column = columns.getQuick(i);
            final int type = types.getQuick(i);
            final boolean isEqual;
            switch (ColumnType.tagOf(type)) {
                case ColumnType.STRING -> {
                    recordA.setRow(a);
                    recordB.setRow(b);
                    final CharSequence x = recordA.getStrA(column);
                    final CharSequence y = recordB.getStrB(column);
                    isEqual = x == null ? y == null : y != null && Chars.equals(x, y);
                }
                case ColumnType.VARCHAR -> {
                    recordA.setRow(a);
                    recordB.setRow(b);
                    final Utf8Sequence x = recordA.getVarcharA(column);
                    final Utf8Sequence y = recordB.getVarcharB(column);
                    isEqual = x == null ? y == null : y != null && Utf8s.equals(x, y);
                }
                default -> {
                    final ColumnView view = rows.getColumn(column);
                    final long data = view.getDataAddress();
                    final int size = ColumnType.sizeOf(type);
                    isEqual = isEqual(type, data + view.mappedRow(a) * size, data + view.mappedRow(b) * size);
                }
            }
            if (!isEqual) {
                return false;
            }
        }
        return true;
    }

    /**
     * Writes the keys of row {@code row} of {@code input} at {@code target}, {@link #getWidth()} bytes.
     */
    void store(BatchView input, int row, long target) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ColumnView view = input.getColumn(columns.getQuick(i));
            final int type = types.getQuick(i);
            final int size = ColumnType.sizeOf(type);
            if (ColumnType.isSymbol(type)) {
                Unsafe.putInt(target, symbolKey(view, row));
            } else {
                Unsafe.copyMemory(view.getDataAddress() + view.mappedRow(row) * size, target, size);
            }
            target += size;
        }
    }

    private static int symbolKey(ColumnView view, int row) {
        return view.getLayout() == ColumnView.LAYOUT_ABSENT ? SymbolTable.VALUE_IS_NULL
                : Unsafe.getInt(view.getDataAddress() + (view.physicalRow(row) << 2));
    }

    private boolean isEqual(int type, long a, long b) {
        if (!isExact) {
            switch (ColumnType.tagOf(type)) {
                case ColumnType.DOUBLE -> {
                    return Numbers.equals(Unsafe.getDouble(a), Unsafe.getDouble(b));
                }
                case ColumnType.FLOAT -> {
                    return Numbers.equals(Unsafe.getFloat(a), Unsafe.getFloat(b));
                }
            }
        }
        return switch (ColumnType.sizeOf(type)) {
            case 1 -> Unsafe.getByte(a) == Unsafe.getByte(b);
            case 2 -> Unsafe.getShort(a) == Unsafe.getShort(b);
            case 4 -> Unsafe.getInt(a) == Unsafe.getInt(b);
            case 8 -> Unsafe.getLong(a) == Unsafe.getLong(b);
            case 16 -> Unsafe.getLong(a) == Unsafe.getLong(b) && Unsafe.getLong(a + 8) == Unsafe.getLong(b + 8);
            default -> Vect.memeq(a, b, ColumnType.sizeOf(type));
        };
    }
}
