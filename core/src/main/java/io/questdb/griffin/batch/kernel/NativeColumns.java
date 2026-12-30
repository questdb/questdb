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

package io.questdb.griffin.batch.kernel;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntList;
import io.questdb.std.Unsafe;

/**
 * Shared FFI layout constants and writers for {@code held::TypedColumn} (8 bytes) and
 * {@code held::KeyDesc} (16 bytes) in {@code qdbr/src/kernel/held.rs}.
 */
public final class NativeColumns {
    /**
     * A column of a batch by its index and its type ({@code held::TypedColumn}).
     */
    public static final int COLUMN_INDEX_OFFSET = 0;
    public static final int COLUMN_SIZE = 8;
    public static final int COLUMN_TYPE_OFFSET = 4;

    /**
     * A pair of join key columns ({@code held::KeyDesc}): type, build/right column,
     * probe/left column, and NULL equality flag.
     */
    public static final int KEY_BUILD_OFFSET = 4;
    public static final int KEY_IS_NULL_EQUAL_OFFSET = 12;
    public static final int KEY_LEFT_OFFSET = 8;
    public static final int KEY_PROBE_OFFSET = 8;
    public static final int KEY_RIGHT_OFFSET = 4;
    public static final int KEY_SIZE = 16;
    public static final int KEY_TYPE_OFFSET = 0;

    private NativeColumns() {
    }

    /**
     * Returns the byte size of {@code count} {@link #COLUMN_SIZE}-byte column descriptions.
     */
    public static long columnsSize(int count) {
        return (long) count * COLUMN_SIZE;
    }

    /**
     * Returns the byte size of {@code count} {@link #KEY_SIZE}-byte key descriptions.
     */
    public static long keysSize(int count) {
        return (long) count * KEY_SIZE;
    }

    /**
     * Writes a {@link #COLUMN_SIZE}-byte column description to {@code address}.
     */
    public static void putColumn(long address, int column, int type) {
        Unsafe.putInt(address + COLUMN_INDEX_OFFSET, column);
        Unsafe.putInt(address + COLUMN_TYPE_OFFSET, type);
    }

    /**
     * Writes a {@link #KEY_SIZE}-byte join key description to {@code address}.
     */
    public static void putKey(long address, int type, int buildOrRightColumn, int probeOrLeftColumn, boolean isNullEqual) {
        Unsafe.putInt(address + KEY_TYPE_OFFSET, type);
        Unsafe.putInt(address + KEY_BUILD_OFFSET, buildOrRightColumn);
        Unsafe.putInt(address + KEY_PROBE_OFFSET, probeOrLeftColumn);
        Unsafe.putInt(address + KEY_IS_NULL_EQUAL_OFFSET, isNullEqual ? 1 : 0);
    }

    /**
     * Writes the {@link #COLUMN_SIZE}-byte description of {@code column} in {@code metadata}
     * using {@link #valueType(int)}.
     */
    public static void putValueColumn(long address, RecordMetadata metadata, int column) {
        putColumn(address, column, valueType(metadata.getColumnType(column)));
    }

    /**
     * Writes {@link #COLUMN_SIZE}-byte descriptions for {@code columns} in {@code metadata}
     * using {@link #valueType(int)}.
     */
    public static void putValueColumns(long address, RecordMetadata metadata, IntList columns) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            putValueColumn(address + (long) i * COLUMN_SIZE, metadata, columns.getQuick(i));
        }
    }

    /**
     * Maps a QuestDB column type to the physical value type read and stored by native kernels.
     */
    public static int valueType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.ARRAY_STRING -> ColumnType.STRING;
            case ColumnType.RECORD, ColumnType.REGCLASS, ColumnType.REGPROCEDURE -> ColumnType.INT;
            default -> type;
        };
    }
}
