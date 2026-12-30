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

package io.questdb.griffin.batch.join;

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;

/**
 * The right side of a join by time as the kernels read it: the rows, the keys, the optional left key-check column
 * ({@code -1} when none), the columns that the join puts out in output order, and those that a WINDOW JOIN reads
 * for its aggregates.
 */
public record TimeRight(RecordMetadata metadata, JoinKeyColumns keys, int checkColumn, IntList outputColumns,
                        IntList denseColumns) {
    private static final IntList NO_COLUMNS = new IntList(0);

    /**
     * The side of a join that puts out {@code outputColumns}, with no key-check column.
     */
    public static TimeRight of(RecordMetadata metadata, JoinKeyColumns keys, IntList outputColumns) {
        return new TimeRight(metadata, keys, -1, outputColumns, NO_COLUMNS);
    }

    /**
     * The side of a join that puts out {@code outputColumns}, with left key-check column {@code checkColumn} (or -1).
     */
    public static TimeRight of(RecordMetadata metadata, JoinKeyColumns keys, int checkColumn, IntList outputColumns) {
        return new TimeRight(metadata, keys, checkColumn, outputColumns, NO_COLUMNS);
    }

    /**
     * The side of a WINDOW JOIN, which reads {@code columns}.
     */
    public static TimeRight ofWindows(RecordMetadata metadata, JoinKeyColumns keys, IntList columns) {
        return new TimeRight(metadata, keys, -1, NO_COLUMNS, columns);
    }

    /**
     * Makes the specification of a side that is collected, see {@link NativeTimeJoins#createRightSpec}, which the caller
     * destroys.
     */
    long createSpec() {
        final long keyAddressOffset = NativeTimeJoins.RIGHT_SIZE;
        final long outputOffset = keyAddressOffset + keys.byteSize();
        final long denseOffset = outputOffset + NativeColumns.columnsSize(outputColumns.size());
        final long size = denseOffset + NativeColumns.columnsSize(denseColumns.size());
        final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            keys.write(address + keyAddressOffset);
            Unsafe.putLong(address + NativeTimeJoins.RIGHT_KEYS_OFFSET, address + keyAddressOffset);
            Unsafe.putLong(address + NativeTimeJoins.RIGHT_KEY_COUNT_OFFSET, keys.size());
            NativeColumns.putValueColumns(address + outputOffset, metadata, outputColumns);
            Unsafe.putLong(address + NativeTimeJoins.RIGHT_OUTPUT_OFFSET, address + outputOffset);
            Unsafe.putLong(address + NativeTimeJoins.RIGHT_OUTPUT_COUNT_OFFSET, outputColumns.size());
            NativeColumns.putValueColumns(address + denseOffset, metadata, denseColumns);
            Unsafe.putLong(address + NativeTimeJoins.RIGHT_DENSE_OFFSET, address + denseOffset);
            Unsafe.putLong(address + NativeTimeJoins.RIGHT_DENSE_COUNT_OFFSET, denseColumns.size());
            NativeColumns.putValueColumn(address + NativeTimeJoins.RIGHT_TIME_OFFSET, metadata, metadata.getTimestampIndex());
            Unsafe.putLong(address + NativeTimeJoins.RIGHT_COLUMN_COUNT_OFFSET, metadata.getColumnCount());
            return NativeTimeJoins.createRightSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Makes the specification of a side that is a table, whose frames have the columns of the side, see
     * {@link NativeTimeJoins#createTableSpec}, which the caller destroys. {@code isFiltered}: a filter chooses its rows.
     */
    long createTableSpec(boolean isFiltered) {
        final long outputOffset = NativeTimeJoins.TABLE_SIZE + keys.byteSize();
        final long size = outputOffset + NativeColumns.columnsSize(outputColumns.size());
        final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            keys.write(address + NativeTimeJoins.TABLE_SIZE);
            Unsafe.putLong(address + NativeTimeJoins.TABLE_KEYS_OFFSET, address + NativeTimeJoins.TABLE_SIZE);
            Unsafe.putLong(address + NativeTimeJoins.TABLE_KEY_COUNT_OFFSET, keys.size());
            NativeColumns.putValueColumns(address + outputOffset, metadata, outputColumns);
            Unsafe.putLong(address + NativeTimeJoins.TABLE_OUTPUT_OFFSET, address + outputOffset);
            Unsafe.putLong(address + NativeTimeJoins.TABLE_OUTPUT_COUNT_OFFSET, outputColumns.size());
            NativeColumns.putValueColumn(address + NativeTimeJoins.TABLE_TIME_OFFSET, metadata, metadata.getTimestampIndex());
            Unsafe.putInt(address + NativeTimeJoins.TABLE_CHECK_OFFSET, checkColumn);
            Unsafe.putInt(address + NativeTimeJoins.TABLE_IS_FILTERED_OFFSET, isFiltered ? 1 : 0);
            return NativeTimeJoins.createTableSpec(address, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * The columns of the side in the output of a driver.
     */
    JoinedColumns newColumns() {
        return new JoinedColumns(metadata, outputColumns, true);
    }

    /**
     * The columns of the side in the output of an ASOF/LT join driver, wrapping dynamic right SYMBOL join keys over
     * static left keys when available.
     */
    JoinedColumns newColumns(RecordMetadata leftMetadata) {
        return new JoinedColumns(metadata, outputColumns, true, keys, leftMetadata);
    }

    /**
     * Describes the side as slices of a table, whose frames have their times in column {@code frameTime}, in
     * {@link #slicesSize()} bytes at {@code address}, see {@link NativeWindowJoins#SLICES_SIZE}.
     */
    void putSlices(long address, int frameTime) {
        final long keysAddress = address + NativeWindowJoins.SLICES_SIZE;
        final long columnsAddress = keysAddress + keys.byteSize();
        keys.write(keysAddress);
        Unsafe.putLong(address + NativeWindowJoins.SLICES_KEYS_OFFSET, keysAddress);
        Unsafe.putLong(address + NativeWindowJoins.SLICES_KEY_COUNT_OFFSET, keys.size());
        NativeColumns.putValueColumns(columnsAddress, metadata, denseColumns);
        Unsafe.putLong(address + NativeWindowJoins.SLICES_COLUMNS_OFFSET, columnsAddress);
        Unsafe.putLong(address + NativeWindowJoins.SLICES_COLUMN_COUNT_OFFSET, denseColumns.size());
        NativeColumns.putValueColumn(address + NativeWindowJoins.SLICES_TIME_OFFSET, metadata, metadata.getTimestampIndex());
        Unsafe.putInt(address + NativeWindowJoins.SLICES_FRAME_TIME_OFFSET, frameTime);
    }

    long slicesSize() {
        return NativeWindowJoins.SLICES_SIZE + keys.byteSize() + NativeColumns.columnsSize(denseColumns.size());
    }
}
