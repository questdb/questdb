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

import io.questdb.cairo.ImplicitCastException;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.NumericException;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The errors of the cells of a column that Java computes or copies: {@link NativeExpressions#CELL_ERROR_SIZE records} in
 * native memory, by row, the form in which the Rust engine leaves those of a column it computes. A {@link ColumnView}
 * reads either in place, and only a reader that raises the error of a cell makes an exception of it. Each row added
 * follows the rows before it.
 */
public final class CellErrors implements QuietCloseable {
    // the Rust errors, 0 until a cell fails, and again once closed; they begin with the description of their records
    private long address;
    private @Nullable MemoryTracker tracker;

    public CellErrors(@Nullable MemoryTracker tracker) {
        this.tracker = tracker;
    }

    @Override
    public void close() {
        if (address != 0) {
            NativeExpressions.destroyErrors(address);
            address = 0;
        }
    }

    /** Adds {@code failure}, an error of the value of {@code row}, see {@link ColumnBuffer#isValueError}. */
    void add(int row, RuntimeException failure) {
        final FlyweightMessageContainer container = (FlyweightMessageContainer) failure;
        final int type = failure instanceof NumericException ? NativeExpressions.MESSAGE_NUMERIC
                : failure instanceof ImplicitCastException ? NativeExpressions.MESSAGE_IMPLICIT_CAST
                : NativeExpressions.MESSAGE_CAIRO;
        add(row, type, container.getPosition(), container.getFlyweightMessage());
    }

    /** Adds an error of the value of {@code row} that no exception tells: {@code message} at {@code position}. */
    void add(int row, int position, CharSequence message) {
        add(row, NativeExpressions.MESSAGE_CAIRO, position, message);
    }

    /** Adds the error of a cell that the server failed to compute, and whose exception the caller holds. */
    public void addServerFailure(int row) {
        NativeExpressions.addError(getErrors(), row, NativeExpressions.ERROR_SERVER, 0, 0, 0);
    }

    /** Forgets the errors of the rows from {@code row} on, and keeps the memory. */
    public void clear(int row) {
        if (getCount() > 0) {
            NativeExpressions.truncateErrors(address, row);
        }
    }

    /** Adds a copy of the record at {@code error} as the error of {@code row}. */
    void copy(int row, long error) {
        NativeExpressions.copyError(getErrors(), row, error);
    }

    /** Adds copies of the errors of the first {@code count} rows of {@code source}, as those of the rows from {@code firstRow} on. */
    void copyRows(int firstRow, ColumnView source, int count) {
        if (source.hasRowErrors()) {
            for (int i = 0; i < count; i++) {
                final long error = source.errorAddress(i);
                if (error != 0) {
                    copy(firstRow + i, error);
                }
            }
        }
    }

    public int getCount() {
        return address != 0 ? (int) Unsafe.getLong(address + NativeExpressions.CELL_ERRORS_DESC_COUNT_OFFSET) : 0;
    }

    /** The address of the records, which another error may move. */
    public long getRecords() {
        return address != 0 ? Unsafe.getLong(address + NativeExpressions.CELL_ERRORS_DESC_RECORDS_OFFSET) : 0;
    }

    /** Charges the memory to {@code tracker}: only errors without memory change theirs. */
    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        assert address == 0 || this.tracker == tracker;
        this.tracker = tracker;
    }

    private void add(int row, int type, int position, CharSequence message) {
        final int length = message.length();
        final long text = NativeExpressions.addError(getErrors(), row, NativeExpressions.ERROR_MESSAGE, type, position, length * Character.BYTES);
        for (int i = 0; i < length; i++) {
            Unsafe.putChar(text + (long) i * Character.BYTES, message.charAt(i));
        }
    }

    private long getErrors() {
        if (address == 0) {
            address = NativeExpressions.createErrors(Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker));
        }
        return address;
    }
}
