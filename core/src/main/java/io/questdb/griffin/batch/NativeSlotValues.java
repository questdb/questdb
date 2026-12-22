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
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

/**
 * The values of the {@link NativeSlot slots} of a program in one execution, which computes each of them once, into
 * native memory this object owns.
 * <p>
 * The {@link NativeExecutionValues} of the drivers of a stage share one object, see
 * {@link ExpressionPlanData.ScalarResults}, so that a sub-query is read once whatever their number: the driver that
 * opens first computes the values, and every driver copies them into its state with {@link #copyTo}. An execution opens
 * its drivers one after another, and releases them once none of them runs. The object belongs to its users together: the
 * last of them that {@link #release releases} it ends the execution, and the last that {@link #close closes} it frees
 * the functions.
 */
final class NativeSlotValues implements QuietCloseable {
    private final ObjList<ColumnBuffer> buffers = new ObjList<>();
    // the number of values of each slot
    private final IntList counts = new IntList();
    // the functions of the operands of each slot
    private final ObjList<ObjList<Function>> functions = new ObjList<>();
    private final ObjList<NativeSlot.Reader> readers = new ObjList<>();
    private final ObjList<NativeSlot> slots;
    // the drivers that opened the values of the current execution
    private int openUsers;
    // the slots the execution has read: a wait of the next one's read suspends the open there
    private int readCount;
    // the functions of the slot being read that are initialized
    private int readyCount;
    // the functions of the slot being read whose initialization began, one that failed or waits included
    private int startedCount;
    // the drivers that share the object
    private int users;

    NativeSlotValues(ObjList<NativeSlot> slots, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        this.slots = slots;
        try {
            for (int i = 0, n = slots.size(); i < n; i++) {
                final ObjList<BoundExpression> operands = slots.getQuick(i).getOperands();
                final ObjList<Function> values = new ObjList<>(operands.size());
                functions.add(values);
                for (int j = 0, m = operands.size(); j < m; j++) {
                    values.add(instantiator.instantiateBatchExpression(operands.getQuick(j), input, null, context, null));
                }
                readers.add(slots.getQuick(i).newReader());
            }
        } catch (Throwable th) {
            freeFunctions(th);
            throw th;
        }
    }

    /** Ends the use of the object by a driver that called {@link #retain}. */
    @Override
    public void close() {
        assert users > 0;
        if (--users == 0) {
            CairoException.rethrowCleanupFailure(freeFunctions(null));
        }
    }

    private @Nullable Throwable freeFunctions(@Nullable Throwable failure) {
        for (int i = 0, n = functions.size(); i < n; i++) {
            failure = Misc.freeObjListBestEffort(failure, functions.getQuick(i));
        }
        functions.clear();
        return failure;
    }

    private static void setList(long state, int slot, ColumnView values, int type, int count, @Nullable MemoryTracker tracker) {
        final long descriptor = Unsafe.malloc(NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        try {
            NativeExecutionValues.describe(descriptor, values, type);
            NativeExpressions.setBindList(state, slot, descriptor, count, tracker);
        } finally {
            Unsafe.free(descriptor, NativeExpressions.COLUMN_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /** Sets {@code slot} of {@code state} to the first value of {@code values}; {@code bytes} is a buffer for a VARCHAR. */
    private static void setValue(long state, int slot, ColumnView values, int type, DirectUtf8Sink bytes, @Nullable MemoryTracker tracker) {
        final long data = values.getDataAddress();
        final long aux = values.getAuxAddress();
        switch (values.getLayout()) {
            case ColumnView.LAYOUT_ABSENT -> NativeExpressions.setBind(state, slot, 0, NativeExpressions.NULL_LENGTH, tracker);
            case ColumnView.LAYOUT_FIXED -> NativeExpressions.setBind(state, slot, data, ColumnType.sizeOf(type), tracker);
            case ColumnView.LAYOUT_STRING -> {
                final long text = data + Unsafe.getLong(aux);
                final int length = Unsafe.getInt(text);
                NativeExpressions.setBind(state, slot, text + Integer.BYTES, length < 0 ? NativeExpressions.NULL_LENGTH : length * Character.BYTES, tracker);
            }
            case ColumnView.LAYOUT_BINARY -> {
                final long value = data + Unsafe.getLong(aux);
                final long length = Unsafe.getLong(value);
                NativeExpressions.setBind(state, slot, value + Long.BYTES, length < 0 ? NativeExpressions.NULL_LENGTH : Math.toIntExact(length), tracker);
            }
            case ColumnView.LAYOUT_VARCHAR -> {
                final Utf8Sequence text = values.varchar(0, new Utf8SplitString());
                if (text == null) {
                    NativeExpressions.setBind(state, slot, 0, NativeExpressions.NULL_LENGTH, tracker);
                } else {
                    bytes.clear();
                    bytes.put(text);
                    NativeExpressions.setBind(state, slot, bytes.ptr(), bytes.size(), tracker);
                }
            }
            case ColumnView.LAYOUT_ARRAY -> {
                // the entry of a value: its offset, and its size
                final long entry = data + (Unsafe.getLong(aux) & ArrayTypeDriver.OFFSET_MAX);
                final int size = Unsafe.getInt(aux + Long.BYTES);
                if (size == 0) {
                    NativeExpressions.setBind(state, slot, 0, NativeExpressions.NULL_LENGTH, tracker);
                } else if (!ColumnType.isArrayWithWeakDims(type)) {
                    NativeExpressions.setBind(state, slot, entry, size, tracker);
                } else {
                    // the slot does not know the dimensions, which the type of the value tells
                    bytes.clear();
                    bytes.reserve(Long.BYTES + size);
                    Unsafe.putLong(bytes.ptr(), values.arrayAt(0, type, new BorrowedArray()).getType());
                    Vect.memcpy(bytes.ptr() + Long.BYTES, entry, size);
                    NativeExpressions.setBind(state, slot, bytes.ptr(), Long.BYTES + size, tracker);
                }
            }
            default -> throw new UnsupportedOperationException(ColumnType.nameOf(type));
        }
    }

    /** Gives {@code state}, a state of the program that charges {@code tracker}, the values {@link #open} computed. */
    void copyTo(long state, @Nullable MemoryTracker tracker) {
        assert readCount == slots.size();
        if (readCount == 0) {
            return;
        }
        try (DirectUtf8Sink bytes = new DirectUtf8Sink(16, true, MemoryTag.NATIVE_DEFAULT)) {
            final ColumnView view = new ColumnView();
            for (int i = 0; i < readCount; i++) {
                final NativeSlot slot = slots.getQuick(i);
                if (slot.isCheck()) {
                    continue;
                }
                buffers.getQuick(i).publish(view, null);
                if (slot.isList()) {
                    setList(state, i, view, slot.getType(), counts.getQuick(i), tracker);
                } else {
                    setValue(state, i, view, slot.getType(), bytes, tracker);
                }
            }
        }
    }

    /**
     * Computes the values the execution of {@code context}, whose rows come from {@code source}, has not computed yet.
     * A value that waits, such as a sub-query, suspends the open with a {@link QueryPendingException}; the next call
     * goes on where it waited, with what the value bound and read before.
     */
    void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        for (int n = slots.size(); readCount < n; readCount++) {
            final ObjList<Function> operands = functions.getQuick(readCount);
            while (readyCount < operands.size()) {
                startedCount = readyCount + 1;
                operands.getQuick(readyCount).init(source, context);
                readyCount++;
            }
            ColumnBuffer values = buffers.getQuiet(readCount);
            if (values == null) {
                values = new ColumnBuffer(slots.getQuick(readCount).getType(), context.getMemoryTracker(), 1);
                values.clear();
                buffers.extendAndSet(readCount, values);
            }
            counts.extendAndSet(readCount, readers.getQuick(readCount).read(operands, context, values));
            readyCount = 0;
            startedCount = 0;
        }
    }

    /** Ends the execution for a driver that called {@link #start}, and the execution with the last of them. */
    @Nullable Throwable release(@Nullable Throwable failure) {
        assert openUsers > 0;
        if (--openUsers > 0) {
            return failure;
        }
        for (int i = 0, n = Math.min(readCount + 1, functions.size()); i < n; i++) {
            failure = readers.getQuick(i).release(failure);
            final ObjList<Function> operands = functions.getQuick(i);
            for (int j = 0, m = i < readCount ? operands.size() : startedCount; j < m; j++) {
                failure = Function.cursorClosed(failure, operands.getQuick(j));
            }
        }
        failure = Misc.freeObjListBestEffort(failure, buffers);
        buffers.clear();
        counts.clear();
        readCount = 0;
        readyCount = 0;
        startedCount = 0;
        return failure;
    }

    /** Adds a driver to those that share the object. */
    void retain() {
        users++;
    }

    /** Begins the execution for a driver, before it calls {@link #open}. */
    void start() {
        openUsers++;
    }
}
