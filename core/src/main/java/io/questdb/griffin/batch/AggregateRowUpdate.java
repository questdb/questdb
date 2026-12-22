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
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

/**
 * The update of the groups of an aggregation by one row at a time, whose arguments functions compute for the row as
 * legacy's functions read them, for an aggregation whose keys or arguments wait for WAL progress or draw random values,
 * or that reads its rows through an order-sensitive chain, see {@link BatchAggregateCompiler#readsRowByRow}: a value is
 * computed when the update of the row reads it, in legacy's order, so a wait, a draw and a failure happen at the rows
 * and in the order legacy's functions read them.
 * <p>
 * The update of a row runs call after call. A call computes the arguments that decide whether its kernel reads its first
 * argument at the row, then that argument when the kernel reads it, see {@link AggregateKernel#isDemanded}, then adds
 * the row to its group's state. A wait in an argument interrupts the update: the same update made again resumes at that
 * call, the calls before it updated and the values the arguments computed before the wait memoized. A completed update
 * clears the memoized values, for the next row to compute its own.
 * <p>
 * An argument's buffer holds the value of the row; a STRING, a VARCHAR or an array value reaches its kernel as the
 * entry of the value in the buffer, see {@link AggregateArguments}, which the scratch holds.
 */
final class AggregateRowUpdate implements QuietCloseable {
    // the scratch: the state address of the row, the row's index among the rows that start groups, 0, its token, the
    // input table of each call whose kernel reads one, see AggregateKernel, and the entry of each argument of a value
    // of variable size
    private static final long FIRST_ROW = Long.BYTES;
    private static final long TABLES = 3 * Long.BYTES;
    private static final long TOKEN = 2 * Long.BYTES;
    private final BorrowedArray array = new BorrowedArray();
    // a buffer of one value per argument, the arguments of each call in call order
    private final ObjList<ColumnBuffer> buffers = new ObjList<>();
    // the number of arguments of each call that its kernel reads, and the index of the first in functions
    private final IntList counts = new IntList();
    // the byte offset in the scratch of the entry of each argument of a value of variable size, or -1
    private final IntList entryOffsets = new IntList();
    // the view of the value of an argument of variable size, which its entry points into
    private final ColumnView entryView = new ColumnView();
    private final @Nullable IntList filterOffsets;
    // The first predicate of each call in functions, evaluated outermost first.
    private final @Nullable IntList filterStarts;
    private final ObjList<Function> functions = new ObjList<>();
    private final ObjList<AggregateKernel> kernels;
    private final IntList offsets;
    private final ObjList<MemoizerFunction> saved;
    private final int scratchSize;
    private final IntList starts = new IntList();
    // the byte offset in the scratch of the input table of each call whose kernel reads one, or -1
    private final IntList tableOffsets = new IntList();
    // the address of the value of each argument, which its buffer or its entry holds from open on
    private final LongList values = new LongList();
    private final Utf8SplitString varchar = new Utf8SplitString();
    // the call an interrupted update resumes at, -1 between updates
    private int call = -1;
    // Number of this call's arguments already read in evaluation order. Their buffers survive a wait in the next one.
    private int completedArguments;
    private int completedFilters;
    private int initializedFunctions;
    private long scratch;
    private MemoryTracker tracker;

    /**
     * The update of the kernels at {@code offsets} of the states of a group, the kernels of {@code calls}, over rows of
     * {@code input}, which {@code schema} describes, both borrowed; the caller frees it with {@link #close()}.
     * {@code saved}: the list the memoizers of the arguments join, which also holds those of the computed keys, and
     * whose values a completed update clears.
     */
    AggregateRowUpdate(ObjList<FunctionExpression> calls, ObjList<AggregateKernel> kernels, IntList offsets, @Nullable IntList filterOffsets,
                       OutputSchema schema, RecordMetadata input, FunctionInstantiator instantiator, SqlExecutionContext context,
                       ObjList<MemoizerFunction> saved) throws SqlException {
        this.filterOffsets = filterOffsets;
        this.filterStarts = filterOffsets == null ? null : new IntList(calls.size() + 1);
        this.kernels = kernels;
        this.offsets = offsets;
        this.saved = saved;
        long scratchSize = TABLES;
        try {
            for (int i = 0, n = calls.size(); i < n; i++) {
                final AggregateKernel kernel = kernels.getQuick(i);
                final int count = kernel.argumentCount();
                starts.add(functions.size());
                counts.add(count);
                for (int j = 0; j < count; j++) {
                    final BoundExpression argument = calls.getQuick(i).argumentAt(j);
                    final int type = AggregateArguments.valueType(kernel.argumentType(j), argument);
                    buffers.add(new ColumnBuffer(type, null, 0));
                    functions.add(BatchExpression.recordFunction(argument, schema, input, instantiator, context, saved));
                }
                if (count > 1 || kernel.readsOrder()) {
                    tableOffsets.add((int) scratchSize);
                    scratchSize += (long) (count + (kernel.readsOrder() ? 1 : 0)) * Long.BYTES;
                } else {
                    tableOffsets.add(-1);
                }
            }
            if (filterStarts != null) {
                for (int i = 0, n = calls.size(); i < n; i++) {
                    final FunctionExpression call = calls.getQuick(i);
                    FunctionFactoryDescriptor overload = call.getOverload();
                    int at = call.getArgumentCount();
                    filterStarts.add(functions.size());
                    while (overload.getImplementation() instanceof FilteredAggregateFactory filter) {
                        functions.add(BatchExpression.recordFunction(call.argumentAt(--at), schema, input, instantiator, context, saved));
                        overload = filter.getBase();
                    }
                }
                filterStarts.add(functions.size());
            }
            for (int i = 0, n = buffers.size(); i < n; i++) {
                final int type = buffers.getQuick(i).getType();
                if (ColumnType.isVarcharOrString(type) || ColumnType.isArray(type)) {
                    entryOffsets.add((int) scratchSize);
                    scratchSize += 1L << AggregateArguments.shiftOf(type);
                } else {
                    entryOffsets.add(-1);
                }
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
        this.scratchSize = (int) scratchSize;
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(release(null), functions);
        functions.clear();
        failure = Misc.freeObjListBestEffort(failure, buffers);
        buffers.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    void clearArguments() {
        for (int i = 0, n = saved.size(); i < n; i++) {
            saved.getQuick(i).clearMemo();
        }
    }

    boolean isInterrupted() {
        return call >= 0;
    }

    void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
        tracker = context.getMemoryTracker();
        // an open that a wait interrupted runs again, keeping what it allocated
        if (scratch == 0) {
            scratch = Unsafe.malloc(scratchSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
            Unsafe.putInt(scratch + FIRST_ROW, 0);
            values.clear();
            for (int i = 0, n = buffers.size(); i < n; i++) {
                final ColumnBuffer buffer = buffers.getQuick(i);
                buffer.reopen(tracker, 1);
                // Fixed-width inputs keep one cell until the cursor closes. A variable-width input keeps its entry
                // in scratch and its payload in the buffer.
                final int entryOffset = entryOffsets.getQuick(i);
                values.add(entryOffset < 0 ? buffer.appendFixedRows(1) : scratch + entryOffset);
            }
        }
        for (int i = 0, n = functions.size(); i < n; i++) {
            initializedFunctions = i + 1;
            functions.getQuick(i).init(symbols, context);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Function.cursorClosed(failure, functions, initializedFunctions);
        initializedFunctions = 0;
        for (int i = 0, n = buffers.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, buffers.getQuick(i));
        }
        if (scratch != 0) {
            scratch = Unsafe.free(scratch, scratchSize, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
        }
        call = -1;
        return failure;
    }

    /**
     * Forgets an interrupted update, as an execution ends.
     */
    void reset() {
        call = -1;
    }

    /**
     * Restarts the functions of the arguments, as legacy restarts the functions of a SAMPLE BY at every bucket.
     */
    void toTop() {
        assert call < 0 : "a bucket ends between the updates of its rows";
        GroupByUtils.toTop(functions);
    }

    /**
     * The dictionary that resolves the keys of the SYMBOL argument of call {@code call}, null for an argument of another
     * type: the SYMBOL function, which resolves the keys it hands out.
     */
    @Nullable SymbolTable symbols(int call) {
        if (counts.getQuick(call) == 0) {
            return null;
        }
        return functions.getQuick(starts.getQuick(call)) instanceof SymbolTable symbols ? symbols : null;
    }

    /**
     * Adds the row {@code record} reads, whose token is {@code token}, see {@link AggregateKernelSet}, to the group whose
     * states are at {@code state}, which the row starts when {@code isNew}; resumes at the call a wait interrupted when
     * the same row comes again. A kernel that reads no argument reads the ordinal of the grouping set at
     * {@code groupingSet}.
     */
    void update(long state, Record record, long token, boolean isNew, long groupingSet) {
        Unsafe.putLong(scratch, state);
        Unsafe.putLong(scratch + TOKEN, token);
        if (call < 0) {
            call = 0;
            completedArguments = 0;
            completedFilters = 0;
        }
        for (int n = kernels.size(); call < n; call++) {
            final AggregateKernel kernel = kernels.getQuick(call);
            final long offset = offsets.getQuick(call);
            boolean startsGroup = isNew;
            final int flag = filterOffsets == null ? -1 : filterOffsets.getQuick(call);
            if (flag >= 0) {
                if (!accepts(record)) {
                    if (isNew) {
                        kernel.empty(state + offset);
                        Unsafe.putByte(state + flag, (byte) 0);
                    }
                    completedFilters = 0;
                    continue;
                }
                startsGroup = isNew || Unsafe.getByte(state + flag) == 0;
            }
            final int start = starts.getQuick(call);
            final int count = counts.getQuick(call);
            final long inputs = count == 0 ? groupingSet : inputs(call, kernel);
            if (count > 1 && !kernel.hasDemandPass()) {
                // a kernel of several arguments that reads every one at every row reads them in order
                while (completedArguments < count) {
                    compute(start + completedArguments, record);
                    completedArguments++;
                }
            } else {
                // the arguments that decide whether the kernel reads its first one, which legacy's function reads first
                while (completedArguments < count - 1) {
                    compute(start + 1 + completedArguments, record);
                    completedArguments++;
                }
                if (count > 0 && kernel.isDemanded(startsGroup ? 0 : state + offset, inputs, 0)) {
                    compute(start, record);
                }
            }
            if (startsGroup) {
                kernel.first(scratch, offset, inputs, scratch + FIRST_ROW, 1);
            }
            if (!startsGroup || kernel.isStartedEmpty()) {
                kernel.next(scratch, offset, inputs, 1);
            }
            if (flag >= 0) {
                Unsafe.putByte(state + flag, (byte) 1);
                completedFilters = 0;
            }
            completedArguments = 0;
        }
        call = -1;
        clearArguments();
    }

    /** A predicate that already accepted this row need not run again after a later predicate or argument waits. */
    private boolean accepts(Record record) {
        assert filterStarts != null;
        final int start = filterStarts.getQuick(call);
        final int end = filterStarts.getQuick(call + 1);
        while (start + completedFilters < end) {
            if (!functions.getQuick(start + completedFilters).getBool(record)) {
                return false;
            }
            completedFilters++;
        }
        return true;
    }

    private void compute(int argument, Record record) {
        final ColumnBuffer buffer = buffers.getQuick(argument);
        final Function function = functions.getQuick(argument);
        // Numeric getters overwrite the cell without moving the buffer's append position.
        switch (buffer.getType()) {
            case ColumnType.INT -> Unsafe.putInt(values.getQuick(argument), function.getInt(record));
            case ColumnType.LONG -> Unsafe.putLong(values.getQuick(argument), function.getLong(record));
            case ColumnType.FLOAT -> Unsafe.putFloat(values.getQuick(argument), function.getFloat(record));
            case ColumnType.DOUBLE -> Unsafe.putDouble(values.getQuick(argument), function.getDouble(record));
            default -> computeBuffered(argument, record, buffer, function);
        }
    }

    private void computeBuffered(int argument, Record record, ColumnBuffer buffer, Function function) {
        buffer.clear();
        buffer.append(function, record);
        final int entryOffset = entryOffsets.getQuick(argument);
        if (entryOffset >= 0) {
            buffer.publish(entryView, null);
            AggregateArguments.putEntry(entryView, 0, buffer.getType(), scratch + entryOffset, varchar, array);
        }
    }

    /**
     * The inputs of the row as the kernel of call {@code call}, which reads an argument, reads them: the value of its
     * only argument, or its input table.
     */
    private long inputs(int call, AggregateKernel kernel) {
        final int count = counts.getQuick(call);
        final int tableOffset = tableOffsets.getQuick(call);
        if (tableOffset < 0) {
            return values.getQuick(starts.getQuick(call));
        }
        final long table = scratch + tableOffset;
        final int start = starts.getQuick(call);
        for (int i = 0; i < count; i++) {
            Unsafe.putLong(table + ((long) i << 3), values.getQuick(start + i));
        }
        if (kernel.readsOrder()) {
            Unsafe.putLong(table + ((long) count << 3), scratch + TOKEN);
        }
        return table;
    }
}
