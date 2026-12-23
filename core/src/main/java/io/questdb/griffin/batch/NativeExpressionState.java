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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The evaluation of a {@link NativeExpression} by one driver of an execution: it fixes what the expression reads besides
 * its input as the execution opens, see {@link NativeExecutionValues}, evaluates the expressions over the columns of each
 * batch in place, and publishes their columns without copying them.
 * <p>
 * One Rust state serves the executions of the driver, one after another: in each it holds what lasts from batch to
 * batch, such as the dictionary of a computed SYMBOL or the count of a call that numbers its rows. The columns it computes for the view of
 * an operator lie in the {@link BatchView#getNativeOutputs memory of the view}, as those that Java computes do, and last
 * as long as the batch does. Columns that the caller reads before the next evaluation lie in the state.
 */
final class NativeExpressionState implements QuietCloseable {
    // the most bytes that a state keeps between two executions: a larger one takes little time to make next to what it
    // computes
    private static final int MAX_IDLE_BYTES = 6 * 1024;
    // the descriptors of the input's columns and the server columns, of which the expression reads those of
    // NativeExpression#getColumns, and of the fields of the input's RECORD columns
    private final int descriptorCount;
    // describe the dictionaries of the SYMBOL columns the expression reads, by their place among those columns
    private final ObjList<NativeDictionary> dictionaries;
    private final NativeExecutionValues execution;
    // whether an expression reads or computes a SYMBOL, whose dictionaries take memory by the number of their keys
    private final boolean hasSymbols;
    // the dictionaries of the SYMBOL expressions, by expression, null for any other
    private final ObjList<NativeSymbolTable> symbols;
    private long descriptors;
    // null once the state closed
    private NativeExpression expression;
    // see #keep
    private boolean isKept;
    private boolean isOpen;
    // the Rust state holds the values of the execution
    private boolean isStateOpen;
    // where the last evaluation wrote the columns, or null for the state itself
    private @Nullable NativeOutputs outputs;
    // the Rust state, 0 until the first execution that finds none has fixed every value the state opens with
    private long state;
    private @Nullable MemoryTracker tracker;
    // the address of the values the last evaluation wrote, those of the outputs or of the state itself
    private long values;

    /**
     * The state owns {@code execution}, and holds {@code expression} until it closes.
     */
    NativeExpressionState(NativeExpression expression, NativeExecutionValues execution) {
        this.expression = expression.retain();
        this.execution = execution;
        final int count = expression.getExpressionCount();
        this.symbols = new ObjList<>(count);
        boolean hasSymbols = false;
        for (int i = 0; i < count; i++) {
            final boolean isSymbol = ColumnType.isSymbol(expression.getType(i));
            symbols.add(isSymbol ? new NativeSymbolTable() : null);
            hasSymbols |= isSymbol;
        }
        final IntList columnTypes = expression.getColumnTypes();
        this.dictionaries = new ObjList<>(columnTypes.size());
        for (int i = 0, n = columnTypes.size(); i < n; i++) {
            final boolean isSymbol = ColumnType.isSymbol(columnTypes.getQuick(i));
            dictionaries.add(isSymbol ? new NativeDictionary() : null);
            hasSymbols |= isSymbol;
        }
        this.hasSymbols = hasSymbols;
        this.descriptorCount = expression.getInputColumnCount() + expression.getBindings().getServerExpressions().size() + expression.getBindings().getFieldCount();
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(Misc.freeObjListBestEffort(release(null), dictionaries), execution);
        freeState();
        final NativeExpression held = expression;
        expression = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, held));
    }

    /** Whether a row can evaluate before its consumer reads it, see {@link NativeExpression#canReadAhead}. */
    boolean canReadAhead() {
        return expression.canReadAhead();
    }

    /**
     * Evaluates the expressions over the rows of {@code input}, at most {@code rowCount}, and returns the rows that
     * completed: a value that fails is an error of its cell, and any other failure ends the columns at its row and
     * waits in {@code error} for the reader of the rows before it, see {@link BatchOperator#deferRowError}. The columns
     * are valid until the next evaluation, and until {@code input} changes.
     */
    int evaluate(BatchView input, int rowCount, AsyncQueryErrorState error) {
        return evaluate(input, null, rowCount, error);
    }

    /**
     * As {@link #evaluate(BatchView, int, AsyncQueryErrorState)}, for columns of the view that {@code outputs} belong to,
     * which last as long as those: a batch of a view that publishes keeps them for as long as it needs them.
     */
    int evaluate(BatchView input, @Nullable NativeOutputs outputs, int rowCount, AsyncQueryErrorState error) {
        this.outputs = outputs;
        rowCount = execution.getServerColumns().compute(input, rowCount);
        describe(input, rowCount);
        final int completed;
        try {
            completed = execution.evaluate(state, descriptors, descriptorCount, rowCount, outputs);
        } finally {
            if (outputs != null) {
                outputs.measure(expression.hasFixedSizeOutputs());
            }
        }
        values = outputs != null ? outputs.getAddress() : NativeExpressions.values(state);
        for (int i = 0, n = symbols.size(); i < n; i++) {
            final NativeSymbolTable dictionary = symbols.getQuick(i);
            if (dictionary != null) {
                // the texts of the keys may have moved as the dictionary grew
                dictionary.of(Unsafe.getLong(output(i) + NativeExpressions.OUTPUT_DESC_SYMBOLS_OFFSET));
            }
        }
        if (completed < rowCount) {
            BatchOperator.deferRowError(error, completed, getFailure());
        }
        return completed;
    }

    /**
     * Has the Rust state stay from one execution to the next, unless it is large, which spares a query of few rows the
     * making of one. For the operators of a pipeline, of which a plan has few: the states of the arguments of its
     * aggregate and window functions would add up.
     */
    NativeExpressionState keep() {
        isKept = expression.getIdleStateSize() + descriptorBytes() <= MAX_IDLE_BYTES;
        return this;
    }

    /**
     * Fixes what the expression reads besides its input for the execution of {@code context}, whose rows come from
     * {@code input}. An open that a wait suspends goes on with the next call.
     */
    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        if (!isOpen) {
            final MemoryTracker nextTracker = context.getMemoryTracker();
            if (tracker != nextTracker) {
                freeScratch(nextTracker);
            }
            isOpen = true;
            if (descriptors == 0 && descriptorCount > 0) {
                descriptors = Unsafe.calloc(descriptorBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        }
        execution.open(input, context);
        if (!isStateOpen) {
            if (state == 0) {
                state = NativeExpressions.createState(expression.getProgram(), Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker));
            }
            execution.openState(state);
            isStateOpen = true;
        }
    }

    /**
     * The first row before row {@code rowCount} whose value of expression {@code index} failed in the last evaluation,
     * or {@code rowCount}.
     */
    int findErrorRow(int index, int rowCount) {
        final long output = output(index);
        return Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_ERROR_COUNT_OFFSET) == 0 ? rowCount : Math.min(rowCount,
                Unsafe.getInt(Unsafe.getLong(output + NativeExpressions.OUTPUT_DESC_ERRORS_OFFSET) + NativeExpressions.CELL_ERROR_ROW_OFFSET));
    }

    /**
     * The error of the row that {@link #findErrorRow} found.
     */
    RuntimeException getFirstError(int index) {
        return NativeExpressions.cellError(Unsafe.getLong(output(index) + NativeExpressions.OUTPUT_DESC_ERRORS_OFFSET));
    }

    /**
     * The dictionary of the keys of the SYMBOL expression {@code index}, which each evaluation adds to.
     */
    NativeSymbolTable getSymbolTable(int index) {
        return symbols.getQuick(index);
    }

    /**
     * The bytes the texts and arrays of the last evaluation into the state take, but for those that point into its input,
     * and the memory the state keeps for those it computes on the way.
     */
    long getVariableBytes() {
        return state != 0 ? NativeExpressions.variableBytes(state) : 0;
    }

    /**
     * Publishes the column of expression {@code index} for the {@code rowCount} rows the last evaluation completed.
     */
    void publish(int index, int rowCount, ColumnView column) {
        column.ofOutput(output(index), rowCount, symbols.getQuick(index));
        column.setHasRowArrayTypes(ColumnType.isArray(expression.getType(index)));
        column.setDataOwner(outputs != null ? outputs.allocation : null);
    }

    /**
     * Ends the execution, but for the columns of a batch that outlives it.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    /**
     * As {@link #release}; with {@code retainScratch} the Rust state keeps the memory of its values for the next
     * execution, unless values of varying sizes take part of it.
     */
    @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        isOpen = false;
        isStateOpen = false;
        outputs = null;
        values = 0;
        if (!retainScratch || hasSymbols || getVariableBytes() > 0) {
            freeScratch(null);
        }
        failure = execution.release(failure);
        for (int i = 0, n = dictionaries.size(); i < n; i++) {
            final NativeDictionary dictionary = dictionaries.getQuick(i);
            if (dictionary != null) {
                failure = dictionary.release(failure);
            }
        }
        for (int i = 0, n = symbols.size(); i < n; i++) {
            final NativeSymbolTable dictionary = symbols.getQuick(i);
            if (dictionary != null) {
                dictionary.clear();
            }
        }
        return failure;
    }

    /**
     * Appends to {@code selected} the rows of the last evaluation, one of {@code rowCount} rows, where the BOOLEAN
     * expression {@code index} is true.
     */
    void select(int index, int rowCount, DirectIntList selected) {
        final long size = selected.size();
        selected.ensureCapacity(rowCount);
        selected.setPos(size + NativeExpressions.select(state, index, rowCount, selected.getAddress() + size * Integer.BYTES));
    }

    /** The failure that ended the last batch, which is not that of a value. */
    private RuntimeException getFailure() {
        final long cell = Unsafe.getLong(values + NativeExpressions.VALUES_DESC_FAILURE_OFFSET);
        final int kind = Unsafe.getShort(cell + NativeExpressions.CELL_ERROR_KIND_OFFSET) & 0xFFFF;
        return kind == NativeExpressions.ERROR_SERVER ? execution.getServerColumns().getFailure() : NativeExpressions.cellError(cell);
    }

    /** Column {@code index} of those the expression reads, see {@link NativeExpression#getColumns}. */
    private ColumnView columnAt(BatchView input, int index) {
        final int count = expression.getInputColumnCount();
        return index < count ? input.getColumn(index) : execution.getServerColumns().getColumn(index - count);
    }

    /**
     * Describes the columns of {@code input} the expression reads, where they stand and through their own mappings, and
     * the fields of the RECORD columns it reads for the {@code rowCount} rows.
     */
    private void describe(BatchView input, int rowCount) {
        final IntList columns = expression.getColumns();
        final IntList columnTypes = expression.getColumnTypes();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int index = columns.getQuick(i);
            final ColumnView column = columnAt(input, index);
            final long descriptor = descriptors + (long) index * NativeExpressions.COLUMN_DESC_SIZE;
            column.describe(descriptor, columnTypes.getQuick(i));
            final NativeDictionary dictionary = dictionaries.getQuick(i);
            if (dictionary != null) {
                Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, dictionary.describe(column, tracker));
            }
        }
        final NativeBindings bindings = expression.getBindings();
        final int fieldLo = expression.getInputColumnCount() + bindings.getServerExpressions().size();
        for (int i = 0, n = bindings.getFieldCount(); i < n; i++) {
            execution.describeField(i, input.getColumn(bindings.getFieldColumn(i)), rowCount,
                    descriptors + (long) (fieldLo + i) * NativeExpressions.COLUMN_DESC_SIZE);
        }
    }

    private long descriptorBytes() {
        return (long) descriptorCount * NativeExpressions.COLUMN_DESC_SIZE;
    }

    /** Frees the values of the Rust state, and charges those of the next execution to {@code nextTracker}. */
    private void freeScratch(@Nullable MemoryTracker nextTracker) {
        if (!isKept) {
            freeState();
        } else if (state != 0) {
            NativeExpressions.renewState(state, Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, nextTracker));
        }
        tracker = nextTracker;
    }

    private void freeState() {
        if (state != 0) {
            NativeExpressions.destroyState(state);
            state = 0;
        }
        if (descriptors != 0) {
            Unsafe.free(descriptors, descriptorBytes(), MemoryTag.NATIVE_DEFAULT);
            descriptors = 0;
        }
    }

    /** The address of the description of the last values of expression {@code index}. */
    private long output(int index) {
        return Unsafe.getLong(values + NativeExpressions.VALUES_DESC_OUTPUTS_OFFSET) + (long) index * NativeExpressions.OUTPUT_DESC_SIZE;
    }
}
