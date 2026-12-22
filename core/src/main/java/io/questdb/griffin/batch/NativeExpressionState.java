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
import io.questdb.std.IntObjHashMap;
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
 * One Rust state serves the whole execution of the driver: it holds what lasts from batch to batch, such as the
 * dictionary of a computed SYMBOL or the count of a call that numbers its rows. The columns it computes for the view of
 * an operator lie in the {@link BatchView#getNativeOutputs memory of the view}, as those that Java computes do, and last
 * as long as the batch does. Columns that the caller reads before the next evaluation lie in the state.
 */
final class NativeExpressionState implements QuietCloseable {
    // the descriptors of the input's columns, of which the expression reads those of NativeExpression#getColumns, and of
    // the fields of its RECORD columns
    private final int descriptorCount;
    // describe the dictionaries of the SYMBOL columns the expression reads, by their place among those columns
    private final ObjList<NativeDictionary> dictionaries;
    // the rows of the input's columns that hold an error
    private final DirectIntList errorRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the errors of the cells of each expression in the last evaluation, null where no cell failed
    private final ObjList<IntObjHashMap<RuntimeException>> errors;
    private final NativeExecutionValues execution;
    // whether an expression reads or computes a SYMBOL, whose dictionaries take memory by the number of their keys
    private final boolean hasSymbols;
    private final IntList sortedRows = new IntList();
    // the dictionaries of the SYMBOL expressions, by expression, null for any other
    private final ObjList<NativeSymbolTable> symbols;
    private long descriptors;
    // null once the state closed
    private NativeExpression expression;
    private boolean isOpen;
    // the Rust state holds the values of the execution
    private boolean isStateOpen;
    // where the last evaluation wrote the columns, or null for the state itself
    private @Nullable NativeOutputs outputs;
    // the Rust state, 0 until the execution has fixed every value the first execution of the state opens with
    private long state;
    private @Nullable MemoryTracker tracker;

    /**
     * The state owns {@code execution}, and holds {@code expression} until it closes.
     */
    NativeExpressionState(NativeExpression expression, NativeExecutionValues execution) {
        this.expression = expression.retain();
        this.execution = execution;
        final int count = expression.getExpressionCount();
        this.errors = new ObjList<>(count);
        errors.setPos(count);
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
        this.descriptorCount = expression.getInputColumnCount() + expression.getBindings().getFieldCount();
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(Misc.freeObjListBestEffort(release(null), dictionaries), execution);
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
        describe(input, rowCount);
        final int errorCount;
        try {
            errorCount = execution.evaluate(state, input, descriptors, descriptorCount, rowCount, outputs);
        } finally {
            if (outputs != null) {
                outputs.measure(expression.hasFixedSizeOutputs());
            }
        }
        for (int i = 0, n = errors.size(); i < n; i++) {
            // a published column keeps the map it reads
            errors.setQuick(i, null);
            final NativeSymbolTable dictionary = symbols.getQuick(i);
            if (dictionary != null) {
                // the texts of the keys may have moved as the dictionary grew
                dictionary.of(Unsafe.getLong(output(i) + NativeExpressions.OUTPUT_DESC_SYMBOLS_OFFSET));
            }
        }
        return errorCount == 0 ? rowCount : collectErrors(errorCount, input, rowCount, error);
    }

    /**
     * Fixes what the expression reads besides its input for the execution of {@code context}, whose rows come from
     * {@code input}. An open that a wait suspends goes on with the next call.
     */
    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        if (!isOpen) {
            final MemoryTracker nextTracker = context.getMemoryTracker();
            if (tracker != nextTracker) {
                freeState();
                tracker = nextTracker;
            }
            isOpen = true;
            if (descriptors == 0 && descriptorCount > 0) {
                descriptors = Unsafe.calloc(descriptorBytes(), MemoryTag.NATIVE_DEFAULT);
            }
        }
        execution.open(input, context);
        if (!isStateOpen) {
            if (state == 0) {
                state = NativeExpressions.createState(expression.getProgram(), Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker), tracker);
            }
            execution.openState(state);
            isStateOpen = true;
        }
    }

    /**
     * The error of row {@code row}, a row {@link #findErrorRow} found.
     */
    RuntimeException getError(int index, int row) {
        return errors.getQuick(index).get(row);
    }

    /**
     * The first row before row {@code rowCount} whose value of expression {@code index} failed in the last evaluation,
     * or {@code rowCount}.
     */
    int findErrorRow(int index, int rowCount) {
        final IntObjHashMap<RuntimeException> cells = errors.getQuick(index);
        int first = rowCount;
        if (cells != null) {
            final int none = cells.getNoEntryKey();
            for (int row : cells.getKeys()) {
                if (row != none && row < first) {
                    first = row;
                }
            }
        }
        return first;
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
        column.setErrors(errors.getQuick(index));
    }

    /**
     * Ends the execution, but for the columns of a batch that outlives it.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    /**
     * As {@link #release}; with {@code retainScratch} the Rust state keeps its memory for the next execution, unless
     * values of varying sizes take part of it.
     */
    @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        isOpen = false;
        isStateOpen = false;
        outputs = null;
        if (!retainScratch || hasSymbols || getVariableBytes() > 0) {
            freeState();
            if (descriptors != 0) {
                Unsafe.free(descriptors, descriptorBytes(), MemoryTag.NATIVE_DEFAULT);
                descriptors = 0;
            }
            tracker = null;
        }
        failure = Misc.freeBestEffort(execution.release(failure), errorRows);
        for (int i = 0, n = dictionaries.size(); i < n; i++) {
            final NativeDictionary dictionary = dictionaries.getQuick(i);
            if (dictionary != null) {
                failure = dictionary.release(failure);
            }
        }
        for (int i = 0, n = errors.size(); i < n; i++) {
            errors.setQuick(i, null);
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

    private int collectErrors(int errorCount, BatchView input, int rowCount, AsyncQueryErrorState error) {
        final long address = NativeExpressions.errors(state);
        int completed = rowCount;
        RuntimeException failure = null;
        for (int i = 0; i < errorCount; i++) {
            final long cell = address + (long) i * NativeExpressions.CELL_ERROR_SIZE;
            final int row = Unsafe.getInt(cell + NativeExpressions.CELL_ERROR_ROW_OFFSET);
            final int index = Unsafe.getShort(cell + NativeExpressions.CELL_ERROR_ROOT_OFFSET) & 0xFFFF;
            final RuntimeException exception;
            if ((Unsafe.getShort(cell + NativeExpressions.CELL_ERROR_KIND_OFFSET) & 0xFFFF) == NativeExpressions.ERROR_INPUT) {
                final int inputColumn = (int) Unsafe.getLong(cell + NativeExpressions.CELL_ERROR_A_OFFSET);
                exception = input.getColumn(inputColumn).physicalRowError((int) Unsafe.getLong(cell + NativeExpressions.CELL_ERROR_B_OFFSET));
            } else {
                exception = execution.cellError(cell);
            }
            if (ColumnBuffer.isValueError(exception)) {
                IntObjHashMap<RuntimeException> cells = errors.getQuick(index);
                if (cells == null) {
                    cells = new IntObjHashMap<>();
                    errors.setQuick(index, cells);
                }
                cells.put(row, exception);
            } else if (row < completed || failure == null && row == completed) {
                completed = row;
                failure = exception;
            }
        }
        if (failure != null) {
            BatchOperator.deferRowError(error, completed, failure);
        }
        return completed;
    }

    /**
     * Describes the columns of {@code input} the expression reads, where they stand and through their own mappings, and
     * the fields of the RECORD columns it reads for the {@code rowCount} rows.
     */
    private void describe(BatchView input, int rowCount) {
        final IntList columns = expression.getColumns();
        final IntList columnTypes = expression.getColumnTypes();
        boolean hasErrors = false;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int index = columns.getQuick(i);
            final ColumnView column = input.getColumn(index);
            final long descriptor = descriptors + (long) index * NativeExpressions.COLUMN_DESC_SIZE;
            column.describe(descriptor, columnTypes.getQuick(i));
            final NativeDictionary dictionary = dictionaries.getQuick(i);
            if (dictionary != null) {
                Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, dictionary.describe(column, tracker));
            }
            hasErrors |= column.hasRowErrors();
        }
        final NativeBindings bindings = expression.getBindings();
        for (int i = 0, n = bindings.getFieldCount(); i < n; i++) {
            execution.describeField(i, input.getColumn(bindings.getFieldColumn(i)), rowCount,
                    descriptors + (long) (expression.getInputColumnCount() + i) * NativeExpressions.COLUMN_DESC_SIZE);
        }
        if (hasErrors) {
            describeErrors(input, columns);
        }
    }

    /**
     * Adds to the descriptors of {@code columns} the rows that hold an error, which the expressions that read them
     * fail with.
     */
    private void describeErrors(BatchView input, IntList columns) {
        errorRows.clear();
        for (int i = 0, n = columns.size(); i < n; i++) {
            sortedRows.clear();
            input.getColumn(columns.getQuick(i)).readErrorRows(sortedRows);
            sortedRows.sortGroups(1);
            for (int j = 0, m = sortedRows.size(); j < m; j++) {
                errorRows.add(sortedRows.getQuick(j));
            }
            Unsafe.putLong(descriptors + (long) columns.getQuick(i) * NativeExpressions.COLUMN_DESC_SIZE
                    + NativeExpressions.COLUMN_DESC_ERROR_COUNT_OFFSET, sortedRows.size());
        }
        // the list stands still once every column added its rows
        long rows = errorRows.getAddress();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final long descriptor = descriptors + (long) columns.getQuick(i) * NativeExpressions.COLUMN_DESC_SIZE;
            final long count = Unsafe.getLong(descriptor + NativeExpressions.COLUMN_DESC_ERROR_COUNT_OFFSET);
            if (count > 0) {
                Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_ERRORS_OFFSET, rows);
                rows += count * Integer.BYTES;
            }
        }
    }

    private long descriptorBytes() {
        return (long) descriptorCount * NativeExpressions.COLUMN_DESC_SIZE;
    }

    private void freeState() {
        if (state != 0) {
            NativeExpressions.destroyState(state);
            state = 0;
        }
    }

    /** The address of the description of the last values of expression {@code index}. */
    private long output(int index) {
        final long outputs = this.outputs != null ? this.outputs.getDescriptions() : NativeExpressions.outputs(state);
        return outputs + (long) index * NativeExpressions.OUTPUT_DESC_SIZE;
    }
}
