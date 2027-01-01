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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.scan.MorselFrame;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDictionaryFilter;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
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
 * batch, such as the count of a call that numbers its rows. The dictionary of a computed SYMBOL is that of the execution,
 * see {@link SharedDictionaries}: every driver knows the keys of all. The columns it computes for the view of an operator
 * lie in the {@link BatchView#getNativeOutputs memory of the view}, as those that Java computes do, and last
 * as long as the batch does. Columns that the caller reads before the next evaluation lie in the state.
 */
public final class NativeExpressionState implements ExecutionMemory.Kept, QuietCloseable {
    // the descriptors of the input's columns and the server columns, of which the expression reads those of
    // NativeExpression#getColumns, and of the fields of the input's RECORD columns
    private final int descriptorCount;
    private final KeptBlock descriptors;
    // describe the dictionaries of the SYMBOL columns the expression reads, by their place among those columns
    private final ObjList<NativeDictionary> dictionaries;
    private final NativeExecutionValues execution;
    // whether an expression reads or computes a SYMBOL, whose dictionaries take memory by the number of their keys
    private final boolean hasSymbols;
    // that of the Rust state and the descriptors, or null where the tracker of the query pays for what the state takes
    private final @Nullable ExecutionMemory memory;
    // the dictionaries of the SYMBOLs the expression computes, null when it computes none
    private final @Nullable SharedDictionaries shared;
    // the dictionaries of the SYMBOL expressions, by expression, null for any other
    private final ObjList<NativeSymbolTable> symbols;
    // null once the state closed
    private NativeExpression expression;
    // see #readFromTail
    private boolean hasExternalInput;
    private boolean isFromTail;
    private boolean isOpen;
    // the Rust state holds the values of the execution
    private boolean isStateOpen;
    // the state is a user of the shared dictionaries
    private boolean isSharing;
    // see #getLastFailedRow
    private int lastFailedRow;
    // where the last evaluation wrote the columns, or null for the state itself
    private @Nullable NativeOutputs outputs;
    // the Rust state, 0 until the first execution that finds none has fixed every value the state opens with
    private long state;
    // the address of the state's own values, which stay where they are
    private long stateValues;
    private @Nullable MemoryTracker tracker;
    // the address of the values the last evaluation wrote, those of the outputs or of the state itself
    private long values;

    /**
     * The state owns {@code execution}, and holds {@code expression} until it closes. {@code shared}: the dictionaries of
     * the SYMBOLs the expression computes, null when it computes none. {@code memory}: that of the Rust state, which stays
     * for the next execution then, or null.
     */
    NativeExpressionState(NativeExpression expression, @Nullable SharedDictionaries shared, NativeExecutionValues execution, @Nullable ExecutionMemory memory) {
        this.expression = expression.retain();
        this.shared = shared;
        this.execution = execution;
        this.memory = memory;
        this.descriptors = new KeptBlock(memory);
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
            dictionaries.add(isSymbol ? new NativeDictionary(memory) : null);
            hasSymbols |= isSymbol;
        }
        this.hasSymbols = hasSymbols;
        this.descriptorCount = expression.getInputColumnCount() + expression.getBindings().getServerExpressions().size() + expression.getBindings().getFieldCount();
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(release(null), execution);
        destroy();
        descriptors.destroy();
        Misc.freeObjListAndKeepObjects(dictionaries);
        final NativeExpression held = expression;
        expression = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, held));
    }

    /**
     * Has {@code dictionary}, which describes the dictionary of column {@code column} of the input for as long as the
     * execution is open, tell the keys of the values that the expressions compare the column with.
     */
    void addLookups(int column, NativeDictionary dictionary) {
        final ObjList<SymbolLookup> lookups = expression.getBindings().getLookups();
        for (int i = 0, n = lookups.size(); i < n; i++) {
            if (lookups.getQuick(i).column() == column) {
                dictionary.add(lookups.getQuick(i), execution);
            }
        }
    }

    /**
     * See {@link NativeExpression#addInputColumns}.
     */
    boolean addInputColumns(IntHashSet columns) {
        return expression.addInputColumns(columns);
    }

    /**
     * See {@link NativeExpression#addTestableColumns}.
     */
    void addTestableColumns(IntHashSet columns) {
        expression.addTestableColumns(columns);
    }

    /**
     * See {@link NativeExpression#canDeferOpen}.
     */
    boolean canDeferOpen() {
        return expression.canDeferOpen();
    }

    /**
     * Evaluates the expressions over the rows of {@code input}, at most {@code rowCount}, and returns the rows that
     * completed: a value that fails is an error of its cell, and any other failure ends the columns at its row and
     * waits in {@code error} for the reader of the rows before it, see {@link BatchOperator#deferRowError}. The columns
     * are valid until the next evaluation, and until {@code input} changes.
     */
    public int evaluate(BatchView input, int rowCount, AsyncQueryErrorState error) {
        return evaluate(input, null, rowCount, error);
    }

    /**
     * As {@link #evaluate(BatchView, int, AsyncQueryErrorState)}, for columns of the view that {@code outputs} belong to,
     * which last as long as those: a batch of a view that publishes keeps them for as long as it needs them.
     */
    public int evaluate(BatchView input, @Nullable NativeOutputs outputs, int rowCount, AsyncQueryErrorState error) {
        this.outputs = outputs;
        rowCount = execution.getServerColumns().compute(input, rowCount);
        describe(input, rowCount);
        if (outputs != null) {
            outputs.setFixedSize(expression.hasFixedSizeOutputs());
        }
        final int completed = execution.evaluate(state, descriptors.getAddress(), descriptorCount, rowCount, outputs);
        values = outputs != null ? outputs.getAddress() : stateValues;
        for (int i = 0, n = symbols.size(); i < n; i++) {
            final NativeSymbolTable dictionary = symbols.getQuick(i);
            if (dictionary != null && !dictionary.isShared()) {
                // the texts of a column that passes through may have moved as its dictionary grew
                dictionary.of(Unsafe.getLong(output(i) + NativeExpressions.OUTPUT_DESC_SYMBOLS_OFFSET));
            }
        }
        if (completed < rowCount) {
            BatchOperator.deferRowError(error, completed, getFailure(Unsafe.getLong(values + NativeExpressions.VALUES_DESC_FAILURE_OFFSET)));
        }
        return completed;
    }

    /**
     * Appends to {@code selected} the rows of {@code input} for which the only expression holds, a BOOLEAN, in ascending
     * order. The first row that fails raises its error once the rows before it are selected, or the last one after
     * {@link #readFromTail}. A wait raises its exception
     * with no row selected, as the next call evaluates them all again. A test before may have left {@code candidates} alone,
     * for which the operands of the ANDs at the top of the expression that {@code proven} names hold, see
     * {@link NativeExpressions#filter}.
     */
    void filter(BatchView input, long proven, long candidates, long firstCandidate, boolean isBackward, DirectIntList selected) {
        outputs = null;
        final int count = input.getRowCount();
        lastFailedRow = count - 1;
        final int rowCount = execution.getServerColumns().compute(input, count);
        describe(input, rowCount);
        final long size = selected.size();
        selected.ensureCapacity(rowCount);
        final int selectedCount = execution.filter(state, descriptors.getAddress(), descriptorCount, rowCount, proven, candidates, firstCandidate,
                isBackward, isFromTail, selected.getAddress() + size * Integer.BYTES);
        if (Unsafe.getLong(stateValues + NativeExpressions.VALUES_DESC_ERROR_COUNT_OFFSET) > 0) {
            final long error = Unsafe.getLong(stateValues + NativeExpressions.VALUES_DESC_ERRORS_OFFSET);
            lastFailedRow = Unsafe.getInt(error + NativeExpressions.CELL_ERROR_ROW_OFFSET);
            final RuntimeException failure = getFailure(error);
            // the call after a wait evaluates all rows again, so this one selects none
            if (!(failure instanceof QueryPendingException)) {
                selected.setPos(size + selectedCount);
            }
            throw failure;
        }
        selected.setPos(size + selectedCount);
        // the program reads the server column it has in every row, that of the row that ended the column too
        assert rowCount == count;
    }

    /**
     * The last row that failed of those of the last {@link #filter}, after it raised a failure and {@link #readFromTail}: the
     * last row of all where that was no error of a row, as it left them all untested.
     */
    int getLastFailedRow() {
        return lastFailedRow;
    }

    /**
     * Tests the only expression, a BOOLEAN, for rows {@code [rowLo, rowHi)} of {@code frame}, a Parquet frame, on the
     * dictionaries of its columns through {@code progress}, see {@link ParquetColumnResolver#filterByDictionaries}.
     */
    boolean filterByDictionaries(ParquetColumnResolver resolver, ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns, MorselFrame frame,
                                 int rowLo, int rowHi, ParquetDecodeProgress progress) {
        return filterByDictionaries(resolver, filter, consumedColumns, frame, rowLo, rowHi, progress, 0, -1);
    }

    boolean filterByDictionaries(ParquetColumnResolver resolver, ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns, MorselFrame frame,
                                 int rowLo, int rowHi, ParquetDecodeProgress progress, long initialKeptAddr, int initialKeptCount) {
        assert isStateOpen;
        return resolver.filterByDictionaries(frame.getParquetDecoder(), filter, consumedColumns, state, execution.scratchShare(), frame.getParquetRowGroup(),
                frame.toRowGroupRow(rowLo), frame.toRowGroupRow(rowHi), progress, initialKeptAddr, initialKeptCount);
    }

    /**
     * Has the SYMBOL expression {@code index} of every driver take its keys from {@code dictionary}, which other
     * expressions of the execution use too.
     */
    void share(int index, SharedDictionaries.Common dictionary) {
        assert shared != null;
        shared.share(index, dictionary);
    }

    /**
     * Initializes the operand functions of slots without reading their values or allocating native state yet, for
     * expressions where {@link #canDeferOpen()} holds. Call {@link #completeOpen} before evaluating rows.
     */
    void init(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        assert expression.canDeferOpen();
        if (!isOpen) {
            final MemoryTracker nextTracker = context.getMemoryTracker();
            if (memory == null && tracker != nextTracker) {
                destroy();
                descriptors.destroy();
            }
            tracker = nextTracker;
            isOpen = true;
        }
        execution.init(input, context);
    }

    /**
     * Completes an open started with {@link #init}, reading deferred slot values and creating the native state on first
     * batch use.
     */
    void completeOpen(SymbolTableSource input, SqlExecutionContext context) {
        assert expression.canDeferOpen();
        try {
            open(input, context);
        } catch (SqlException e) {
            throw CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
        }
    }

    /**
     * Fixes what the expression reads besides its input for the execution of {@code context}, whose rows come from
     * {@code input}. An open that a wait suspends goes on with the next call.
     */
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        if (!isOpen) {
            final MemoryTracker nextTracker = context.getMemoryTracker();
            if (memory == null && tracker != nextTracker) {
                destroy();
                descriptors.destroy();
            }
            tracker = nextTracker;
            isOpen = true;
        }
        execution.open(input, context);
        if (!isStateOpen) {
            if (descriptorCount > 0) {
                descriptors.get((long) descriptorCount * NativeExpressions.COLUMN_DESC_SIZE, tracker);
            }
            if (state == 0) {
                state = NativeExpressions.createState(expression.getProgram(), ExecutionMemory.allocator(memory, MemoryTag.NATIVE_DEFAULT, tracker));
                stateValues = NativeExpressions.values(state);
                if (memory != null) {
                    memory.add(this);
                }
            }
            if (shared != null) {
                if (!isSharing) {
                    final long dicts = shared.open(expression.getProgram(), tracker);
                    isSharing = true;
                    NativeExpressions.shareDictionaries(state, dicts);
                }
                for (int i = 0, n = symbols.size(); i < n; i++) {
                    final long dictionary = symbols.getQuick(i) != null ? shared.describe(i) : 0;
                    if (dictionary != 0) {
                        symbols.getQuick(i).of(dictionary);
                    }
                }
            }
            execution.openState(state);
            final IntList columns = expression.getColumns();
            for (int i = 0, n = dictionaries.size(); i < n; i++) {
                if (dictionaries.getQuick(i) != null) {
                    addLookups(columns.getQuick(i), dictionaries.getQuick(i));
                }
            }
            isStateOpen = true;
        }
    }

    /**
     * The columns of the input that the expression reads.
     */
    IntList getColumns() {
        return expression.getColumns();
    }

    /**
     * The types of {@link #getColumns}.
     */
    IntList getColumnTypes() {
        return expression.getColumnTypes();
    }

    /**
     * The Rust state of the open execution, for a kernel that evaluates the expression by itself, or 0 where it cannot, see
     * {@link NativeExpression#isSelfContained}.
     */
    public long getKernelState() {
        assert isStateOpen;
        return expression.isSelfContained() ? state : 0;
    }

    /**
     * See {@link NativeExpression#hasCostlyRows}.
     */
    boolean hasCostlyRows() {
        return expression.hasCostlyRows();
    }

    /**
     * See {@link NativeExpression#hasOpenTimeInputs}.
     */
    boolean hasOpenTimeInputs() {
        return expression.hasOpenTimeInputs();
    }

    /**
     * See {@link NativeExpression#isSelfContained}.
     */
    boolean isSelfContained() {
        return expression.isSelfContained();
    }

    /**
     * See {@link NativeExpression#shouldDeferFilterOpen}.
     */
    boolean shouldDeferFilterOpen() {
        return expression.shouldDeferFilterOpen();
    }

    /**
     * See {@link NativeExpression#isVolatile}.
     */
    boolean isVolatile() {
        return expression.isVolatile();
    }

    /**
     * The bytes that the values between the columns and the results may take, or 0 without a memory limit.
     */
    long getScratchShare() {
        return execution.scratchShare();
    }

    /**
     * The dictionary of the keys of the SYMBOL expression {@code index}, to which the evaluations of every driver add when
     * the expression computes the SYMBOL. Null for an expression of another type.
     */
    public @Nullable NativeSymbolTable getSymbolTable(int index) {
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
    public void publish(int index, int rowCount, ColumnView column) {
        column.ofOutput(output(index), rowCount, symbols.getQuick(index));
        column.setHasRowArrayTypes(ColumnType.isArray(expression.getType(index)));
        column.setDataOwner(outputs != null ? outputs.allocation : null);
        if (hasExternalInput && column.getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE) {
            column.markExternalPayload();
        }
    }

    /**
     * The consumer keeps the last rows: until the execution ends, {@link #filter} raises the error of the last row that fails
     * and selects none, as the rows before it do not matter.
     */
    void readFromTail() {
        isFromTail = true;
    }

    /**
     * Ends the execution, but for the columns of a batch that outlives it.
     */
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    /**
     * As {@link #release}; with {@code retainScratch} the Rust state keeps the memory of its values for the next
     * execution, unless values of varying sizes take part of it.
     */
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        isFromTail = false;
        isOpen = false;
        isStateOpen = false;
        outputs = null;
        values = 0;
        if (memory == null && (!retainScratch || hasSymbols || getVariableBytes() > 0)) {
            destroy();
            descriptors.destroy();
        }
        failure = NativeDictionary.releaseAll(dictionaries, execution.release(failure));
        for (int i = 0, n = symbols.size(); i < n; i++) {
            final NativeSymbolTable dictionary = symbols.getQuick(i);
            if (dictionary != null) {
                dictionary.clear();
            }
        }
        if (isSharing) {
            isSharing = false;
            shared.close();
        }
        return failure;
    }

    @Override
    public void destroy() {
        if (state != 0) {
            NativeExpressions.destroyState(state);
            state = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
    }

    @Override
    public void renew() {
        NativeExpressions.renewState(state, memory.getExcessBytes());
    }

    /**
     * The failure that the record at {@code cell} tells.
     */
    private RuntimeException getFailure(long cell) {
        final int kind = Unsafe.getShort(cell + NativeExpressions.CELL_ERROR_KIND_OFFSET) & 0xFFFF;
        return kind == NativeExpressions.ERROR_SERVER ? execution.getServerColumns().getFailure() : NativeExpressions.cellError(cell);
    }

    /**
     * Column {@code index} of those the expression reads, see {@link NativeExpression#getColumns}.
     */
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
        final long descriptors = this.descriptors.getAddress();
        hasExternalInput = false;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int index = columns.getQuick(i);
            final ColumnView column = columnAt(input, index);
            if (column.hasExternalPayload()) {
                hasExternalInput = true;
            }
            final long descriptor = descriptors + (long) index * NativeExpressions.COLUMN_DESC_SIZE;
            column.describe(descriptor, columnTypes.getQuick(i));
            final NativeDictionary dictionary = dictionaries.getQuick(i);
            if (dictionary != null) {
                Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, dictionary.describe(column, rowCount, tracker));
            }
        }
        final NativeBindings bindings = expression.getBindings();
        final int fieldLo = expression.getInputColumnCount() + bindings.getServerExpressions().size();
        for (int i = 0, n = bindings.getFieldCount(); i < n; i++) {
            execution.describeField(i, input.getColumn(bindings.getFieldColumn(i)), rowCount,
                    descriptors + (long) (fieldLo + i) * NativeExpressions.COLUMN_DESC_SIZE);
        }
    }

    /**
     * The address of the description of the last values of expression {@code index}.
     */
    private long output(int index) {
        return Unsafe.getLong(values + NativeExpressions.VALUES_DESC_OUTPUTS_OFFSET) + (long) index * NativeExpressions.OUTPUT_DESC_SIZE;
    }
}
