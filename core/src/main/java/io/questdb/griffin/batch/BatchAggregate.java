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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Hash aggregation: consumes its whole input into an {@link AggregateState}, then emits one row per group in
 * batches. A SYMBOL column key keeps its keys and the symbol table of the input column; a SYMBOL aggregate or
 * computed key serves its keys through itself. A state that reads no column over a source that knows its row count
 * reads no input. Its {@link AggregateInput} reads the input rows into the state, and its {@link GroupFinalizer} gives
 * the groups their values once the input is consumed.
 * <p>
 * Over the rows of a SAMPLE BY, which come with their buckets in ascending order, the aggregation streams: it emits
 * the groups of a bucket when the first row of the next bucket arrives, then drops them and restarts its aggregates.
 */
public final class BatchAggregate implements BatchOperator {
    // an aggregate of the row count alone reads no input row when its input reports its size
    static final BatchTraits ROW_COUNT_TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private final ObjList<ColumnBuffer> buffers = new ObjList<>();
    private final ObjList<Function> columns;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final GroupFinalizer finalizer;
    private final @Nullable BatchInterpolation interpolation;
    private final boolean isOpenWaiting;
    private final int keyCount;
    private final RecordMetadata metadata;
    private final AggregateInput rows;
    private final AggregateState state;
    // the aggregate counts the rows of its single group and reads no column, see BatchAggregateCompiler#isRowCountOnly
    private final boolean isRowCountOnly;
    private final IntList symbolColumnIndexes;
    private final ObjList<SymbolTable> symbolTables = new ObjList<>();
    private final BatchTraits traits;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long emittedCount;
    private int initializedKeys;
    private SymbolTableSource input;
    private boolean isAggregated;
    private boolean isInputNeeded;

    /**
     * Takes the functions of the state, {@code columns}, which read each output column from the groups: the key
     * columns, then the aggregates of the state, {@code rows} and {@code finalizer}. {@code symbolColumnIndexes} names
     * the input column whose symbol table each output column keeps, or -1. {@code isOpenWaiting}: a function of the
     * state or of the input can wait for WAL progress as it initializes, see {@link #waitsAtOpen}.
     * {@code interpolation}, which the aggregate appends each group to, holds the values a linear fill interpolates
     * between, or is null. {@code isRowCountOnly}: the plan counts the rows of the single group of {@code state},
     * whose kernels then read no column, see {@link BatchAggregateCompiler#isRowCountOnly}.
     */
    BatchAggregate(RecordMetadata metadata, ObjList<Function> columns, IntList symbolColumnIndexes, AggregateState state, AggregateInput rows,
                   GroupFinalizer finalizer, boolean isOpenWaiting, @Nullable BatchInterpolation interpolation, boolean isRowCountOnly) {
        assert !isRowCountOnly || state.isRowCountOnly() : "an aggregate of the row count reads its rows";
        this.metadata = metadata;
        this.columns = columns;
        this.symbolColumnIndexes = symbolColumnIndexes;
        this.state = state;
        this.isRowCountOnly = isRowCountOnly;
        this.traits = isRowCountOnly ? ROW_COUNT_TRAITS : BatchTraits.BLOCKING;
        this.rows = rows;
        this.finalizer = finalizer;
        this.isOpenWaiting = isOpenWaiting;
        this.interpolation = interpolation;
        this.keyCount = columns.size() - state.getAggregateCount();
        buffers.setPos(columns.size());
        symbolTables.setPos(columns.size());
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, finalizer);
        failure = Misc.freeBestEffort(failure, state);
        failure = Misc.freeObjListBestEffort(failure, columns);
        failure = Misc.freeObjListBestEffort(failure, state.getKeyFunctions());
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, rows));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        // the groups of a finished bucket come out before the rows of the next one
        if (isAggregated || !rows.consume(state, input)) {
            return emitBucket(output);
        }
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        return emit(output) ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columns.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final int index = symbolColumnIndexes.getQuick(columnIndex);
        return index >= 0 ? input.getSymbolTable(index) : resultSymbols(columnIndex);
    }

    @Override
    public boolean isDirectCount() {
        return state.isCountOnly();
    }

    @Override
    public boolean isInputSizeCalculated() {
        return isRowCountOnly;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int index = symbolColumnIndexes.getQuick(columnIndex);
        return index >= 0 ? input.newSymbolTable(index) : ((SymbolFunction) resultSymbols(columnIndex)).newSymbolTable();
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        input = rows.open(input, inputSize, executionContext);
        inputSize = rows.reportedSize(inputSize);
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        state.open(input, executionContext);
        finalizer.open(executionContext, state);
        for (int i = 0; i < keyCount; i++) {
            initializedKeys = i + 1;
            columns.getQuick(i).init(input, executionContext);
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            symbolTables.setQuick(i, ColumnType.isSymbol(metadata.getColumnType(i)) ? getSymbolTable(i) : null);
        }
        error.clear();
        emittedCount = 0;
        isAggregated = false;
        isInputNeeded = inputSize < 0 || !isRowCountOnly;
        if (!isInputNeeded) {
            state.aggregateRows(inputSize);
        }
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    @Override
    public boolean prepareInput() {
        return isInputNeeded;
    }

    @Override
    public long reportedSize(long inputSize) {
        return state.isGlobal() ? 1 : -1;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = finalizer.release(failure);
        failure = state.release(failure);
        failure = Function.cursorClosed(failure, columns, initializedKeys);
        initializedKeys = 0;
        failure = rows.release(failure);
        symbolTables.setAll(columns.size(), null);
        input = null;
        isAggregated = false;
        return failure;
    }

    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    /**
     * Emits the next batch of groups; true while groups remain.
     */
    private boolean emit(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (error.hasError()) {
            error.throwError();
        }
        if (!isAggregated) {
            finalizer.mergeInto(state, circuitBreaker);
            state.toFirstGroup();
            isAggregated = true;
        }
        final int rowCount = (int) Math.min(BatchRuntime.BATCH_ROW_COUNT, state.getGroupCount() - emittedCount);
        final int columnCount = columns.size();
        for (int i = 0; i < columnCount; i++) {
            final ColumnBuffer buffer = output.getBuffer(i, metadata.getColumnType(i), rowCount);
            buffer.clear();
            buffers.setQuick(i, buffer);
        }
        final int completed = state.emit(rowCount, buffers, columns, keyCount, interpolation, error);
        for (int i = 0; i < columnCount; i++) {
            buffers.getQuick(i).publish(output.getColumn(i), symbolTables.getQuick(i));
        }
        output.setRowCount(completed);
        emittedCount += completed;
        return emittedCount < state.getGroupCount();
    }

    /**
     * Emits the groups of a finished bucket, then drops them: the same input comes again, to continue at the next
     * bucket's first row once the output is drained.
     */
    private Progress emitBucket(BatchView output) {
        if (!emit(output)) {
            state.clearGroups();
            emittedCount = 0;
            isAggregated = false;
        }
        return Progress.HAVE_MORE_OUTPUT;
    }

    /**
     * The dictionary of a SYMBOL computed key or aggregate, which no input column holds: its function, or, for an
     * aggregate that a kernel evaluates, the dictionary of the computed argument whose keys its result keeps.
     */
    private SymbolTable resultSymbols(int columnIndex) {
        final Function column = columns.getQuick(columnIndex);
        return column != null ? (SymbolTable) column : state.getResultSymbols(columnIndex - keyCount);
    }
}
