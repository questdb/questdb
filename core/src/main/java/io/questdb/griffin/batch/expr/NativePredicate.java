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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.scan.MorselFrame;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDictionaryFilter;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * A predicate over the rows of batches as one driver of an execution evaluates it, in the Rust expression engine: a call
 * evaluates all rows of a batch at once.
 */
public final class NativePredicate implements BatchPredicate {
    private final ColumnView column = new ColumnView();
    // the failure that stopped the evaluation before a row, no error of its value
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final NativeExpressionState state;
    // the rows the last evaluation completed
    private int rowCount;

    private NativePredicate(NativeExpressionState state) {
        this.state = state;
    }

    /**
     * The predicate over rows of {@code input}, which cannot wait for WAL progress, see {@link BatchPredicate#of}.
     */
    public static NativePredicate of(BoundExpression predicate, OutputSchema input, ExecutionScope scope) throws SqlException {
        return of(predicate, input, scope, true);
    }

    /**
     * The predicate over rows of {@code input}, lowering custom-clock functions per row when {@code isCustomClockPerRow}
     * holds.
     */
    public static NativePredicate of(BoundExpression predicate, OutputSchema input, ExecutionScope scope, boolean isCustomClockPerRow) throws SqlException {
        return new NativePredicate(NativeExpression.newState(expressions(predicate), null, null, input, scope.getFunctionInstantiator(), scope.getExecutionContext(),
                scope.getMemory(), isCustomClockPerRow));
    }

    /**
     * The expressions of the program of {@code predicate}, see {@link NativeExpression#of}.
     */
    public static ObjList<BoundExpression> expressions(BoundExpression predicate) {
        final ObjList<BoundExpression> expressions = new ObjList<>(1);
        expressions.add(predicate);
        return expressions;
    }

    @Override
    public boolean addReadColumns(IntHashSet columns) {
        return state.addInputColumns(columns);
    }

    /**
     * See {@link NativeExpression#addTestableColumns}.
     */
    public void addTestableColumns(IntHashSet columns) {
        state.addTestableColumns(columns);
    }

    /**
     * See {@link NativeExpressionState#canDeferOpen}.
     */
    public boolean canDeferOpen() {
        return state.canDeferOpen();
    }

    @Override
    public void close() {
        state.close();
    }

    /**
     * Finishes an open started with {@link #init}, allocating native state and reading slot values on first use.
     */
    public void completeOpen(SymbolTableSource input, SqlExecutionContext context) {
        state.completeOpen(input, context);
    }

    @Override
    public long getKernelState() {
        return state.getKernelState();
    }

    /**
     * The last row that failed of the batch of the last {@link #select}, see {@link NativeExpressionState#getLastFailedRow}.
     */
    int getLastFailedRow() {
        return state.getLastFailedRow();
    }

    public NativeExpressionState getState() {
        return state;
    }

    @Override
    public boolean holds(int row) {
        if (row >= rowCount) {
            error.throwError();
        }
        return Unsafe.getByte(column.getDataAddress() + column.physicalRow(row)) == 1;
    }

    @Override
    public boolean hasCostlyRows() {
        return state.hasCostlyRows();
    }

    /**
     * See {@link NativeExpressionState#hasOpenTimeInputs}.
     */
    boolean hasOpenTimeInputs() {
        return state.hasOpenTimeInputs();
    }

    /**
     * Initializes slot functions without allocating native state or reading slot values yet.
     */
    public void init(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        state.init(input, context);
    }

    /**
     * See {@link NativeExpressionState#isSelfContained}.
     */
    public boolean isSelfContained() {
        return state.isSelfContained();
    }

    /**
     * See {@link NativeExpressionState#shouldDeferFilterOpen}.
     */
    boolean shouldDeferFilterOpen() {
        return state.shouldDeferFilterOpen();
    }

    @Override
    public boolean isByRow() {
        return false;
    }

    @Override
    public boolean isWaiting() {
        return false;
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        state.open(input, context);
    }

    @Override
    public void prepare(BatchView input) {
        error.clear();
        rowCount = state.evaluate(input, input.getRowCount(), error);
        state.publish(0, rowCount, column);
    }

    /**
     * See {@link NativeExpressionState#readFromTail}.
     */
    void readFromTail() {
        state.readFromTail();
    }

    @Override
    public boolean readsLongBatches() {
        return state.isVolatile();
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        error.clear();
        return state.releaseScratch(failure, retainScratch);
    }

    @Override
    public boolean select(BatchView input, DirectIntList selected, long rows) {
        select(input, 0, 0, 0, false, selected);
        return false;
    }

    /**
     * Tests the rows of {@code frame} on its dictionaries, see {@link NativeExpressionState#filterByDictionaries}.
     */
    public boolean filterByDictionaries(ParquetColumnResolver resolver, ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns, MorselFrame frame,
                                        int rowLo, int rowHi, ParquetDecodeProgress progress) {
        return state.filterByDictionaries(resolver, filter, consumedColumns, frame, rowLo, rowHi, progress, 0, -1);
    }

    public boolean filterByDictionaries(ParquetColumnResolver resolver, ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns, MorselFrame frame,
                                        int rowLo, int rowHi, ParquetDecodeProgress progress, long initialKeptAddr, int initialKeptCount) {
        return state.filterByDictionaries(resolver, filter, consumedColumns, frame, rowLo, rowHi, progress, initialKeptAddr, initialKeptCount);
    }

    /**
     * As {@link #select(BatchView, DirectIntList, long)}, for the rows a test before it left, see
     * {@link NativeExpressionState#filter}.
     */
    public void select(BatchView input, long proven, long candidates, long firstCandidate, boolean isBackward, DirectIntList selected) {
        if (input.getRowCount() > 0) {
            state.filter(input, proven, candidates, firstCandidate, isBackward, selected);
        }
    }
}
