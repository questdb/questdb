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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.LiveViewWalInput;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * Passes input columns on and computes the other columns together, through one {@link NativeExpressionState}, whose
 * memory they publish in place.
 */
final class NativeProjection implements BatchOperator, LiveViewWalInput.ScratchRetaining {
    // a failure other than a value's, raised after the rows before the row that failed are out, see BatchProjection
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    // the expression of each computed column, -1 for a column passed on
    private final IntList expressions;
    // optional per-output input index for bit-identical order-preserving casts (or null when none exist)
    private final @Nullable IntList identityOrderInputs;
    // the input column each output column passes on, or -1 for a computed column
    private final IntList inputIndexes;
    private final NativeExpressionState state;
    private final BatchTraits traits;
    private SymbolTableSource input;

    NativeProjection(IntList inputIndexes, NativeExpressionState state, BatchTraits traits) {
        this(inputIndexes, null, state, traits);
    }

    /**
     * {@code state}: the expressions of the computed columns, in the order of the columns, which the projection owns.
     */
    NativeProjection(IntList inputIndexes, @Nullable IntList identityOrderInputs, NativeExpressionState state, BatchTraits traits) {
        this.inputIndexes = inputIndexes;
        this.identityOrderInputs = identityOrderInputs;
        this.expressions = new IntList(inputIndexes.size());
        int computed = 0;
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            expressions.add(inputIndexes.getQuick(i) >= 0 ? -1 : computed++);
        }
        this.state = state;
        this.traits = traits;
    }

    @Override
    public boolean addReadColumns(IntHashSet columns) {
        return state.addInputColumns(columns);
    }

    @Override
    public void addTo(NativeRun run) {
        run.addProjection(inputIndexes, state);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        this.input = input;
        state.open(input, batchOpen.getExecutionContext());
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), state));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        final int rowCount = state.evaluate(input, output.getNativeOutputs(NativeOutputs.Kind.VALUES), input.getRowCount(), error);
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            final int inputIndex = inputIndexes.getQuick(i);
            if (inputIndex >= 0) {
                output.getColumn(i).copyFrom(input.getColumn(inputIndex));
            } else {
                state.publish(expressions.getQuick(i), rowCount, output.getColumn(i));
            }
        }
        output.passRows(input, rowCount);
        return error.hasError() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return inputIndexes.size();
    }

    @Override
    public boolean hasCostlyRows() {
        return state.hasCostlyRows();
    }

    boolean hasNonSharedSymbolTable() {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final int expr = expressions.getQuick(i);
            if (expr >= 0 && state.getSymbolTable(expr) instanceof NativeSymbolTable table && !table.isShared()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Null for a SYMBOL column whose text the projection writes instead of keys, see {@link PhysicalProjection#of}.
     */
    @Override
    public @Nullable SymbolTable getSymbolTable(int columnIndex) {
        final int inputIndex = inputIndexes.getQuick(columnIndex);
        return inputIndex >= 0 ? input.getSymbolTable(inputIndex) : state.getSymbolTable(expressions.getQuick(columnIndex));
    }

    @Override
    public int identityOrderInputColumn(int outputColumn) {
        final int inputIndex = inputIndexes.getQuick(outputColumn);
        if (inputIndex >= 0) {
            return inputIndex;
        }
        return identityOrderInputs != null ? identityOrderInputs.getQuick(outputColumn) : BatchTraits.COMPUTED;
    }

    @Override
    public boolean isNative() {
        return state.getKernelState() != 0;
    }

    /**
     * As {@link #getSymbolTable}, null for the same columns.
     */
    @Override
    public @Nullable SymbolTable newSymbolTable(int columnIndex) {
        final int inputIndex = inputIndexes.getQuick(columnIndex);
        if (inputIndex >= 0) {
            return input.newSymbolTable(inputIndex);
        }
        final NativeSymbolTable symbols = state.getSymbolTable(expressions.getQuick(columnIndex));
        return symbols != null ? symbols.newView() : null;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        error.clear();
        input = null;
        return state.releaseScratch(failure, retainScratch);
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public boolean isInlineSafe() {
        return state.isSelfContained() && !waitsAtOpen();
    }

    @Override
    public boolean isSingleFrameStage() {
        return !waitsAtOpen();
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }
}
