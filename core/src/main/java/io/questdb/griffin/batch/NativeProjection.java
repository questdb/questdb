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
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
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
    // the input column each output column passes on, or -1 for a computed column
    private final IntList inputIndexes;
    private final NativeExpressionState state;
    private final BatchTraits traits;
    private SymbolTableSource input;

    /**
     * {@code state}: the expressions of the computed columns, in the order of the columns, which the projection owns.
     */
    NativeProjection(IntList inputIndexes, NativeExpressionState state, BatchTraits traits) {
        this.inputIndexes = inputIndexes;
        this.expressions = new IntList(inputIndexes.size());
        int computed = 0;
        for (int i = 0, n = inputIndexes.size(); i < n; i++) {
            expressions.add(inputIndexes.getQuick(i) >= 0 ? -1 : computed++);
        }
        this.state = state.keep();
        this.traits = traits;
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
        final int rowCount = state.evaluate(input, output.getNativeOutputs(), input.getRowCount(), error);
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
    public SymbolTable getSymbolTable(int columnIndex) {
        final int inputIndex = inputIndexes.getQuick(columnIndex);
        return inputIndex >= 0 ? input.getSymbolTable(inputIndex) : state.getSymbolTable(expressions.getQuick(columnIndex));
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int inputIndex = inputIndexes.getQuick(columnIndex);
        return inputIndex >= 0 ? input.newSymbolTable(inputIndex) : state.getSymbolTable(expressions.getQuick(columnIndex)).newView();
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
    public BatchTraits traits() {
        return traits;
    }
}
