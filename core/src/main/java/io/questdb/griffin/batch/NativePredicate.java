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

import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * A predicate over the rows of batches as one driver of an execution evaluates it, in the Rust expression engine: a call
 * evaluates all rows of a batch at once.
 */
final class NativePredicate implements BatchPredicate {
    private final ColumnView column = new ColumnView();
    // the failure that stopped the evaluation before a row, no error of its value
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final NativeExpressionState state;
    // the rows the last evaluation completed
    private int rowCount;

    private NativePredicate(NativeExpressionState state) {
        this.state = state;
    }

    /** The predicate over rows of {@code input}, which cannot wait for WAL progress, see {@link BatchPredicate#of}. */
    static NativePredicate of(BoundExpression predicate, OutputSchema input, FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        return new NativePredicate(NativeExpression.newState(expressions(predicate), null, input, instantiator, context));
    }

    /** The expressions of the program of {@code predicate}, see {@link NativeExpression#of}. */
    static ObjList<BoundExpression> expressions(BoundExpression predicate) {
        final ObjList<BoundExpression> expressions = new ObjList<>(1);
        expressions.add(predicate);
        return expressions;
    }

    @Override
    public void close() {
        state.close();
    }

    @Override
    public boolean holds(int row) {
        if (row >= rowCount) {
            error.throwError();
        }
        final RuntimeException failure = column.rowError(row);
        if (failure != null) {
            throw failure;
        }
        return Unsafe.getByte(column.getDataAddress() + column.mappedRow(row)) == 1;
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
        evaluate(input);
        state.publish(0, rowCount, column);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        error.clear();
        return state.releaseScratch(failure, retainScratch);
    }

    @Override
    public boolean select(BatchView input, DirectIntList selected, long rows) {
        final int count = input.getRowCount();
        if (count == 0) {
            return false;
        }
        evaluate(input);
        final int stop = state.findErrorRow(0, rowCount);
        state.select(0, stop, selected);
        if (stop < rowCount) {
            throw state.getError(0, stop);
        }
        if (rowCount < count) {
            error.throwError();
        }
        return false;
    }

    private void evaluate(BatchView input) {
        error.clear();
        rowCount = state.evaluate(input, input.getRowCount(), error);
    }
}
