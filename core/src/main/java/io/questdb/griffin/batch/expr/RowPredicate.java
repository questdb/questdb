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

import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchView;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * A predicate that evaluates its function one row after another, for a predicate that shows which rows it evaluated: it can
 * wait for WAL progress, which suspends the execution at the row that waits, it is volatile, or it calls a function of the
 * server.
 */
public final class RowPredicate implements BatchPredicate {
    private final Function function;
    // the values the function computed before a wait in the row it evaluates, null for a predicate that cannot wait
    private final @Nullable ObjList<MemoizerFunction> memoizers;
    private final BatchRecord record = new BatchRecord();
    // WaitWalFunction and DeferredScalarPredicate instances to release on morsel exit, null on non-waiting predicates
    private final @Nullable ObjList<Function> waitingFunctions;
    private boolean isInitialized;
    // a wait interrupted the row the next call evaluates
    private boolean isResuming;
    private int nextRow;

    private RowPredicate(Function function, @Nullable ObjList<MemoizerFunction> memoizers, @Nullable ObjList<Function> waitingFunctions) {
        this.function = function;
        this.memoizers = memoizers;
        this.waitingFunctions = waitingFunctions;
    }

    public static RowPredicate of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, FunctionInstantiator instantiator,
                                  SqlExecutionContext context) throws SqlException {
        if (!SqlExecutionRequirements.requiresLiveWalProgress(predicate)) {
            return new RowPredicate(instantiator.instantiateBatchExpression(predicate, input, metadata, context, null), null, null);
        }
        final ObjList<MemoizerFunction> memoizers = new ObjList<>();
        final ObjList<Function> waiting = new ObjList<>();
        final Function function = instantiator.instantiateBatchExpression(predicate, input, metadata, context, memoizers, waiting);
        return new RowPredicate(function, memoizers, waiting.size() > 0 ? waiting : null);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(release(null), function), record));
    }

    @Override
    public boolean holds(int row) {
        if (!isResuming) {
            clearMemoizers();
        }
        isResuming = false;
        record.setRow(row);
        try {
            return function.getBool(record);
        } catch (QueryPendingException pending) {
            isResuming = true;
            throw pending;
        }
    }

    @Override
    public boolean hasCostlyRows() {
        // Java evaluates each on its own
        return true;
    }

    @Override
    public boolean isByRow() {
        return true;
    }

    @Override
    public boolean isWaiting() {
        return memoizers != null;
    }

    @Override
    public void leaveMorsel() {
        final Throwable failure = waitingFunctions != null
                ? DeferredScalarPredicate.leaveWaitingFunctions(null, waitingFunctions)
                : null;
        clearMemoizers();
        isResuming = false;
        nextRow = 0;
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        isInitialized = true;
        function.init(input, context);
    }

    @Override
    public void prepare(BatchView input) {
        record.of(input);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        record.of(null);
        clearMemoizers();
        isResuming = false;
        nextRow = 0;
        if (isInitialized) {
            isInitialized = false;
            failure = Function.cursorClosed(failure, function);
        }
        return failure;
    }

    @Override
    public boolean select(BatchView input, DirectIntList selected, long rows) {
        prepare(input);
        final int first = nextRow;
        nextRow = 0;
        for (int row = first, n = input.getRowCount(); row < n; row++) {
            final boolean isPassing;
            try {
                isPassing = holds(row);
            } catch (QueryPendingException pending) {
                nextRow = row;
                throw pending;
            }
            if (isPassing) {
                selected.add(row);
                if (selected.size() >= rows && row + 1 < n) {
                    nextRow = row + 1;
                    return true;
                }
            }
        }
        return false;
    }

    private void clearMemoizers() {
        for (int i = 0, n = memoizers != null ? memoizers.size() : 0; i < n; i++) {
            memoizers.getQuick(i).clearMemo();
        }
    }
}
