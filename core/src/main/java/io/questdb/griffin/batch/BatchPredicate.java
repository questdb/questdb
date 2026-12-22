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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * A predicate over the rows of batches as one driver of an execution evaluates it: a {@link NativePredicate} evaluates
 * the rows of a batch at once, a {@link RowPredicate} one after another.
 */
interface BatchPredicate extends QuietCloseable, LiveViewWalInput.ScratchRetaining {

    /**
     * The predicate over rows of {@code input}, which {@code metadata} describes. One that can wait for WAL progress
     * evaluates row by row: it waits only at a row that reads what it waits for, once its consumer asks for that row.
     */
    static BatchPredicate of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, FunctionInstantiator instantiator,
                             SqlExecutionContext context) throws SqlException {
        return SqlExecutionRequirements.requiresLiveWalProgress(predicate) ? RowPredicate.of(predicate, input, metadata, instantiator, context)
                : NativePredicate.of(predicate, input, instantiator, context);
    }

    /**
     * Whether row {@code row} of the batch {@link #prepare} took passes. A wait throws {@link QueryPendingException}, and
     * the next call, for the same row, goes on where it waited.
     */
    boolean holds(int row);

    /** Whether the predicate can wait for WAL progress, as it opens and at each row it evaluates. */
    boolean isWaiting();

    /**
     * Fixes what the predicate reads besides its input for the execution of {@code context}. An open that a wait suspends
     * goes on with the next call.
     */
    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException;

    /** Takes the rows of {@code input} for {@link #holds}. */
    void prepare(BatchView input);

    /** Ends the execution, and folds a failure to do so into {@code failure}. */
    default @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    /**
     * Appends the rows of {@code input} that pass to {@code selected}, in ascending order. The first row that fails
     * raises its error once the rows before it are selected. A predicate that evaluates row by row stops before the end of
     * the input once {@code selected} holds {@code rows} rows, and returns true: the next call goes on after them. A wait
     * throws {@link QueryPendingException} with the rows before it selected, and the next call goes on at the row that
     * waited.
     */
    boolean select(BatchView input, DirectIntList selected, long rows);
}
