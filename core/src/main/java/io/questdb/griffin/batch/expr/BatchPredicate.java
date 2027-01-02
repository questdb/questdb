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
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.LiveViewWalInput;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * A predicate over the rows of batches as one driver of an execution evaluates it: a {@link NativePredicate} evaluates
 * the rows of a batch at once, a {@link RowPredicate} one after another.
 */
public interface BatchPredicate extends QuietCloseable, LiveViewWalInput.ScratchRetaining {

    /**
     * The predicate over rows of {@code input}, which {@code metadata} describes, see {@link #isByRow}.
     */
    static BatchPredicate of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, ExecutionScope scope) throws SqlException {
        return of(predicate, input, metadata, scope, isByRow(predicate));
    }

    /**
     * The predicate over rows of {@code input}, which {@code metadata} describes, evaluated row by row when {@code isByRow} holds.
     */
    static BatchPredicate of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, ExecutionScope scope, boolean isByRow) throws SqlException {
        return of(predicate, input, metadata, scope, isByRow, true);
    }

    /**
     * The predicate over rows of {@code input}, which {@code metadata} describes, evaluated row by row when {@code isByRow}
     * holds and routing custom-clock calls per row when {@code isCustomClockPerRow} holds.
     */
    static BatchPredicate of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, ExecutionScope scope, boolean isByRow,
                             boolean isCustomClockPerRow) throws SqlException {
        return isByRow ? RowPredicate.of(predicate, input, metadata, scope.getFunctionInstantiator(), scope.getExecutionContext())
                : NativePredicate.of(predicate, input, scope, isCustomClockPerRow);
    }

    /**
     * Whether the predicate evaluates row by row, and no row that its consumer does not read: others can tell which rows
     * it evaluates, see {@link SqlExecutionRequirements#isObserved}. So one that can wait for WAL progress waits only at a
     * row that reads what it waits for, once its consumer asks for that row. A predicate that draws random numbers and does
     * not wait evaluates all rows of a batch, see {@link #readsLongBatches}.
     */
    static boolean isByRow(BoundExpression predicate) {
        return SqlExecutionRequirements.requiresLiveWalProgress(predicate) || !predicate.isVolatile() && SqlExecutionRequirements.hasObservedCall(predicate);
    }

    /**
     * Adds the columns of the input that the predicate reads to {@code columns}, or returns false when it cannot tell them.
     */
    default boolean addReadColumns(IntHashSet columns) {
        return false;
    }

    /**
     * The state that a kernel evaluates the predicate with by itself in the open execution, see
     * {@link NativeExpression#isSelfContained}, or 0 for a predicate that only Java evaluates.
     */
    default long getKernelState() {
        return 0;
    }

    /**
     * See {@link BatchOperator#hasCostlyRows}.
     */
    boolean hasCostlyRows();

    /**
     * Whether row {@code row} of the batch {@link #prepare} took passes. A wait throws {@link QueryPendingException}, and
     * the next call, for the same row, goes on where it waited.
     */
    boolean holds(int row);

    /**
     * Whether the predicate evaluates each row in {@link #holds}, or all of them in {@link #prepare}.
     */
    boolean isByRow();

    /**
     * Whether the predicate can wait for WAL progress, as it opens and at each row it evaluates.
     */
    boolean isWaiting();

    /**
     * Resets per-morsel resume state when the driver leaves its morsel early or at its end.
     */
    default void leaveMorsel() {
    }

    /**
     * Fixes what the predicate reads besides its input for the execution of {@code context}. An open that a wait suspends
     * goes on with the next call.
     */
    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException;

    /**
     * Whether {@link #select} takes a long batch at once although no kernel evaluates the predicate by itself. One that
     * draws random numbers does: LEGACY filters all rows of a frame before the consumer of the filter draws its own.
     */
    default boolean readsLongBatches() {
        return false;
    }

    /**
     * Takes the rows of {@code input} for {@link #holds}.
     */
    void prepare(BatchView input);

    /**
     * Ends the execution, and folds a failure to do so into {@code failure}.
     */
    default @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    /**
     * Appends the rows of {@code input} that pass to {@code selected}, in ascending order. The first row that fails
     * raises its error once the rows before it are selected. A predicate that evaluates row by row stops before the end of
     * the input once {@code selected} holds {@code rows} rows, and returns true: the next call goes on after them. A wait
     * throws {@link QueryPendingException}, and the next call goes on with {@code selected} as the wait left it: after the
     * rows that a row-by-row evaluation selected, or from the first row on, of which a wait of a batch selects none.
     */
    boolean select(BatchView input, DirectIntList selected, long rows);
}
