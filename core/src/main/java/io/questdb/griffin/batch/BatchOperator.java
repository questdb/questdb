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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntHashSet;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

public interface BatchOperator extends SymbolTableSource, QuietCloseable {

    static void deferRowError(AsyncQueryErrorState error, long completedRows, RuntimeException failure) {
        if (completedRows == 0) {
            throw failure;
        }
        checkRowError(failure);
        error.clear();
        error.setError(failure);
    }

    static void checkRowError(RuntimeException failure) {
        if (failure instanceof QueryPendingException || failure instanceof TableReferenceOutOfDateException
                || failure instanceof CairoException ce && (ce.isInterruption() || ce.isOutOfMemory()
                || ce.isAuthorizationError() || ce.getErrno() != CairoException.NON_CRITICAL)) {
            throw failure;
        }
    }

    /**
     * NEED_INPUT: the input is consumed. HAVE_MORE_OUTPUT: call again with the same input once the
     * output is drained. FINISHED: no further output, whatever input remains. INPUT_DONE: the input is
     * consumed and no further input can change the output, so the source stops and {@link #finish} follows.
     * A wait the call meets, in an expression or in a read of another pipeline, registers with the task-wait
     * sink and throws QueryPendingException; the call then comes again with the same input and output, and
     * resumes with all previously completed work intact.
     */
    Progress execute(BatchView input, BatchView output);

    /**
     * Called after the input has ended. HAVE_MORE_OUTPUT: call again once the output is drained.
     */
    Progress finish(BatchView output);

    /**
     * Called in a driver after the input of its claimed morsel has ended, before the driver claims another, see
     * {@link DriverPipeline}: an operator that carries rows of the morsel across its batches emits them. The next morsel
     * holds other rows of the input, which follow none of the morsel's. HAVE_MORE_OUTPUT: call again once the output is
     * drained; NEED_INPUT: the output of the morsel ended. A wait resumes as in {@link #execute}.
     */
    default Progress endMorsel(BatchView output) {
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    /**
     * Called in a driver as it opens the morsel of {@code ordinal}, the morsel's place in the scan order, before the
     * morsel's first batch, see {@link DriverPipeline}: an operator that keeps a state per morsel, which it ends in
     * {@link #endMorsel}, records whose state it is.
     */
    default void openMorsel(int ordinal) {
    }

    int getColumnCount();

    /**
     * Called before an {@link #execute} of this operator or of one upstream of it, with the rows the consumer still
     * reads from this operator's output, {@link Long#MAX_VALUE} for all of them. Returns the rows the operator still
     * reads from its input to produce them, which upstream operators whose evaluation a consumer can observe stop at.
     */
    default long demand(long outputRows) {
        final BatchTraits traits = traits();
        if (!traits.isDemandTransparent() || outputRows == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        // with fewer output rows than input rows, the row that yields the next output row may be any input row
        return traits.rows() == BatchTraits.Rows.SAME ? outputRows : 1;
    }

    /**
     * Adds the input columns the operator reads to choose its output rows to {@code columns}, which a scan can then
     * decode first; false when it cannot tell them. An operator that keeps every input row reads none.
     */
    default boolean addSelectionColumns(IntHashSet columns) {
        return traits().rows() == BatchTraits.Rows.SAME;
    }

    /**
     * Whether a reader of the output evaluates part of its projection, given {@code hasDeferredInput}, whether a reader
     * of the input does.
     */
    default boolean hasDeferredProjection(boolean hasDeferredInput) {
        return false;
    }

    /**
     * What the operator declares about its output, the same for every call; an operator that declares nothing is
     * treated as blocking. An operator that may end its output before its input ends declares it, see
     * {@link BatchTraits#earlyEnd()}: a driver segment rejects such an operator as it builds its drivers, which run
     * their stages over each morsel to its end and never finish them.
     */
    default BatchTraits traits() {
        return BatchTraits.BLOCKING;
    }

    /**
     * Whether the operator keeps input batches past the call that delivered them, holding the owners of the storage
     * they read: the stage before it then writes each batch to buffers with owners, which it leaves to the operator.
     */
    default boolean retainsInput() {
        return false;
    }

    /**
     * Called on first demand, downstream to upstream. False skips upstream and starts this operator's finish.
     */
    default boolean prepareInput() {
        return true;
    }

    /**
     * Whether the operator is a direct COUNT of its input's rows, which then reads the size its input calculates for a
     * count, see {@link BatchSource#calculateSizeForCount()}, when {@link #isInputSizeCalculated}.
     */
    default boolean isDirectCount() {
        return false;
    }

    /**
     * True when {@link #beginOpen} wants the exact rows of its input, which the pipeline then calculates when the input
     * does not report them.
     */
    default boolean isInputSizeCalculated() {
        return false;
    }

    /**
     * Whether the open initializes a function that reads, as it initializes, a value fixed for the execution that waits
     * for WAL progress, or reads a sub-query whose open can: the pipeline then opens the operator in a step that can
     * suspend, see {@link BatchOpen#await}, which opens it again after the wait, so the open is one the operator can
     * repeat.
     */
    default boolean waitsAtOpen() {
        return false;
    }

    /**
     * {@code inputSize}: the rows of the input as it reports them once open, without producing one, or -1.
     */
    void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException;

    /** Releases the execution, preserving the primary failure and adding any cleanup failures to it. */
    @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * Adds what the operator keeps in the open execution to {@code sink}, see {@link ExchangeEvidence}.
     */
    default void readEvidence(ExchangeEvidence sink) {
    }

    /**
     * The rows the operator emits when it tells them from the {@code inputSize} rows of its input, -1 when unknown,
     * without reading the input, as legacy's cursor reports a size; -1 otherwise. Called after {@link #beginOpen}.
     */
    default long reportedSize(long inputSize) {
        return -1;
    }

    enum Progress {
        NEED_INPUT, HAVE_MORE_OUTPUT, FINISHED, INPUT_DONE
    }
}
