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

import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.join.FrameReader;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjList;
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

    static boolean isRowError(RuntimeException failure) {
        return !(failure instanceof QueryPendingException || failure instanceof TableReferenceOutOfDateException
                || failure instanceof CairoException ce && (ce.isInterruption() || ce.isOutOfMemory()
                || ce.isAuthorizationError() || ce.getErrno() != CairoException.NON_CRITICAL));
    }

    static void checkRowError(RuntimeException failure) {
        if (!isRowError(failure)) {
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
     * Called when an upstream stage failed with a row error, before the pipeline rethrows it: an operator that already
     * holds complete output rows from earlier input emits them, without closing any incomplete state (for example, an
     * open GROUP BY bucket). HAVE_MORE_OUTPUT: call again once the output is drained; NEED_INPUT: no more complete rows.
     * A wait resumes as in {@link #execute}.
     */
    default Progress drainBeforeError(BatchView output) {
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    /**
     * Estimated post-operator row count from a read-only sample over {@code scan}, or -1 if unsupported.
     */
    default long estimateFilteredRows(MorselScan scan, long inputBound, SqlExecutionContext context) {
        return -1;
    }

    /**
     * Whether this operator attaches Parquet dictionary conjuncts to the scan source, so when dictionaries decide its
     * filter predicate this stage reads no columns from the decoded batch.
     */
    default boolean hasDictionaryFilter() {
        return false;
    }

    /**
     * Returns the input column whose raw value and ordering equal output column {@code outputColumn}
     * (including bit-identical casts such as {@code LONG <-> TIMESTAMP/DATE}), or {@link BatchTraits#COMPUTED}.
     */
    default int identityOrderInputColumn(int outputColumn) {
        return traits().inputColumn(outputColumn);
    }

    /**
     * Whether a {@link #isNative native} operator takes the batch that the source of its chain just delivered by itself, as
     * it does with it what the Rust engine does not.
     */
    default boolean isApart() {
        return false;
    }

    /**
     * Whether the operator defers its native state or build open until a non-empty batch reaches it.
     */
    default boolean isDeferredOpen() {
        return false;
    }

    /**
     * Estimated output rows produced for a single input batch of {@code inputRows} rows, used to decide whether to fuse
     * the first batch into a {@link NativeRun}.
     */
    default long projectedOutputRows(int inputRows) {
        return inputRows;
    }

    /**
     * Returns the fused native group-push target when this operator is a single-driver native hash GROUP BY that
     * can run as the trailing step of a {@link NativeRun}, or null otherwise.
     */
    default NativeRun.@Nullable GroupPushTarget asGroupPushTarget() {
        return null;
    }

    /**
     * Whether the Rust engine can do the work of {@link #execute} with that of the operators next to this one, see
     * {@link NativeRun}, for the execution that opened, as {@link #addTo} then tells it.
     */
    default boolean isNative() {
        return false;
    }

    /**
     * Adds what {@link #execute} does to {@code run}, for an operator that is {@link #isNative native}.
     */
    public default void addTo(NativeRun run) {
        throw new UnsupportedOperationException(getClass().getName());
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
     * The rows of its input with which the operator surely has {@code outputRows} rows of its own, or
     * {@link Long#MAX_VALUE} when it cannot tell: more than it reads for a consumer that has enough with those. Called as
     * {@link #demand} is while a LIMIT bounds the rows.
     */
    default long enoughRows(long outputRows) {
        return traits().rows() == BatchTraits.Rows.SAME ? outputRows : Long.MAX_VALUE;
    }

    /**
     * Adds the input columns the operator reads itself, to choose its output rows or to compute columns, to
     * {@code columns}, which a scan can then decode first; false when it cannot tell them. An operator that passes every
     * input row on and computes no column reads none.
     */
    default boolean addReadColumns(IntHashSet columns) {
        return traits().rows() == BatchTraits.Rows.SAME && traits().isSelection();
    }

    /**
     * Whether a reader of the output evaluates part of its projection, given {@code hasDeferredInput}, whether a reader
     * of the input does.
     */
    public default boolean hasDeferredProjection(boolean hasDeferredInput) {
        return false;
    }

    /**
     * Whether few rows are work for several drivers, which then start at once: each row can
     * match many rows of another input, as far as the operator tells once that input is open, or goes through an
     * expression such as a regular expression. Called on a stage of a driver before the driver opens it.
     */
    default boolean hasCostlyRows() {
        return false;
    }

    /**
     * Factor by which this operator amplifies per-row work (for example, the offset count of a HORIZON JOIN or
     * the window scan of a WINDOW JOIN), used to cut finer morsels when the input has fewer rows than
     * {@link SegmentInput#MIN_MORSEL_ROWS}. Always at least 1.
     */
    default int morselWorkFactor() {
        return 1;
    }

    /**
     * Whether the operator joins the rows it executes over to those of another input, however few these are.
     */
    default boolean hasSecondInput() {
        return traits().hasSecondInput();
    }

    /**
     * Whether each input the operator reads besides the one it executes over has too few rows to share between threads,
     * see {@link BatchRuntime#isSmall}, as far as it tells once open. Called on a stage of a driver before the driver
     * opens it.
     */
    default boolean hasSmallSecondInput() {
        return !traits().hasSecondInput();
    }

    /**
     * What the operator declares about its output, the same for every call; an operator that declares nothing is
     * treated as blocking. An operator that may end its output before its input ends declares it, see
     * {@link BatchTraits#earlyEnd()}: a driver segment rejects such an operator as it builds its drivers, which run
     * their stages over each morsel to its end and never finish them.
     */
    public default BatchTraits traits() {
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
     * Whether the operator may {@link #hasEnoughInput have enough input} before the last row.
     */
    default boolean canEndInput() {
        return false;
    }

    /**
     * Whether drivers other than the first may open once the first phase is prepared, see {@link SegmentRows#canOpenLate()}.
     */
    default boolean canOpenLate() {
        return true;
    }

    /**
     * Called in a driver, between batches: whether the consumer of the driver's segment needs no row beyond those the
     * operator has read, so that the segment reads no more input, see {@link MorselScheduler#endInput}.
     */
    default boolean hasEnoughInput() {
        return false;
    }

    /**
     * Whether the operator proved during {@link #beginOpen} that its output is empty for the current execution,
     * with no side effects or row errors possible from skipping upstream rows.
     */
    default boolean isAlwaysEmpty() {
        return false;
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
     * The driver leaves the morsel that it {@link #openMorsel opened}: at its end, or before that once its segment needs no
     * more of it or a failure ends it. Returns {@code failure} with that of the operator folded in.
     */
    default @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * Whether the operator looks up frames of a table of its own, whose decoded pages a memory limit counts with those of
     * its driver, see {@link FrameReader#enterStep()}.
     */
    default boolean looksUpFrames() {
        return false;
    }

    /**
     * Tells the open operator that its consumer keeps the last rows, which the error of a row fails only when too few follow
     * it, see {@code BatchLimit#passError}. Returns whether the operator goes on after such an error, which no other
     * operator does: when it executes again over the batch whose row failed, it continues behind the last of the rows of
     * the batch that fail.
     */
    default boolean resumeAfterErrors() {
        return false;
    }

    /**
     * Notifies this stage that a fused {@link NativeRun} consumed {@code rowCount} rows of an arriving batch on its
     * behalf.
     */
    default void noteFusedRows(int rowCount) {
    }

    /**
     * Whether {@link #execute} takes a batch of more than {@link BatchRuntime#BATCH_ROW_COUNT} rows: the operator spends
     * less on the rows of a morsel when a scan hands it many of them at once. For another operator the pipeline of a driver
     * takes such a batch apart, unless a {@link NativeRun} starts with it, which takes one too.
     */
    default boolean readsLongBatches() {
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

    /**
     * Releases the execution, preserving the primary failure and adding any cleanup failures to it.
     */
    public @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * The rows the operator emits when it tells them from the {@code inputSize} rows of its input, -1 when unknown,
     * without reading the input, as legacy's cursor reports a size; -1 otherwise. Called after {@link #beginOpen}.
     */
    default long reportedSize(long inputSize) {
        return -1;
    }

    /**
     * As {@link #reportedSize}, for a direct COUNT, which takes {@link Long#MAX_VALUE} for any larger size.
     */
    default long reportedSizeForCount(long inputSize) {
        return reportedSize(inputSize);
    }

    /**
     * The rows the operator emits at most over an input of at most {@code inputBound} rows, or of any number when that is
     * -1; -1 when it cannot tell. Called after {@link #beginOpen}, but for a stage of a driver, which answers before.
     */
    default long rowBound(long inputBound) {
        return switch (traits().rows()) {
            case SAME, SUBSET -> inputBound;
            case EXPANDING, BLOCKING -> -1;
        };
    }

    /**
     * Appends unbuilt runtime filters produced by an owned build or sub-pipeline of this operator to {@code out}.
     */
    default void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
    }

    /**
     * Rows eliminated by dictionary-level filtering in this operator during the execution, or 0.
     */
    default long getDictionaryDroppedRows() {
        return 0;
    }

    /**
     * Whether a dynamic runtime filter on this operator proved empty before drivers start.
     */
    default boolean hasEmptyRuntimeFilter() {
        return false;
    }

    /**
     * Whether this operator or an owned sub-build consumes any still-unbuilt runtime filter in {@code candidates}.
     */
    default boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return false;
    }

    /**
     * Whether this operator is a dynamic runtime filter stage.
     */
    default boolean isDynamicFilter() {
        return false;
    }

    /**
     * Whether this operator is a forward-only row slicer (positive LIMIT without retaining rows
     * from the end) that can pass pre-encoded driver blocks through via {@link BatchView#slice}.
     */
    default boolean isForwardSliceOnly() {
        return false;
    }

    /**
     * Whether this operator is a LIMIT stage that handles deferred row errors.
     */
    default boolean isLimit() {
        return false;
    }

    /**
     * Whether this operator can drop arbitrary input rows so an inline LIMIT still requires a small input row bound.
     */
    default boolean isInlineFilter() {
        return false;
    }

    /**
     * Whether this operator is non-blocking, self-contained, and safe to execute inline on a network thread for
     * tiny bounded queries without handing off to the query host.
     */
    default boolean isInlineSafe() {
        return false;
    }

    /**
     * Whether this open operator is bounded to at most {@code maxInlineRows} of work for inline execution on a
     * network thread.
     */
    default boolean isInlineReady(int maxInlineRows) {
        return isInlineSafe();
    }

    /**
     * Whether this operator is eligible for the single-frame fast path when it does not wait at open.
     */
    default boolean isSingleFrameStage() {
        return false;
    }

    /**
     * Whether this LIMIT stage keeps the last rows of its input and passes none on before the end.
     */
    default boolean keepsLastRows() {
        return false;
    }

    /**
     * Whether this operator may suspend or wait on a {@link io.questdb.mp.continuation.TaskWait.Sink} while running.
     */
    default boolean mayWaitDuringExecution() {
        return waitsAtOpen() || looksUpFrames();
    }

    /**
     * Notes the segment input's known row count for a join probe's build before preparation combines it.
     */
    default void noteBuildProbeSize(long inputSize) {
    }

    /**
     * Notes an upper bound on the segment input's probe rows for a join probe's build before preparation combines it.
     */
    default void noteBuildProbeBound(long inputBound) {
    }

    /**
     * Hands a deferred row error to a LIMIT stage that keeps the last rows.
     */
    default void passError(AsyncQueryErrorState error) {
        throw new UnsupportedOperationException(getClass().getName());
    }

    enum Progress {
        NEED_INPUT, HAVE_MORE_OUTPUT, FINISHED, INPUT_DONE
    }
}
