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

import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * What an operator declares about its output once, from its constructor arguments. The pipeline, the driver segment
 * and the planners read these facts instead of the operator's class, folded over a chain of stages, see
 * {@link ChainTraits}. They are plain values, so a physical node can carry them. A declaration starts from how the
 * output rows map to the input rows, {@link #BLOCKING}, {@link #sameRows()}, {@link #subsetRows()} or
 * {@link #expandingRows()}, and adds each further fact by name, one per call.
 */
public final class BatchTraits {
    /**
     * Consumes its input before it emits, in an order of its own, or declares nothing more.
     */
    public static final BatchTraits BLOCKING = new BatchTraits(Rows.BLOCKING, false, false, null, false, Evaluation.IN_ORDER, false, -1, false, false, false, false);
    public static final int COMPUTED = -1;
    private static final BatchTraits EXPANDING_ROWS = new BatchTraits(Rows.EXPANDING, true, false, null, false, Evaluation.IN_ORDER, false, -1, false, false, false, false);
    private static final BatchTraits SAME_ROWS = new BatchTraits(Rows.SAME, true, false, null, false, Evaluation.IN_ORDER, false, -1, false, false, false, false);
    private static final BatchTraits SUBSET_ROWS = new BatchTraits(Rows.SUBSET, true, false, null, false, Evaluation.IN_ORDER, false, -1, false, false, false, false);
    // a second run over the same input gives the same output, computes no column and has no observable effect
    private final boolean canReplay;
    // which rows the operator may evaluate before others
    private final Evaluation evaluation;
    // the operator may end its output before its input ends, see BatchOperator#execute and BatchOperator#prepareInput
    private final boolean hasEarlyEnd;
    // the operator reads rows of an input other than the one it executes over
    private final boolean hasSecondInput;
    // per output column, the input column it carries unchanged, or COMPUTED; null when isSelection keeps every input
    // column at its index, or no output column is an input column
    private final @Nullable IntList inputColumns;
    // the operator passes its consumer's demand on to its input, see BatchOperator#demand
    private final boolean isDemandTransparent;
    // the second input has the columns of the input rows, whose ids the operator passes on
    private final boolean isFetch;
    // the output rows keep the order of the input rows they come from
    private final boolean isOrderPreserving;
    // every output column is an input column: the operator selects rows or columns and computes no value
    private final boolean isSelection;
    // the operator writes arrays, of which a few may take megabytes
    private final boolean isWritingArrays;
    // the bytes the operator writes per output row, -1 when it cannot tell
    private final long ownedRowBytes;
    // how the output rows map to the input rows
    private final Rows rows;

    private BatchTraits(Rows rows, boolean isOrderPreserving, boolean isSelection, @Nullable IntList inputColumns, boolean hasSecondInput,
                        Evaluation evaluation, boolean canReplay, long ownedRowBytes, boolean isDemandTransparent, boolean hasEarlyEnd,
                        boolean isFetch, boolean isWritingArrays) {
        this.rows = rows;
        this.isOrderPreserving = isOrderPreserving;
        this.isSelection = isSelection;
        this.inputColumns = inputColumns != null ? new IntList(inputColumns) : null;
        this.hasSecondInput = hasSecondInput;
        this.evaluation = evaluation;
        this.canReplay = canReplay;
        this.ownedRowBytes = ownedRowBytes;
        this.isDemandTransparent = isDemandTransparent;
        this.hasEarlyEnd = hasEarlyEnd;
        this.isFetch = isFetch;
        this.isWritingArrays = isWritingArrays;
    }

    /**
     * Any number of output rows per input row, in the order of the input rows they come from: the probe of a join.
     */
    public static BatchTraits expandingRows() {
        return EXPANDING_ROWS;
    }

    /**
     * One output row per input row, in input order: a projection.
     */
    public static BatchTraits sameRows() {
        return SAME_ROWS;
    }

    /**
     * Some of the input rows, in input order: a filter or a LIMIT.
     */
    public static BatchTraits subsetRows() {
        return SUBSET_ROWS;
    }

    public boolean canReadAhead() {
        return evaluation == Evaluation.AHEAD;
    }

    public boolean canReplay() {
        return canReplay;
    }

    /**
     * These traits, and the operator passes its consumer's demand on to its input, see {@link BatchOperator#demand}.
     */
    public BatchTraits demandTransparent() {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes, true,
                hasEarlyEnd, isFetch, isWritingArrays);
    }

    /**
     * These traits, and the operator may end its output before its input ends: {@link BatchOperator#execute} returns
     * {@code FINISHED} or {@code INPUT_DONE}, or {@link BatchOperator#prepareInput} returns false.
     */
    public BatchTraits earlyEnd() {
        return earlyEnd(true);
    }

    /**
     * These traits, and with {@code hasEarlyEnd} the early end of {@link #earlyEnd()}.
     */
    public BatchTraits earlyEnd(boolean hasEarlyEnd) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    @Override
    public boolean equals(Object o) {
        return this == o || o instanceof BatchTraits that && rows == that.rows && isOrderPreserving == that.isOrderPreserving
                && isSelection == that.isSelection && Objects.equals(inputColumns, that.inputColumns) && hasSecondInput == that.hasSecondInput
                && evaluation == that.evaluation && canReplay == that.canReplay && ownedRowBytes == that.ownedRowBytes
                && isDemandTransparent == that.isDemandTransparent && hasEarlyEnd == that.hasEarlyEnd && isFetch == that.isFetch
                && isWritingArrays == that.isWritingArrays;
    }

    public Evaluation evaluation() {
        return evaluation;
    }

    /**
     * These traits, and the operator may evaluate its rows as {@code evaluation} tells.
     */
    public BatchTraits evaluation(Evaluation evaluation) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    /**
     * These traits, and the operator reads the columns of its input rows elsewhere, by the ids of the rows, which it passes on.
     */
    public BatchTraits fetch() {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, true, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, true, isWritingArrays);
    }

    public boolean hasEarlyEnd() {
        return hasEarlyEnd;
    }

    @Override
    public int hashCode() {
        return Objects.hash(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    /**
     * Whether the operator reads rows of an input other than the one it executes over, see {@link #secondInput()}.
     */
    boolean hasSecondInput() {
        return hasSecondInput;
    }

    /**
     * The input column that output column {@code column} carries unchanged, or {@link #COMPUTED}.
     */
    public int inputColumn(int column) {
        if (inputColumns != null) {
            return column >= 0 && column < inputColumns.size() ? inputColumns.getQuick(column) : COMPUTED;
        }
        return isSelection ? column : COMPUTED;
    }

    /**
     * These traits, and per output column the input column it carries unchanged, or {@link #COMPUTED}; null when the
     * selection keeps every input column at its index, or no output column is an input column.
     */
    public BatchTraits inputColumns(@Nullable IntList inputColumns) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    public boolean isDemandTransparent() {
        return isDemandTransparent;
    }

    /**
     * Whether the output rows are input rows in input order, with the ids that these have: a stream, or a fetch of their columns.
     */
    public boolean isKeepingRowIds() {
        return isStream() || isFetch && isOrderPreserving;
    }

    public boolean isSelection() {
        return isSelection;
    }

    /**
     * Whether the output rows are input rows in input order, with no column of another input: a filter, a projection
     * or a limit. Such an operator passes on the ids of its input rows and the native pages their columns read.
     */
    public boolean isStream() {
        return (rows == Rows.SAME || rows == Rows.SUBSET) && isOrderPreserving && !hasSecondInput;
    }

    public long ownedRowBytes() {
        return ownedRowBytes;
    }

    /**
     * These traits, and a second run over the same input gives the same output, computes no column and has no
     * observable effect but the error of a row that fails.
     */
    public BatchTraits replay() {
        return replay(true);
    }

    /**
     * These traits, and with {@code canReplay} the replay of {@link #replay()}.
     */
    public BatchTraits replay(boolean canReplay) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    /**
     * Whether the operator writes values for the rows of a batch as it reads them, so what it writes grows with the batch.
     */
    boolean isWriting() {
        return rows != Rows.BLOCKING && !isSelection && ownedRowBytes != 0;
    }

    /**
     * Whether the operator writes arrays, see {@link #writingArrays}.
     */
    boolean isWritingArrays() {
        return isWritingArrays;
    }

    /**
     * These traits, and the operator writes {@code ownedRowBytes} bytes per output row, -1 when it cannot tell.
     */
    public BatchTraits rowBytes(long ownedRowBytes) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    public Rows rows() {
        return rows;
    }

    /**
     * These traits, and the operator reads rows of an input other than the one it executes over, such as the slave of a
     * join.
     */
    public BatchTraits secondInput() {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, true, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    /**
     * These traits, and every output column is an input column: the operator selects rows or columns and computes no
     * value.
     */
    public BatchTraits selection() {
        return selection(true);
    }

    /**
     * These traits, and with {@code isSelection} the selection of {@link #selection()}.
     */
    public BatchTraits selection(boolean isSelection) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    /**
     * These traits, and with {@code isWritingArrays} the operator writes arrays: a batch of them has a limit of bytes in a
     * query without a memory limit, too.
     */
    public BatchTraits writingArrays(boolean isWritingArrays) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, evaluation, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd, isFetch, isWritingArrays);
    }

    /**
     * Which rows an operator may evaluate before others, each constant what those before it allow, too.
     */
    public enum Evaluation {
        /**
         * One row after the other, once the consumer asks for them: what the operator computes shows in which order it
         * did, as a random value does.
         */
        IN_ORDER,
        /**
         * The rows of the tail first, but none that the consumer does not ask for: a row depends on no other, but can fail.
         */
        FROM_TAIL,
        /**
         * Any row at any time: nothing shows that it was evaluated.
         */
        AHEAD
    }

    public enum Rows {
        /**
         * One output row per input row.
         */
        SAME,
        /**
         * Some of the input rows.
         */
        SUBSET,
        /**
         * Any number of output rows per input row.
         */
        EXPANDING,
        /**
         * Output rows only after the whole input.
         */
        BLOCKING
    }
}
