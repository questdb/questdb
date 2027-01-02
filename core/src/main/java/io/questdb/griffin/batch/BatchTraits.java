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
    public static final BatchTraits BLOCKING = new BatchTraits(Rows.BLOCKING, 0, null, Evaluation.IN_ORDER, -1);
    public static final int COMPUTED = -1;
    // the output rows keep the order of the input rows they come from
    private static final int ORDER_PRESERVING = 1;
    // every output column is an input column: the operator selects rows or columns and computes no value
    private static final int SELECTION = 1 << 1;
    // the operator reads rows of an input other than the one it executes over
    private static final int SECOND_INPUT = 1 << 2;
    // a second run over the same input gives the same output, computes no column and has no observable effect
    private static final int REPLAY = 1 << 3;
    // the operator passes its consumer's demand on to its input, see BatchOperator#demand
    private static final int DEMAND_TRANSPARENT = 1 << 4;
    // the operator may end its output before its input ends, see BatchOperator#execute and BatchOperator#prepareInput
    private static final int EARLY_END = 1 << 5;
    // the second input has the columns of the input rows, whose ids the operator passes on
    private static final int FETCH = 1 << 6;
    // the operator writes arrays, of which a few may take megabytes
    private static final int WRITING_ARRAYS = 1 << 7;
    private static final BatchTraits EXPANDING_ROWS = new BatchTraits(Rows.EXPANDING, ORDER_PRESERVING, null, Evaluation.IN_ORDER, -1);
    private static final BatchTraits SAME_ROWS = new BatchTraits(Rows.SAME, ORDER_PRESERVING, null, Evaluation.IN_ORDER, -1);
    private static final BatchTraits SUBSET_ROWS = new BatchTraits(Rows.SUBSET, ORDER_PRESERVING, null, Evaluation.IN_ORDER, -1);
    // which rows the operator may evaluate before others
    private final Evaluation evaluation;
    private final int flags;
    // per output column, the input column it carries unchanged, or COMPUTED; null when SELECTION keeps every input
    // column at its index, or no output column is an input column
    private final @Nullable IntList inputColumns;
    // the bytes the operator writes per output row, -1 when it cannot tell
    private final long ownedRowBytes;
    // how the output rows map to the input rows
    private final Rows rows;

    private BatchTraits(Rows rows, int flags, @Nullable IntList inputColumns, Evaluation evaluation, long ownedRowBytes) {
        this.rows = rows;
        this.flags = flags;
        this.inputColumns = inputColumns != null ? new IntList(inputColumns) : null;
        this.evaluation = evaluation;
        this.ownedRowBytes = ownedRowBytes;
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
        return hasFlag(REPLAY);
    }

    /**
     * These traits, and the operator passes its consumer's demand on to its input, see {@link BatchOperator#demand}.
     */
    public BatchTraits demandTransparent() {
        return withFlag(DEMAND_TRANSPARENT, true);
    }

    /**
     * These traits, and the operator may end its output before its input ends: {@link BatchOperator#execute} returns
     * {@code FINISHED} or {@code INPUT_DONE}, or {@link BatchOperator#prepareInput} returns false.
     */
    public BatchTraits earlyEnd() {
        return withFlag(EARLY_END, true);
    }

    /**
     * These traits, and with {@code hasEarlyEnd} the early end of {@link #earlyEnd()}.
     */
    public BatchTraits earlyEnd(boolean hasEarlyEnd) {
        return withFlag(EARLY_END, hasEarlyEnd);
    }

    @Override
    public boolean equals(Object o) {
        return this == o || o instanceof BatchTraits that && rows == that.rows && flags == that.flags
                && Objects.equals(inputColumns, that.inputColumns) && evaluation == that.evaluation
                && ownedRowBytes == that.ownedRowBytes;
    }

    public Evaluation evaluation() {
        return evaluation;
    }

    /**
     * These traits, and the operator may evaluate its rows as {@code evaluation} tells.
     */
    public BatchTraits evaluation(Evaluation evaluation) {
        return evaluation == this.evaluation ? this : new BatchTraits(rows, flags, inputColumns, evaluation, ownedRowBytes);
    }

    /**
     * These traits, and the operator reads the columns of its input rows elsewhere, by the ids of the rows, which it passes on.
     */
    public BatchTraits fetch() {
        return withFlag(SECOND_INPUT | FETCH, true);
    }

    public boolean hasEarlyEnd() {
        return hasFlag(EARLY_END);
    }

    @Override
    public int hashCode() {
        return Objects.hash(rows, flags, inputColumns, evaluation, ownedRowBytes);
    }

    /**
     * Whether the operator reads rows of an input other than the one it executes over, see {@link #secondInput()}.
     */
    boolean hasSecondInput() {
        return hasFlag(SECOND_INPUT);
    }

    /**
     * The input column that output column {@code column} carries unchanged, or {@link #COMPUTED}.
     */
    public int inputColumn(int column) {
        if (inputColumns != null) {
            return column >= 0 && column < inputColumns.size() ? inputColumns.getQuick(column) : COMPUTED;
        }
        return hasFlag(SELECTION) ? column : COMPUTED;
    }

    /**
     * These traits, and per output column the input column it carries unchanged, or {@link #COMPUTED}; null when the
     * selection keeps every input column at its index, or no output column is an input column.
     */
    public BatchTraits inputColumns(@Nullable IntList inputColumns) {
        return new BatchTraits(rows, flags, inputColumns, evaluation, ownedRowBytes);
    }

    public boolean isDemandTransparent() {
        return hasFlag(DEMAND_TRANSPARENT);
    }

    /**
     * Whether the output rows are input rows in input order, with the ids that these have: a stream, or a fetch of their columns.
     */
    public boolean isKeepingRowIds() {
        return isStream() || hasFlag(FETCH | ORDER_PRESERVING);
    }

    public boolean isSelection() {
        return hasFlag(SELECTION);
    }

    /**
     * Whether the output rows are input rows in input order, with no column of another input: a filter, a projection
     * or a limit. Such an operator passes on the ids of its input rows and the native pages their columns read.
     */
    public boolean isStream() {
        return (rows == Rows.SAME || rows == Rows.SUBSET) && hasFlag(ORDER_PRESERVING) && !hasFlag(SECOND_INPUT);
    }

    /**
     * Whether the operator writes values for the rows of a batch as it reads them, so what it writes grows with the batch.
     */
    boolean isWriting() {
        return rows != Rows.BLOCKING && !hasFlag(SELECTION) && ownedRowBytes != 0;
    }

    /**
     * Whether the operator writes arrays, see {@link #writingArrays}.
     */
    boolean isWritingArrays() {
        return hasFlag(WRITING_ARRAYS);
    }

    public long ownedRowBytes() {
        return ownedRowBytes;
    }

    /**
     * These traits, and a second run over the same input gives the same output, computes no column and has no
     * observable effect but the error of a row that fails.
     */
    public BatchTraits replay() {
        return withFlag(REPLAY, true);
    }

    /**
     * These traits, and with {@code canReplay} the replay of {@link #replay()}.
     */
    public BatchTraits replay(boolean canReplay) {
        return withFlag(REPLAY, canReplay);
    }

    /**
     * These traits, and the operator writes {@code ownedRowBytes} bytes per output row, -1 when it cannot tell.
     */
    public BatchTraits rowBytes(long ownedRowBytes) {
        return ownedRowBytes == this.ownedRowBytes ? this : new BatchTraits(rows, flags, inputColumns, evaluation, ownedRowBytes);
    }

    public Rows rows() {
        return rows;
    }

    /**
     * These traits, and the operator reads rows of an input other than the one it executes over, such as the slave of a
     * join.
     */
    public BatchTraits secondInput() {
        return withFlag(SECOND_INPUT, true);
    }

    /**
     * These traits, and every output column is an input column: the operator selects rows or columns and computes no
     * value.
     */
    public BatchTraits selection() {
        return withFlag(SELECTION, true);
    }

    /**
     * These traits, and with {@code isSelection} the selection of {@link #selection()}.
     */
    public BatchTraits selection(boolean isSelection) {
        return withFlag(SELECTION, isSelection);
    }

    /**
     * These traits, and with {@code isWritingArrays} the operator writes arrays: a batch of them has a limit of bytes in a
     * query without a memory limit, too.
     */
    public BatchTraits writingArrays(boolean isWritingArrays) {
        return withFlag(WRITING_ARRAYS, isWritingArrays);
    }

    private boolean hasFlag(int bit) {
        return (flags & bit) == bit;
    }

    private BatchTraits withFlag(int bit, boolean on) {
        final int updated = on ? flags | bit : flags & ~bit;
        return updated == flags ? this : new BatchTraits(rows, updated, inputColumns, evaluation, ownedRowBytes);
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
