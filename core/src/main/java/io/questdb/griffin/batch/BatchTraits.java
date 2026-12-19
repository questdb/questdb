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
 * {@link ChainTraits}. They are plain values, so a plan descriptor can carry them. A declaration starts from how the
 * output rows map to the input rows, {@link #BLOCKING}, {@link #sameRows()}, {@link #subsetRows()} or
 * {@link #expandingRows()}, and adds each further fact by name, one per call.
 */
public final class BatchTraits {
    /**
     * Consumes its input before it emits, in an order of its own, or declares nothing more.
     */
    public static final BatchTraits BLOCKING = new BatchTraits(Rows.BLOCKING, false, false, null, false, false, false, -1, false, false);
    public static final int COMPUTED = -1;
    private static final BatchTraits EXPANDING_ROWS = new BatchTraits(Rows.EXPANDING, true, false, null, false, false, false, -1, false, false);
    private static final BatchTraits SAME_ROWS = new BatchTraits(Rows.SAME, true, false, null, false, false, false, -1, false, false);
    private static final BatchTraits SUBSET_ROWS = new BatchTraits(Rows.SUBSET, true, false, null, false, false, false, -1, false, false);
    // evaluating a row depends on no earlier row and has no observable effect, so the rows can be evaluated before the
    // consumer asks for them, or from the tail first
    private final boolean canReadAhead;
    // a second run over the same input gives the same output, computes no column and has no observable effect
    private final boolean canReplay;
    // the operator may end its output before its input ends, see BatchOperator#execute and BatchOperator#prepareInput
    private final boolean hasEarlyEnd;
    // the output adds columns of an input other than the one the operator executes over
    private final boolean hasSecondInput;
    // per output column, the input column it carries unchanged, or COMPUTED; null when isSelection keeps every input
    // column at its index, or no output column is an input column
    private final @Nullable IntList inputColumns;
    // the operator passes its consumer's demand on to its input, see BatchOperator#demand
    private final boolean isDemandTransparent;
    // the output rows keep the order of the input rows they come from
    private final boolean isOrderPreserving;
    // every output column is an input column: the operator selects rows or columns and computes no value
    private final boolean isSelection;
    // the bytes the operator writes per output row, -1 when it cannot tell
    private final long ownedRowBytes;
    // how the output rows map to the input rows
    private final Rows rows;

    private BatchTraits(Rows rows, boolean isOrderPreserving, boolean isSelection, @Nullable IntList inputColumns, boolean hasSecondInput,
                        boolean canReadAhead, boolean canReplay, long ownedRowBytes, boolean isDemandTransparent, boolean hasEarlyEnd) {
        this.rows = rows;
        this.isOrderPreserving = isOrderPreserving;
        this.isSelection = isSelection;
        this.inputColumns = inputColumns;
        this.hasSecondInput = hasSecondInput;
        this.canReadAhead = canReadAhead;
        this.canReplay = canReplay;
        this.ownedRowBytes = ownedRowBytes;
        this.isDemandTransparent = isDemandTransparent;
        this.hasEarlyEnd = hasEarlyEnd;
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
        return canReadAhead;
    }

    public boolean canReplay() {
        return canReplay;
    }

    /**
     * These traits, and the operator passes its consumer's demand on to its input, see {@link BatchOperator#demand}.
     */
    public BatchTraits demandTransparent() {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes, true,
                hasEarlyEnd);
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
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
    }

    @Override
    public boolean equals(Object o) {
        return this == o || o instanceof BatchTraits that && rows == that.rows && isOrderPreserving == that.isOrderPreserving
                && isSelection == that.isSelection && Objects.equals(inputColumns, that.inputColumns) && hasSecondInput == that.hasSecondInput
                && canReadAhead == that.canReadAhead && canReplay == that.canReplay && ownedRowBytes == that.ownedRowBytes
                && isDemandTransparent == that.isDemandTransparent && hasEarlyEnd == that.hasEarlyEnd;
    }

    public boolean hasEarlyEnd() {
        return hasEarlyEnd;
    }

    @Override
    public int hashCode() {
        return Objects.hash(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
    }

    /**
     * The input column that output column {@code column} carries unchanged, or {@link #COMPUTED}.
     */
    public int inputColumn(int column) {
        if (inputColumns != null) {
            return inputColumns.getQuick(column);
        }
        return isSelection ? column : COMPUTED;
    }

    /**
     * These traits, and per output column the input column it carries unchanged, or {@link #COMPUTED}; null when the
     * selection keeps every input column at its index, or no output column is an input column.
     */
    public BatchTraits inputColumns(@Nullable IntList inputColumns) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
    }

    public boolean isDemandTransparent() {
        return isDemandTransparent;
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
     * These traits, and with {@code canReadAhead} evaluating a row depends on no earlier row and has no observable
     * effect, so the rows can be evaluated before the consumer asks for them, or from the tail first.
     */
    public BatchTraits readAhead(boolean canReadAhead) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
    }

    /**
     * These traits, and a second run over the same input gives the same output, computes no column and has no
     * observable effect.
     */
    public BatchTraits replay() {
        return replay(true);
    }

    /**
     * These traits, and with {@code canReplay} the replay of {@link #replay()}.
     */
    public BatchTraits replay(boolean canReplay) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
    }

    /**
     * These traits, and the operator writes {@code ownedRowBytes} bytes per output row, -1 when it cannot tell.
     */
    public BatchTraits rowBytes(long ownedRowBytes) {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
    }

    public Rows rows() {
        return rows;
    }

    /**
     * These traits, and the output adds columns of an input other than the one the operator executes over.
     */
    public BatchTraits secondInput() {
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, true, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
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
        return new BatchTraits(rows, isOrderPreserving, isSelection, inputColumns, hasSecondInput, canReadAhead, canReplay, ownedRowBytes,
                isDemandTransparent, hasEarlyEnd);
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
