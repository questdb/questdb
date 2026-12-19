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

import io.questdb.std.ObjList;

import java.util.function.IntFunction;

/**
 * What a chain of stages declares together, folded once from the traits of each stage, see {@link BatchTraits}: over
 * the descriptors of a plan's stages, or over the operators of an execution, which declare the same. A chain of no
 * stage passes its input on as it is. A driver segment, the pipelines and the planners read the chain's facts here
 * rather than fold the stages' traits themselves.
 */
final class ChainTraits {
    private final boolean canReadAhead;
    private final boolean canReplay;
    // the first stage that may end its output before its input ends, or -1
    private final int earlyEndStage;
    private final boolean isDemandTransparent;
    private final boolean isRowPreserving;
    private final boolean isSelection;
    private final boolean isStream;
    private final long ownedRowBytes;

    private ChainTraits(int stageCount, IntFunction<BatchTraits> stages) {
        boolean canReadAhead = true;
        boolean canReplay = true;
        int earlyEndStage = -1;
        boolean isDemandTransparent = true;
        boolean isRowPreserving = true;
        boolean isSelection = true;
        boolean isStream = true;
        long ownedRowBytes = 0;
        for (int i = 0; i < stageCount; i++) {
            final BatchTraits stage = stages.apply(i);
            canReadAhead &= stage.canReadAhead();
            canReplay &= stage.canReplay();
            if (earlyEndStage < 0 && stage.hasEarlyEnd()) {
                earlyEndStage = i;
            }
            isDemandTransparent &= stage.isDemandTransparent();
            isRowPreserving &= stage.rows() == BatchTraits.Rows.SAME;
            isSelection &= stage.isSelection();
            isStream &= stage.isStream();
            ownedRowBytes = ownedRowBytes < 0 || stage.ownedRowBytes() < 0 ? -1 : ownedRowBytes + stage.ownedRowBytes();
        }
        this.canReadAhead = canReadAhead;
        this.canReplay = canReplay;
        this.earlyEndStage = earlyEndStage;
        this.isDemandTransparent = isDemandTransparent;
        this.isRowPreserving = isRowPreserving;
        this.isSelection = isSelection;
        this.isStream = isStream;
        this.ownedRowBytes = isStream ? ownedRowBytes : -1;
    }

    /**
     * The traits of the stages {@code [lo, hi)} that {@code stages} describe.
     */
    static ChainTraits ofDescribed(ObjList<OperatorDescriptor<?>> stages, int lo, int hi) {
        return new ChainTraits(hi - lo, i -> stages.getQuick(lo + i).traits());
    }

    /**
     * The traits of every stage that {@code stages} describe.
     */
    static ChainTraits ofDescribed(ObjList<OperatorDescriptor<?>> stages) {
        return ofDescribed(stages, 0, stages.size());
    }

    /**
     * The traits of the first {@code stageCount} of {@code operators}.
     */
    static ChainTraits ofOperators(ObjList<BatchOperator> operators, int stageCount) {
        return new ChainTraits(stageCount, i -> operators.getQuick(i).traits());
    }

    /**
     * Whether every stage evaluates a row independently of earlier rows and without an observable effect, so the
     * chain's rows can be evaluated before the consumer asks for them, or from the tail of the input first.
     */
    boolean canReadAhead() {
        return canReadAhead;
    }

    /**
     * Whether a second run of every stage over the same input gives the same output without an observable effect, so
     * a count can read the chain's rows to their end and start them over.
     */
    boolean canReplay() {
        return canReplay;
    }

    /**
     * The first stage that may end its output before its input ends, see {@link BatchTraits#hasEarlyEnd()}, or -1.
     */
    int getEarlyEndStage() {
        return earlyEndStage;
    }

    /**
     * Whether every stage keeps every input row and selects or computes nothing: the chain's output is a selection of
     * the columns of every input row.
     */
    boolean isColumnSelection() {
        return isRowPreserving && isSelection;
    }

    /**
     * Whether every stage passes its consumer's demand on to its input, see {@link BatchOperator#demand}.
     */
    boolean isDemandTransparent() {
        return isDemandTransparent;
    }

    /**
     * Whether the chain's output rows are its input rows, every one of them, in input order, with no column of another
     * input: a projection of the input rows.
     */
    boolean isProjection() {
        return isRowPreserving && isStream;
    }

    /**
     * Whether every input row reaches the chain's output, each as one output row.
     */
    boolean isRowPreserving() {
        return isRowPreserving;
    }

    /**
     * Whether the chain's output rows are input rows in input order, whose columns are input columns: the stages
     * select rows and columns and compute no value, so a second read of the input selects the same rows.
     */
    boolean isRowSelection() {
        return isStream && isSelection;
    }

    /**
     * Whether the chain's output rows are input rows in input order with no column of another input, see
     * {@link BatchTraits#isStream()}: the rows keep the ids their source gave them and the native pages their columns
     * read.
     */
    boolean isStream() {
        return isStream;
    }

    /**
     * The bytes the stages of a stream write for each row they read, -1 when one of them cannot tell or the chain is no
     * stream.
     */
    long ownedRowBytes() {
        return ownedRowBytes;
    }
}
