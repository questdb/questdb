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

package io.questdb.griffin.plan.logical;

import io.questdb.std.IntList;

/**
 * A leaf that reads the rows the generator builds for another plan, its target, instead of a copy of the target's
 * plan: a decorrelation domain's read of the master input that defines its outer columns, see {@link SourceReadPlan},
 * or a further consumer's read of a domain the same LATERAL step built once, see {@link DomainReadPlan}. It defines its
 * own output columns, each paired with the target column it reads, see {@link #getTargetColumnIds()}. It has no
 * inputs, so tree walks and rewrites stop at it and never reach the target through it: the target stays at its own
 * place in the tree, where they reach it once. Only a pass that relates the read to its target follows
 * {@link #getTarget()}.
 */
public abstract sealed class ReadPlan extends LogicalPlan permits DomainReadPlan, SourceReadPlan {
    private final IntList targetColumnIds = new IntList();
    private Algorithm algorithm;

    @Override
    public void clear() {
        super.clear();
        targetColumnIds.clear();
        algorithm = null;
    }

    /**
     * How the generator reads the target's rows, which operator planning records; null before planning.
     */
    public Algorithm getAlgorithm() {
        checkPhysicalRead("ReadPlan.algorithm");
        return algorithm;
    }

    /**
     * The plan whose rows the read reads.
     */
    public abstract LogicalPlan getTarget();

    /**
     * The output column of the target each output column of the read reads, in output order.
     */
    public IntList getTargetColumnIds() {
        return targetColumnIds;
    }

    @Override
    public LogicalPlan inputAt(int index) {
        throw new IndexOutOfBoundsException("read has no input: " + index);
    }

    @Override
    public int inputCount() {
        return 0;
    }

    @Override
    public void replaceInput(int index, LogicalPlan input) {
        throw new IndexOutOfBoundsException("read has no input: " + index);
    }

    public void setAlgorithm(Algorithm algorithm) {
        this.algorithm = algorithm;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.columnIds("targetColumnIds", targetColumnIds);
        visitor.fact("algorithm", algorithm);
    }

    /**
     * How the generator reads the rows of the target, as operator planning records it.
     */
    public enum Algorithm {
        /**
         * From a factory the generator builds for the target's plan again. A source read takes it when the source's
         * plan yields the same rows on every evaluation and holds nothing the generator builds once, or no copy of its
         * rows can hold its columns, see {@link SourceReadPlan.Shape#isRebuilt()}; a domain read when the producer
         * serves no shared cursors, such as a posting-index distinct: the producer's plan then reads no shared factory
         * and holds no decorrelation domain, so building it again is free of side effects.
         */
        REGENERATED,
        /**
         * Through a shared cursor of the factory the generator builds once for the target. A source read reads the
         * source's own factory when it serves shared cursors, else a copy of its rows that serves them, see
         * {@link RowCopy#SHARED}; a domain read reads the producer's GROUP BY, which serves them.
         */
        SHARED
    }
}
