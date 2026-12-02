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
import io.questdb.std.ObjectFactory;

/**
 * A decorrelation domain's read of the rows of the master input that defines its outer columns, its source: a leaf
 * that reads the rows the generator builds for the source instead of a copy of the source's plan. It defines its own
 * output columns, each paired with the source column it reads, see {@link #getSourceColumnIds()}. It has no inputs, so
 * tree walks and rewrites stop at it and never reach the source through it: the source stays at its place in the
 * join, where they reach it once. The source is an input the join orders before the step that holds the read, so the
 * generator builds the source first and the join's cursor holds the source's cursor while the read's cursor lives.
 * Only a pass that relates the read to its source follows {@link #getSource()}: column pruning, which keeps the
 * source columns the read reads, operator planning and physical properties, which read the source's planned facts, the
 * plan copier, the verifiers and the generator. Decorrelation keeps a read only where a GROUP BY of the source serves
 * it a shared cursor, see {@link LogicalPlans#sharedReadTarget}, or where the generator could not build the source
 * again for it, see {@link LogicalPlans#isRereadable}; it replaces any other read with a copy of the source, which the
 * later passes plan like any other plan.
 */
public final class SourceReadPlan extends LogicalPlan {
    public static final ObjectFactory<SourceReadPlan> FACTORY = SourceReadPlan::new;
    private final IntList sourceColumnIds = new IntList();
    private Algorithm algorithm;
    private JoinInput source;

    @Override
    public void clear() {
        super.clear();
        sourceColumnIds.clear();
        algorithm = null;
        source = null;
    }

    /**
     * How the generator reads the source's rows, which operator planning records; null before planning.
     */
    public Algorithm getAlgorithm() {
        checkPhysicalRead("SourceReadPlan.algorithm");
        return algorithm;
    }

    public JoinInput getSource() {
        return source;
    }

    /**
     * The output column of the source's input each output column of the read reads, in output order.
     */
    public IntList getSourceColumnIds() {
        return sourceColumnIds;
    }

    @Override
    public LogicalPlan inputAt(int index) {
        throw new IndexOutOfBoundsException("source read has no input: " + index);
    }

    @Override
    public int inputCount() {
        return 0;
    }

    public SourceReadPlan of(JoinInput source, int position) {
        this.source = source;
        setPosition(position);
        return this;
    }

    @Override
    public void replaceInput(int index, LogicalPlan input) {
        throw new IndexOutOfBoundsException("source read has no input: " + index);
    }

    public void setAlgorithm(Algorithm algorithm) {
        this.algorithm = algorithm;
    }

    /**
     * Reads the copy of the source when the plan copier copies the join that holds both.
     */
    public void setSource(JoinInput source) {
        checkRewritable("SourceReadPlan.setSource");
        this.source = source;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.columnIds("sourceColumnIds", sourceColumnIds);
        visitor.fact("algorithm", algorithm);
        visitor.reference("source", source);
    }

    /**
     * How the generator reads the rows of the source, as operator planning records it.
     */
    public enum Algorithm {
        /**
         * From a factory the generator builds for the source's plan again, when that plan yields the same rows on
         * every evaluation and holds nothing the generator builds once, see {@link LogicalPlans#isRereadable}.
         */
        REGENERATED,
        /**
         * Through a shared cursor of the factory the generator builds once for the source: the source's own, when it
         * serves shared cursors, else a copy of its rows that serves them, see {@link RowCopy#SHARED}.
         */
        SHARED
    }
}
