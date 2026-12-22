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

import io.questdb.std.ObjectFactory;

import java.util.Objects;

public final class FilterPlan extends ForwardingPlan {
    public static final ObjectFactory<FilterPlan> FACTORY = FilterPlan::new;
    private Algorithm algorithm;
    private boolean isHaving;
    private boolean isJitEligible;
    private BoundExpression limitCount;
    private BoundExpression predicate;

    @Override
    public void clear() {
        super.clear();
        algorithm = null;
        isHaving = false;
        isJitEligible = false;
        limitCount = null;
        predicate = null;
    }

    /**
     * How the generator applies the predicate over its input, which operator planning records; null for a filter fused
     * into the scan under it, whose scan records it, see {@link ScanPlan#getResidualAlgorithm}.
     */
    public Algorithm getAlgorithm() {
        checkPhysicalRead("FilterPlan.algorithm");
        return algorithm;
    }

    /**
     * The non-negative LIMIT count an unfused parallel filter may stop after, or null.
     */
    public BoundExpression getLimitCount() {
        return limitCount;
    }

    public BoundExpression getPredicate() {
        return predicate;
    }

    /**
     * True for the HAVING clause of a block: its input is the projection of the block's groups, over the grouping, and
     * the block's select list reads that projection. A WHERE over a derived table may have the same shape, but its input
     * is a block of its own, which names and orders the columns the derived table shows.
     */
    public boolean isHaving() {
        return isHaving;
    }

    /**
     * Whether the generator compiles the predicate with the JIT, which operator planning records for a filter it runs
     * in parallel, see {@link Algorithm#PARALLEL}, where the execution context enables the JIT. The generator builds the
     * Java filter when the JIT declines the predicate.
     */
    public boolean isJitEligible() {
        checkPhysicalRead("FilterPlan.isJitEligible");
        return isJitEligible;
    }

    public void markHaving() {
        isHaving = true;
    }

    public FilterPlan of(LogicalPlan input, BoundExpression predicate, int position) {
        configure(input, position);
        this.predicate = Objects.requireNonNull(predicate);
        deriveOutput();
        return this;
    }

    public void setAlgorithm(Algorithm algorithm) {
        this.algorithm = algorithm;
    }

    public void setJitEligible(boolean isJitEligible) {
        this.isJitEligible = isJitEligible;
    }

    public void setLimitCount(BoundExpression limitCount) {
        checkRewritable("FilterPlan.setLimitCount");
        this.limitCount = limitCount;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.fact("algorithm", algorithm);
        visitor.fact("isHaving", isHaving);
        visitor.fact("isJitEligible", isJitEligible);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        limitCount = PlanReads.expression(limitCount, visitor);
        predicate = PlanReads.expression(predicate, visitor);
    }

    /**
     * How the generator applies a predicate over its input: it folds a constant, keeping the input when the constant
     * is true and replacing it with an empty factory when it is false, gates the input once on a runtime constant, or
     * builds a filter, on one thread, in parallel over the page frames of the factory under it, where it applies the
     * LIMIT it is given, or, for the keep flag of SUBSAMPLE, within the light cached window under it, which selects the
     * rows its sole row-selecting function keeps.
     */
    public enum Algorithm {
        FOLDED_FALSE, FOLDED_TRUE, GATE, PARALLEL, SERIAL, WINDOW_KEEP_FLAG;

        /**
         * Whether the generator folds the predicate, building no filter.
         */
        public boolean isFolded() {
            return this == FOLDED_TRUE || this == FOLDED_FALSE;
        }

        /**
         * Whether the generator builds a filter that evaluates the predicate on each row.
         */
        public boolean isFiltering() {
            return this == PARALLEL || this == SERIAL || this == WINDOW_KEEP_FLAG;
        }

        /**
         * Whether the generator runs the filter in parallel over page frames.
         */
        public boolean isParallel() {
            return this == PARALLEL;
        }
    }
}
