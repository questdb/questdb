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


package io.questdb.griffin.optimiser;

import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.bind.OuterJoinReduction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.std.ObjList;

/**
 * Reduces the outer inputs of a bound join as {@link FilterPushdown#reduceOuterJoins} reduces the steps of an ordered
 * one, over copies of its inputs in written order, see {@link OuterJoinReduction}: each conjunct of the join's graph
 * filters the step {@link JoinOrdering#residualTarget} places it on, in the order of the graph, and the ON clause of an
 * outer step filters its rows once a filter after it reduces it to INNER. So the reduction evaluates the conjuncts over
 * the NULL row in the order the reduction after join ordering does, see {@link NullRowEvaluator}, and no other.
 * <p>
 * A join whose graph holds a conjunct that may fail on a value of a column it reads reduces none: binding its joins as
 * INNER places the conjunct on the input it reads, where it reads the rows that an unstable conjunct or a correlated
 * filter drops before the written outer joins reach the conjunct, see {@link FilterPushdown#pushIntoInput}.
 */
final class WrittenOrderReduction implements OuterJoinReduction {
    private final OptimiserContext context;
    private final FilterPushdown filterPushdown;
    private final JoinPlan join = JoinPlan.FACTORY.newInstance();
    private final JoinOrdering joinOrdering;
    private final ObjList<JoinInput> steps = new ObjList<>();

    WrittenOrderReduction(OptimiserContext context, JoinOrdering joinOrdering, FilterPushdown filterPushdown) {
        this.context = context;
        this.joinOrdering = joinOrdering;
        this.filterPushdown = filterPushdown;
    }

    @Override
    public boolean reduce(JoinPlan bound, JoinGraph graph, ObjList<JoinKind> types, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<JoinInput> inputs = bound.getInputs();
        final ObjList<BoundExpression> residuals = graph.getResiduals();
        final int last = inputs.size() - 1;
        final boolean isBatch = executionContext.getQueryEngine() == QueryEngine.BATCH;
        for (int r = 0, n = residuals.size(); r < n; r++) {
            final BoundExpression residual = residuals.getQuick(r);
            if (Fallibility.mayFailOnColumnValue(residual) || isBatch && SqlExecutionRequirements.isObserved(residual)) {
                return false;
            }
        }
        for (int i = 1; i <= last; i++) {
            final BoundExpression onResidual = inputs.getQuick(i).getOnResidual();
            if (onResidual != null && (Fallibility.mayFailOnColumnValue(onResidual) || isBatch && SqlExecutionRequirements.isObserved(onResidual))) {
                return false;
            }
        }
        context.of(executionContext, context.isTimestampRequired());
        try {
            for (int i = 0; i <= last; i++) {
                final JoinInput input = inputs.getQuick(i);
                if (i == steps.size()) {
                    steps.add(JoinInput.FACTORY.newInstance());
                }
                final JoinInput step = steps.getQuick(i);
                step.clear();
                if (input.getUnnest() != null) {
                    step.ofUnnest(input.getUnnest(), input.getBindingAlias(), input.getPosition());
                } else {
                    step.of(input.getInput(), input.getJoinType(), input.getBindingAlias(), input.getPosition());
                }
                if (input.getJoinType().isBarrier()) {
                    step.setOnResidual(input.getOnResidual());
                }
                join.addInput(step);
            }
            final boolean hasBarriers = LogicalPlans.hasBarrierInput(join);
            for (int r = 0, n = residuals.size(); r < n; r++) {
                final int target = joinOrdering.residualTarget(join, graph, r, hasBarriers);
                if (target > 0) {
                    final BoundExpression residual = residuals.getQuick(r);
                    final JoinInput step = steps.getQuick(target);
                    step.setPostJoinFilter(context.getRewriter().combineConjunction(step.getPostJoinFilter(), residual, residual.getPosition()));
                }
            }
            filterPushdown.reduceOuterJoins(join, null);
            boolean isReduced = false;
            for (int i = 0; i <= last; i++) {
                final JoinKind type = inputs.getQuick(i).getJoinType();
                final JoinKind reduced = steps.getQuick(i).getJoinType();
                final JoinKind written = type.isOuter() && !reduced.isOuter() ? JoinKind.INNER : reduced;
                types.add(written);
                isReduced |= written != type;
            }
            return isReduced;
        } finally {
            join.clear();
            for (int i = 0, n = Math.min(last + 1, steps.size()); i < n; i++) {
                steps.getQuick(i).clear();
            }
        }
    }
}
