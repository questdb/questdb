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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.ObjList;

/**
 * Splits a filtered table scan a join reads, whose filter holds guarded filters, see
 * {@link GuardedFilterFunctionFactory}, into the two reads an execution picks from by the guard, see
 * {@link GuardedReadPlan}: one filters by the guarded filters as plain ones, so they serve its access path, an interval
 * or an index, and compile, and the other reads without them. The scan under a join the GROUP BY over it may fuse into,
 * see {@link HashJoinAggregationPlanning}, keeps the guarded filters, as the fused operator reads the page frames of one
 * scan. It runs after the passes that prune and merge, which so meet one scan, and before order planning, after which the
 * structure of the plan is final.
 */
final class GuardedReadSplit implements OptimiserPass {
    private static final ExpressionVisitor WITHOUT_SUBQUERY = node -> node instanceof CursorExpression || node instanceof OuterColumnExpression
            ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final OptimiserContext context;
    private final LogicalPlanCopier copier;
    // the joins the GROUP BY over them may fuse into; the walk meets an aggregate before the join under it
    private final ObjList<JoinPlan> fusibleJoins = new ObjList<>();
    private final PlanNodePools planNodes;
    private final PlanRewriter inputSplits = this::split;

    GuardedReadSplit(OptimiserContext context, PlanNodePools planNodes, LogicalPlanCopier copier) {
        this.context = context;
        this.planNodes = planNodes;
        this.copier = copier;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return split(plan);
    }

    @Override
    public void clear() {
        conjuncts.clear();
        copier.clear();
        fusibleJoins.clear();
    }

    @Override
    public String getName() {
        return "guarded read split";
    }

    /**
     * The guard of the first guarded filter among the conjuncts; null for none.
     */
    private static BoundExpression firstGuard(ObjList<BoundExpression> conjuncts) {
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (GuardedFilterFunctionFactory.isGuardedFilter(conjuncts.getQuick(i))) {
                return GuardedFilterFunctionFactory.guardOf((FunctionExpression) conjuncts.getQuick(i));
            }
        }
        return null;
    }

    private LogicalPlan split(LogicalPlan plan) throws SqlException {
        if (plan instanceof AggregatePlan aggregate) {
            final JoinPlan join = HashJoinAggregationPlanning.fusibleJoin(context, aggregate);
            if (join != null) {
                fusibleJoins.add(join);
            }
        } else if (plan instanceof JoinPlan join && !fusibleJoins.contains(join)) {
            final ObjList<JoinInput> steps = join.getOrderedInputs();
            for (int i = 0, n = steps.size(); i < n; i++) {
                final JoinInput step = steps.getQuick(i);
                if (step.getInput() != null) {
                    step.setInput(splitRead(step.getInput()));
                }
            }
        }
        plan.rewriteInputs(inputSplits);
        return plan;
    }

    /**
     * The two reads of the filtered scan the plan is, read through projections, or the plan itself when its filter holds
     * no guarded filter or a sub-query.
     */
    private LogicalPlan splitRead(LogicalPlan plan) throws SqlException {
        if (plan instanceof ProjectPlan project) {
            project.replaceInput(project.getChild(), splitRead(project.getChild()));
            return project;
        }
        if (!(plan instanceof FilterPlan filter) || !(filter.getChild() instanceof ScanPlan scan) || scan.isUpdate()
                || !filter.getPredicate().walk(WITHOUT_SUBQUERY)) {
            return plan;
        }
        final BoundExpressionRewriter rewriter = context.getRewriter();
        try {
            LogicalPlans.collectConjuncts(filter.getPredicate(), conjuncts);
            final BoundExpression guard = firstGuard(conjuncts);
            if (guard == null) {
                return plan;
            }
            BoundExpression filteredPredicate = null;
            BoundExpression openPredicate = null;
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                BoundExpression conjunct = conjuncts.getQuick(i);
                if (GuardedFilterFunctionFactory.isGuardedFilter(conjunct)
                        && LogicalPlans.isSameExpression(guard, GuardedFilterFunctionFactory.guardOf((FunctionExpression) conjunct))) {
                    conjunct = GuardedFilterFunctionFactory.filterOf((FunctionExpression) conjunct);
                } else {
                    openPredicate = rewriter.combineConjunction(openPredicate, conjunct, conjunct.getPosition());
                }
                filteredPredicate = rewriter.combineConjunction(filteredPredicate, conjunct, conjunct.getPosition());
            }
            final LogicalPlan filtered = copier.copy(planNodes.filters.next().of(scan, filteredPredicate, filter.getPosition()), filter.getPosition());
            final LogicalPlan open = openPredicate != null ? planNodes.filters.next().of(scan, openPredicate, filter.getPosition()) : scan;
            return planNodes.guardedReads.next().of(filtered, open, guard, filter.getPosition());
        } finally {
            conjuncts.clear();
        }
    }
}
