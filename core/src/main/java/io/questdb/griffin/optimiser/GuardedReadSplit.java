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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.griffin.IntervalAnalysis;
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
 * or an index, and compile, and the other reads without them. In legacy, the scan under a join the GROUP BY over it
 * may fuse into, see {@link HashJoinAggregationPlanning}, splits only where both reads serve whole page frames, which
 * the fused operator reads from the read the guard picks: every conjunct is a guarded filter, and the intervals of the
 * designated timestamp implement all of them, so neither read keeps a filter over its rows. Any other such scan keeps
 * the guarded filters, which the fused operator runs over the page frames of the one scan. It runs after the passes
 * that prune and merge, which so meet one scan, and before order planning, after which the structure of the plan is
 * final.
 */
final class GuardedReadSplit implements OptimiserPass {
    private static final ExpressionVisitor WITHOUT_SUBQUERY = node -> node instanceof CursorExpression || node instanceof OuterColumnExpression
            ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final OptimiserContext context;
    private final LogicalPlanCopier copier;
    // the joins the GROUP BY over them may fuse into; the walk meets an aggregate before the join under it
    private final ObjList<JoinPlan> fusibleJoins = new ObjList<>();
    private final IntervalAnalysis intervals;
    private final PlanNodePools planNodes;
    private final PlanRewriter inputSplits = this::split;

    GuardedReadSplit(CairoConfiguration configuration, OptimiserContext context, PlanNodePools planNodes, LogicalPlanCopier copier) {
        this.context = context;
        this.planNodes = planNodes;
        this.copier = copier;
        this.intervals = new IntervalAnalysis(configuration);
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
        intervals.clear();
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

    /**
     * Whether the conjunct is a guarded filter whose guard is {@code guard}, or equal to it.
     */
    private static boolean isGuardedBy(BoundExpression conjunct, BoundExpression guard) {
        if (!GuardedFilterFunctionFactory.isGuardedFilter(conjunct)) {
            return false;
        }
        final BoundExpression conjunctGuard = GuardedFilterFunctionFactory.guardOf((FunctionExpression) conjunct);
        return conjunctGuard == guard || LogicalPlans.isSameExpression(guard, conjunctGuard);
    }

    /**
     * The conjunction of {@code left} with each conjunct of {@code right} in turn.
     */
    private BoundExpression combineConjuncts(BoundExpression left, BoundExpression right) throws SqlException {
        if (right instanceof FunctionExpression call && call.isAnd()) {
            return combineConjuncts(combineConjuncts(left, call.argumentAt(0)), call.argumentAt(1));
        }
        return context.getRewriter().combineConjunction(left, right, right.getPosition());
    }

    /**
     * True when the intervals of the designated timestamp of the scan implement the whole predicate, as access path
     * planning extracts them, and may select rows: the scan then reads whole page frames. The predicate reads no
     * sub-query, so the depth of the query level bounds no speculation, and the extraction raises the error access path
     * planning would raise for the filtered read.
     */
    private boolean isIntervalRead(ScanPlan scan, BoundExpression predicate) throws SqlException {
        final int timestampIndex = scan.getOutput().getColumnIndexById(scan.getNativeTimestampColumnId());
        if (timestampIndex < 0) {
            return false;
        }
        try {
            intervals.analyse(predicate, scan.getNativeTimestampColumnId(), scan.getOutput().getColumnType(timestampIndex), 0, context.getRewriter());
            return intervals.getResidual() == null && !intervals.isIntrinsicFalse();
        } finally {
            intervals.clear();
        }
    }

    private LogicalPlan split(LogicalPlan plan) throws SqlException {
        if (plan instanceof AggregatePlan aggregate) {
            // the batch engine aggregates over the join without a fused operator
            final JoinPlan join = context.isBatch() ? null : HashJoinAggregationPlanning.fusibleJoin(context, aggregate);
            if (join != null) {
                fusibleJoins.add(join);
            }
        } else if (plan instanceof JoinPlan join) {
            final boolean isFrameReadRequired = fusibleJoins.contains(join);
            final ObjList<JoinInput> steps = join.getOrderedInputs();
            for (int i = 0, n = steps.size(); i < n; i++) {
                final JoinInput step = steps.getQuick(i);
                if (step.getInput() != null) {
                    step.setInput(splitRead(step.getInput(), isFrameReadRequired));
                }
            }
        }
        plan.rewriteInputs(inputSplits);
        return plan;
    }

    /**
     * The two reads of the filtered scan the plan is, read through projections, or the plan itself when its filter holds
     * no guarded filter or a sub-query. {@code isFrameReadRequired}: split only into two reads of whole page frames, see
     * {@link #isIntervalRead}.
     */
    private LogicalPlan splitRead(LogicalPlan plan, boolean isFrameReadRequired) throws SqlException {
        if (plan instanceof ProjectPlan project) {
            project.replaceInput(project.getChild(), splitRead(project.getChild(), isFrameReadRequired));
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
                final BoundExpression conjunct = conjuncts.getQuick(i);
                if (isGuardedBy(conjunct, guard)) {
                    final BoundExpression guarded = GuardedFilterFunctionFactory.filterOf((FunctionExpression) conjunct);
                    filteredPredicate = filteredPredicate == null ? guarded : combineConjuncts(filteredPredicate, guarded);
                } else {
                    openPredicate = rewriter.combineConjunction(openPredicate, conjunct, conjunct.getPosition());
                    filteredPredicate = rewriter.combineConjunction(filteredPredicate, conjunct, conjunct.getPosition());
                }
            }
            if (isFrameReadRequired && (openPredicate != null || !isIntervalRead(scan, filteredPredicate))) {
                return plan;
            }
            final LogicalPlan filtered = copier.copy(planNodes.filters.next().of(scan, filteredPredicate, filter.getPosition()), filter.getPosition());
            final LogicalPlan open = openPredicate != null ? planNodes.filters.next().of(scan, openPredicate, filter.getPosition()) : scan;
            return planNodes.guardedReads.next().of(filtered, open, guard, filter.getPosition());
        } finally {
            conjuncts.clear();
        }
    }
}
