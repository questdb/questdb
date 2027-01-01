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
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

/**
 * Pushes {@link LimitPlan} (positive, negative, offset, and bind limits) below 1-to-1
 * left-order-preserving time-series joins ({@code ASOF JOIN}, {@code LT JOIN}, and
 * {@code WINDOW JOIN}) directly onto the left input in the batch engine.
 * <p>
 * Pushing a limit onto the left input avoids reading and joining millions of left rows that
 * the limit would discard, and lets negative limits like {@code (t ASOF JOIN q) LIMIT -10}
 * read only the last 10 rows of {@code t} and seek {@code q} directly to them.
 */
final class LimitPushdown implements OptimiserPass {
    private final OptimiserContext context;
    private final PlanRewriter pusher = this::pushLimit;

    LimitPushdown(OptimiserContext context) {
        this.context = context;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        if (!context.isBatch()) {
            return plan;
        }
        return plan.rewriteBottomUp(pusher);
    }

    @Override
    public String getName() {
        return "limit pushdown";
    }

    private static boolean isPositiveNoOffsetLimit(BoundExpression lo, BoundExpression hi) {
        if (hi != null || !(lo instanceof ConstantExpression constant)) {
            return false;
        }
        return LogicalPlans.limitValue(constant) > 0;
    }

    private static boolean isConstantZeroLimit(BoundExpression lo, BoundExpression hi) {
        if (!(lo instanceof ConstantExpression loConst)) {
            return false;
        }
        final long loVal = LogicalPlans.limitValue(loConst);
        if (loVal == Numbers.LONG_NULL) {
            return false;
        }
        if (hi == null) {
            return loVal == 0;
        }
        if (!(hi instanceof ConstantExpression hiConst)) {
            return false;
        }
        final long hiVal = LogicalPlans.limitValue(hiConst);
        return hiVal != Numbers.LONG_NULL && loVal == hiVal;
    }

    /**
     * Matches {@code TimeOrder.isInTimeOrder}: proves that {@link TimeOrder} will not wrap
     * {@code plan} in a timestamp sort before a table-backed temporal join, so limiting
     * {@code plan} beforehand preserves the exact row order seen by the limit.
     */
    private static boolean isInTimeOrder(LogicalPlan plan) {
        while (true) {
            final int timestampId = plan.getOutput().getTimestampColumnId();
            if (timestampId < 0) {
                return false;
            }
            switch (plan) {
                case ScanPlan scan -> {
                    return timestampId == scan.getNativeTimestampColumnId()
                            && scan.getScanDirection() != SortDirection.DESCENDING;
                }
                case SortPlan sort -> {
                    return !sort.hasNullPlacement()
                            && sort.getColumnIds().size() > 0
                            && sort.getColumnIds().getQuick(0) == timestampId
                            && sort.getDirections().getQuick(0) == SortDirection.ASCENDING;
                }
                case ProjectPlan project -> {
                    final int sourceId = unchangedSourceColumnId(project, timestampId);
                    if (sourceId < 0 || sourceId != project.getChild().getOutput().getTimestampColumnId()) {
                        return false;
                    }
                    plan = project.getChild();
                }
                case FilterPlan _, LimitPlan _ -> plan = plan.inputAt(0);
                case HorizonJoinPlan horizon -> plan = horizon.getMaster();
                case WindowJoinPlan join -> plan = join.getMaster();
                default -> {
                    return false;
                }
            }
        }
    }

    private static boolean isPushableLimitExpr(BoundExpression expr) {
        return expr == null || LogicalPlans.isStableWithinExecution(expr);
    }

    private static boolean isTable(LogicalPlan plan) {
        return LogicalPlans.skipProjectsAndFilters(plan) instanceof ScanPlan && isInTimeOrder(plan);
    }

    private static int unchangedSourceColumnId(ProjectPlan project, int columnId) {
        final OutputSchema output = project.getOutput();
        final OutputSchema input = project.getChild().getOutput();
        final int count = output.getColumnCount();
        for (int steps = 0; steps < count; steps++) {
            final int index = output.getColumnIndexById(columnId);
            if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column)
                    || column.isCast()
                    || column.getDataType() != output.getColumnType(index)) {
                return -1;
            }
            columnId = column.getColumnId();
            final int nextIndex = output.getColumnIndexById(columnId);
            if (nextIndex < 0 || nextIndex == index) {
                final int inputIndex = input.getColumnIndexById(columnId);
                return inputIndex >= 0 && input.getColumnType(inputIndex) == column.getDataType() ? columnId : -1;
            }
        }
        return -1;
    }

    private LogicalPlan pushLimit(LogicalPlan plan) {
        if (!(plan instanceof LimitPlan limit) || limit.isSharedProducer()) {
            return plan;
        }
        final BoundExpression lo = limit.getLo();
        final BoundExpression hi = limit.getHi();
        if (!isPushableLimitExpr(lo) || !isPushableLimitExpr(hi) || isConstantZeroLimit(lo, hi)) {
            return plan;
        }
        final LogicalPlan result = pushLimitOnce(limit);
        if (result == limit) {
            return plan;
        }
        // Keep pushing if the newly limited left input is itself a pushable time join.
        while (true) {
            final LogicalPlan next = pushLimitOnce(limit);
            if (next == limit) {
                break;
            }
            replaceParentInput(result, limit, next);
        }
        return result;
    }

    private LogicalPlan pushLimitOnce(LimitPlan limit) {
        final BoundExpression lo = limit.getLo();
        final BoundExpression hi = limit.getHi();
        final LogicalPlan upperTop = limit.getChild();
        LogicalPlan upperBottom = limit;
        while (upperBottom.inputAt(0) instanceof ProjectPlan project) {
            if (project.isSharedProducer() || !LogicalPlans.areOrderIndependent(project.getExpressions())) {
                return limit;
            }
            upperBottom = project;
        }
        final LogicalPlan target = upperBottom.inputAt(0);
        if (target instanceof JoinPlan join) {
            if (join.isSharedProducer() || join.hasDependentStep() || join.getFilterConjuncts().size() > 0) {
                return limit;
            }
            final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
            if (steps.size() < 2) {
                return limit;
            }
            final JoinInput first = steps.getQuick(0);
            final LogicalPlan left = first.getInput();
            if (left == null
                    || first.getPostJoinFilter() != null
                    || first.getOnResidual() != null
                    || first.getUnnest() != null) {
                return limit;
            }
            boolean hasTableRight = false;
            boolean hasNonTableRight = false;
            for (int i = 1, n = steps.size(); i < n; i++) {
                final JoinInput step = steps.getQuick(i);
                final JoinKind kind = step.getJoinType();
                if ((kind != JoinKind.ASOF && kind != JoinKind.LT)
                        || step.isMarkout()
                        || step.getMarkoutTimestampColumnId() >= 0
                        || step.getUnnest() != null
                        || step.getOnResidual() != null
                        || step.getPostJoinFilter() != null
                        || step.getInput() == null) {
                    return limit;
                }
                if (isTable(step.getInput())) {
                    hasTableRight = true;
                } else {
                    hasNonTableRight = true;
                }
            }
            // TimeOrder wraps an unordered left side in SortPlan(ts ASC) when any temporal
            // step reads a table; pushing LIMIT before that sort would limit unsorted rows.
            if (hasTableRight && left.getOutput().getTimestampColumnId() >= 0 && !isInTimeOrder(left)) {
                return limit;
            }
            // For a positive non-offset LIMIT over a non-table right side, the outer Limit already
            // stops streaming early and preserves the streaming fallback plan shape.
            if (hasNonTableRight && isPositiveNoOffsetLimit(lo, hi)) {
                return limit;
            }
            limit.of(left, lo, hi, limit.getPosition());
            limit.deriveOutput();
            first.setInput(limit);
            return upperBottom == limit ? join : upperTop;
        }
        if (target instanceof WindowJoinPlan windowJoin) {
            if (windowJoin.isSharedProducer() || windowJoin.isEmpty()) {
                return limit;
            }
            final LogicalPlan master = windowJoin.getMaster();
            if (master == null) {
                return limit;
            }
            // For a positive non-offset LIMIT over a streaming (non-table, non-sort) master, the outer
            // Limit already stops streaming early without splitting Window Join into an extra segment.
            if (!isTable(master)
                    && !(LogicalPlans.skipProjects(master) instanceof SortPlan)
                    && isPositiveNoOffsetLimit(lo, hi)) {
                return limit;
            }
            limit.of(master, lo, hi, limit.getPosition());
            limit.deriveOutput();
            windowJoin.replaceInput(0, limit);
            return upperBottom == limit ? windowJoin : upperTop;
        }
        return limit;
    }

    private static void replaceParentInput(LogicalPlan root, LogicalPlan target, LogicalPlan replacement) {
        LogicalPlan node = root;
        while (node != null) {
            if (node instanceof ProjectPlan project) {
                if (project.getChild() == target) {
                    project.replaceInput(0, replacement);
                    return;
                }
                node = project.getChild();
            } else if (node instanceof JoinPlan join) {
                final JoinInput first = LogicalPlans.orderedSteps(join).getQuick(0);
                if (first.getInput() == target) {
                    first.setInput(replacement);
                    return;
                }
                node = first.getInput();
            } else if (node instanceof WindowJoinPlan windowJoin) {
                if (windowJoin.getMaster() == target) {
                    windowJoin.replaceInput(0, replacement);
                    return;
                }
                node = windowJoin.getMaster();
            } else {
                return;
            }
        }
    }
}
