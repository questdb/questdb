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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.ArithmeticFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the last rows of an ascending timestamp-led sort as the first rows of the reversed sort. In the batch engine also
 * the last groups of a GROUP BY by the designated timestamp of a table, or by a bucket of it as of SAMPLE BY: the stream
 * GROUP BY then reads the table backward, and stops after as many groups. A FILL of such groups gets the last of them.
 */
final class NegativeLimitReversal implements OptimiserPass {
    private final AggregateInputOrder aggregateInputOrder;
    private final ObjectPool<ConstantExpression> constants;
    private final OptimiserContext context;
    private final IntList limitKeyIds;
    private final LimitPushdown limitPushdown;
    private final ObjectPool<LimitPlan> limits;
    private final ObjList<LogicalPlan> restoredSorts;
    private final ObjectPool<SortPlan> sorts;
    private final PlanRewriter negativeLimits = this::reverseNegativeLimit;

    NegativeLimitReversal(OptimiserContext context, AggregateInputOrder aggregateInputOrder, ObjectPool<ConstantExpression> constants,
                          ObjectPool<LimitPlan> limits, ObjectPool<SortPlan> sorts, IntList limitKeyIds, ObjList<LogicalPlan> restoredSorts) {
        this.context = context;
        this.aggregateInputOrder = aggregateInputOrder;
        this.constants = constants;
        this.limits = limits;
        this.sorts = sorts;
        this.limitKeyIds = limitKeyIds;
        this.limitPushdown = new LimitPushdown(context);
        this.restoredSorts = restoredSorts;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return reverseNegativeLimits(limitPushdown.apply(plan));
    }

    @Override
    public String getName() {
        return "negative limit reversal";
    }

    /**
     * The FILL whose rows {@code plan} returns in the order of their buckets when it fills the groups of a time key, see
     * {@link #isTimeKey}, that have no other key; null otherwise.
     */
    private static @Nullable FillPlan filledTime(LogicalPlan plan) {
        int bucketId = -1;
        while (true) {
            switch (plan) {
                case FillPlan fill -> {
                    return bucketId == fill.getTimestampColumnId() && LogicalPlans.skipFilters(fill.getChild()) instanceof GroupingPlan grouping
                            && grouping.getGroupingExpressions().size() == 1 && isTimeKey(grouping, bucketId) ? fill : null;
                }
                case ProjectPlan project ->
                        bucketId = bucketId >= 0 ? LogicalPlans.orderSourceColumnId(project, bucketId) : -1;
                case SortPlan sort -> {
                    if (bucketId >= 0 || sort.getColumnIds().size() > 1 || sort.getDirections().getQuick(0) != SortDirection.ASCENDING) {
                        return null;
                    }
                    bucketId = sort.getColumnIds().getQuick(0);
                }
                default -> {
                    return null;
                }
            }
            plan = plan.inputAt(0);
        }
    }

    /**
     * A negative constant, or the negation of an integer value.
     */
    private static boolean isNegatedCount(BoundExpression lo) {
        if (lo instanceof ConstantExpression) {
            return LogicalPlans.mayBeNegativeLimit(lo);
        }
        if (ArithmeticFunctionFactory.operationOf(lo) != ArithmeticFunctionFactory.Operation.NEGATE) {
            return false;
        }
        return switch (((FunctionExpression) lo).argumentAt(0).getDataType()) {
            // BYTE and SHORT have no NULL sentinel so -MIN_VALUE wraps to MIN_VALUE instead of becoming positive.
            case ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    /**
     * A LIMIT from one row to another, both counted from the last row. Only constants show that: another count from the
     * end may turn out to be one from the first row, and a range between the two has no reversed one.
     */
    private static boolean isRangeOfLastRows(BoundExpression lo, BoundExpression hi) {
        if (!(lo instanceof ConstantExpression from) || !(hi instanceof ConstantExpression to)) {
            return false;
        }
        final long last = LogicalPlans.limitValue(to);
        return LogicalPlans.mayBeNegativeLimit(from) && last != Numbers.LONG_NULL && last <= 0;
    }

    /**
     * Whether {@code count} can be evaluated for both the inner group limit and the outer fill limit without re-running
     * a subquery or volatile expression.
     */
    private static boolean isRepeatableFillCount(BoundExpression count) {
        if (count instanceof ConstantExpression) {
            return true;
        }
        if (count instanceof FunctionExpression negation) {
            final BoundExpression value = negation.argumentAt(0);
            return value instanceof ConstantExpression || value instanceof BindVariableExpression;
        }
        return false;
    }

    private static boolean isTableSource(LogicalPlan plan) {
        plan = LogicalPlans.skipProjectsAndFilters(plan);
        return plan instanceof ScanPlan;
    }

    /**
     * Whether the column {@code columnId} of {@code plan} is the key of a GROUP BY over a table that goes up with the
     * designated timestamp of its rows.
     */
    private static boolean isTimeKey(LogicalPlan plan, int columnId) {
        boolean isKey = false;
        while (columnId >= 0) {
            switch (plan) {
                case AggregatePlan aggregate -> {
                    columnId = isKey || aggregate.hasGroupingSets() ? -1 : keySourceColumnId(aggregate, columnId);
                    isKey = true;
                }
                case FilterPlan _ -> {
                }
                case ProjectPlan project -> columnId = LogicalPlans.orderSourceColumnId(project, columnId);
                case ScanPlan scan -> {
                    return isKey && columnId == scan.getOutput().getTimestampColumnId();
                }
                default -> {
                    return false;
                }
            }
            plan = plan.inputAt(0);
        }
        return false;
    }

    /**
     * The input column whose order the key {@code columnId} of the GROUP BY keeps, see
     * {@link LogicalPlans#orderSourceIndex}, or -1.
     */
    private static int keySourceColumnId(AggregatePlan aggregate, int columnId) {
        final ObjList<BoundExpression> keys = aggregate.getGroupingExpressions();
        final int key = aggregate.getOutput().getColumnIndexById(columnId);
        final int index = key >= 0 && key < keys.size() ? LogicalPlans.orderSourceIndex(aggregate.getChild(), keys.getQuick(key)) : -1;
        return index >= 0 ? aggregate.getChild().getOutput().getColumnId(index) : -1;
    }

    /**
     * Feeds the FILL the last {@code count} groups alone. Each gives a row at least, and the rows that the FILL adds
     * after a group depend on no earlier one, so the last {@code count} rows of the FILL stay the same.
     */
    private void limitFilledGroups(FillPlan fill, BoundExpression count) {
        final SortPlan last = context.sorted(fill.getChild(), fill.getTimestampColumnId(), SortDirection.DESCENDING, fill.getPosition());
        last.markReversal();
        final LimitPlan limit = limits.next().of(last, count, null, count.getPosition());
        limit.deriveOutput();
        fill.replaceInput(0, context.sorted(limit, fill.getTimestampColumnId(), SortDirection.ASCENDING, fill.getPosition()));
    }

    private BoundExpression reversedCount(BoundExpression lo) {
        if (lo instanceof FunctionExpression negation) {
            return negation.argumentAt(0);
        }
        final ConstantExpression constant = (ConstantExpression) lo;
        final ConstantExpression reversed = lo.getDataType() == ColumnType.INT
                ? constants.next().ofInt((int) -constant.getLongValue(), lo.getPosition())
                : constants.next().ofLong(-constant.getLongValue(), lo.getPosition());
        return reversed.withAdministrativeFact(constant.getAdministrativeFact());
    }

    private LogicalPlan reverseNegativeLimit(LogicalPlan plan) {
        if (plan instanceof SortPlan) {
            LogicalPlan parent = plan;
            while (parent.inputAt(0) instanceof ProjectPlan) {
                parent = parent.inputAt(0);
            }
            if (restoredSorts.indexOf(parent.inputAt(0)) >= 0) {
                parent.replaceInput(0, parent.inputAt(0).inputAt(0));
            }
            return plan;
        }
        if (plan instanceof AggregatePlan aggregate && context.isBatch()) {
            // it may read the last rows in any order
            aggregateInputOrder.removeInputOrder(aggregate, true);
            return plan;
        }
        if (!(plan instanceof LimitPlan limit)) {
            return plan;
        }
        final BoundExpression lo = limit.getLo();
        final BoundExpression hi = limit.getHi();
        if (!(hi == null ? isNegatedCount(lo) : context.isBatch() && isRangeOfLastRows(lo, hi))) {
            return plan;
        }
        final FillPlan fill = context.isBatch() ? filledTime(limit.getChild()) : null;
        if (fill != null) {
            // the LIMIT swaps bounds in the other order
            final boolean isSwapped = hi != null && LogicalPlans.limitValue((ConstantExpression) hi) < LogicalPlans.limitValue((ConstantExpression) lo);
            final BoundExpression count = isSwapped ? hi : lo;
            if (isRepeatableFillCount(count)) {
                final BoundExpression reversed = count instanceof FunctionExpression negation
                        ? context.getRewriter().copy(negation.argumentAt(0))
                        : reversedCount(count);
                limitFilledGroups(fill, reversed);
            }
            return plan;
        }
        final LogicalPlan upperTop = limit.getChild();
        LogicalPlan upperBottom = limit;
        while (upperBottom.inputAt(0) instanceof ProjectPlan) {
            upperBottom = upperBottom.inputAt(0);
        }
        if (!(upperBottom.inputAt(0) instanceof SortPlan sort)) {
            return plan;
        }
        final IntList ids = sort.getColumnIds();
        final ObjList<SortDirection> directions = sort.getDirections();
        if (directions.getQuick(0) != SortDirection.ASCENDING || sort.isMarkoutHorizon()) {
            return plan;
        }
        final LogicalPlan lowerTop = sort.getChild();
        ProjectPlan lowerBottom = null;
        LogicalPlan source = lowerTop;
        while (source instanceof ProjectPlan project && LogicalPlans.isColumnProjection(project)) {
            lowerBottom = project;
            source = project.getChild();
        }
        // a scan reads its last rows in the order of its timestamp alone by itself
        final boolean isTimeLed = directions.size() > 1 && ids.getQuick(0) == lowerTop.getOutput().getTimestampColumnId() && isTableSource(source);
        if (!isTimeLed && !(context.isBatch() && isTimeKey(lowerTop, ids.getQuick(0)))) {
            return plan;
        }
        final SortPlan restored = sorts.next().of(lowerTop, sort.getPosition());
        final IntList sourceIds = limitKeyIds;
        sourceIds.clear();
        for (int i = 0, n = ids.size(); i < n; i++) {
            int sourceId = ids.getQuick(i);
            for (LogicalPlan p = lowerTop; p != source && sourceId >= 0; p = p.inputAt(0)) {
                if (isTimeLed) {
                    final ColumnExpression column = LogicalPlans.passedColumn((ProjectPlan) p, sourceId);
                    sourceId = column != null && column.isDirectReference() && !column.isCast() ? column.getColumnId() : -1;
                } else {
                    // a computed key is no direct reference
                    sourceId = LogicalPlans.orderSourceColumnId((ProjectPlan) p, sourceId);
                }
            }
            if (sourceId < 0) {
                return plan;
            }
            restored.getColumnIds().add(ids.getQuick(i));
            restored.getDirections().add(directions.getQuick(i));
            sourceIds.add(sourceId);
        }
        restored.getKeyPositions().addAll(sort.getKeyPositions());
        restored.getNullPlacements().addAll(sort.getNullPlacements());
        for (int i = 0, n = directions.size(); i < n; i++) {
            ids.setQuick(i, sourceIds.getQuick(i));
            directions.setQuick(i, directions.getQuick(i) == SortDirection.DESCENDING ? SortDirection.ASCENDING : SortDirection.DESCENDING);
            final NullPlacement placement = sort.getNullPlacement(i);
            if (placement != null) {
                sort.setNullPlacement(i, placement.reverse());
            }
        }
        sort.markReversal();
        sort.replaceInput(0, source);
        sort.deriveOutput();
        limit.of(sort, reversedCount(hi == null ? lo : hi), hi == null ? null : reversedCount(lo), limit.getPosition());
        limit.deriveOutput();
        if (lowerBottom != null) {
            lowerBottom.replaceInput(0, limit);
            LogicalPlans.deriveTimestamps(lowerTop);
        }
        restored.replaceInput(0, lowerBottom == null ? limit : lowerTop);
        restored.deriveOutput();
        restoredSorts.add(restored);
        if (upperBottom == limit) {
            return restored;
        }
        upperBottom.replaceInput(0, restored);
        return upperTop;
    }

    /**
     * Reads the last rows of an ascending timestamp-led sort as the first rows of the reversed sort below the projection,
     * then restores the order below the projection, which may drop the sort keys: {@code ORDER BY ts, a LIMIT -n} becomes
     * {@code ORDER BY ts, a} over {@code ORDER BY ts DESC, a DESC LIMIT n}, and {@code LIMIT -n, -m} becomes
     * {@code LIMIT m, n}. An enclosing sort replaces the restoring one, and an aggregate that does not depend on the order
     * of its input needs none.
     */
    private LogicalPlan reverseNegativeLimits(LogicalPlan root) throws SqlException {
        restoredSorts.clear();
        return root.rewriteBottomUp(negativeLimits);
    }
}
