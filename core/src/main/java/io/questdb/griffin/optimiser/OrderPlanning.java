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
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.ArithmeticFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.RowOrder;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.StorageOrderProof;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * Pushes the order each consumer requires down the plan. As an optimiser pass it marks markout-horizon sorts, drops
 * the sorts whose order a consumer re-sorts or discards and the sorts of a single row that keep its designated
 * timestamp, which leaves the projections final and derives their column reference counts, see
 * {@link ProjectPlan#deriveColumnReferenceCounts}, then records the order each consumer requires where the generator picks a physical operator by it: the
 * scan direction, the requested key order, the LIMIT a filtered scan may stop at and whether row order matters on a
 * {@link ScanPlan}, the requested order of a {@link ProjectPlan} and a {@link SetOperationPlan}, and the query order a
 * {@link WindowPlan} serves. {@link AccessPathPlanning} then picks each scan's access path by them, and
 * {@link OperatorPlanning} the operators over the scans.
 */
final class OrderPlanning implements OptimiserPass {
    private static final ExpressionVisitor INFALLIBLE_CALLS = expression ->
            !(expression instanceof FunctionExpression call)
                    || (Fallibility.isCallInfallible(call)
                    && !(call.isCast() && call.getArgumentCount() > 0
                    && ColumnType.isTimestampNano(call.getDataType())
                    && Fallibility.isCoarseTime(call.argumentAt(0).getDataType())))
                    ? TreeWalk.CONTINUE : TreeWalk.STOP;
    private static final BottomUpPlanVisitor MARKOUT_HORIZONS = plan -> {
        if (plan instanceof SortPlan sort) {
            markMarkoutHorizon(sort);
        }
        return true;
    };
    private final IntHashSet columnIds;
    private final CairoConfiguration configuration;
    private final OptimiserContext context;
    private final FunctionFactoryCache functionFactoryCache;
    private final ObjectPool<OrderRequirement> requirements;

    OrderPlanning(OptimiserContext context, CairoConfiguration configuration, FunctionFactoryCache functionFactoryCache, IntHashSet columnIds) {
        this.context = context;
        this.configuration = configuration;
        this.functionFactoryCache = functionFactoryCache;
        this.columnIds = columnIds;
        this.requirements = new ObjectPool<>(OrderRequirement.FACTORY, 16, configuration.getSqlModelPoolCapacity());
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        markMarkoutHorizons(plan);
        final LogicalPlan root = removeReorderedSorts(plan);
        LogicalPlans.deriveTimestamps(root);
        LogicalPlans.deriveColumnReferenceCounts(root, columnIds);
        require(root, requirements.next());
        return root;
    }

    @Override
    public void clear() {
        requirements.clear();
    }

    @Override
    public String getName() {
        return "order planning";
    }

    @Override
    public PlanStage getProducedStage() {
        return PlanStage.REWRITTEN;
    }

    private static boolean hasNestedUnionAll(LogicalPlan plan) {
        return LogicalPlans.skipProjectsAndFilters(plan) instanceof SetOperationPlan operation
                && operation.getOperation() == SetOperationKind.UNION_ALL;
    }

    private static boolean hasTimestampWindowFunction(WindowPlan window) {
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            if ((window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the sort orders by every grouping key of the aggregate beneath it, through the projections and filters
     * between them: the aggregate emits one row per key, so no tie of the sort keeps the order of the aggregate's input.
     */
    private static boolean isGroupingKeySorted(SortPlan sort, AggregatePlan aggregate) {
        if (aggregate.hasGroupingSets()) {
            return false;
        }
        for (int k = 0, n = aggregate.getGroupingExpressions().size(); k < n; k++) {
            if (!isSortKey(sort, aggregate.getOutput().getColumnId(k))) {
                return false;
            }
        }
        return true;
    }

    private static boolean mayFail(BoundExpression expr) {
        return !expr.walk(INFALLIBLE_CALLS);
    }

    static boolean hasFallibleOrObservedSortKey(SortPlan sort, LogicalPlan input, @Nullable IntHashSet visited) {
        final IntList columnIds = sort.getColumnIds();
        final IntHashSet seen = visited != null ? visited : new IntHashSet();
        seen.clear();
        try {
            for (int i = 0, n = columnIds.size(); i < n; i++) {
                if (isFallibleOrObservedColumn(input, columnIds.getQuick(i), seen)) {
                    return true;
                }
            }
            return false;
        } finally {
            seen.clear();
        }
    }

    private static boolean isFallibleOrObservedColumn(LogicalPlan plan, int columnId, IntHashSet visited) {
        LogicalPlan current = plan;
        int colId = columnId;
        while (current != null && colId >= 0) {
            if (current instanceof ProjectPlan project) {
                final int idx = project.getOutput().getColumnIndexById(colId);
                if (idx < 0) {
                    return false;
                }
                if (project.hasUpdateConversions()) {
                    return true;
                }
                final BoundExpression expr = project.getExpressions().getQuick(idx);
                if (expr instanceof ColumnExpression column) {
                    final int refId = column.getColumnId();
                    if (refId == colId) {
                        // Direct pass-through keeps the same columnId; keep descending to its defining plan.
                        current = project.getChild();
                        continue;
                    }
                    if (!visited.add(colId)) {
                        return false;
                    }
                    final int aliasIdx = project.getOutput().getColumnIndexById(refId);
                    if (aliasIdx >= 0 && aliasIdx < idx) {
                        colId = refId;
                        continue;
                    }
                    colId = refId;
                    current = project.getChild();
                    continue;
                }
                if (!visited.add(colId)) {
                    return false;
                }
                if (mayFail(expr) || SqlExecutionRequirements.isObserved(expr)) {
                    return true;
                }
                return isFallibleOrObservedExpr(project, idx, expr, visited);
            } else if (current instanceof FilterPlan filter) {
                current = filter.getChild();
            } else {
                return false;
            }
        }
        return false;
    }

    private static boolean isFallibleOrObservedExpr(ProjectPlan project, int maxAliasIdx, BoundExpression expr, IntHashSet visited) {
        if (expr instanceof ColumnExpression column) {
            final int refId = column.getColumnId();
            final int aliasIdx = project.getOutput().getColumnIndexById(refId);
            if (aliasIdx >= 0 && aliasIdx < maxAliasIdx) {
                final BoundExpression aliasExpr = project.getExpressions().getQuick(aliasIdx);
                if (aliasExpr instanceof ColumnExpression aliasCol && aliasCol.getColumnId() == refId) {
                    return isFallibleOrObservedColumn(project.getChild(), refId, visited);
                }
                if (!visited.add(refId)) {
                    return false;
                }
                if (mayFail(aliasExpr) || SqlExecutionRequirements.isObserved(aliasExpr)) {
                    return true;
                }
                return isFallibleOrObservedExpr(project, aliasIdx, aliasExpr, visited);
            }
            return isFallibleOrObservedColumn(project.getChild(), refId, visited);
        }
        if (expr instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (isFallibleOrObservedExpr(project, maxAliasIdx, call.argumentAt(i), visited)) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isHiddenSortKeyPrefix(ProjectPlan project, ProjectPlan inner) {
        final int n = project.getExpressions().size();
        if (!LogicalPlans.isColumnProjection(project) || project.hasTimestampDeclaration() || inner.hasTimestampDeclaration()
                || inner.hasUpdateConversions() || n >= inner.getExpressions().size()) {
            return false;
        }
        final OutputSchema innerOutput = inner.getOutput();
        final ObjList<BoundExpression> innerExpressions = inner.getExpressions();
        for (int i = 0; i < n; i++) {
            final ColumnExpression column = (ColumnExpression) project.getExpressions().getQuick(i);
            if (!column.isDirectReference() || column.isCast() || column.getColumnId() != innerOutput.getColumnId(i)
                    || !Chars.equals(project.getOutput().getColumnName(i), innerOutput.getColumnName(i))
                    || (LogicalPlans.columnReads(innerExpressions.getQuick(i), innerOutput)
                    & LogicalPlans.READS_OUTPUT_COLUMN) != 0) {
                return false;
            }
        }
        columnIds.clear();
        try {
            for (int i = n, m = innerExpressions.size(); i < m; i++) {
                final BoundExpression dropped = innerExpressions.getQuick(i);
                if (mayFail(dropped) || SqlExecutionRequirements.isObserved(dropped)
                        || isFallibleOrObservedExpr(inner, i, dropped, columnIds)) {
                    return false;
                }
            }
        } finally {
            columnIds.clear();
        }
        return true;
    }

    private static boolean isSingleRow(LogicalPlan plan) {
        plan = LogicalPlans.skipProjectsAndFilters(plan);
        return plan instanceof AggregatePlan aggregate && aggregate.isSingleGroup();
    }

    /**
     * True when a key of the sort is the column, as the projections and filters beneath the sort pass it on.
     */
    private static boolean isSortKey(SortPlan sort, int columnId) {
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            int keyId = sort.getColumnIds().getQuick(i);
            for (LogicalPlan plan = sort.getChild(); keyId >= 0 && keyId != columnId; plan = plan.inputAt(0)) {
                if (plan instanceof ProjectPlan project) {
                    keyId = LogicalPlans.projectedSourceColumnId(project, keyId);
                } else if (!(plan instanceof FilterPlan)) {
                    break;
                }
            }
            if (keyId == columnId) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the sort orders a time series join input in a way the join cannot read: by the input's designated
     * timestamp descending, or by a key that is not a timestamp, which leaves the sorted rows without one.
     */
    private static boolean isUnreadTemporalOrder(SortPlan sort) {
        final int timestampId = sort.getChild().getOutput().getTimestampColumnId();
        return timestampId >= 0 && (sort.getOutput().getTimestampIndex() < 0
                || sort.getColumnIds().getQuick(0) == timestampId && sort.getDirections().getQuick(0) == SortDirection.DESCENDING);
    }

    static boolean isMarkoutHorizonSort(SortPlan sort) {
        return matchMarkoutHorizon(sort, false);
    }

    private static void markMarkoutHorizon(SortPlan sort) {
        matchMarkoutHorizon(sort, true);
    }

    private static boolean matchMarkoutHorizon(SortPlan sort, boolean mark) {
        if (sort.getColumnIds().size() != 1 || sort.getDirections().getQuick(0) != SortDirection.ASCENDING || sort.hasNullPlacement()) {
            return false;
        }
        int columnId = sort.getColumnIds().getQuick(0);
        LogicalPlan plan = sort.getChild();
        while (plan instanceof ProjectPlan project) {
            final ColumnExpression column = LogicalPlans.passedColumn(project, columnId);
            plan = project.getChild();
            if (column != null) {
                columnId = column.getColumnId();
                continue;
            }
            final int index = project.getOutput().getColumnIndexById(columnId);
            if (index >= 0 && project.getExpressions().getQuick(index) instanceof FunctionExpression call && call.getArgumentCount() == 2
                    && ArithmeticFunctionFactory.operationOf(call) == ArithmeticFunctionFactory.Operation.ADD
                    && call.argumentAt(0) instanceof ColumnExpression left
                    && call.argumentAt(1) instanceof ColumnExpression right) {
                return matchMarkoutHorizon(sort, plan, left.getColumnId(), right.getColumnId(), mark);
            }
            return false;
        }
        return false;
    }

    private static boolean matchMarkoutHorizon(SortPlan sort, LogicalPlan plan, int leftId, int rightId, boolean mark) {
        while (plan instanceof ProjectPlan project) {
            final ColumnExpression left = LogicalPlans.passedColumn(project, leftId);
            final ColumnExpression right = LogicalPlans.passedColumn(project, rightId);
            if (left == null || right == null) {
                return false;
            }
            leftId = left.getColumnId();
            rightId = right.getColumnId();
            plan = project.getChild();
        }
        if (!(plan instanceof JoinPlan join)) {
            return false;
        }
        final ObjList<JoinInput> inputs = join.getOrderedInputs();
        if (inputs.size() != 2) {
            return false;
        }
        final JoinInput slave = inputs.getQuick(1);
        if (slave.getJoinType() != JoinKind.CROSS || (slave.getHints() & JoinInput.HINT_MARKOUT_HORIZON) == 0
                || inputs.getQuick(0).getInput() == null || slave.getInput() == null) {
            return false;
        }
        final int timestampId = inputs.getQuick(0).getInput().getOutput().getTimestampColumnId();
        final OutputSchema slaveOutput = slave.getInput().getOutput();
        if (timestampId < 0) {
            return false;
        }
        if (leftId == timestampId && slaveOutput.getColumnIndexById(rightId) >= 0) {
            if (mark) {
                slave.setMarkout(timestampId, rightId);
            }
        } else if (rightId == timestampId && slaveOutput.getColumnIndexById(leftId) >= 0) {
            if (mark) {
                slave.setMarkout(timestampId, leftId);
            }
        } else {
            return false;
        }
        if (mark) {
            sort.markMarkoutHorizon();
        }
        return true;
    }

    /**
     * Marks a sort over a {@code markout_horizon}-hinted CROSS JOIN whose key is {@code master.ts + slave.offset},
     * so the generator can use the markout factory.
     */
    private static void markMarkoutHorizons(LogicalPlan plan) {
        plan.walkBottomUp(MARKOUT_HORIZONS);
    }

    /**
     * The window of the first function that requires its input in the order of its window, or null when none does.
     */
    private static WindowSpec orderedInputSpec(WindowPlan window) {
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            if ((window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.ORDERED_INPUT) != 0) {
                return window.getSpecs().getQuick(i);
            }
        }
        return null;
    }

    /**
     * Drops the sorts a time series join cannot read from the top of its input, through the projections and filters
     * that pass the input's order on; a sort the join may read stays.
     */
    private static LogicalPlan removeUnreadOrder(LogicalPlan plan) {
        switch (plan) {
            case SortPlan sort when isUnreadTemporalOrder(sort) && sort.hasEncodableKeys()
                    && !hasFallibleOrObservedSortKey(sort, sort.getChild(), null) -> {
                return removeUnreadOrder(sort.getChild());
            }
            case FilterPlan filter when LogicalPlans.isOrderTransparent(filter) -> {
                filter.replaceInput(0, removeUnreadOrder(filter.getChild()));
                LogicalPlans.deriveNodeTimestamp(filter);
            }
            case ProjectPlan project when LogicalPlans.isOrderTransparent(project) -> {
                project.replaceInput(0, removeUnreadOrder(project.getChild()));
                LogicalPlans.deriveNodeTimestamp(project);
            }
            default -> {
            }
        }
        return plan;
    }

    /**
     * The position of the key of the sort whose order the sort asks its input for: its only key, or, where a read of
     * the order the table under the sort keeps its rows in delivers all the sort's keys, see
     * {@link StorageOrderProof#readDirection(LogicalPlan, ScanPlan, IntList, ObjList)}, the first key that the
     * predicates on the way to the scan leave unpinned, whose order decides the direction of that read; -1 otherwise,
     * and when every key is pinned. A sort that moves the NULLs of a key gets no input in its order, see
     * {@link #requireSortInput}.
     */
    private static int requestedKey(SortPlan sort) {
        final IntList columnIds = sort.getColumnIds();
        if (columnIds.size() == 1) {
            return 0;
        }
        final LogicalPlan input = sort.getChild();
        final ScanPlan scan = sort.hasNullPlacement() ? null : StorageOrderProof.orderBase(input);
        return scan != null && StorageOrderProof.readDirection(input, scan, columnIds, sort.getDirections()) != null
                ? StorageOrderProof.firstUnpinnedKey(input, scan, columnIds) : -1;
    }

    /**
     * The direction in which the scan reads the table to deliver the order {@code direction} of the column
     * {@code orderColumnId} of {@code top}'s output: the reverse of the order the scan is declared to read its rows in
     * where only that read delivers it, see {@link StorageOrderProof#declaredReadDirection}, and that order otherwise.
     * {@code top} is the scan or the filter over it.
     */
    private static SortDirection scanDirection(LogicalPlan top, ScanPlan scan, int orderColumnId, SortDirection direction) {
        return StorageOrderProof.declaredReadDirection(top, scan, orderColumnId, direction) == SortDirection.DESCENDING
                ? SortDirection.DESCENDING : SortDirection.ASCENDING;
    }

    private boolean hasGroupByWindowFunction(WindowPlan window) {
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            if (functionFactoryCache.isGroupBy(window.getFunctions().getQuick(i).getName())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a sort under the LIMIT may keep the first rows of its order alone.
     */
    private boolean isOfFirstRows(LimitPlan limit) {
        if (limit.getHi() == null) {
            return !(limit.getLo() instanceof ConstantExpression lo && lo.getLongValue() < 0);
        }
        return context.isBatch() && limit.getLo() instanceof ConstantExpression lo && LogicalPlans.limitValue(lo) >= 0
                && limit.getHi() instanceof ConstantExpression hi && LogicalPlans.limitValue(hi) >= 0;
    }

    /**
     * True when the input order, {@code orderColumnId} in {@code direction}, is the order of each window whose function
     * requires its input in the order of the window, and keeps the input's own order, none or its designated timestamp
     * ascending, for each function that reads it, see {@link LogicalPlans#isInputOrderRead}.
     */
    private boolean isOrderedInputServed(WindowPlan window, int orderColumnId, SortDirection direction) {
        final boolean isOwnOrder = orderColumnId < 0
                || orderColumnId == window.getChild().getOutput().getTimestampColumnId() && direction == SortDirection.ASCENDING;
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            if ((window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.ORDERED_INPUT) != 0
                    && (spec.getOrderByColumnIds().getQuick(0) != orderColumnId || spec.getOrderByDirections().getQuick(0) != direction)
                    || !isOwnOrder && LogicalPlans.isInputOrderRead(window, i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Drops the sorts whose order a consumer re-sorts or discards, and the sorts of a single row that keep its
     * designated timestamp; a window's own ORDER BY and a markout sort stay.
     */
    private LogicalPlan removeReorderedSorts(LogicalPlan root) {
        return removeReorderedSorts0(root, Reordering.NONE, false, null);
    }

    /**
     * {@code reordering}: what a consumer above does with the order of {@code plan}, see {@link Reordering};
     * {@code isTimestampRead}: the sort that re-sorts {@code plan}, or a window between them, reads the designated
     * timestamp of {@code plan}: a markout sort reads its input in that order, any other sort designates its own key;
     * {@code resortedAggregate}: the aggregate under that sort whose every grouping key it orders by, or null.
     */
    private LogicalPlan removeReorderedSorts0(LogicalPlan plan, Reordering reordering, boolean isTimestampRead, AggregatePlan resortedAggregate) {
        switch (plan) {
            case SortPlan sort -> {
                final LogicalPlan source = LogicalPlans.skipProjects(sort.getChild());
                final AggregatePlan sortedAggregate = LogicalPlans.skipProjectsAndFilters(sort.getChild()) instanceof AggregatePlan aggregate
                        && isGroupingKeySorted(sort, aggregate) ? aggregate : null;
                final LogicalPlan input = removeReorderedSorts0(sort.getChild(), Reordering.RESORTED, sort.isMarkoutHorizon(), sortedAggregate);
                if (sort.isSharedProducer() || source instanceof WindowPlan || !sort.hasEncodableKeys()
                        || hasFallibleOrObservedSortKey(sort, input, columnIds)) {
                    sort.replaceInput(0, input);
                    LogicalPlans.deriveNodeTimestamp(sort);
                    return sort;
                }
                if (reordering.isReordered() && !sort.isMarkoutHorizon() && (reordering == Reordering.SET_BRANCH && !(source instanceof FillPlan)
                        || sort.getOutput().getTimestampIndex() < 0
                        || sort.getOutput().getTimestampIndex() == input.getOutput().getTimestampIndex()
                        && TimeOrder.isInTimestampOrder(input, sort.getDirections().getQuick(0))
                        || reordering == Reordering.RESORTED && !isTimestampRead)) {
                    return input;
                }
                if (isSingleRow(input) && sort.getOutput().getTimestampIndex() == input.getOutput().getTimestampIndex()) {
                    return input;
                }
                sort.replaceInput(0, input);
                LogicalPlans.deriveNodeTimestamp(sort);
                return sort;
            }
            case ProjectPlan project -> {
                final boolean isSorted = project.getChild() instanceof SortPlan;
                project.replaceInput(0, removeReorderedSorts0(project.getChild(),
                        LogicalPlans.isOrderTransparent(project) ? reordering : Reordering.NONE, isTimestampRead, resortedAggregate));
                if (isSorted && project.getChild() instanceof ProjectPlan inner && isHiddenSortKeyPrefix(project, inner)) {
                    final ObjList<BoundExpression> innerExpressions = inner.getExpressions();
                    final int keptCount = project.getExpressions().size();
                    innerExpressions.set(keptCount, innerExpressions.size(), null);
                    innerExpressions.setPos(keptCount);
                    inner.getOutput().copyFrom(project.getOutput());
                    if (project.hasTimestampDeclaration()) {
                        inner.markTimestampDeclaration();
                    } else if (project.isTimestampSuppressed()) {
                        inner.markTimestampSuppressed();
                    }
                    LogicalPlans.deriveNodeTimestamp(inner);
                    return inner;
                }
            }
            case FilterPlan filter ->
                    filter.replaceInput(0, removeReorderedSorts0(filter.getChild(), reordering, isTimestampRead, resortedAggregate));
            case WindowPlan window -> window.replaceInput(0, removeReorderedSorts0(window.getChild(),
                    reordering.isReordered() && LogicalPlans.isInputOrderIgnored(window) ? Reordering.RESORTED : Reordering.NONE,
                    isTimestampRead || hasTimestampWindowFunction(window), resortedAggregate));
            case JoinPlan join -> {
                if (reordering.isReordered() && !isTimestampRead) {
                    removeUnreadTemporalOrder(join);
                }
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                final boolean hasTemporal = AggregateInputOrder.hasTemporalStep(join);
                final boolean isMasterReordered = reordering.isReordered()
                        && (LogicalPlans.isMasterOrderPreserved(join) || context.isBatch() && !hasTemporal);
                for (int i = 0, n = ordered.size(); i < n; i++) {
                    final JoinInput input = ordered.getQuick(i);
                    if (input.getInput() != null) {
                        final boolean isUnorderedBatchSlave = context.isBatch() && i > 0
                                && input.getMarkoutTimestampColumnId() < 0
                                && (input.getJoinType().isFiltering()
                                || input.getJoinType().isRelational() && (input.isKeyed() || reordering.isReordered() && !hasTemporal));
                        input.setInput(removeReorderedSorts0(input.getInput(),
                                i == 0 && isMasterReordered || isUnorderedBatchSlave ? Reordering.RESORTED : Reordering.NONE,
                                i == 0 && isTimestampRead, resortedAggregate));
                    }
                }
            }
            case DistinctPlan distinct when context.isBatch() && reordering.isReordered()
                    && !isTimestampRead && distinct.getOutput().getTimestampIndex() < 0 ->
                    distinct.replaceInput(0, removeReorderedSorts0(distinct.getChild(), Reordering.RESORTED,
                            LogicalPlans.isChildTimestampRequired(distinct, distinct.getChild(), false),
                            resortedAggregate));
            case HorizonJoinPlan horizon -> {
                if (reordering.isReordered() && !isTimestampRead) {
                    removeUnreadTemporalOrder(horizon);
                }
                for (int i = 0, n = horizon.inputCount(); i < n; i++) {
                    final LogicalPlan input = horizon.inputAt(i);
                    horizon.replaceInput(input, removeReorderedSorts0(input, Reordering.NONE, isTimestampRead, resortedAggregate));
                }
            }
            case AggregatePlan aggregate when (aggregate == resortedAggregate || context.isBatch() && !aggregate.isInputOrderKept())
                    && LogicalPlans.isAggregateOrderIndependent(aggregate) -> {
                final boolean isChildTsRequired = aggregate == resortedAggregate
                        ? isTimestampRead
                        : LogicalPlans.isChildTimestampRequired(aggregate, aggregate.getChild(), false);
                final LogicalPlan child = aggregate.getChild();
                if (context.isBatch() && LogicalPlans.isCount(aggregate) && !aggregate.isInputOrderKept()
                        && child instanceof LimitPlan limit && AggregateInputOrder.isCountLimitOrderDroppable(limit)) {
                    limit.replaceInput(0, removeReorderedSorts0(limit.getChild(), Reordering.RESORTED, isChildTsRequired, resortedAggregate));
                    LogicalPlans.deriveNodeTimestamp(limit);
                } else {
                    aggregate.replaceInput(0, removeReorderedSorts0(child,
                            aggregate == resortedAggregate ? (reordering.isReordered() ? Reordering.RESORTED : Reordering.NONE) : Reordering.RESORTED,
                            isChildTsRequired,
                            resortedAggregate));
                }
            }
            case SetOperationPlan operation -> {
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    final LogicalPlan input = plan.inputAt(i);
                    final Reordering branchReordering = i == 0 && !operation.getOperation().isUnion() ? reordering
                            : reordering.isReordered() ? Reordering.SET_BRANCH : Reordering.NONE;
                    plan.replaceInput(input, removeReorderedSorts0(input, branchReordering, isTimestampRead, resortedAggregate));
                }
            }
            default -> {
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    final LogicalPlan input = plan.inputAt(i);
                    plan.replaceInput(input, removeReorderedSorts0(input, Reordering.NONE, isTimestampRead, resortedAggregate));
                }
            }
        }
        LogicalPlans.deriveNodeTimestamp(plan);
        return plan;
    }

    /**
     * Whether the factory of the plan may read the rows of its input {@code index} by row id, as order planning asks
     * before operator planning decides how the plan reads them, see {@link PlanToFactoryRules#inputAccess}. An operator
     * of the batch engine keeps the rows that it reads again.
     */
    private boolean isReadByRowId(LogicalPlan plan, int index) {
        if (context.isBatch()) {
            return false;
        }
        final PlanToFactoryRules.InputAccess access = PlanToFactoryRules.inputAccess(plan, index);
        return access == PlanToFactoryRules.InputAccess.BY_ROW_ID || access == PlanToFactoryRules.InputAccess.MAYBE_BY_ROW_ID;
    }

    /**
     * Records what the consumer of {@code plan} requires, see {@link OrderRequirement}, and pushes it on to the inputs.
     * A consumer that may read its input by row id, see {@link PlanToFactoryRules#inputAccess}, needs an input
     * a merged UNION ALL does not provide, so a set operation it reads through projections, filters, limits and sorts
     * gets no order request, and the sort over it sorts. A sort it reads so records it with the nearest plan above that
     * may read the page frames of the rows instead, see {@link SortPlan#isRowIdRead}, and sorts rows that arrive in its
     * order but without random access unless that plan reads their page frames in parallel.
     */
    private void require(LogicalPlan plan, OrderRequirement requirement) {
        if (plan.isSharedProducer()) {
            requirement = sharedProducerRequirement();
        }
        final boolean isRandomAccessRequired = requirement.isRandomAccessRequired();
        requirement.passTo(plan);
        plan.setRowOrder(requirement.rowOrder());
        switch (plan) {
            case WindowPlan window ->
                    requireWindow(window, requirement, window.isSelectOrdered() && requirement.isOrderOf(plan));
            case ProjectPlan project when PlanToFactoryRules.generatedWindow(project) instanceof WindowPlan window -> {
                // the projection designates the requested column when the window passes its input on in that order
                project.setRequestedOrderColumnId(requirement.getOrderColumnId());
                final OrderRequirement windowReq = window.isSharedProducer()
                        ? sharedProducerRequirement()
                        : requirements.next().inputOf(requirement)
                        .orderBy(LogicalPlans.projectedSourceColumnId(project, requirement.getOrderColumnId()), requirement.getDirection())
                        .order(project, requirement)
                        .rowOrderRequired(requirement.isRowOrderRequired());
                requireWindow(window, windowReq, !window.isSharedProducer() && window.isSelectOrdered() && requirement.isOrderOf(plan));
            }
            case ProjectPlan project when PlanToFactoryRules.generatedWindowJoin(project) instanceof WindowJoinPlan windowJoin ->
                    requireWindowJoin(windowJoin, requirement);
            case LatestByPlan latest -> {
                final ScanPlan scan = LogicalPlans.latestByScan(latest);
                if (scan != null) {
                    requireUnfilteredScan(scan, SortDirection.DESCENDING, requirement);
                } else {
                    // a LATEST BY that does not scan a table reads its input twice, in ascending designated timestamp
                    // order: the latest row of each key, then the rows at their positions, which the input must
                    // deliver in the same order again
                    final LogicalPlan base = PlanToFactoryRules.latestByBase(latest);
                    require(base, requirements.next().inputOf(requirement).orderBy(base == latest.getChild() ? latest.getTimestampColumnId()
                            : LogicalPlans.projectedSourceColumnId((ProjectPlan) latest.getChild(), latest.getTimestampColumnId()), SortDirection.ASCENDING));
                }
            }
            case SampleByPlan sample -> requireNothing(PlanToFactoryRules.sampleByBase(sample), requirement);
            case FillPlan fill -> {
                // a fill that reads PREV rows again by row id reads them from a stream GROUP BY's copy, not a sort
                require(fill.getChild(), requirements.next().inputOf(requirement).orderBy(fill.getTimestampColumnId(), SortDirection.ASCENDING)
                        .randomAccessRequired(isReadByRowId(fill, 0), null));
            }
            case ScanPlan scan -> requireUnfilteredScan(scan, requirement.getOrderColumnId() >= 0
                    ? scanDirection(scan, scan, requirement.getOrderColumnId(), requirement.getDirection())
                    : SortDirection.ASCENDING, requirement);
            case FunctionSourcePlan _, ReadPlan _ -> {
            }
            case DistinctPlan distinct -> requireDistinct(distinct, requirement);
            case GuardedReadPlan read -> {
                for (int i = 0, n = read.inputCount(); i < n; i++) {
                    require(read.inputAt(i), requirements.next().inputOf(requirement).rowOrderRequired(requirement.isRowOrderRequired()));
                }
            }
            case LimitPlan sortedLimit when LogicalPlans.hasSortUnderStableProjects(sortedLimit.getChild()) ->
                    requireSortedLimit(sortedLimit.getChild(), sortedLimit, requirement);
            case AggregatePlan aggregate -> requireAggregate(aggregate, requirement);
            case JoinPlan join -> requireJoin(join, requirement);
            case WindowJoinPlan windowJoin -> requireWindowJoin(windowJoin, requirement);
            case HorizonJoinPlan horizon -> {
                // Expansion counts output rows, not master rows. Neither LIMIT nor a requested
                // descending output order may cross it; every operand needs temporal row order.
                require(horizon.getMaster(), requirements.next().inputOf(requirement)
                        .randomAccessRequired(isReadByRowId(horizon, 0), horizon).rowOrderRequired(true));
                for (int i = 1, n = horizon.inputCount(); i < n; i++) {
                    require(horizon.inputAt(i), requirements.next().inputOf(requirement)
                            .randomAccessRequired(isReadByRowId(horizon, i), null).rowOrderRequired(true));
                }
            }
            case SetOperationPlan operation when isRandomAccessRequired ->
                    requireSetOperation(operation, -1, null, requirement);
            case SetOperationPlan operation ->
                    requireSetOperation(operation, requirement.getOrderColumnId(), requirement.getDirection(), requirement);
            default -> requireUnary(plan, requirement);
        }
    }

    /**
     * An aggregate never emits its groups in the order of its input, so it requests no order an access path may
     * deliver. It records the order and the top-K its consumer requests, by which operator planning decides whether it
     * streams, see {@link AggregatePlan#setRequestedOrder}.
     */
    private void requireAggregate(AggregatePlan aggregate, OrderRequirement requirement) {
        aggregate.setRequestedOrder(requirement.getOrderColumnId(), requirement.getDirection());
        aggregate.setRequestedTopK(requirement.getTopKColumnId(), requirement.getTopK());
        final HorizonJoinPlan horizon = PlanToFactoryRules.horizonRead(aggregate);
        if (horizon != null) {
            require(horizon.getMaster(), requirements.next().inputOf(requirement)
                    .randomAccessRequired(isReadByRowId(aggregate, 0), aggregate));
            for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
                requireNothing(horizon.getSlaves().getQuick(i).getInput(), requirement);
            }
            return;
        }
        int inputOrderColumnId = -1;
        final boolean isBatchOrderPushdown = context.isBatch()
                && !aggregate.hasGroupingSets()
                && requirement.getDirection() == SortDirection.DESCENDING
                && LogicalPlans.isAggregateOrderIndependent(aggregate);
        final int orderIndex = aggregate.getAggregates().size() == 0 || isBatchOrderPushdown
                ? aggregate.getOutput().getColumnIndexById(requirement.getOrderColumnId())
                : -1;
        if (orderIndex >= 0 && orderIndex < aggregate.getGroupingExpressions().size()) {
            final BoundExpression key = aggregate.getGroupingExpressions().getQuick(orderIndex);
            final int keyType = key.getDataType();
            final boolean isStreamableKeyType = ColumnType.isTimestamp(keyType) || keyType == ColumnType.LONG || keyType == ColumnType.INT;
            if (aggregate.getAggregates().size() == 0 && key instanceof ColumnExpression column && column.isDirectReference()) {
                inputOrderColumnId = column.getColumnId();
            } else if (isBatchOrderPushdown && isStreamableKeyType) {
                final int sourceIndex = LogicalPlans.orderSourceIndex(aggregate.getChild(), key);
                if (sourceIndex >= 0) {
                    inputOrderColumnId = aggregate.getChild().getOutput().getColumnId(sourceIndex);
                }
            }
        }
        final LogicalPlan base = PlanToFactoryRules.aggregateBase(aggregate);
        boolean isSharedProducerCrossed = false;
        for (LogicalPlan plan = aggregate.getChild(); plan != base; plan = plan.inputAt(0)) {
            if (plan.isSharedProducer()) {
                isSharedProducerCrossed = true;
            }
            if (inputOrderColumnId >= 0) {
                inputOrderColumnId = LogicalPlans.projectedSourceColumnId((ProjectPlan) plan, inputOrderColumnId);
            }
        }
        final OrderRequirement baseRequirement = isSharedProducerCrossed
                ? sharedProducerRequirement()
                : requirements.next().inputOf(requirement)
                .singleGroupInput(aggregate.getGroupingExpressions().size() == 0)
                .orderBy(inputOrderColumnId, inputOrderColumnId < 0 ? null : requirement.getDirection())
                .rowOrderRequired(LogicalPlans.hasTableOrderAggregate(aggregate.getAggregates()));
        require(base, baseRequirement);
    }

    private void requireDistinct(DistinctPlan distinct, OrderRequirement requirement) {
        if (!context.isBatch()) {
            requireNothing(distinct.getChild(), requirement);
            return;
        }
        final int orderColumnId = requirement.getOrderColumnId();
        final int inputOrderColumnId = orderColumnId >= 0
                && distinct.getChild().getOutput().getColumnIndexById(orderColumnId) >= 0
                ? orderColumnId
                : -1;
        final OrderRequirement input = requirements.next().inputOf(requirement)
                .orderBy(inputOrderColumnId, inputOrderColumnId < 0 ? null : requirement.getDirection())
                .rowOrderRequired(requirement.isRowOrderRequired());
        require(distinct.getChild(), input);
    }

    /**
     * A plain LIMIT reaches the master of a join that emits at least one row for each master row, in master order:
     * the first or last {@code n} joined rows come from the first or last {@code n} master rows. A LIMIT that may keep
     * the last rows reaches the master scan of the join under it that may emit no row for a master row, see
     * {@link PlanToFactoryRules#masterSuffixScan}. A constant LIMIT reaches the last input of a CROSS join without a
     * filter as well: the first or last {@code n} joined rows join the first or last {@code n} of its rows. The inputs
     * before a step that reads its master again are read again, as is the slave of a step that reads its slave again.
     */
    private void requireJoin(JoinPlan join, OrderRequirement requirement) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final LogicalPlan master = ordered.getQuick(0).getInput();
        final boolean isMasterOrderPreserved = LogicalPlans.isMasterOrderPreserved(join);
        final OutputSchema masterOutput = master.getOutput();
        final int orderColumnId = requirement.getOrderColumnId();
        final LimitPlan limit = requirement.getLimit();
        final boolean isOrdered = !requirement.getOrder().isEmpty();
        final OrderRequirement masterRequirement = requirements.next().inputOf(requirement)
                .rewound(PlanToFactoryRules.inputAccess(join, 0) == PlanToFactoryRules.InputAccess.REWOUND)
                .randomAccessRequired(isReadByRowId(join, 0), null);
        boolean hasMarkout = false;
        for (int i = 1, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).getMarkoutTimestampColumnId() >= 0) {
                hasMarkout = true;
                break;
            }
        }
        if (isMasterOrderPreserved && orderColumnId >= 0 && masterOutput.getColumnIndexById(orderColumnId) >= 0) {
            masterRequirement.orderBy(orderColumnId, requirement.getDirection()).order(requirement, masterOutput)
                    .rowOrderRequired(hasMarkout || requirement.isRowOrderRequired());
        } else if (isMasterOrderPreserved && requirement.isOrderIn(masterOutput)) {
            masterRequirement.order(requirement).rowOrderRequired(hasMarkout || requirement.isRowOrderRequired());
        } else {
            final boolean isMasterLimited = !isOrdered && limit != null
                    && (LogicalPlans.isMasterRowPreserved(join)
                    || PlanToFactoryRules.masterSuffixJoin(limit) == join && PlanToFactoryRules.masterSuffixScan(limit) != null);
            masterRequirement.limit(isMasterLimited ? limit : null)
                    .rowOrderRequired(LogicalPlans.consumesInputTimestamp(join, 0) || hasMarkout || requirement.isRowOrderRequired());
        }
        require(master, masterRequirement);
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final JoinKind joinType = step.getJoinType();
            if (joinType != JoinKind.UNNEST) {
                final boolean isLimited = !isOrdered && limit != null && i == n - 1 && joinType == JoinKind.CROSS
                        && step.getPostJoinFilter() == null && limit.getLo() instanceof ConstantExpression;
                require(step.getInput(), requirements.next().inputOf(requirement).joinSlave(isReadByRowId(join, i))
                        .rewound(PlanToFactoryRules.inputAccess(join, i) == PlanToFactoryRules.InputAccess.REWOUND)
                        .limit(isLimited ? limit : null)
                        .rowOrderRequired(joinType.isTemporal() || step.getMarkoutTimestampColumnId() >= 0 || requirement.isRowOrderRequired()));
            }
        }
    }

    private void requireNothing(LogicalPlan plan, OrderRequirement consumer) {
        require(plan, requirements.next().inputOf(consumer));
    }

    private static void requireUnfilteredScan(ScanPlan scan, SortDirection direction, OrderRequirement requirement) {
        scan.setScanDirection(direction);
        scan.getRequestedOrder().clear();
        scan.setRewound(requirement.isRewound());
        scan.setLimit(null, null);
        scan.setRowOrder(RowOrder.REQUIRED);
        if (requirement.isScanRowIdRead()) {
            scan.markRowIdRead(requirement.getFrameReader());
        }
    }

    private void requireScan(ScanPlan scan, SortDirection direction, OrderRequirement requirement) {
        final LimitPlan limit = requirement.getLimit();
        scan.setScanDirection(direction);
        scan.getRequestedOrder().copyFrom(requirement.getOrder());
        scan.setRewound(requirement.isRewound());
        scan.setLimit(limit == null ? null : limit.getLo(), limit == null ? null : limit.getHi());
        if (requirement.isScanRowIdRead()) {
            scan.markRowIdRead(requirement.getFrameReader());
        }
        scan.setRowOrder(requirement.rowOrder());
    }

    private void requireSetOperation(SetOperationPlan operation, int orderColumnId, SortDirection direction, OrderRequirement requirement) {
        operation.setRequestedOrder(orderColumnId, direction);
        final int orderIndex = operation.getOperation() == SetOperationKind.UNION_ALL ? operation.getOutput().getColumnIndexById(orderColumnId) : -1;
        require(operation.getLeft(), requirements.next().inputOf(requirement)
                .orderBy(orderIndex < 0 ? -1 : operation.getLeft().getOutput().getColumnId(orderIndex), direction)
                .rowOrderRequired(requirement.isRowOrderRequired()));
        final OrderRequirement right = requirements.next().inputOf(requirement).randomAccessRequired(false, null);
        require(operation.getRight(), (operation.getOperation().isUnion() ? right : right.readOnce())
                .orderBy(orderIndex < 0 ? -1 : operation.getRight().getOutput().getColumnId(orderIndex), direction)
                .rowOrderRequired(requirement.isRowOrderRequired()));
    }

    /**
     * A join slave never scans backward for a sort that it re-sorts anyway, unless the sort reverses a negative LIMIT.
     * No input delivers the order of a sort that moves the NULLs of a key, see {@link SortPlan#getNullPlacement}, so
     * the input of such a sort takes neither that order nor its LIMIT, which would keep the first rows of another
     * order; it may still emit the first key in its order for a sort that stops early by it.
     */
    private void requireSortInput(SortPlan sort, int orderColumnId, SortDirection direction, LimitPlan limit, OrderRequirement requirement) {
        if (requirement.isRandomAccessRequired()) {
            sort.markRowIdRead(requirement.getFrameReader());
        }
        final boolean isPlaced = sort.hasNullPlacement();
        final OrderRequirement input = requirements.next().inputOf(requirement).rowOrderRequired(false)
                .rowIdSorted(requirement.isRandomAccessRequired())
                .topK(sort.getColumnIds().size() == 1 && !isPlaced ? orderColumnId : -1, limit);
        if (!requirement.isJoinSlaveInput() || direction != SortDirection.DESCENDING || sort.isReversal()) {
            if (!isPlaced) {
                input.orderBy(orderColumnId, direction).order(sort).limit(limit);
            } else if (sort.getNullPlacement(0) == null) {
                input.orderBy(orderColumnId, direction);
            }
        }
        require(sort.getChild(), input);
    }

    private void requireSortedLimit(LogicalPlan plan, LimitPlan limit, OrderRequirement requirement) {
        if (plan.isSharedProducer()) {
            require(plan, sharedProducerRequirement());
            return;
        }
        if (plan instanceof ProjectPlan project) {
            requireSortedLimit(project.getChild(), limit, requirement);
            return;
        }
        final SortPlan sort = (SortPlan) plan;
        final int requestedKey = requestedKey(sort);
        // a sort that stops early by its first key asks for that key's order
        final int key = requestedKey >= 0 || isOfFirstRows(limit) ? Math.max(requestedKey, 0) : -1;
        requireSortInput(sort, key < 0 ? -1 : sort.getColumnIds().getQuick(key), sort.getDirections().getQuick(Math.max(key, 0)), limit, requirement);
    }

    /**
     * Strips consumer-specific ordering, LIMIT, Top-K, and unordered RowOrder relaxations when crossing a shared
     * producer boundary so sibling SharedReadPlan consumers see its natural forward, untruncated rows.
     */
    private OrderRequirement sharedProducerRequirement() {
        return requirements.next();
    }

    private void requireUnary(LogicalPlan plan, OrderRequirement requirement) {
        final int orderColumnId = requirement.getOrderColumnId();
        final SortDirection direction = requirement.getDirection();
        final LimitPlan limit = requirement.getLimit();
        final OrderRequirement input = requirements.next().inputOf(requirement);
        int inputOrderColumnId = -1;
        SortDirection inputDirection = null;
        LimitPlan inputLimit = null;
        boolean isInputRowOrderRequired = requirement.isRowOrderRequired();
        switch (plan) {
            case FilterPlan filter -> {
                inputOrderColumnId = orderColumnId;
                inputDirection = direction;
                if (PlanToFactoryRules.isFusedFilter(filter) || filter.getPredicate() instanceof ConstantExpression) {
                    input.order(requirement);
                }
                if (filter.getChild() instanceof ScanPlan) {
                    inputLimit = limit != null && !isPastFilterCapacity(limit, configuration) ? limit : null;
                } else if (requirement.getOrder().isEmpty() && limit != null && limit.getHi() == null
                        && !isPastFilterCapacity(limit, configuration) && !LogicalPlans.mayBeNegativeLimit(limit.getLo())) {
                    filter.setLimitCount(limit.getLo());
                }
            }
            case ProjectPlan project -> {
                project.setRequestedOrderColumnId(orderColumnId);
                project.getRequestedOrder().copyFrom(requirement.getOrder());
                if (project.hasTimestampDeclaration()) {
                    isInputRowOrderRequired = true;
                }
                inputOrderColumnId = LogicalPlans.requestedSourceColumnId(project, orderColumnId);
                inputDirection = inputOrderColumnId < 0 ? null : direction;
                input.topK(LogicalPlans.projectedSourceColumnId(project, requirement.getTopKColumnId()), requirement.getTopK());
                final boolean isOrdered = !requirement.getOrder().isEmpty();
                if (LogicalPlans.hasFilteredScanInput(project)) {
                    input.order(project, requirement);
                    inputLimit = !isOrdered || !input.getOrder().isEmpty() ? limit : null;
                } else if (project.getChild() instanceof WindowPlan || PlanToFactoryRules.hasOrderedJoinMasterInput(project)) {
                    input.order(project, requirement);
                } else if (!isOrdered && LogicalPlans.skipProjects(project.getChild()) instanceof FilterPlan) {
                    inputLimit = limit;
                }
                if (!isOrdered && LogicalPlans.skipProjects(project.getChild()) instanceof JoinPlan) {
                    inputLimit = limit;
                }
            }
            case SortPlan sort -> {
                isInputRowOrderRequired = false;
                inputLimit = limit;
                int key = requestedKey(sort);
                if (key < 0 && context.isBatch() && sort.getNullPlacement(0) == null) {
                    // On the batch engine, a scan under ORDER BY ts DESC, ... without a LIMIT reads backward
                    // so rows arrive in the order of the first key when reading through mapped frames; legacy plans stay unchanged.
                    final LogicalPlan sortInput = sort.getChild();
                    final ScanPlan scan = StorageOrderProof.orderBase(sortInput);
                    if (scan != null && !context.getPlanHints().resolveReadMode(scan.getBindingAlias(), scan.getQbName(), configuration).isExplicit()) {
                        final int firstColumnId = sort.getColumnIds().getQuick(0);
                        final int sourceIndex = firstColumnId >= 0 && firstColumnId == sortInput.getOutput().getTimestampColumnId()
                                ? StorageOrderProof.sourceIndex(sortInput, scan, firstColumnId) : -1;
                        if (sourceIndex >= 0 && !StorageOrderProof.isPinned(sortInput, scan, sourceIndex)
                                && StorageOrderProof.readDirection(sortInput, scan, firstColumnId, sort.getDirections().getQuick(0)) == SortDirection.DESCENDING) {
                            key = 0;
                        }
                    }
                }
                if (key >= 0) {
                    inputOrderColumnId = sort.getColumnIds().getQuick(key);
                    inputDirection = sort.getDirections().getQuick(key);
                }
            }
            case LimitPlan limitPlan -> {
                inputLimit = limitPlan;
                isInputRowOrderRequired = true;
            }
            default -> {
            }
        }
        final LogicalPlan child = plan.inputAt(0);
        switch (plan) {
            case FilterPlan filter when filter.getPredicate() != null && child instanceof ScanPlan scan && !scan.isSharedProducer() ->
                    requireScan(scan, scanDirection(filter, scan, inputOrderColumnId, inputDirection), input.limit(inputLimit).rowOrderRequired(isInputRowOrderRequired));
            case LimitPlan _ when child instanceof DistinctPlan distinct -> {
                if (context.isBatch()) {
                    require(distinct, requirements.next().inputOf(requirement).rowOrderRequired(true));
                } else {
                    requireNothing(distinct.getChild(), requirement);
                }
            }
            case SortPlan sort -> requireSortInput(sort, inputOrderColumnId, inputDirection, inputLimit, requirement);
            default ->
                    require(child, input.orderBy(inputOrderColumnId, inputDirection).limit(inputLimit).rowOrderRequired(isInputRowOrderRequired));
        }
    }

    private void requireWindow(WindowPlan window, OrderRequirement requirement, boolean isQueryOrder) {
        final LogicalPlan input = window.getChild();
        final int orderColumnId = requirement.getOrderColumnId();
        int inputOrderColumnId = -1;
        SortDirection inputDirection = null;
        if (orderColumnId >= 0) {
            if (input.getOutput().getColumnIndexById(orderColumnId) >= 0) {
                inputOrderColumnId = orderColumnId;
                inputDirection = requirement.getDirection();
            }
        } else if (hasNestedUnionAll(input) || context.isBatch() && !requirement.isRowOrderRequired() && !window.isSharedProducer()) {
            final ObjList<WindowSpec> specs = window.getSpecs();
            for (int i = 0, n = specs.size(); i < n; i++) {
                final WindowSpec spec = specs.getQuick(i);
                if (spec.getOrderByColumnIds().size() != 1 || spec.hasNullPlacement()) {
                    inputOrderColumnId = -1;
                    break;
                }
                final int columnId = spec.getOrderByColumnIds().getQuick(0);
                if (input.getOutput().getColumnIndexById(columnId) < 0) {
                    inputOrderColumnId = -1;
                    break;
                }
                final SortDirection specDirection = spec.getOrderByDirections().getQuick(0);
                if (i > 0 && (columnId != inputOrderColumnId || specDirection != inputDirection)) {
                    inputOrderColumnId = -1;
                    break;
                }
                inputOrderColumnId = columnId;
                inputDirection = specDirection;
            }
        }
        final WindowSpec orderedInput = orderedInputSpec(window);
        final boolean isInputOrderServed = isOrderedInputServed(window, inputOrderColumnId, inputDirection);
        if (isInputOrderServed && isQueryOrder) {
            window.getQueryOrder().copyFrom(requirement.getOrder());
        } else {
            window.getQueryOrder().clear();
        }
        if (isInputOrderServed) {
            final boolean isWindowOwnOrder = orderColumnId < 0 && inputOrderColumnId >= 0 && !requirement.isRowOrderRequired();
            require(input, requirements.next().inputOf(requirement)
                    .orderBy(inputOrderColumnId, inputOrderColumnId < 0 ? null : inputDirection)
                    .order(requirement, input.getOutput())
                    .rowOrderRequired(orderedInput != null || isWindowOwnOrder || !isQueryOrder && requirement.isRowOrderRequired() && !hasGroupByWindowFunction(window)));
            return;
        }
        if (orderedInput == null) {
            requireNothing(input, requirement);
            return;
        }
        final int orderedInputColumnId = orderedInput.getOrderByColumnIds().getQuick(0);
        final SortDirection orderedInputDirection = orderedInput.getOrderByDirections().getQuick(0);
        if (isOrderedInputServed(window, orderedInputColumnId, orderedInputDirection)) {
            require(input, requirements.next().inputOf(requirement).orderBy(orderedInputColumnId, orderedInputDirection));
        } else {
            requireNothing(input, requirement);
        }
    }

    private void requireWindowJoin(WindowJoinPlan windowJoin, OrderRequirement requirement) {
        requireNothing(windowJoin.getMaster(), requirement);
        for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
            requireNothing(windowJoin.getSteps().getQuick(i).getSlave(), requirement);
        }
    }

    /**
     * True when a parallel filter cannot hold the last rows a constant negative LIMIT selects, which the LIMIT then
     * applies over all rows of the filter instead.
     */
    static boolean isPastFilterCapacity(LimitPlan limit, CairoConfiguration configuration) {
        return limit.getLo() instanceof ConstantExpression lo && LogicalPlans.mayBeNegativeLimit(lo)
                && LogicalPlans.limitValue(lo) < -configuration.getSqlMaxNegativeLimit();
    }

    /**
     * Drops the sorts the time series steps of the join cannot read from their inputs, for a consumer that discards
     * the join's row order.
     */
    static void removeUnreadTemporalOrder(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        boolean hasTemporalStep = false;
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getJoinType().isTemporal()) {
                hasTemporalStep = true;
                step.setInput(removeUnreadOrder(step.getInput()));
            }
        }
        if (hasTemporalStep) {
            steps.getQuick(0).setInput(removeUnreadOrder(steps.getQuick(0).getInput()));
            LogicalPlans.deriveNodeTimestamp(join);
        }
    }

    /**
     * Drops the sorts the horizon join cannot read from its master and slaves, for a consumer that discards their
     * row order.
     */
    static void removeUnreadTemporalOrder(HorizonJoinPlan horizon) {
        for (int i = 0, n = horizon.inputCount(); i < n; i++) {
            horizon.replaceInput(i, removeUnreadOrder(horizon.inputAt(i)));
        }
        LogicalPlans.deriveNodeTimestamp(horizon);
    }

    /**
     * What the consumer above a plan does with the order of the plan's rows, see {@link #removeReorderedSorts0}.
     */
    private enum Reordering {
        /**
         * The consumer reads the order.
         */
        NONE,
        /**
         * A sort above re-sorts the rows, or the consumer discards their order.
         */
        RESORTED,
        /**
         * The consumer is a set operation that does not keep the order of the branch: either branch of a UNION and
         * the right branch of EXCEPT and INTERSECT, which read it as a set.
         */
        SET_BRANCH;

        boolean isReordered() {
            return this != NONE;
        }
    }
}
