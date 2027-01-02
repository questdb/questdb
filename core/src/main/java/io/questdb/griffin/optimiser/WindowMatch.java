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
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BoolList;
import io.questdb.std.Decimals;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Tells whether window functions over rows of a join can compute a sub-query that the join joins on its grouping
 * columns, and how: which steps join below the window, in which order, and what applies after it. {@link WindowRewrite}
 * then rewrites the join; the match changes nothing.
 * <p>
 * The join must join every table that the sub-query reads, under every key and condition of the sub-query, and equate
 * each grouping column of the sub-query with the same column of its own table, or with the same value that a projection
 * over the table computes. These tables then join on their own, under the conditions of the sub-query alone, below the
 * window: their rows are those that the sub-query aggregates, partitioned as it groups them. Every other condition on
 * them drops rows after the window.
 * <p>
 * The tables that the join keys on the grouping columns alone join below the window too, with the conditions that read
 * nothing else: each of them keeps or drops a whole partition. One that may repeat every row of it equally often does so
 * only where every aggregate stays the same then, as min() and max() do, while a sum or a count does not. The other
 * tables join after the window.
 * <p>
 * The match reads each table under the projections and filters of its step, its base: the partition columns, the
 * functions, the conditions and the table keys that it returns are over the columns of the bases, which the step may
 * not pass on. A question about a column takes one of the step or of its base.
 */
final class WindowMatch implements Mutable {
    /**
     * The most tables of the join to compare with those of the sub-query, as both may read one table many times.
     */
    private static final int MAX_COMPARED_TABLES = 1_000;
    private static final String FILTERED_GROUPS = "a LEFT JOIN keeps the rows of the groups that a condition of the sub-query drops";
    private static final String NOT_JOINED = "the query does not join every table of the sub-query";
    private static final String NOT_KEYED = "the query does not equate every grouping column of the sub-query with the same column of its own";
    private static final String NOT_ONE_GROUPING = "the sub-query is not one GROUP BY over tables that INNER joins join";
    private static final String NO_WINDOW_FUNCTION = "no window computes an aggregate of the sub-query";
    private static final String OTHER_CONDITION = "the query does not have every condition of the sub-query";
    private static final String OUTER_STEP = "an outer, SEMI, ANTI or time-series join keeps the tables of the sub-query apart";
    private static final String SHAPED = "the leading hint joins the tables of the sub-query apart";
    private static final String SHARED_ROWS = "a sub-query reads the rows of a table of the join";
    private static final String TOO_DEEP = "the expressions of a table of the join or of the sub-query are too deeply nested";
    /**
     * The columns that a projection of a step passes on, with the columns that they pass on.
     */
    private final EqualColumns aliases = new EqualColumns();
    /**
     * The plan under the projections and filters of each INNER step of the join, null for the sub-query and for any
     * other step.
     */
    private final ObjList<LogicalPlan> bases = new ObjList<>();
    /**
     * The columns that the projections of the steps down to their {@link #bases} compute.
     */
    private final IntList computedIds = new IntList();
    /**
     * The values of the {@link #computedIds} over the columns of the bases.
     */
    private final ObjList<BoundExpression> computedValues = new ObjList<>();
    /**
     * The conditions of the steps of the join. That of a filter inside of the input of a step reads the columns of
     * {@link #bases}.
     */
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    /**
     * Per condition of {@link #conjuncts}, the one that the plan holds.
     */
    private final ObjList<BoundExpression> conjunctSources = new ObjList<>();
    /**
     * Per condition of {@link #conjuncts}, the position of its step, or {@code -1 - position} for the condition of a
     * filter inside of the input of the step.
     */
    private final IntList conjunctSteps = new IntList();
    private final OptimiserContext context;
    /**
     * The pairs of columns that the keys of the INNER steps equate.
     */
    private final IntList equalities = new IntList();
    private final ObjList<FunctionExpression> functions = new ObjList<>();
    /**
     * The conditions of the sub-query on its grouping columns that the join does not have.
     */
    private final ObjList<BoundExpression> groupConditions = new ObjList<>();
    /**
     * Per group of {@link JoinPlan#getNestedGroups}, the ranks of its first and of its last step.
     */
    private final IntList groupRanks = new IntList();
    private final ExpressionVisitor groupReads = expression ->
            expression instanceof ColumnExpression column && !isGroupColumn(column) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    /**
     * Per condition of {@link #conjuncts}, whether it applies after the window.
     */
    private final BoolList isLifted = new BoolList();
    /**
     * The columns that the keys of the join equate, those of the sub-query aside.
     */
    private final EqualColumns joinColumns = new EqualColumns();
    private final ExpressionVisitor joinedReads = expression ->
            expression instanceof ColumnExpression column && !isJoined(column.getColumnId()) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    /**
     * The steps below the window, the sub-query included, in the order in which {@link #findPartitionTables} finds them.
     */
    private final IntList joinedSteps = new IntList();
    /**
     * The columns that the keys of the join equate, those of the sub-query included.
     */
    private final EqualColumns keyColumns = new EqualColumns();
    private final ObjList<BoundExpression> liftedConditions = new ObjList<>();
    /**
     * Per condition of {@link #liftedConditions}, the one that the plan holds.
     */
    private final ObjList<BoundExpression> liftedSources = new ObjList<>();
    /**
     * The steps whose input filters rows on a condition of {@link #liftedConditions}.
     */
    private final IntHashSet liftedSteps = new IntHashSet();
    private final PlanMatcher matcher;
    /**
     * The conditions that a step below the window takes over: those of the join that read the sub-query, or a step that
     * joins after theirs now, and {@link #groupConditions}.
     */
    private final ObjList<BoundExpression> movedConditions = new ObjList<>();
    private final ObjList<JoinInput> order = new ObjList<>();
    /**
     * Per column of a step of the join, and of the plans down to its base, the position of the step.
     */
    private final IntIntHashMap owners = new IntIntHashMap();
    private final IntList partitionIds = new IntList();
    private final ExpressionVisitor partitionReads = expression -> expression instanceof ColumnExpression column
            && (isOfSubquery(column.getColumnId()) || !readsPartition(column.getColumnId())) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final PlanNodePools planNodes;
    /**
     * Per step of {@link #steps}, its position in {@link #order}, -1 for the sub-query.
     */
    private final IntList ranks = new IntList();
    private final ObjList<Role> roles = new ObjList<>();
    /**
     * The steps of the join in the order in which it joins them, the sub-query included.
     */
    private final ObjList<JoinInput> steps = new ObjList<>();
    private final PlanVisitor sharedReads = plan ->
            plan instanceof SourceReadPlan read && steps.indexOf(read.getSource()) > -1 ? TreeWalk.STOP : TreeWalk.CONTINUE;
    /**
     * The plans under the projections and filters of the tables of the sub-query.
     */
    private final ObjList<LogicalPlan> subqueryBases = new ObjList<>();
    private final ObjList<BoundExpression> subqueryConjuncts = new ObjList<>();
    /**
     * The grouping columns of the sub-query, its aggregates, and the pairs of columns that its keys equate, all over
     * the columns of {@link #subqueryBases}.
     */
    private final ObjList<BoundExpression> subqueryExpressions = new ObjList<>();
    private final IntList tableKeys = new IntList();
    private final ExpressionVisitor twinReads = expression ->
            expression instanceof ColumnExpression column && !hasTwin(column.getColumnId()) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    /**
     * Per plan of {@link #subqueryBases}, the position of the step of the join that reads the same table.
     */
    private final IntList twins = new IntList();
    /**
     * The columns that are equal in the rows that the window reads.
     */
    private final EqualColumns windowColumns = new EqualColumns();
    private int comparedTables;
    /**
     * The rank of the step of the condition that {@link #joinedReads} walks.
     */
    private int conditionRank;
    private AggregatePlan grouping;
    /**
     * Why the pairing of tables that {@link #findTwins} tried last does not make the join contain the sub-query.
     */
    private String reason;
    private JoinInput subquery;
    private int subqueryIndex;
    private int windowEnd;
    private int windowStart;

    WindowMatch(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.planNodes = planNodes;
        this.matcher = new PlanMatcher(context.getFunctionSources(), context.getPlanHints(), windowColumns);
    }

    @Override
    public void clear() {
        aliases.clear();
        bases.clear();
        computedIds.clear();
        computedValues.clear();
        conjuncts.clear();
        conjunctSources.clear();
        conjunctSteps.clear();
        equalities.clear();
        functions.clear();
        groupConditions.clear();
        groupRanks.clear();
        isLifted.clear();
        joinColumns.clear();
        joinedSteps.clear();
        keyColumns.clear();
        liftedConditions.clear();
        liftedSources.clear();
        liftedSteps.clear();
        matcher.clear();
        movedConditions.clear();
        order.clear();
        owners.clear();
        partitionIds.clear();
        ranks.clear();
        roles.clear();
        steps.clear();
        subqueryBases.clear();
        subqueryConjuncts.clear();
        subqueryExpressions.clear();
        tableKeys.clear();
        twins.clear();
        windowColumns.clear();
        comparedTables = 0;
        conditionRank = 0;
        grouping = null;
        reason = null;
        subquery = null;
        subqueryIndex = -1;
        windowEnd = 0;
        windowStart = 0;
    }

    /**
     * The grouping column that a column of the output of projections and filters over a GROUP BY passes on, -1 for
     * another value or a column of another plan.
     */
    private static int groupIndexOf(LogicalPlan plan, int columnId) {
        if (plan instanceof FilterPlan filter) {
            return groupIndexOf(filter.getChild(), columnId);
        }
        if (plan instanceof ProjectPlan project) {
            final ColumnExpression column = LogicalPlans.passedColumn(project, columnId);
            return column == null || column.isCast() ? -1 : groupIndexOf(project.getChild(), column.getColumnId());
        }
        final int index = plan.getOutput().getColumnIndexById(columnId);
        return index < ((AggregatePlan) plan).getGroupingExpressions().size() ? index : -1;
    }

    private static boolean isInner(JoinInput step) {
        return !step.getJoinType().isBarrier();
    }

    /**
     * Whether the aggregate stays the same when each row of its group counts equally often: the least and the greatest
     * value, and an average over types whose sum keeps full precision within practical partition sizes (DECIMAL up to
     * 128-bit precision, and BYTE/SHORT/INT whose double sum stays exact up to 2^53, i.e., over 4 million max-INT
     * rows per partition; LONG, FLOAT and DOUBLE are excluded because they can round even on small partitions).
     */
    private static boolean isRepeatable(FunctionExpression aggregate) {
        return switch (aggregate.getPartialMerge()) {
            case MIN, MAX -> true;
            case AVERAGE -> {
                final int type = aggregate.argumentAt(0).getDataType();
                yield ColumnType.isDecimal(type) ? ColumnType.getDecimalPrecision(type) <= Decimals.getDecimalTagPrecision(ColumnType.DECIMAL128)
                        : LogicalPlans.isInteger(type) && type != ColumnType.LONG;
            }
            default -> false;
        };
    }

    /**
     * Whether a window computes the aggregate, whose value depends on no order of the rows. It takes the rows of a
     * partition in any order, so it computes neither those that add arrays up in one, nor any over a part of the rows.
     */
    private static boolean isWindowAggregate(FunctionExpression aggregate) {
        return aggregate.withoutAggregateFilters() == aggregate && switch (aggregate.getOverload().getAggregateLowering()) {
            case null -> false;
            case ARRAY_ELEM_AVG, ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM, GROUPING -> false;
            default -> true;
        };
    }

    private void addConjuncts(@Nullable BoundExpression predicate, int stepPosition) {
        if (predicate != null) {
            LogicalPlans.collectConjuncts(predicate, conjunctSources);
            for (int i = conjuncts.size(), n = conjunctSources.size(); i < n; i++) {
                conjuncts.add(conjunctSources.getQuick(i));
                conjunctSteps.add(stepPosition);
            }
        }
    }

    /**
     * Has the step join below the window, if it has the {@link Role#PARTITION}. {@code isRepeatable}: each aggregate of
     * the sub-query stays the same when a table repeats every row of a partition equally often.
     */
    private void addPartitionTable(int position, boolean isRepeatable) {
        if (position == subqueryIndex || isWindowed(position) || !joinsPartitions(position)
                || !isRepeatable && !isKeyedOnEveryGroup(steps.getQuick(position))) {
            return;
        }
        roles.setQuick(position, Role.PARTITION);
        joinedSteps.add(position);
        for (int i = 0, n = equalities.size(); i < n; i += 2) {
            final int columnId = equalities.getQuick(i);
            final int otherId = equalities.getQuick(i + 1);
            if ((owners.get(columnId) == position || owners.get(otherId) == position) && isBelowWindow(columnId) && isBelowWindow(otherId)) {
                equate(windowColumns, i);
            }
        }
    }

    /**
     * Whether the steps of each group that the hints join on their own still follow each other in {@link #order}, with
     * all of the steps below the window or with nothing else than some of them.
     */
    private boolean areGroupsKept(JoinPlan join) {
        final ObjList<JoinInput> groups = join.getNestedGroups();
        for (int i = 0, n = groups.size(); i < n; i += 2) {
            final int start = steps.indexOf(groups.getQuick(i));
            final int end = steps.indexOf(groups.getQuick(i + 1));
            if (start < 0 || start <= subqueryIndex && end >= subqueryIndex) {
                return false;
            }
            int first = order.size();
            int last = -1;
            for (int k = start; k <= end; k++) {
                final int rank = ranks.getQuick(k);
                first = Math.min(first, rank);
                last = Math.max(last, rank);
            }
            final int windowedCount = Math.min(last + 1, windowEnd) - Math.max(first, windowStart);
            if (last - first != end - start || windowedCount > 0 && windowedCount <= last - first && windowedCount < windowEnd - windowStart) {
                return false;
            }
            groupRanks.add(first);
            groupRanks.add(last);
        }
        return true;
    }

    /**
     * Has the aggregates of the sub-query read the tables of the join. False when no window computes one of them.
     */
    private boolean bindFunctions() {
        if (!LogicalPlans.isAggregateOrderIndependent(grouping)) {
            return false;
        }
        for (int i = 0, n = grouping.getAggregates().size(); i < n; i++) {
            final FunctionExpression aggregate = (FunctionExpression) subqueryExpressions.getQuick(partitionIds.size() + i);
            if (!isWindowAggregate(aggregate)) {
                return false;
            }
            functions.add((FunctionExpression) matcher.overTwins(aggregate, context.getRewriter()));
        }
        return true;
    }

    private void collectSubqueryConjuncts(@Nullable BoundExpression predicate) {
        if (predicate != null) {
            LogicalPlans.collectConjuncts(predicate, subqueryConjuncts);
        }
    }

    /**
     * Collects the conditions that apply after the window, and those that another step below it takes over. Returns why
     * one of them cannot move, or why another one cannot keep its place; null when all can.
     */
    private @Nullable String conditionReason() {
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (isLifted.get(i)) {
                liftedConditions.add(conjuncts.getQuick(i));
                liftedSources.add(conjunctSources.getQuick(i));
                if (conjunctSteps.getQuick(i) < 0) {
                    liftedSteps.add(stepOf(i));
                }
            } else if (conjunctSteps.getQuick(i) >= 0 && isWindowed(stepOf(i))) {
                conditionRank = ranks.getQuick(stepOf(i));
                if (!conjuncts.getQuick(i).walk(joinedReads)) {
                    movedConditions.add(conjuncts.getQuick(i));
                }
            }
        }
        for (int i = 0, n = groupConditions.size(); i < n; i++) {
            if (Fallibility.mayFailOnColumnValue(groupConditions.getQuick(i))) {
                return PlanHints.FALLIBLE_CONDITION;
            }
            movedConditions.add(matcher.overTwins(groupConditions.getQuick(i), context.getRewriter()));
        }
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            final int position = stepOf(i);
            if (position != subqueryIndex && !isWindowed(position)) {
                continue;
            }
            final BoundExpression conjunct = conjuncts.getQuick(i);
            if (!SqlExecutionRequirements.isMovable(conjunct)) {
                return PlanHints.VOLATILE_INPUT;
            }
            // one that stays in the input of its step reads the rows it read before, unless another one there is lifted
            final boolean isMoved = isLifted.get(i) || conjunctSteps.getQuick(i) >= 0 || liftedSteps.contains(position);
            if (isMoved && Fallibility.mayFailOnColumnValue(conjunct)) {
                return PlanHints.FALLIBLE_CONDITION;
            }
        }
        return null;
    }

    /**
     * Whether the join has every key and condition of the sub-query, for the tables that {@link #twins} pairs; leaves
     * why not in {@link #reason}. Finds the tables that join below the window, and the conditions that apply after it.
     */
    private boolean contains() {
        windowColumns.copyFrom(aliases);
        for (int i = 0, n = roles.size(); i < n; i++) {
            if (roles.getQuick(i) == Role.PARTITION) {
                roles.setQuick(i, Role.OTHER);
            }
        }
        reason = !hasTableKeys() ? OTHER_CONDITION
                : !findPartitionColumns() ? NOT_KEYED
                  : null;
        if (reason == null) {
            findPartitionTables();
            reason = !hasConditions() ? OTHER_CONDITION
                    : !hasArguments() ? NOT_JOINED
                      : null;
        }
        if (reason != null) {
            // the columns are equal for this pairing alone
            windowColumns.clear();
        }
        return reason == null;
    }

    private void equate(EqualColumns columns, int equality) {
        if (isKeyMatch(equalities.getQuick(equality), equalities.getQuick(equality + 1))) {
            columns.equate(equalities.getQuick(equality), equalities.getQuick(equality + 1));
        }
    }

    /**
     * Finds the columns that the window partitions by. False unless the join pairs each of its rows with the group of
     * the sub-query that holds the same row, and no other: it equates every grouping column of the sub-query with that
     * column of its own table.
     */
    private boolean findPartitionColumns() {
        partitionIds.clear();
        for (int i = 0, n = grouping.getGroupingExpressions().size(); i < n; i++) {
            final int columnId = twinOf(subqueryExpressions.getQuick(i));
            if (columnId < 0) {
                return false;
            }
            partitionIds.add(columnId);
        }
        final OutputSchema subqueryOutput = subquery.getSourceOutput();
        final ObjList<JoinKey> keys = subquery.getKeys();
        final boolean isInner = isInner(subquery);
        // a LEFT step has a NULL for a row that another condition leaves without its group
        if (!isInner && subquery.getOnResidual() != null) {
            return false;
        }
        for (int i = 0, n = isInner ? 0 : keys.size(); i < n; i++) {
            final int group = groupOf(keys.getQuick(i).getSlaveColumnId());
            if (group < 0 || !joinColumns.isEqual(keys.getQuick(i).getMasterColumnId(), partitionIds.getQuick(group))) {
                return false;
            }
        }
        for (int g = 0, n = partitionIds.size(); g < n; g++) {
            boolean isKeyed = false;
            for (int i = 0, m = subqueryOutput.getColumnCount(); i < m && !isKeyed; i++) {
                final int columnId = subqueryOutput.getColumnId(i);
                isKeyed = groupOf(columnId) == g && (isInner ? keyColumns.isEqual(columnId, partitionIds.getQuick(g)) : subquery.hasKeyOn(columnId));
            }
            if (!isKeyed) {
                return false;
            }
        }
        for (int i = 0, n = subqueryOutput.getColumnCount(); i < n; i++) {
            final int group = groupOf(subqueryOutput.getColumnId(i));
            if (group > -1) {
                windowColumns.equate(partitionIds.getQuick(group), subqueryOutput.getColumnId(i));
            }
        }
        return true;
    }

    /**
     * Finds the steps of {@link Role#PARTITION}. A step below the window lets others join there that key on its columns,
     * but a step that keys on another column of the tables of the sub-query stays out for good.
     */
    private void findPartitionTables() {
        boolean isRepeatable = true;
        for (int i = 0, n = grouping.getAggregates().size(); i < n; i++) {
            isRepeatable &= isRepeatable(grouping.getAggregates().getQuick(i));
        }
        joinedSteps.clear();
        joinedSteps.add(subqueryIndex);
        joinedSteps.addAll(twins);
        for (int i = 0; i < joinedSteps.size(); i++) {
            final int joined = joinedSteps.getQuick(i);
            for (int k = 0, n = equalities.size(); k < n; k += 2) {
                final int position = owners.get(equalities.getQuick(k));
                final int otherPosition = owners.get(equalities.getQuick(k + 1));
                if (position == joined || otherPosition == joined) {
                    addPartitionTable(position == joined ? otherPosition : position, isRepeatable);
                }
            }
            // the keys of the other steps equate no columns
            for (int k = 0, n = steps.size(); k < n; k++) {
                if (!isInner(steps.getQuick(k))) {
                    addPartitionTable(k, isRepeatable);
                }
            }
        }
    }

    /**
     * Pairs each table of the sub-query from {@code index} on with a step of the join that reads the same table, so
     * that the join contains the sub-query.
     */
    private boolean findTwins(int index) {
        if (index == subqueryBases.size()) {
            return contains();
        }
        for (int i = 0, n = steps.size(); i < n; i++) {
            if (bases.getQuick(i) != null && roles.getQuick(i) != Role.TWIN && ++comparedTables <= MAX_COMPARED_TABLES) {
                final int mark = matcher.mark();
                if (matcher.isSame(bases.getQuick(i), subqueryBases.getQuick(index))) {
                    roles.setQuick(i, Role.TWIN);
                    twins.setQuick(index, i);
                    if (findTwins(index + 1)) {
                        matcher.commit(mark);
                        return true;
                    }
                    roles.setQuick(i, Role.OTHER);
                }
                matcher.rollback(mark);
            }
        }
        return false;
    }

    /**
     * Whether the tables of the join have every column that the aggregates of the sub-query read.
     */
    private boolean hasArguments() {
        for (int i = partitionIds.size(), n = i + grouping.getAggregates().size(); i < n; i++) {
            if (!subqueryExpressions.getQuick(i).walk(twinReads)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the join has every condition of the sub-query, or can take it over, as an INNER step drops the rows of
     * the groups that a condition on the grouping columns leaves out. A sub-query without these columns returns its row
     * whatever its conditions drop. Of the conditions of the steps below the window, these stay there, and so do those
     * that keep or drop whole partitions; the others apply after the window, those that read the sub-query included, as
     * the rows below the window do not have its columns.
     */
    private boolean hasConditions() {
        groupConditions.clear();
        isLifted.clear();
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            final int position = stepOf(i);
            isLifted.add(position == subqueryIndex || isWindowed(position) && !conjuncts.getQuick(i).walk(partitionReads));
        }
        for (int i = 0, n = subqueryConjuncts.size(); i < n; i++) {
            boolean isFound = false;
            for (int k = 0, m = conjuncts.size(); k < m; k++) {
                if (isWindowed(stepOf(k)) && matcher.isSame(conjuncts.getQuick(k), subqueryConjuncts.getQuick(i))) {
                    isLifted.set(k, false);
                    isFound = true;
                }
            }
            if (!isFound) {
                if (partitionIds.size() == 0 || !isInner(subquery) || !subqueryConjuncts.getQuick(i).walk(groupReads)) {
                    return false;
                }
                groupConditions.add(subqueryConjuncts.getQuick(i));
            }
        }
        return true;
    }

    /**
     * Whether the join has every key between the tables of the sub-query; collects them.
     */
    private boolean hasTableKeys() {
        tableKeys.clear();
        for (int i = grouping.getGroupingExpressions().size() + grouping.getAggregates().size(), n = subqueryExpressions.size(); i < n; i += 2) {
            final BoundExpression master = subqueryExpressions.getQuick(i);
            final BoundExpression slave = subqueryExpressions.getQuick(i + 1);
            final int masterId = twinOf(master);
            final int slaveId = twinOf(slave);
            if (masterId < 0 || slaveId < 0 || !joinColumns.isEqual(masterId, slaveId)
                    || !LogicalPlans.isKeyMatchType(master.getDataType(), slave.getDataType())) {
                return false;
            }
            windowColumns.equate(masterId, slaveId);
            tableKeys.add(masterId);
            tableKeys.add(slaveId);
        }
        return true;
    }

    /**
     * Whether a table of the join has the column of a table of the sub-query.
     */
    private boolean hasTwin(int columnId) {
        return matcher.twinOf(columnId) > -1;
    }

    /**
     * Whether the keys of the sub-query let the column take its value below the window: it is one of a table that joins
     * there, or a grouping column of the sub-query.
     */
    private boolean isBelowWindow(int columnId) {
        final int position = owners.get(columnId);
        return position == subqueryIndex ? groupOf(columnId) > -1 : isWindowed(position);
    }

    /**
     * Whether the column of a table of the sub-query is one of its grouping columns, all rows of whose groups have the
     * same value in it.
     */
    private boolean isGroupColumn(ColumnExpression column) {
        final int twinId = matcher.twinOf(column.getColumnId());
        return twinId > -1 && isPartitionColumn(twinId) && !column.isCast()
                && LogicalPlans.isKeyMatchType(column.getDataType(), column.getDataType());
    }

    /**
     * Whether a key of the step, or one of a later step on it, equates its grouping column with a column below the
     * window.
     */
    private boolean isGroupKeyed(JoinInput step, int group) {
        final LogicalPlan plan = step.getInput();
        for (int i = 0, n = step.getKeys().size(); i < n; i++) {
            final JoinKey key = step.getKeys().getQuick(i);
            if (isBelowWindow(key.getMasterColumnId()) && groupIndexOf(plan, key.getSlaveColumnId()) == group) {
                return true;
            }
        }
        for (int i = 0, n = equalities.size(); i < n; i += 2) {
            if (isBelowWindow(equalities.getQuick(i + 1)) && groupIndexOf(plan, equalities.getQuick(i)) == group) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the step reads a GROUP BY each column of which has a key below the window, so that no row there matches
     * two of its rows.
     */
    private boolean isKeyedOnEveryGroup(JoinInput step) {
        if (!(LogicalPlans.skipProjectsAndFilters(step.getInput()) instanceof AggregatePlan aggregate) || aggregate.hasGroupingSets()) {
            return false;
        }
        for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n; i++) {
            if (!isGroupKeyed(step, i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the column is one of a table that the step with the rank {@link #conditionRank} joins or finds joined.
     */
    private boolean isJoined(int columnId) {
        return !isOfSubquery(columnId) && rankOf(columnId) <= conditionRank;
    }

    private boolean isOfSubquery(int columnId) {
        return owners.get(columnId) == subqueryIndex;
    }

    private boolean isTwin(int columnId) {
        return roles.getQuick(owners.get(columnId)) == Role.TWIN;
    }

    private boolean isWindowed(int position) {
        return roles.getQuick(position) != Role.OTHER;
    }

    /**
     * Whether the step has the {@link Role#PARTITION}. Of the LEFT steps only another sub-query to compute as a window
     * does, as that finds its tables below this window alone.
     */
    private boolean joinsPartitions(int position) {
        final JoinInput step = steps.getQuick(position);
        if (!isInner(step)) {
            if (step.getJoinType() != JoinKind.LEFT_OUTER || !step.isWindowHinted() || step.getOnResidual() != null) {
                return false;
            }
            for (int i = 0, n = step.getKeys().size(); i < n; i++) {
                if (!readsPartition(step.getKeys().getQuick(i).getMasterColumnId())) {
                    return false;
                }
            }
            return step.isKeyed();
        }
        boolean isKeyed = false;
        for (int i = 0, n = equalities.size(); i < n; i += 2) {
            final int columnId = equalities.getQuick(i);
            final int otherId = equalities.getQuick(i + 1);
            final int joinedId = owners.get(columnId) == position ? otherId : owners.get(otherId) == position ? columnId : -1;
            if (joinedId > -1 && (owners.get(joinedId) == subqueryIndex || isWindowed(owners.get(joinedId)))) {
                if (!readsPartition(joinedId)) {
                    return false;
                }
                isKeyed = true;
            }
        }
        return isKeyed;
    }

    /**
     * Fills {@link #order}: the steps below the window follow each other where the first of them, or the sub-query,
     * joins, and the other steps between them join after them. Returns why the steps cannot join in this order, null
     * when they can.
     */
    private @Nullable String orderReason(JoinPlan join) {
        int first = subqueryIndex;
        int last = subqueryIndex;
        for (int i = 0, n = steps.size(); i < n; i++) {
            if (isWindowed(i)) {
                first = Math.min(first, i);
                last = Math.max(last, i);
            }
        }
        for (int i = 0; i < first; i++) {
            order.add(steps.getQuick(i));
        }
        windowStart = first;
        boolean hasOuterStep = false;
        for (int i = first; i <= last; i++) {
            if (!isWindowed(i) || hasOuterStep && roles.getQuick(i) == Role.TWIN) {
                continue;
            }
            if (!hasOuterStep && !isInner(steps.getQuick(i))) {
                // the keys of a LEFT step on the sub-query read the partition columns of its tables instead
                hasOuterStep = true;
                for (int k = i + 1; k <= last; k++) {
                    if (roles.getQuick(k) == Role.TWIN) {
                        order.add(steps.getQuick(k));
                    }
                }
            }
            order.add(steps.getQuick(i));
        }
        windowEnd = order.size();
        for (int i = first, n = steps.size(); i < n; i++) {
            if (!isWindowed(i) && i != subqueryIndex) {
                final JoinKind type = steps.getQuick(i).getJoinType();
                if (i < last && type.isBarrier() && type != JoinKind.LEFT_OUTER && !type.isFiltering()) {
                    return OUTER_STEP;
                }
                order.add(steps.getQuick(i));
            }
        }
        if (JoinRegrouping.isMasterNullExtensionRead(order, windowEnd - 1)) {
            return OUTER_STEP;
        }
        for (int i = 0, n = steps.size(); i < n; i++) {
            ranks.add(order.indexOf(steps.getQuick(i)));
        }
        for (int i = windowStart; i < windowEnd; i++) {
            final ObjList<JoinKey> keys = order.getQuick(i).getKeys();
            for (int k = 0, n = keys.size(); k < n; k++) {
                final int masterRank = rankOf(keys.getQuick(k).getMasterColumnId());
                if (masterRank >= windowEnd && !isInner(order.getQuick(masterRank))) {
                    return OUTER_STEP;
                }
            }
        }
        return areGroupsKept(join) ? null : SHAPED;
    }

    private void own(OutputSchema columns, int position) {
        for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
            owners.put(columns.getColumnId(i), position);
        }
    }

    /**
     * The plan under the projections and filters of the input of the step at {@code position}, whose conditions it
     * collects over the columns of that plan. Null when these are too deeply nested.
     */
    private @Nullable LogicalPlan readBase(LogicalPlan input, int position) {
        final int base = conjuncts.size();
        final int computedBase = computedValues.size();
        LogicalPlan plan = input;
        while (true) {
            own(plan.getOutput(), position);
            if (plan instanceof ProjectPlan project) {
                final OutputSchema projected = project.getOutput();
                for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                    if (project.getExpressions().getQuick(i) instanceof ColumnExpression column && !column.isCast()) {
                        aliases.equate(projected.getColumnId(i), column.getColumnId());
                    } else {
                        computedIds.add(projected.getColumnId(i));
                        computedValues.add(project.getExpressions().getQuick(i));
                    }
                }
                if (!substitute(conjuncts, base, project) || !substitute(computedValues, computedBase, project)) {
                    return null;
                }
                plan = project.getChild();
            } else if (plan instanceof FilterPlan filter) {
                addConjuncts(filter.getPredicate(), -1 - position);
                plan = filter.getChild();
            } else {
                return plan;
            }
        }
    }

    /**
     * Collects the columns, the keys and the conditions of the steps of the join. Returns why no window can compute a
     * sub-query of the join, null when one may.
     */
    private @Nullable String readJoin(JoinPlan join) {
        if (join.hasDependentStep()) {
            return OUTER_STEP;
        }
        if (context.hasSharedSources() && !join.walkTopDown(sharedReads)) {
            return SHARED_ROWS;
        }
        for (int i = 0, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            own(step.getSourceOutput(), i);
            roles.add(Role.OTHER);
            LogicalPlan base = null;
            if (isInner(step)) {
                if (i != subqueryIndex) {
                    base = readBase(step.getInput(), i);
                    if (base == null) {
                        return TOO_DEEP;
                    }
                }
                for (int k = 0, m = step.getKeys().size(); k < m; k++) {
                    equalities.add(step.getKeys().getQuick(k).getMasterColumnId());
                    equalities.add(step.getKeys().getQuick(k).getSlaveColumnId());
                }
                addConjuncts(step.getOnResidual(), i);
            }
            bases.add(base);
            addConjuncts(step.getPostJoinFilter(), i);
        }
        joinColumns.copyFrom(aliases);
        for (int i = 0, n = equalities.size(); i < n; i += 2) {
            if (!isOfSubquery(equalities.getQuick(i)) && !isOfSubquery(equalities.getQuick(i + 1))) {
                equate(joinColumns, i);
            }
        }
        keyColumns.copyFrom(joinColumns);
        for (int i = 0, n = equalities.size(); i < n; i += 2) {
            equate(keyColumns, i);
        }
        return null;
    }

    /**
     * Collects the grouping, the tables, the keys and the conditions of the sub-query. Returns why no window can
     * compute it, null when one may.
     */
    private @Nullable String readSubquery() {
        if (!isInner(subquery) && subquery.getJoinType() != JoinKind.LEFT_OUTER || subquery.getInput() == null
                || !(LogicalPlans.skipProjectsAndFilters(subquery.getInput()) instanceof AggregatePlan aggregate) || aggregate.hasGroupingSets()
                || aggregate.getBucketKeyIndex() >= 0 || aggregate.getTimestampColumnId() >= 0) {
            return NOT_ONE_GROUPING;
        }
        grouping = aggregate;
        subqueryExpressions.addAll(aggregate.getGroupingExpressions());
        subqueryExpressions.addAll(aggregate.getAggregates());
        final LogicalPlan plan = readSubqueryBase(aggregate.getChild());
        if (plan instanceof JoinPlan join) {
            for (int i = 0, n = join.getOrderedInputs().size(); i < n; i++) {
                final JoinInput step = join.getOrderedInputs().getQuick(i);
                if (!isInner(step) || step.isDependent()) {
                    return NOT_ONE_GROUPING;
                }
                for (int k = 0, m = step.getKeys().size(); k < m; k++) {
                    final JoinKey key = step.getKeys().getQuick(k);
                    final JoinInput master = join.getInputs().getQuick(LogicalPlans.joinColumnSource(join, key.getMasterColumnId()));
                    subqueryExpressions.add(context.column(master.getSourceOutput(), key.getMasterColumnId(), key.getPosition()));
                    subqueryExpressions.add(context.column(step.getSourceOutput(), key.getSlaveColumnId(), key.getPosition()));
                }
                collectSubqueryConjuncts(step.getOnResidual());
                collectSubqueryConjuncts(step.getPostJoinFilter());
            }
            for (int i = 0, n = join.getOrderedInputs().size(); i < n; i++) {
                subqueryBases.add(readSubqueryBase(join.getOrderedInputs().getQuick(i).getInput()));
            }
        } else {
            subqueryBases.add(plan);
        }
        if (subqueryBases.indexOf(null) > -1) {
            return TOO_DEEP;
        }
        twins.setAll(subqueryBases.size(), -1);
        boolean isMovable = SqlExecutionRequirements.isMovable(subqueryExpressions) && SqlExecutionRequirements.isMovable(subqueryConjuncts);
        // the projections and the filters over the groups compute their values once per row of the window
        for (LogicalPlan groups = subquery.getInput(); groups != aggregate; groups = groups.inputAt(0)) {
            if (groups instanceof FilterPlan filter) {
                if (!isInner(subquery)) {
                    return FILTERED_GROUPS;
                }
                isMovable &= SqlExecutionRequirements.isMovable(filter.getPredicate());
            } else {
                isMovable &= SqlExecutionRequirements.isMovable(((ProjectPlan) groups).getExpressions());
            }
        }
        return isMovable ? null : PlanHints.VOLATILE_INPUT;
    }

    /**
     * The plan under the projections and filters, whose conditions it collects; everything collected so far reads the
     * columns of that plan from here on. Null when these expressions are too deeply nested.
     */
    private @Nullable LogicalPlan readSubqueryBase(LogicalPlan input) {
        LogicalPlan plan = input;
        while (true) {
            if (plan instanceof ProjectPlan project) {
                if (!substitute(subqueryExpressions, 0, project) || !substitute(subqueryConjuncts, 0, project)) {
                    return null;
                }
                plan = project.getChild();
            } else if (plan instanceof FilterPlan filter) {
                collectSubqueryConjuncts(filter.getPredicate());
                plan = filter.getChild();
            } else {
                return plan;
            }
        }
    }

    /**
     * Whether the rows of a partition all have the same value in the column, or in the same number of rows each value
     * of a table that joins the grouping columns.
     */
    private boolean readsPartition(int columnId) {
        final int position = owners.get(columnId);
        if (position == subqueryIndex) {
            return groupOf(columnId) > -1;
        }
        return switch (roles.getQuick(position)) {
            case OTHER -> false;
            case PARTITION -> true;
            case TWIN -> isPartitionColumn(columnId);
        };
    }

    /**
     * The position of the step that has the condition.
     */
    private int stepOf(int conjunct) {
        final int position = conjunctSteps.getQuick(conjunct);
        return position < 0 ? -1 - position : position;
    }

    private static boolean hasUnresolvedProjectionColumn(BoundExpression expr, ProjectPlan project) {
        if (expr instanceof ColumnExpression column) {
            final int index = project.getOutput().getColumnIndexById(column.getColumnId());
            if (index < 0) {
                return false;
            }
            final BoundExpression projected = project.getExpressions().getQuick(index);
            return !(projected instanceof ColumnExpression projectedColumn
                    && projectedColumn.getColumnId() == column.getColumnId()
                    && !projectedColumn.isCast());
        }
        if (expr instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (hasUnresolvedProjectionColumn(call.argumentAt(i), project)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Has the expressions from {@code start} on read the columns under the projection, resolving chained
     * intra-projection references. False when this nests one of them too deeply or cannot terminate.
     */
    private boolean substitute(ObjList<BoundExpression> expressions, int start, ProjectPlan project) {
        final int maxPasses = project.getOutput().getColumnCount();
        for (int i = start, n = expressions.size(); i < n; i++) {
            BoundExpression expr = context.getRewriter().trySubstituteProjection(expressions.getQuick(i), project);
            if (expr == null) {
                return false;
            }
            int pass = 1;
            while (hasUnresolvedProjectionColumn(expr, project)) {
                if (pass >= maxPasses) {
                    return false;
                }
                expr = context.getRewriter().trySubstituteProjection(expr, project);
                if (expr == null) {
                    return false;
                }
                pass++;
            }
            expressions.setQuick(i, expr);
        }
        return true;
    }

    /**
     * The column of a table of the join, or of a projection over one, that holds the value of the sub-query, -1 for
     * none.
     */
    private int twinOf(BoundExpression expression) {
        if (expression instanceof ColumnExpression column && !column.isCast()) {
            return matcher.twinOf(column.getColumnId());
        }
        for (int i = 0, n = computedIds.size(); i < n; i++) {
            if (isTwin(computedIds.getQuick(i)) && matcher.isSame(computedValues.getQuick(i), expression)) {
                return computedIds.getQuick(i);
            }
        }
        return -1;
    }

    private int typeOf(int columnId) {
        final OutputSchema stepOutput = steps.getQuick(owners.get(columnId)).getSourceOutput();
        return stepOutput.getColumnType(stepOutput.getColumnIndexById(columnId));
    }

    /**
     * The columns that a projection of a step passes on, equal to the columns that they pass on.
     */
    EqualColumns getAliases() {
        return aliases;
    }

    /**
     * The aggregates of the sub-query over the tables of the join, in their order.
     */
    ObjList<FunctionExpression> getFunctions() {
        return functions;
    }

    /**
     * The ranks of the first and of the last step of each group of {@link JoinPlan#getNestedGroups}.
     */
    IntList getGroupRanks() {
        return groupRanks;
    }

    /**
     * The GROUP BY of the sub-query.
     */
    AggregatePlan getGrouping() {
        return grouping;
    }

    /**
     * The conditions that apply after the window.
     */
    ObjList<BoundExpression> getLiftedConditions() {
        return liftedConditions;
    }

    /**
     * The conditions that a step below the window takes over: it joins the last column that they read, and has the
     * grouping columns of the sub-query in its tables.
     */
    ObjList<BoundExpression> getMovedConditions() {
        return movedConditions;
    }

    /**
     * The steps in the order in which they join, without the sub-query. The rank of a step is its position here.
     */
    ObjList<JoinInput> getOrder() {
        return order;
    }

    /**
     * The columns of the join that hold the grouping columns of the sub-query, in their order.
     */
    IntList getPartitionIds() {
        return partitionIds;
    }

    JoinInput getSubquery() {
        return subquery;
    }

    /**
     * The pairs of columns of the join that the keys between the tables of the sub-query equate.
     */
    IntList getTableKeys() {
        return tableKeys;
    }

    /**
     * The rank after that of the last step below the window.
     */
    int getWindowEnd() {
        return windowEnd;
    }

    /**
     * The rank of the first step below the window.
     */
    int getWindowStart() {
        return windowStart;
    }

    /**
     * The grouping column of the sub-query that the column of the sub-query is, -1 for one that an aggregate computes
     * and for a column of another step.
     */
    int groupOf(int columnId) {
        return groupIndexOf(subquery.getInput(), columnId);
    }

    /**
     * Whether the keys of the join, those of the sub-query aside, equate the columns.
     */
    boolean isEqualInJoin(int columnId, int otherId) {
        return joinColumns.isEqual(columnId, otherId);
    }

    /**
     * Whether the columns are equal in the rows that the window reads.
     */
    boolean isEqualInWindow(int columnId, int otherId) {
        return windowColumns.isEqual(columnId, otherId);
    }

    /**
     * Whether a key on the two columns, which their steps pass on, pairs the values that are equal and no others.
     */
    boolean isKeyMatch(int columnId, int otherId) {
        return LogicalPlans.isKeyMatchType(typeOf(columnId), typeOf(otherId));
    }

    /**
     * Whether the condition of the plan leaves its step: it is one of {@link #getLiftedConditions} or of
     * {@link #getMovedConditions}.
     */
    boolean isMoved(BoundExpression conjunct) {
        return liftedSources.indexOf(conjunct) > -1 || movedConditions.indexOf(conjunct) > -1;
    }

    boolean isPartitionColumn(int columnId) {
        for (int i = 0, n = partitionIds.size(); i < n; i++) {
            if (windowColumns.isEqual(columnId, partitionIds.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether both columns are of tables that the sub-query reads too.
     */
    boolean isTableKey(int columnId, int otherId) {
        return isTwin(columnId) && isTwin(otherId);
    }

    /**
     * Has the tables of the join require the permissions that those of the sub-query do, which the statement no longer
     * reads.
     */
    void mergeReferences() {
        // the matcher has compared tables that the match does not pair, too
        matcher.clear();
        for (int i = 0, n = twins.size(); i < n; i++) {
            matcher.isSame(bases.getQuick(twins.getQuick(i)), subqueryBases.getQuick(i));
        }
        matcher.replaceOthers();
    }

    /**
     * The window that gives a row all rows with the same values in the columns, which {@code input} has.
     */
    WindowSpec newSpec(IntList columnIds, OutputSchema input) {
        final WindowSpec spec = planNodes.windowSpecs.next().ofUnboundedFrame();
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            spec.getPartitionBy().add(context.column(input, columnIds.getQuick(i), grouping.getPosition()));
        }
        return spec;
    }

    /**
     * Matches the join with the sub-query that {@code step} joins. Returns why no window can compute the sub-query,
     * null when one can and the match holds how.
     */
    @Nullable String of(JoinPlan join, JoinInput step) {
        clear();
        steps.addAll(join.getOrderedInputs());
        subquery = step;
        subqueryIndex = steps.indexOf(step);
        reason = NOT_JOINED;
        String unmet = readSubquery();
        if (unmet == null) {
            unmet = readJoin(join);
        }
        if (unmet == null && !findTwins(0)) {
            unmet = reason;
        }
        if (unmet == null) {
            unmet = orderReason(join);
        }
        if (unmet == null) {
            unmet = conditionReason();
        }
        return unmet != null ? unmet : bindFunctions() ? null : NO_WINDOW_FUNCTION;
    }

    /**
     * The rank of the step that has the column, -1 for the sub-query.
     */
    int rankOf(int columnId) {
        return ranks.getQuick(owners.get(columnId));
    }

    /**
     * What a step of the join is to the window.
     */
    private enum Role {
        /**
         * The step joins after the window, or before the tables below it.
         */
        OTHER,
        /**
         * The step joins below the window, although the sub-query does not read its table: its keys read the grouping
         * columns alone.
         */
        PARTITION,
        /**
         * The step reads a table that the sub-query reads too.
         */
        TWIN
    }
}
