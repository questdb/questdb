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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.engine.functions.ArithmeticFunctionFactory;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampOffsetFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqCanonicalDoubleKeyFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqDoubleKeyFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqTimestampKeyFunctionFactory;
import io.questdb.std.Chars;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Numbers;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Stateless plan-node predicates, walkers and plan-property utilities shared by the binder, the optimiser and the plan generator.
 */
public final class LogicalPlans {
    public static final int READS_OTHER_COLUMN = 2;
    public static final int READS_OUTPUT_COLUMN = 1;
    public static final int READS_SUB_QUERY = 4;
    public static final int SELF_COMPARISON_FALSE = 0;
    public static final int SELF_COMPARISON_NONE = -1;
    public static final int SELF_COMPARISON_TRUE = 1;
    private static final ExpressionVisitor COLUMN_READS = expression -> expression instanceof ColumnExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final ExpressionVisitor CURSORS = expression -> expression instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final PlanVisitor EXTERNAL_SOURCES = plan -> plan instanceof FunctionSourcePlan source && source.hasExternalDataSource()
            ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final long MIN_NON_NULL = Numbers.LONG_NULL + 1;
    private static final PlanVisitor ONCE_BUILT = plan -> plan instanceof DomainReadPlan || plan instanceof SharedReadPlan
            || plan instanceof SourceReadPlan read && (read.getAlgorithm() != ReadPlan.Algorithm.REGENERATED || read.getSharedHead() != null)
            || plan instanceof AggregatePlan aggregate && aggregate.getReaderCount() > 0 ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final int ORDER_STABLE = 2;
    private static final ExpressionVisitor OUTER_COLUMN_READS = expression -> expression instanceof OuterColumnExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final int RESULT_STABLE = 1;
    private static final int SEQUENCE_STABLE = RESULT_STABLE | ORDER_STABLE;
    private static final PlanVisitor ROW_ID_SCANS = plan -> plan instanceof ScanPlan scan && scan.isRowIdKept() ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final PlanVisitor SOURCE_READ_REBUILDS = plan -> plan instanceof ReadPlan
            || plan instanceof AggregatePlan aggregate && aggregate.getReaderCount() > 0
            || plan instanceof JoinPlan join && holdsDecorrelatedStep(join) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final FiberLocal<OrderRange> tlOrderRange = new FiberLocal<>(OrderRange::new);
    private static final ExpressionVisitor UNSTABLE_NODES = expression -> isStableWithinExecution(expression) ? TreeWalk.CONTINUE : TreeWalk.STOP;
    private static final ExpressionVisitor VOLATILE_NODES = expression -> !isStableWithinExecution(expression)
            || !(expression instanceof FunctionExpression || expression instanceof ColumnExpression || expression instanceof ConstantExpression
            || expression instanceof CursorExpression || expression instanceof BindVariableExpression || expression instanceof TypeExpression)
            ? TreeWalk.STOP : TreeWalk.CONTINUE;

    private LogicalPlans() {
    }

    /**
     * True when no expression depends on the order of the rows it is evaluated over, see {@link #isOrderIndependent}.
     */
    public static boolean areOrderIndependent(ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (!isOrderIndependent(expressions.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    public static boolean canPushJoinFilter(JoinPlan join, int source, int lastInput) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        return canPushJoinFilter(ordered, ordered.indexOf(join.getInputs().getQuick(source)), lastInput);
    }

    /**
     * Whether a filter of the columns of the join step at {@code position} alone can evaluate on its input before the
     * step at {@code lastPosition}: neither its join nor a later join up to that position NULL-extends its columns.
     */
    public static boolean canPushJoinFilter(ObjList<JoinInput> steps, int position, int lastPosition) {
        return position >= 0 && position <= lastPosition && steps.getQuick(position).getInput() != null
                && (position == 0 || !steps.getQuick(position).getJoinType().isSlaveNulling())
                && canPushJoinFilterPast(steps, position, lastPosition, false);
    }

    /**
     * Whether a filter that drops rows at the join step at ordered position {@code position} drops only rows a filter
     * after the step at {@code lastPosition} drops too, as far as the steps in between go: none of them NULL-extends
     * its master, or, for a filter that drops the rows whose columns it reads are all NULL, each that does is a RIGHT
     * or FULL join, which only turns the joined rows the filter drops into NULL-extended rows. A SPLICE join pairs
     * each row of its other side with the master rows that remain instead, so no filter moves before it.
     */
    public static boolean canPushJoinFilterPast(ObjList<JoinInput> steps, int position, int lastPosition, boolean isNullRejecting) {
        for (int i = position + 1; i <= lastPosition; i++) {
            final JoinKind type = steps.getQuick(i).getJoinType();
            if (type.isMasterNulling() && (!isNullRejecting || !type.isRelational())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Proves that a set timestamp predicate can reach every native source without changing precision.
     */
    public static boolean canPushSetTimestamp(LogicalPlan plan, int columnIndex) {
        final OutputSchema output = plan.getOutput();
        if (!ColumnType.isTimestamp(output.getColumnType(columnIndex))) {
            return false;
        }
        return switch (plan) {
            case ScanPlan scan -> output.getColumnId(columnIndex) == scan.getNativeTimestampColumnId();
            case ProjectPlan project -> {
                if (!isColumnProjection(project)) {
                    yield false;
                }
                final ColumnExpression column = (ColumnExpression) project.getExpressions().getQuick(columnIndex);
                final LogicalPlan input = project.getChild();
                final int inputIndex = input.getOutput().getColumnIndexById(column.getColumnId());
                yield inputIndex >= 0 && input.getOutput().getColumnType(inputIndex) == output.getColumnType(columnIndex)
                        && canPushSetTimestamp(input, inputIndex);
            }
            case FilterPlan filter ->
                    isOrderIndependent(filter.getPredicate()) && canPushSetTimestampThrough(filter, columnIndex);
            case SortPlan sort -> canPushSetTimestampThrough(sort, columnIndex);
            case SetOperationPlan operation -> canPushSetTimestampThrough(operation, columnIndex);
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, JoinPlan _, LatestByPlan _, LimitPlan _, SampleByPlan _, SharedReadPlan _,
                 SourceReadPlan _,
                 WindowJoinPlan _, WindowPlan _ -> false;
        };
    }

    public static void collectConjuncts(BoundExpression predicate, ObjList<BoundExpression> sink) {
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectConjuncts(call.argumentAt(i), sink);
            }
        } else {
            sink.add(predicate);
        }
    }

    /**
     * Walks the top-level conjuncts of an AND predicate tree in left-to-right order, stopping early when
     * {@code visitor} returns {@link TreeWalk#STOP}. Returns {@code true} if every conjunct returned
     * {@link TreeWalk#CONTINUE} (or {@link TreeWalk#SKIP_CHILDREN}), or {@code false} when stopped early.
     */
    public static boolean walkConjuncts(BoundExpression predicate, ExpressionVisitor visitor) {
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!walkConjuncts(call.argumentAt(i), visitor)) {
                    return false;
                }
            }
            return true;
        }
        return visitor.visit(predicate) != TreeWalk.STOP;
    }

    /**
     * Adds the ids of the input columns the expression reads that the sink does not hold yet, in the order a
     * projection reads them: a call's column arguments before its nested ones, the last argument of three or more
     * first, but not that of an AND, which reads them as nested ANDs of two conjuncts do.
     */
    public static void collectInputColumnIds(BoundExpression expression, OutputSchema input, IntList sink) {
        if (expression instanceof ColumnExpression column) {
            final int columnId = column.getColumnId();
            if (input.getColumnIndexById(columnId) >= 0 && sink.indexOf(columnId, 0, sink.size()) < 0) {
                sink.add(columnId);
            }
        } else if (expression instanceof FunctionExpression call) {
            final int count = call.getArgumentCount();
            final boolean isLastFirst = count >= 3 && !call.isAnd();
            for (int i = isLastFirst ? count - 2 : count - 1; i >= 0; i--) {
                if (call.argumentAt(i) instanceof ColumnExpression) {
                    collectInputColumnIds(call.argumentAt(i), input, sink);
                }
            }
            if (isLastFirst) {
                collectInputColumnIds(call.argumentAt(count - 1), input, sink);
            }
            for (int i = 0, n = isLastFirst ? count - 1 : count; i < n; i++) {
                if (!(call.argumentAt(i) instanceof ColumnExpression)) {
                    collectInputColumnIds(call.argumentAt(i), input, sink);
                }
            }
        }
    }

    /**
     * Records, for each key of the sort, the index of the projection expression that passes it through without a cast.
     */
    public static void collectSortKeyIndexes(ProjectPlan project, SortPlan sort, IntList sink) {
        sink.clear();
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            sink.add(projectedUncastColumnIndex(project, sort.getColumnIds().getQuick(i)));
        }
    }

    /**
     * What the expression reads relative to the output: the union of {@link #READS_OUTPUT_COLUMN} for a column of the
     * output, {@link #READS_OTHER_COLUMN} for any other column and {@link #READS_SUB_QUERY} for a sub-query, 0 when it
     * reads none of them.
     */
    public static int columnReads(BoundExpression expression, OutputSchema output) {
        if (expression instanceof ColumnExpression column) {
            return output.getColumnIndexById(column.getColumnId()) >= 0 ? READS_OUTPUT_COLUMN : READS_OTHER_COLUMN;
        }
        if (expression instanceof FunctionExpression call) {
            int reads = 0;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                reads |= columnReads(call.argumentAt(i), output);
            }
            return reads;
        }
        return expression instanceof CursorExpression ? READS_SUB_QUERY : 0;
    }

    /**
     * The plan that lists column {@code id} of the output of {@code plan} among columns of its own: the first projection,
     * aggregate, scan or other operator below filters, sorts and joins, which pass the columns of their inputs on under
     * their ids. A join whose UNNEST computes the column lists it itself.
     */
    public static LogicalPlan columnOwner(LogicalPlan plan, int id) {
        while (true) {
            switch (plan) {
                case FilterPlan _, SortPlan _ -> plan = plan.inputAt(0);
                case GuardedReadPlan read -> plan = read.getOpen();
                case JoinPlan join -> {
                    final int source = findJoinColumnSource(join, id);
                    if (source < 0 || join.getInputs().getQuick(source).getUnnest() != null) {
                        return plan;
                    }
                    plan = join.getInputs().getQuick(source).getInput();
                }
                default -> {
                    return plan;
                }
            }
        }
    }

    /**
     * The plan whose own expression or scan defines the column, followed through column-only projections, filters,
     * sorts and joins.
     */
    public static LogicalPlan columnSource(LogicalPlan plan, int id) {
        return columnSource(plan, id, false);
    }

    /**
     * The plan whose own expression or scan defines the column, see {@link #columnSource(LogicalPlan, int)}, followed
     * also into the left branch of a set operation, whose column at the same position the operation's column takes
     * its name and type from, when {@code isLeftBranchFollowed}.
     */
    public static LogicalPlan columnSource(LogicalPlan plan, int id, boolean isLeftBranchFollowed) {
        while (true) {
            switch (plan) {
                case SetOperationPlan operation -> {
                    if (!isLeftBranchFollowed) {
                        return plan;
                    }
                    final int index = operation.getOutput().getColumnIndexById(id);
                    plan = operation.getLeft();
                    id = plan.getOutput().getColumnId(index);
                }
                case ProjectPlan project -> {
                    final ColumnExpression column = passedColumn(project, id);
                    if (column == null) {
                        if (project.getOutput().getColumnIndexById(id) < 0) {
                            throw new IllegalStateException("predicate column is outside its projection");
                        }
                        return plan;
                    }
                    id = column.getColumnId();
                    plan = project.getChild();
                }
                case FilterPlan _, SortPlan _ -> plan = plan.inputAt(0);
                case GuardedReadPlan read -> plan = read.getOpen();
                case JoinPlan join -> {
                    final JoinInput source = join.getInputs().getQuick(joinColumnSource(join, id));
                    if (source.getUnnest() != null) {
                        return plan;
                    }
                    plan = source.getInput();
                }
                case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _,
                     HorizonJoinPlan _, LatestByPlan _, LimitPlan _, SampleByPlan _, ScanPlan _, SharedReadPlan _,
                     SourceReadPlan _,
                     WindowJoinPlan _, WindowPlan _ -> {
                    // LIMIT, grouping, DISTINCT and other operators define their own
                    // predicate scope. Existing timestamp provenance also stops here.
                    return plan;
                }
            }
        }
    }

    /**
     * The value of a constant predicate: 1 for true, 0 for false, -1 when the predicate is not a constant. Binding
     * folds every constant predicate to a literal, which {@code PlanVerifier} checks.
     */
    public static int constantTruth(BoundExpression predicate) {
        return predicate instanceof ConstantExpression constant ? constant.getLongValue() != 0 ? 1 : 0 : -1;
    }

    /**
     * True when the node reads the designated timestamp of its input at {@code inputIndex}, an index of the join's
     * {@link #orderedSteps}: the master of a join with a temporal step and the slave of each such step, the master and
     * slaves of a horizon or window join, and the input of a SAMPLE BY over its designated timestamp.
     */
    public static boolean consumesInputTimestamp(LogicalPlan plan, int inputIndex) {
        return switch (plan) {
            case JoinPlan join -> {
                final ObjList<JoinInput> steps = orderedSteps(join);
                if (inputIndex > 0) {
                    yield steps.getQuick(inputIndex).getJoinType().isTemporal();
                }
                for (int i = 1, n = steps.size(); i < n; i++) {
                    final JoinInput step = steps.getQuick(i);
                    if (step.getJoinType().isTemporal() || step.isMarkout()) {
                        yield true;
                    }
                }
                yield false;
            }
            case SampleByPlan sample -> sample.isTimestampRequired();
            case HorizonJoinPlan _, WindowJoinPlan _ -> true;
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FilterPlan _, FunctionSourcePlan _,
                 GuardedReadPlan _, LatestByPlan _, LimitPlan _, ProjectPlan _, ScanPlan _, SetOperationPlan _,
                 SortPlan _, SharedReadPlan _, SourceReadPlan _, WindowPlan _ -> false;
        };
    }

    public static void deriveColumnReferenceCounts(LogicalPlan plan, IntHashSet columnIds) {
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            if (input != null) {
                deriveColumnReferenceCounts(input, columnIds);
            }
        }
        if (plan instanceof ProjectPlan project) {
            project.deriveColumnReferenceCounts(columnIds);
        }
    }

    /**
     * Lays out a chain of LIMITs again, bottom-up, after the input beneath the chain changed.
     */
    public static void deriveLimits(LogicalPlan plan) {
        if (plan instanceof LimitPlan limit) {
            deriveLimits(limit.getChild());
            limit.deriveOutput();
        }
    }

    /**
     * The column whose value in one row of its input the keyless aggregate returns: the argument of its only call when
     * that call reads an endpoint row of rows ascending by a direct column reference, see
     * {@link FunctionFactory#getEndpointRow}; null otherwise.
     */
    public static ColumnExpression endpointColumn(AggregatePlan aggregate) {
        if (!aggregate.isSingleGroup() || aggregate.getAggregates().size() != 1) {
            return null;
        }
        final FunctionExpression call = aggregate.getAggregates().getQuick(0);
        return call.getArgumentCount() == 1 && call.argumentAt(0) instanceof ColumnExpression column && column.isDirectReference()
                && call.getEndpointRow() != FunctionFactory.EndpointRow.NONE ? column : null;
    }

    /**
     * The index of the first of {@code keys}, the earlier keys of an ASOF, LT or HORIZON JOIN, that keys the master
     * column on another slave column when the join filters its slave on the equality of that slave column and the
     * slave column {@code slaveColumnId} instead of keying the master column on it a second time, or -1 when the join
     * keys it. The join filters when no earlier key keys the slave column, as the join then checks the master instead,
     * see {@link JoinKey#getLookupKeyIndex}, and join keys on the two slave columns match only where the equality of the
     * columns holds, see {@link #isKeyEqualityType}: a slave row equals the master column in both keys only when its
     * two columns hold the same value, so the filter drops no slave row the join can match. {@code slave} is the
     * output the slave columns come from.
     */
    public static int filteredKeyIndex(ObjList<JoinKey> keys, int masterColumnId, int slaveColumnId, OutputSchema slave) {
        int keyIndex = -1;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getSlaveColumnId() == slaveColumnId) {
                return -1;
            }
            if (keyIndex == -1 && key.getMasterColumnId() == masterColumnId) {
                keyIndex = i;
            }
        }
        return keyIndex > -1 && isKeyEqualityType(slave.getColumnType(slave.getColumnIndexById(keys.getQuick(keyIndex).getSlaveColumnId())),
                slave.getColumnType(slave.getColumnIndexById(slaveColumnId))) ? keyIndex : -1;
    }

    /**
     * The index of the join input whose output holds the column, or -1 when no input holds it.
     */
    public static int findJoinColumnSource(JoinPlan join, int columnId) {
        for (int i = 0, n = join.getInputs().size(); i < n; i++) {
            if (join.getInputs().getQuick(i).getSourceOutput().getColumnIndexById(columnId) >= 0) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The scan under the single-input chain of the plan when its read of the table applies an EXPIRE ROWS policy; null
     * otherwise.
     */
    public static ScanPlan expiringScan(LogicalPlan plan) {
        final ScanPlan scan = scanUnderChain(plan);
        return scan != null && scan.isExpiringRead() ? scan : null;
    }

    /**
     * The index of the grouping key that computes the expression, an argument of a {@link #isGroupingCall GROUPING
     * call}, or -1 when none does.
     */
    public static int groupingArgumentKeyIndex(GroupingPlan grouping, BoundExpression argument) {
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (isSameExpression(keys.getQuick(i), argument)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The GROUPING bitmask of arguments whose grouping keys are at {@code argKeyPositions} in a grouping set that groups
     * by the keys at {@code activeKeys}.
     */
    public static int groupingBitmask(IntList argKeyPositions, IntList activeKeys) {
        int result = 0;
        for (int a = 0, nArgs = argKeyPositions.size(); a < nArgs; a++) {
            int keyPos = argKeyPositions.getQuick(a);
            assert keyPos >= 0;
            // The key is rolled up (1) when the set does not group by it, active (0)
            // otherwise. GroupingIdFunctionFactory caps the arguments at 31, so the
            // result fits an INT however many keys the query has.
            if (!activeKeys.contains(keyPos)) {
                result |= 1 << (nArgs - 1 - a);
            }
        }
        return result;
    }

    /**
     * The index of the first grouping key that is a reference to the column, or -1 when none is.
     */
    public static int groupingColumnIndex(GroupingPlan grouping, int columnId) {
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (keys.getQuick(i) instanceof ColumnExpression column && column.getColumnId() == columnId && isColumnKey(grouping, column)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * True when a step of the join after its first input is a barrier.
     */
    public static boolean hasBarrierInput(JoinPlan join) {
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            if (join.getInputs().getQuick(i).getJoinType().isBarrier()) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the plan, under any filters, is a join that declares its designated timestamp explicitly.
     */
    public static boolean hasExplicitJoinTimestamp(LogicalPlan plan) {
        plan = skipFilters(plan);
        return plan instanceof JoinPlan join && join.hasExplicitTimestamp();
    }

    /**
     * Whether the plan reads a table function over a data source outside the database.
     */
    public static boolean hasExternalDataSource(LogicalPlan plan) {
        return !plan.walkTopDown(EXTERNAL_SOURCES);
    }

    /**
     * Whether the input beneath any projections is a filter on a table scan.
     */
    public static boolean hasFilteredScanInput(LogicalPlan plan) {
        plan = skipProjects(plan);
        return plan instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan;
    }

    /**
     * True when the expression reads a column of an enclosing LATERAL's outer input.
     */
    public static boolean hasOuterColumn(BoundExpression expression) {
        return !expression.walk(OUTER_COLUMN_READS);
    }

    public static boolean hasRepeatedColumn(ProjectPlan project, IntHashSet columnIds) {
        columnIds.clear();
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (expressions.getQuick(i) instanceof ColumnExpression column && !columnIds.add(column.getColumnId())) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when a scan of the plan {@link ScanPlan#isRowIdKept() keeps its update row ids}.
     */
    public static boolean hasRowIdScan(LogicalPlan plan) {
        return !plan.walkTopDown(ROW_ID_SCANS);
    }

    /**
     * Whether every column the expression reads, outer columns aside, has one {@link #columnSource} in the input.
     */
    public static boolean hasSingleColumnSource(BoundExpression expression, LogicalPlan input) {
        final LogicalPlan source = firstColumnSource(expression, input);
        return source == null || readsOnlySource(expression, input, source);
    }

    /**
     * Whether every evaluation of the step's key filter, ON residual and post-join filter within one execution yields the
     * same value for the same rows, so that joining the same inputs again matches the same rows.
     */
    public static boolean hasStableConditions(JoinInput step) {
        return isStable(step.getKeyFilter()) && isStable(step.getOnResidual()) && isStable(step.getPostJoinFilter());
    }

    /**
     * True when the plan is a bounded sort under projections that compute nothing order-dependent, so a LIMIT
     * over the plan bounds the sort itself.
     */
    public static boolean hasSortUnderStableProjects(LogicalPlan plan) {
        while (plan instanceof ProjectPlan project) {
            if (project.isSharedProducer() || !areOrderIndependent(project.getExpressions())) {
                return false;
            }
            plan = project.getChild();
        }
        return plan instanceof SortPlan sort && !sort.isSharedProducer() && !sort.isMarkoutHorizon() && sort.isLimited();
    }

    /**
     * True when the expression evaluates a sub-query.
     */
    public static boolean hasSubquery(BoundExpression expression) {
        return !expression.walk(CURSORS);
    }

    /**
     * True when the value of an aggregate function is defined by the table order of its input rows.
     */
    public static boolean hasTableOrderAggregate(ObjList<FunctionExpression> aggregates) {
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (aggregates.getQuick(i).getOverload().getOrderDependence() == FunctionFactory.OrderDependence.TABLE_ORDER) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when an aggregate function reads the designated timestamp of its input or requires its ascending order.
     */
    public static boolean hasTimestampAggregate(ObjList<FunctionExpression> aggregates) {
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (isTimestampAggregate(aggregates.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    public static boolean isFloatingPoint(int type) {
        return type == ColumnType.FLOAT || type == ColumnType.DOUBLE;
    }

    public static boolean hasTemporalJoinStep(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            if (!steps.getQuick(i).getJoinType().isRelational()) {
                return true;
            }
        }
        return false;
    }

    public static boolean hasTimestampWindowFunction(WindowPlan window) {
        final ObjList<FunctionExpression> functions = window.getFunctions();
        final ObjList<WindowSpec> specs = window.getSpecs();
        for (int i = 0, n = functions.size(); i < n; i++) {
            final FunctionExpression fn = functions.getQuick(i);
            if ((fn.getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0
                    || WindowPlan.readsDesignatedTimestamp(fn, specs.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code child} of {@code plan} must preserve its designated timestamp when {@code plan}'s own consumer
     * requires {@code isTimestampRequired}. Shared by passes that may drop or hide a child's timestamp.
     */
    public static boolean isChildTimestampRequired(LogicalPlan plan, LogicalPlan child, boolean isTimestampRequired) {
        return switch (plan) {
            case SampleByPlan _, FillPlan _, LatestByPlan _, HorizonJoinPlan _, WindowJoinPlan _,
                 GuardedReadPlan _ -> true;
            case SetOperationPlan operation -> isTimestampRequired || operation.getOutput().getTimestampIndex() >= 0
                    || operation.getOperation() != SetOperationKind.UNION_ALL;
            case AggregatePlan aggregate ->
                    aggregate.getTimestampColumnId() >= 0 || aggregate.getOutput().getTimestampIndex() >= 0
                            || hasTimestampAggregate(aggregate.getAggregates());
            case SortPlan sort -> sort.isMarkoutHorizon();
            case ProjectPlan project ->
                    project.hasTimestampDeclaration() || isTimestampRequired && project.getOutput().getTimestampIndex() >= 0;
            case WindowPlan window -> isTimestampRequired || hasTimestampWindowFunction(window);
            case JoinPlan join -> hasTemporalJoinStep(join)
                    || ((isTimestampRequired || join.hasExplicitTimestamp())
                    && join.getOrderedInputs().size() > 0
                    && child == join.getOrderedInputs().getQuick(0).getInput());
            case FilterPlan _, LimitPlan _, DistinctPlan _ -> isTimestampRequired;
            default -> true;
        };
    }

    /**
     * True when the plan reads the target of an UPDATE, see {@link ScanPlan#isUpdate}.
     */
    public static boolean hasUpdateScan(LogicalPlan plan) {
        return updateScan(plan) != null;
    }

    /**
     * A hash of the expression, equal for expressions that are the same, see {@link #isSameExpression}.
     */
    public static int hashOf(BoundExpression expression) {
        return 31 * expression.getDataType() + switch (expression) {
            case ColumnExpression column -> 2 * column.getColumnId() + (column.isCast() ? 1 : 0);
            case ConstantExpression constant -> constant.valueHash();
            case BindVariableExpression variable -> variable.getName() == null ? 0 : Chars.hashCode(variable.getName());
            case FunctionExpression call -> {
                int hash = System.identityHashCode(call.getOverload());
                hash = 31 * hash + call.getFunctionFlags();
                hash = 31 * hash + (call.isProjectedOffset() ? 1 : 0);
                hash = 31 * hash + (call.isSetOperation() ? 1 : 0);
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    hash = 31 * hash + hashOf(call.argumentAt(i));
                }
                yield hash;
            }
            default -> 0;
        };
    }

    /**
     * True when the values of the aggregate do not depend on the order of its input rows: its grouping keys and the
     * arguments of its aggregate functions depend on no row order, and no aggregate function is order-sensitive.
     */
    public static boolean isAggregateOrderIndependent(AggregatePlan aggregate) {
        if (!areOrderIndependent(aggregate.getGroupingExpressions())) {
            return false;
        }
        for (int i = 0, n = aggregate.getAggregates().size(); i < n; i++) {
            if (!isOrderIndependentAggregate(aggregate.getAggregates().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the plan returns at most one row whatever its input holds: a LIMIT of at most one row bounds it, see
     * {@link PhysicalProperties#rowBoundLimit}, or it is an aggregate without keys, under projections and filters.
     */
    public static boolean isAtMostOneRow(LogicalPlan plan) {
        return PhysicalProperties.rowBoundLimit(plan) <= 1
                || skipProjectsAndFilters(plan) instanceof AggregatePlan aggregate && aggregate.isSingleGroup();
    }

    /**
     * True when the plan is guaranteed to emit exactly one row (unfiltered, ungrouped aggregate
     * under optional projections).
     */
    public static boolean isGuaranteedSingleRow(LogicalPlan plan) {
        LogicalPlan cur = plan;
        while (cur instanceof ProjectPlan project) {
            cur = project.getChild();
        }
        return cur instanceof AggregatePlan agg && agg.getGroupingExpressions().size() == 0 && !agg.hasGroupingSets();
    }

    /**
     * Whether the projection selects the column {@code columnId} of its input, as it is or with constants added, see
     * {@link MonotonicTimestampFunctionFactory#getTimestampShift}: different values of the column stay different in it.
     */
    public static boolean isColumnIdentified(ProjectPlan project, int columnId) {
        final MonotonicTimestampFunctionFactory.ConstantArguments arguments = tlOrderRange.get().arguments;
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            BoundExpression expression = expressions.getQuick(i);
            while (expression instanceof FunctionExpression call
                    && (call.isOrderIdentity() || MonotonicTimestampFunctionFactory.isTimestampShift(call, arguments))) {
                expression = call.argumentAt(call.getOrderArgumentIndex());
            }
            if (expression instanceof ColumnExpression column && column.getColumnId() == columnId) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the GROUP BY map stores the key by the column it reads. A cast of a column under grouping sets is a
     * computed key: rolling up that column elsewhere in the key list must not null the cast.
     */
    public static boolean isColumnKey(GroupingPlan grouping, BoundExpression key) {
        return key instanceof ColumnExpression column && !(column.isCast() && grouping.hasGroupingSets());
    }

    /**
     * True when the projection selects each of its columns as a distinct plain column reference.
     */
    public static boolean isColumnOnlyProjection(ProjectPlan project) {
        if (project.getDistinctColumnCount() >= 0) {
            return project.getDistinctColumnCount() == project.getExpressions().size();
        }
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (!(project.getExpressions().getQuick(i) instanceof ColumnExpression column)
                    || isColumnSelectedBefore(project, i, column.getColumnId())) {
                return false;
            }
        }
        return true;
    }

    public static boolean isColumnProjection(ProjectPlan project) {
        return !project.hasUpdateConversions() && isColumnReferenceProjection(project);
    }

    /**
     * True when every expression of the projection is a column reference, cast or not.
     */
    public static boolean isColumnReferenceProjection(ProjectPlan project) {
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (!(project.getExpressions().getQuick(i) instanceof ColumnExpression column) || column.hasFoldedSubqueries()) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when a column-reference projection selects the column again before expression {@code index}.
     */
    public static boolean isColumnSelectedBefore(ProjectPlan project, int index, int columnId) {
        for (int k = 0; k < index; k++) {
            if (((ColumnExpression) project.getExpressions().getQuick(k)).getColumnId() == columnId) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the projection computes a column: anything but plain, uncast column references.
     */
    public static boolean isComputedProjection(ProjectPlan project) {
        return project.hasUpdateConversions() || !isPlainColumnProjection(project);
    }

    /**
     * True when the aggregate only counts its input rows, which the generator does without reading them.
     */
    public static boolean isCount(AggregatePlan aggregate) {
        return aggregate.getAggregates().size() == 0 ? aggregate.isSingleGroup() : isCount(aggregate, null);
    }

    /**
     * True when the aggregate computes, of the aggregates whose output columns {@code readColumnIds} holds, or of all of
     * them for null, only the count of its input rows.
     */
    public static boolean isCount(AggregatePlan aggregate, @Nullable IntHashSet readColumnIds) {
        if (!aggregate.isSingleGroup()) {
            return false;
        }
        FunctionExpression count = null;
        for (int i = 0, n = aggregate.getAggregates().size(); i < n; i++) {
            if (readColumnIds == null || readColumnIds.contains(aggregate.getOutput().getColumnId(i))) {
                if (count != null) {
                    return false;
                }
                count = aggregate.getAggregates().getQuick(i);
            }
        }
        return count != null && count.isRowCount();
    }

    /**
     * True when the join runs its first input first. Join ordering leads with another input only when the join
     * designates no timestamp or no part of the query requires it, and a join that leads with another input designates
     * no timestamp.
     */
    public static boolean isFirstInputLeading(JoinPlan join) {
        return orderedSteps(join).getQuick(0) == join.getInputs().getQuick(0);
    }

    /**
     * A dateadd unit literal that adds the same duration to every timestamp. Months and years clamp the day of
     * month, so January 29, 30 and 31 plus one month all land on the last day of February.
     */
    public static boolean isFixedDurationDateaddUnit(BoundExpression unit) {
        return unit instanceof ConstantExpression constant && constant.isLiteral() && constant.getDataType() == ColumnType.CHAR
                && switch ((char) constant.getLongValue()) {
            case 'n', 'u', 'U', 'T', 's', 'm', 'h', 'H', 'd', 'w' -> true;
            default -> false;
        };
    }

    /**
     * True when the call is GROUPING() or GROUPING_ID(), whose value the grouping set of the row decides: only their
     * factories indicate grouping sets.
     */
    public static boolean isGroupingCall(FunctionExpression call) {
        return call.getOverload().getFactory().isGroupingSetIndicator();
    }

    /**
     * True when the window's results do not depend on its input's row order: no function reads it, see
     * {@link #isInputOrderRead}, and no window is a SUBSAMPLE keep flag, which selects among rows of equal timestamp in
     * their input order.
     */
    public static boolean isInputOrderIgnored(WindowPlan window) {
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            if (window.getSpecs().getQuick(i).isSubsampleKeepFlag() || isInputOrderRead(window, i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the value of the window function at {@code index} depends on the order its input delivers its rows in,
     * the input's own order: its window has no ORDER BY, and the function reads rows by their position, as
     * {@code row_number()} and {@code lag()} do, rather than ranking them among peers or aggregating its frame, see
     * {@link FunctionFactory#isFrameAggregate()}, as the aggregates of a GROUP BY do too, or it aggregates a frame
     * narrower than the partition.
     */
    public static boolean isInputOrderRead(WindowPlan window, int index) {
        final WindowSpec spec = window.getSpecs().getQuick(index);
        final FunctionFactory factory = window.getFunctions().getQuick(index).getOverload().getFactory();
        return spec.getOrderByColumnIds().size() == 0
                && (!factory.isGroupBy() && !factory.isFrameAggregate() && !factory.isPeerRanking() || !spec.isPartitionFrame());
    }

    /**
     * An integer literal spelled in SQL, not folded from an expression.
     */
    public static boolean isIntegerLiteral(BoundExpression expression) {
        return expression instanceof ConstantExpression constant && constant.isLiteral() && constant.getSource() == null
                && (constant.getDataType() == ColumnType.INT || constant.getDataType() == ColumnType.LONG);
    }

    /**
     * Whether the type is an integer of at most 64 bits. Of two of them, the greater one holds every value of the other.
     */
    public static boolean isInteger(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    /**
     * Whether a join can key a master column of one type on a slave column of the other.
     */
    public static boolean isJoinKeyTypeCompatible(int masterType, int slaveType) {
        return masterType == slaveType
                || ColumnType.isSymbolOrStringOrVarchar(masterType) && ColumnType.isSymbolOrStringOrVarchar(slaveType)
                || ColumnType.isTimestamp(masterType) && ColumnType.isTimestamp(slaveType);
    }

    /**
     * Whether a join can key the column {@code masterColumnId} of {@code master} on the column {@code slaveColumnId} of
     * {@code slave}, see {@link #isJoinKeyTypeCompatible}.
     */
    public static boolean isJoinKeyable(OutputSchema master, int masterColumnId, OutputSchema slave, int slaveColumnId) {
        return isJoinKeyTypeCompatible(master.getColumnType(master.getColumnIndexById(masterColumnId)),
                slave.getColumnType(slave.getColumnIndexById(slaveColumnId)));
    }

    /**
     * The direct reference to the SYMBOL column.
     */
    public static boolean isKeyColumn(BoundExpression expression, int columnId) {
        return expression instanceof ColumnExpression column && column.isDirectReference() && column.getColumnId() == columnId
                && ColumnType.isSymbol(column.getDataType());
    }

    /**
     * An equality between the direct reference to the column and a key constant, see
     * {@link SymbolKeyExtractor#isKeyConstant}, or an OR of them on the same column.
     */
    public static boolean isKeyEqualityOr(BoundExpression expression, int columnId) {
        if (expression instanceof FunctionExpression call && call.isOr()) {
            return isKeyEqualityOr(call.argumentAt(0), columnId) && isKeyEqualityOr(call.argumentAt(1), columnId);
        }
        return isKeyEquality(expression, columnId);
    }

    /**
     * True when every grouping set of the aggregate groups by the key, so that no row reads it as a rolled-up NULL.
     */
    public static boolean isKeyInEveryGroupingSet(AggregatePlan aggregate, int keyIndex) {
        final ObjList<IntList> sets = aggregate.getGroupingSets();
        for (int i = 0, n = sets.size(); i < n; i++) {
            if (!sets.getQuick(i).contains(keyIndex)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether join keys on a column of {@code typeA} and a column of {@code typeB} match exactly the values that
     * {@code =} between the two columns pairs, NULL with NULL: two text columns, SYMBOL, STRING or VARCHAR, by their
     * text, and two columns of one fixed-size type whose key is its value, for a DECIMAL of one precision and scale.
     * FLOAT and DOUBLE fail it, as {@code 0.0 = -0.0} holds while their keys differ.
     */
    public static boolean isKeyMatchType(int typeA, int typeB) {
        if (ColumnType.isSymbolOrStringOrVarchar(typeA)) {
            return ColumnType.isSymbolOrStringOrVarchar(typeB);
        }
        return typeA == typeB && switch (ColumnType.tagOf(typeA)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.IPv4, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.GEOBYTE,
                 ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG, ColumnType.UUID, ColumnType.LONG128,
                 ColumnType.LONG256, ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> true;
            default -> false;
        };
    }

    /**
     * Whether a temporal join needs key lookup. A sole key equating the designated timestamps adds no lookup key.
     */
    public static boolean isKeyedTemporalJoin(JoinInput step, OutputSchema masterOutput, int masterTimestampIndex, int slaveTimestampIndex) {
        final ObjList<JoinKey> keys = step.getKeys();
        if (keys.size() != 1) {
            return keys.size() > 0;
        }
        return masterOutput.getColumnIndexById(keys.getQuick(0).getMasterColumnId()) != masterTimestampIndex
                || step.getInput().getOutput().getColumnIndexById(keys.getQuick(0).getSlaveColumnId()) != slaveTimestampIndex;
    }

    /**
     * Whether join keys on columns of the two types match exactly the values that {@link #keyEqualityName} equates, and
     * two columns that match a third one match each other: where the keys match what {@code =} pairs, see
     * {@link #isKeyMatchType}, and for two timestamps of any precision.
     */
    public static boolean isExactKeyType(int typeA, int typeB) {
        return isKeyMatchType(typeA, typeB) || ColumnType.isTimestamp(typeA) && ColumnType.isTimestamp(typeB);
    }

    /**
     * Whether join keys on one column that pair it with a column of {@code typeA} and a column of {@code typeB} match
     * exactly where the key equality of the two columns holds, see {@link #keyEqualityName}, so that one of the keys
     * answers for both there: those of {@link #isExactKeyType}, and two FLOAT or two DOUBLE columns.
     */
    public static boolean isKeyEqualityType(int typeA, int typeB) {
        return isExactKeyType(typeA, typeB) || typeA == typeB && isFloatingPoint(typeA);
    }

    /**
     * The function that compares two columns of these types as a join key does: {@code =}, except for two FLOAT or two
     * DOUBLE columns, which a join key compares without tolerance (canonically on the BATCH engine, where {@code -0.0}
     * equals {@code +0.0} and all NaNs equal each other, and by raw bits on the LEGACY engine), and for a TIMESTAMP
     * and a TIMESTAMP_NS column, where {@code =} fails on a TIMESTAMP that TIMESTAMP_NS cannot hold, while a join key
     * matches it with no TIMESTAMP_NS.
     */
    public static String keyEqualityName(int typeA, int typeB, QueryEngine engine) {
        if (typeA == typeB) {
            if (isFloatingPoint(typeA)) {
                return engine == QueryEngine.BATCH ? EqCanonicalDoubleKeyFunctionFactory.NAME : EqDoubleKeyFunctionFactory.NAME;
            }
            return "=";
        }
        return ColumnType.isTimestamp(typeA) && ColumnType.isTimestamp(typeB) ? EqTimestampKeyFunctionFactory.NAME : "=";
    }

    /**
     * Whether a keyed RIGHT join with a constant-false ON residual can omit its master rows.
     */
    public static boolean isMasterEmptied(JoinInput step) {
        return step.getJoinType() == JoinKind.RIGHT_OUTER && isNeverMatchingKeyedStep(step);
    }

    /**
     * True when every step of the join emits rows in its master's order: inner, cross, left outer, SEMI and ANTI joins,
     * and UNNEST.
     * An OUTER CROSS or OUTER LEFT step, see {@link JoinKind#isMasterNullExtensionRead}, follows a RIGHT or FULL step,
     * which NULL-extends master rows and fails this rule, so a join that holds one preserves no order either way.
     */
    public static boolean isMasterOrderPreserved(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinKind joinType = ordered.getQuick(i).getJoinType();
            if (joinType != JoinKind.INNER && joinType != JoinKind.CROSS && joinType != JoinKind.LEFT_OUTER && joinType != JoinKind.UNNEST
                    && !joinType.isFiltering()) {
                return false;
            }
        }
        return true;
    }

    /**
     * The ordered position of the RIGHT or FULL step whose master NULL extension the {@link JoinKind#OUTER_CROSS} or
     * {@link JoinKind#OUTER_LEFT} step at {@code position} reads, see {@link JoinKind#isMasterNullExtensionRead}: the
     * step before it, past the INNER steps between an OUTER LEFT step and its outer step.
     */
    public static int masterNullingPosition(ObjList<JoinInput> ordered, int position) {
        int outer = position - 1;
        if (ordered.getQuick(position).getJoinType() == JoinKind.OUTER_LEFT) {
            while (outer > 0 && ordered.getQuick(outer).getJoinType() == JoinKind.INNER) {
                outer--;
            }
        }
        return outer;
    }

    /**
     * The error of a time series join whose {@code side}, left or right, designates no timestamp. The BATCH engine takes
     * the rows of a side in any order, so there any TIMESTAMP column will do.
     */
    public static SqlException missingTimestamp(CharSequence side, int position, QueryEngine engine) {
        final SqlException error = SqlException.$(position, side).put(" side of time series join has no timestamp");
        return engine == QueryEngine.BATCH ? error.put(", name one with TIMESTAMP(column)") : error;
    }

    /**
     * True when every step of the join emits the rows each row of its master joins next to each other, in its master's
     * order, and they depend on that row alone, however often the join reads it: inner, cross, left outer, SEMI, ANTI,
     * ASOF and LT joins, and an UNNEST, with stable expressions. A step with keys other than an ASOF or LT join reads its slave once,
     * any other reads it again, so it must yield the same rows each time.
     */
    public static boolean isMasterRowGrouped(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final boolean isGrouped = switch (step.getJoinType()) {
                case INNER, CROSS, LEFT_OUTER, SEMI, ANTI ->
                        step.isKeyed() || isResultStable(step.getInput(), false, null);
                case ASOF, LT -> isResultStable(step.getInput(), false, null);
                case UNNEST -> isStableWithinExecution(step.getUnnest().getExpressions());
                case RIGHT_OUTER, FULL_OUTER, SPLICE, OUTER_CROSS, OUTER_LEFT -> false;
            };
            if (!isGrouped || !isStable(step.getKeyFilter()) || !isStable(step.getOnResidual()) || !isStable(step.getPostJoinFilter())) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when n rows of the join's master join at least n rows, unless the join emits no row whichever rows its master
     * holds: every step emits at least one row for each row of its master, in its master's order. Those steps are left
     * outer, ASOF and LT joins, and a cross join, whose slave yields the same rows each time, without a post-join filter,
     * except a left outer join that drops the master rows its implied keys rule out, see
     * {@link JoinNullExtension#BY_ON_RESIDUAL}.
     */
    public static boolean isMasterRowPreserved(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            if (!isMasterRowPreserved(ordered.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the join step emits at least one row for each row of its master, unless it emits none at all, see
     * {@link #isMasterRowPreserved(JoinPlan)}.
     */
    public static boolean isMasterRowPreserved(JoinInput step) {
        final boolean isPreserved = switch (step.getJoinType()) {
            case LEFT_OUTER, ASOF, LT -> true;
            case CROSS -> isResultStable(step.getInput(), false, null);
            default -> false;
        };
        return isPreserved && step.getNullExtension() != JoinNullExtension.BY_ON_RESIDUAL && step.getPostJoinFilter() == null;
    }

    /**
     * True when the factory of the relational join step at {@code position} of the join's ordered inputs can keep its
     * master's designated timestamp: the join leads with its first input, see {@link #isFirstInputLeading}, and the step
     * neither drops the timestamp, see {@link JoinInput#isMasterTimestampDropped}, nor may emit its rows in another
     * order than its master's, see {@link JoinInput#isMasterOrderLost}. A markout step designates none.
     */
    public static boolean isMasterTimestampKept(JoinPlan join, int position) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        return isFirstInputLeading(join) && !step.isMasterTimestampDropped() && !step.isMasterOrderLost();
    }

    /**
     * True when the step can emit the columns of the input as NULL: the input's own step null-extends it, or a step
     * the join orders after the input null-extends its master.
     */
    public static boolean isNullingStep(JoinPlan join, JoinInput step, JoinInput input) {
        if (step == input) {
            return step.getJoinType().isSlaveNulling();
        }
        final ObjList<JoinInput> steps = orderedSteps(join);
        return step.getJoinType().isMasterNulling() && steps.indexOf(step) > steps.indexOf(input);
    }

    /**
     * True when the value the expression takes for a row does not depend on the order the rows are evaluated in:
     * every evaluation within one execution yields the same value for the same row. {@code now()} and a bind
     * variable vary across executions only, so they qualify; {@code rnd_*()} and {@code systimestamp()} do not.
     */
    public static boolean isOrderIndependent(BoundExpression expression) {
        return isStableWithinExecution(expression);
    }

    /**
     * True when the plan hands its input's rows on in their order, so a consumer that discards the order of the plan's
     * rows discards the order of its input's rows as well: a filter, or a projection that declares no designated
     * timestamp. What the plan computes does not count: a sub-query's ORDER BY orders the rows the sub-query returns,
     * not the evaluation of an {@code rnd_*()} call above it.
     */
    public static boolean isOrderTransparent(LogicalPlan plan) {
        return plan instanceof FilterPlan
                || plan instanceof ProjectPlan project && !project.hasTimestampDeclaration() && !project.hasUpdateConversions();
    }

    /**
     * True when every expression of the projection is a plain, uncast column reference.
     */
    public static boolean isPlainColumnProjection(ProjectPlan project) {
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (!(project.getExpressions().getQuick(i) instanceof ColumnExpression column) || column.isCast()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the type is an integer or a floating point number of at most 64 bits, each of which reads as a DOUBLE.
     */
    public static boolean isPrimitiveNumber(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                 ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    /**
     * Whether the plan holds a node the generator builds once: a decorrelation domain that domain reads read, a domain
     * read, or a source read that takes a shared cursor of its source's factory, see
     * {@link ReadPlan.Algorithm#SHARED}, or of the head of its source's set operations, see
     * {@link SourceReadPlan#getSharedHead()}, or that operator planning has not planned yet. A domain read builds its
     * producer again only when it holds none, see {@link ReadPlan.Algorithm#REGENERATED}; a source read asks more of
     * its source, see {@link #isRebuildableForSourceRead}.
     */
    public static boolean holdsOnceBuiltNode(LogicalPlan plan) {
        return !plan.walkTopDown(ONCE_BUILT);
    }

    /**
     * Whether the generator may build the plan again for a source read of its rows, see
     * {@link ReadPlan.Algorithm#REGENERATED}: the plan holds no source read, domain read or decorrelation domain that
     * domain reads read, so it holds no node the generator builds once either, see {@link #holdsOnceBuiltNode}, and no
     * decorrelated LATERAL join, see {@link JoinInput#isDecorrelated}. A source read that builds its source again would
     * build the source reads of the source again too, and the copies of their sources that replaced them, so the builds
     * would double with each LATERAL join nested in the source.
     */
    public static boolean isRebuildableForSourceRead(LogicalPlan plan) {
        return plan.walkTopDown(SOURCE_READ_REBUILDS);
    }

    /**
     * Whether every evaluation of the plan within one execution yields the same multiset of rows, which is all the
     * value of a sub-query depends on: its consumers read a set or a single row. Unless {@code readColumnIds} is null,
     * only the computations of the columns it holds count, since column pruning removes the others.
     */
    public static boolean isResultStable(LogicalPlan plan, boolean isParallelGroupByEnabled, IntHashSet readColumnIds) {
        return (stability(plan, isParallelGroupByEnabled, readColumnIds, false, null) & RESULT_STABLE) != 0;
    }

    /**
     * Whether a copy of {@code plan} as a leading or temporal input of a temporal prefix yields the same rows on every
     * evaluation: enforces all {@link #isResultStable} guarantees (including live views, non-deterministic functions,
     * unstable limits/windows/order-dependent aggregates, and shared reads) while allowing nested deterministic ASOF,
     * LT and SPLICE joins over stable inputs and {@link DomainReadPlan}/{@link SourceReadPlan} references whose target
     * producers are result-stable. Uses {@code memo} (with {@code -1} as absent sentinel) to memoize shared DAG nodes
     * and guard against cycles in linear time.
     */
    public static boolean isPrefixCopyStable(
            LogicalPlan plan,
            boolean isParallelGroupByEnabled,
            @Nullable ObjIntHashMap<LogicalPlan> memo
    ) {
        if (memo != null) {
            memo.clear();
        }
        return (stability(plan, isParallelGroupByEnabled, null, true, memo) & RESULT_STABLE) != 0;
    }

    /**
     * Whether a stream GROUP BY in the batch engine may stream over {@code plan}: accepts the same stable plans as
     * {@link #isResultStable} plus ASOF and LT temporal joins whose conditions and inputs are stable, since batch
     * stream grouping reads its ordered input in one pass.
     */
    public static boolean isBatchStreamBaseStable(LogicalPlan plan, boolean isParallelGroupByEnabled) {
        if (isResultStable(plan, isParallelGroupByEnabled, null)) {
            return true;
        }
        return switch (plan) {
            case FilterPlan filter -> isStable(filter.getPredicate())
                    && isBatchStreamBaseStable(filter.getChild(), isParallelGroupByEnabled);
            case ProjectPlan project -> areStable(project.getExpressions(), project.getOutput(), 0, null)
                    && isBatchStreamBaseStable(project.getChild(), isParallelGroupByEnabled);
            case SortPlan sort -> !sort.isMarkoutHorizon()
                    && isBatchStreamBaseStable(sort.getChild(), isParallelGroupByEnabled);
            case JoinPlan join -> isBatchStreamJoinStable(join, isParallelGroupByEnabled);
            default -> false;
        };
    }

    private static boolean isBatchStreamJoinStable(JoinPlan join, boolean isParallelGroupByEnabled) {
        if (!areStable(join.getFilterConjuncts())) {
            return false;
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            final JoinKind kind = input.getJoinType();
            if (input.getInput() == null || input.isDependent()
                    || !(kind.isRelational() || kind == JoinKind.ASOF || kind == JoinKind.LT)
                    || !hasStableConditions(input)
                    || !isBatchStreamBaseStable(input.getInput(), isParallelGroupByEnabled)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a rewind of an open cursor over the plan yields the rows of its first pass: no node of the plan computes
     * an expression a second evaluation may give another value, see {@link #isUnstableWithinExecution}, and no function
     * source of it returns other rows. The other operators read the same snapshot in the same way again. It asks less
     * than {@link #isResultStable}, which also compares two cursors that may see two snapshots.
     */
    public static boolean isRewindStable(LogicalPlan plan) {
        return plan.walkTopDown(new UnstableReads(false));
    }

    /**
     * Whether every pass over one open cursor of the plan yields the same rows. It asks less than
     * {@link #isRewindStable}, which takes a function source for unstable when a second cursor of it may yield other
     * rows, see {@link FunctionSourcePlan#isStableAcrossRewinds()}. A join opens one cursor over each of its inputs
     * and rewinds it at most, so such an input joins with the same rows wherever the join order places it.
     */
    public static boolean isStableAcrossRewinds(LogicalPlan plan) {
        return plan.walkTopDown(new UnstableReads(true));
    }

    /**
     * True when the calls are the same one over the same arguments, see {@link #isSameExpression}.
     */
    public static boolean isSameCall(FunctionExpression call, FunctionExpression other) {
        if (!isSameFunction(call, other) || call.isProjectedOffset() != other.isProjectedOffset()) {
            return false;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (!isSameExpression(call.argumentAt(i), other.argumentAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the expressions have the same structure over the same columns and values. An expression of another
     * kind, such as a sub-query, is never the same.
     */
    public static boolean isSameExpression(BoundExpression expression, BoundExpression other) {
        if (expression.getClass() != other.getClass() || expression.getDataType() != other.getDataType()) {
            return false;
        }
        return switch (expression) {
            case ColumnExpression column -> column.getColumnId() == ((ColumnExpression) other).getColumnId()
                    && column.isCast() == ((ColumnExpression) other).isCast();
            case ConstantExpression constant -> constant.isSameValue((ConstantExpression) other);
            case BindVariableExpression variable ->
                    Chars.equals(variable.getName(), ((BindVariableExpression) other).getName());
            case TypeExpression _ -> true;
            case FunctionExpression call -> isSameCall(call, (FunctionExpression) other);
            case CursorExpression _, OuterColumnExpression _ -> false;
        };
    }

    /**
     * Whether the calls call the same function, whatever their arguments and whether filter pushdown took one of them
     * out of a projection, see {@link FunctionExpression#isProjectedOffset}.
     */
    public static boolean isSameFunction(FunctionExpression call, FunctionExpression other) {
        return call.getOverload() == other.getOverload() && call.getFunctionFlags() == other.getFunctionFlags()
                && call.isSetOperation() == other.isSetOperation() && call.getArgumentCount() == other.getArgumentCount();
    }

    /**
     * Whether the plan reads one table, see {@link ScanPlan}, natively or from parquet partitions, through filters and
     * projections alone: building it again costs at most one filtered scan of the table, where a sort, aggregate,
     * DISTINCT, window, LIMIT, join, set operation or read of a sub-query over it would compute its rows again.
     */
    public static boolean isScanShaped(LogicalPlan plan) {
        return skipProjectsAndFilters(plan) instanceof ScanPlan;
    }

    /**
     * Whether a keyed LEFT join with a constant-false ON residual can omit its slave rows.
     */
    public static boolean isSlaveEmptied(JoinInput step) {
        return step.getJoinType() == JoinKind.LEFT_OUTER && isNeverMatchingKeyedStep(step);
    }

    /**
     * Whether the join step matches the rows of its input by stable conditions alone and its input yields the same
     * rows on every evaluation, so that the step joins the same rows to the same master rows however often the join
     * evaluates it: a temporal or UNNEST step depends on the order of its inputs.
     */
    public static boolean isStableJoinStep(JoinInput step, boolean isParallelGroupByEnabled, IntHashSet readColumnIds) {
        return step.getJoinType().isRelational() && hasStableConditions(step)
                && isResultStable(step.getInput(), isParallelGroupByEnabled, readColumnIds);
    }

    /**
     * Whether every evaluation of the expression within one execution yields the same value.
     */
    public static boolean isStableWithinExecution(BoundExpression expression) {
        return (expression.getFunctionFlags() & BoundExpression.STABLE_WITHIN_EXECUTION) != 0;
    }

    public static boolean isStableWithinExecution(ObjList<BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (!isStableWithinExecution(expressions.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when column {@code columnId} of the plan holds the designated timestamp of a table, which holds no NULL: the
     * column of a scan that reads it, passed on unchanged by the column references of projections and by the operators
     * that keep the values of their input's columns: filters, limits, sorts, DISTINCT, LATEST ON and windows.
     */
    public static boolean isTableTimestamp(LogicalPlan plan, int columnId) {
        while (true) {
            switch (plan) {
                case ScanPlan scan -> {
                    return columnId == scan.getNativeTimestampColumnId();
                }
                case ProjectPlan project -> {
                    final ColumnExpression column = passedColumn(project, columnId);
                    if (column == null || column.isCast() || !column.isDirectReference()) {
                        return false;
                    }
                    columnId = column.getColumnId();
                    plan = project.getChild();
                }
                case DistinctPlan _, FilterPlan _, LatestByPlan _, LimitPlan _, SortPlan _, WindowPlan _ ->
                        plan = plan.inputAt(0);
                default -> {
                    return false;
                }
            }
        }
    }

    /**
     * True when the aggregate function reads the designated timestamp of its input or requires its ascending order.
     */
    public static boolean isTimestampAggregate(FunctionExpression aggregate) {
        return (aggregate.getFunctionFlags() & (BoundExpression.ASCENDING_TIMESTAMP | BoundExpression.TIMESTAMP_ARGUMENT)) != 0;
    }

    /**
     * Derives the designated timestamp of {@code join} and each of its populated step outputs from its inputs.
     */
    public static void deriveJoinTimestamps(JoinPlan join) {
        final ObjList<JoinInput> steps = orderedSteps(join);
        for (int i = 0, n = steps.size(); i < n; i++) {
            final OutputSchema stepOutput = steps.getQuick(i).getOutput();
            if (stepOutput.getColumnCount() > 0) {
                stepOutput.setTimestampColumnId(joinTimestampColumnId(join, i + 1));
            }
        }
        join.getOutput().setTimestampColumnId(joinTimestampColumnId(join, steps.size()));
    }

    /**
     * Derives the designated timestamp of {@code plan} from the current designated timestamps of its immediate inputs.
     */
    public static void deriveNodeTimestamp(LogicalPlan plan) {
        switch (plan) {
            case ForwardingPlan forwarding ->
                    forwarding.getOutput().setTimestampIndex(forwarding.derivedTimestampIndex());
            case JoinPlan join -> deriveJoinTimestamps(join);
            case WindowPlan window ->
                    window.getOutput().setTimestampColumnId(window.getChild().getOutput().getTimestampColumnId());
            case WindowJoinPlan windowJoin ->
                    windowJoin.getOutput().setTimestampColumnId(windowJoin.getMaster().getOutput().getTimestampColumnId());
            case HorizonJoinPlan horizon ->
                    horizon.getOutput().setTimestampColumnId(horizon.getMaster().getOutput().getTimestampColumnId());
            case GuardedReadPlan read ->
                    read.getOutput().setTimestampIndex(read.getOpen().getOutput().getTimestampIndex());
            case SetOperationPlan operation ->
                    operation.getOutput().setTimestampIndex(operation.derivedTimestampIndex());
            case ProjectPlan project -> project.getOutput().setTimestampIndex(deriveProjectTimestamp(project));
            default -> {
                // ScanPlan, FunctionSourcePlan, ReadPlan, and GroupingPlan own their designated timestamp.
            }
        }
    }

    /**
     * Derives the designated timestamp of every node in {@code plan} bottom-up from its inputs, keeping bound leaf
     * timestamps, explicit timestamp declarations, grouping bucket timestamps, and projections whose timestamp binding
     * was suppressed at bind time.
     */
    public static void deriveTimestamps(LogicalPlan plan) {
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            deriveTimestamps(plan.inputAt(i));
        }
        deriveNodeTimestamp(plan);
    }

    /**
     * True when a projection computes the column at {@code columnIndex} of the plan from an expression, past the
     * filters, LIMITs, sorts, DISTINCTs, LATEST BYs, windows and joins that pass the column on and the projections
     * that select it, see {@link #skipIdentities}; false when the column comes from a table, a grouping or any other
     * source, or a projection declares it as its designated timestamp.
     */
    public static boolean isComputedColumn(LogicalPlan plan, int columnIndex) {
        while (columnIndex >= 0) {
            final int columnId = plan.getOutput().getColumnId(columnIndex);
            LogicalPlan input = null;
            int inputColumnId = columnId;
            switch (plan) {
                case ProjectPlan project -> {
                    if (project.hasTimestampDeclaration() && project.getOutput().getTimestampIndex() == columnIndex) {
                        return false;
                    }
                    if (!(skipIdentities(project.getExpressions().getQuick(columnIndex)) instanceof ColumnExpression column)) {
                        return true;
                    }
                    input = project.getChild();
                    inputColumnId = column.getColumnId();
                }
                default -> input = passingInput(plan, columnId);
            }
            if (input == null) {
                return false;
            }
            columnIndex = input.getOutput().getColumnIndexById(inputColumnId);
            plan = input;
        }
        return false;
    }

    /**
     * True when the plan is a projection that only declares a designated timestamp over its unchanged input.
     */
    public static boolean isTimestampDeclarationOnly(LogicalPlan plan) {
        if (!(plan instanceof ProjectPlan project) || !project.hasTimestampDeclaration() || !isIdentityColumnMapping(project)) {
            return false;
        }
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!Chars.equals(input.getColumnName(i), output.getColumnName(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the aggregate is a keyless call that reads an endpoint row, see {@link FunctionFactory#getEndpointRow},
     * of the designated timestamp of a table scan, optionally filtered: its value is the timestamp of the first row in
     * ascending ({@code min}, {@code first}) or descending ({@code max}, {@code last}) timestamp order.
     */
    public static boolean isTimestampEndpoint(AggregatePlan aggregate) {
        final ColumnExpression column = endpointColumn(aggregate);
        if (column == null) {
            return false;
        }
        final LogicalPlan input = aggregate.getChild();
        final LogicalPlan table = input instanceof FilterPlan filter ? filter.getChild() : input;
        return table instanceof ScanPlan scan && column.getColumnId() == scan.getNativeTimestampColumnId()
                && column.getColumnId() == input.getOutput().getTimestampColumnId();
    }

    /**
     * Whether a {@link #isTimestampEndpoint(AggregatePlan) timestamp endpoint} reads the last row in timestamp order.
     */
    public static boolean isTimestampEndpointBackward(FunctionExpression call) {
        return call.getEndpointRow() == FunctionFactory.EndpointRow.LAST;
    }

    /**
     * Whether two evaluations of the expression within one execution may yield two values: a node of it is not stable
     * within an execution, see {@link #isStableWithinExecution}. The walk sees what the flag of a call does not, as a
     * window call is stable whatever its arguments. Unlike {@link #isVolatile}, it takes an outer column for stable.
     * A null expression is stable.
     */
    public static boolean isUnstableWithinExecution(@Nullable BoundExpression expression) {
        return expression != null && !expression.walk(UNSTABLE_NODES);
    }

    /**
     * Whether an UPDATE casts a value of type {@code type} it assigns to a column of type {@code targetType}: the types
     * differ and no built-in widening cast stores the value as it is.
     */
    public static boolean isUpdateCast(int type, int targetType) {
        return targetType >= 0 && type != targetType && !ColumnType.isBuiltInWideningCast(type, targetType);
    }

    /**
     * Evaluating the expression twice may give two values: it reads a function or a sub-query whose value is not
     * stable within one execution.
     */
    public static boolean isVolatile(BoundExpression expression) {
        return !expression.walk(VOLATILE_NODES);
    }

    /**
     * The index of the join input whose output holds the column.
     */
    public static int joinColumnSource(JoinPlan join, int columnId) {
        final int source = findJoinColumnSource(join, columnId);
        if (source < 0) {
            throw new IllegalStateException("join column is outside its inputs");
        }
        return source;
    }

    /**
     * The column id of the designated timestamp that the first {@code stepCount} of the join's {@link #orderedSteps}
     * designate: the first input's while the join leads with it and none of those steps drops it, see
     * {@link JoinInput#isMasterTimestampDropped}, unless the join declares its timestamp explicitly, or replaces the rows
     * with a standalone UNNEST, or leaves the column out as unread, see {@link JoinPlan#isNarrowed}; -1 otherwise.
     */
    public static int joinTimestampColumnId(JoinPlan join, int stepCount) {
        if (!isFirstInputLeading(join)) {
            return -1;
        }
        final ObjList<JoinInput> steps = orderedSteps(join);
        final int timestampId = steps.getQuick(0).getSourceOutput().getTimestampColumnId();
        for (int i = 1; i < stepCount; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getUnnest() != null && step.getUnnest().isStandalone()
                    || step.isMasterTimestampDropped() && !join.hasExplicitTimestamp()
                    || join.isNarrowed() && step.getOutput().getColumnIndexById(timestampId) < 0) {
                return -1;
            }
        }
        return timestampId;
    }

    /**
     * The ordered position of the last step of the join that can null-extend its master rows, or -1.
     */
    public static int lastMasterNullingStep(JoinPlan join) {
        final ObjList<JoinInput> steps = orderedSteps(join);
        for (int i = steps.size() - 1; i > 0; i--) {
            if (steps.getQuick(i).getJoinType().isMasterNulling()) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The set operation whose left input is the head of the plan's set operations, see {@link #leadingBranch}; null
     * when the plan is no set operation under column projections.
     */
    public static @Nullable SetOperationPlan leadingOperation(LogicalPlan plan) {
        SetOperationPlan leading = null;
        while (unwrapColumnProjections(plan) instanceof SetOperationPlan operation) {
            leading = operation;
            plan = operation.getLeft();
        }
        return leading;
    }

    /**
     * The leading branch of the set operations under the column projections of the plan, or the plan itself; the
     * generator builds the head of a set operation from it.
     */
    public static LogicalPlan leadingBranch(LogicalPlan plan) {
        while (unwrapColumnProjections(plan) instanceof SetOperationPlan operation) {
            plan = operation.getLeft();
        }
        return plan;
    }

    /**
     * The LONG value a LIMIT bound function returns for the constant.
     */
    public static long limitValue(ConstantExpression constant) {
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.INT -> Numbers.intToLong((int) constant.getLongValue());
            default -> constant.getLongValue();
        };
    }

    /**
     * Whether a LIMIT may evaluate to a negative count: one that is not a constant has no sign until execution.
     */
    public static boolean mayBeNegativeLimit(BoundExpression lo) {
        if (!(lo instanceof ConstantExpression constant)) {
            return true;
        }
        final long limit = limitValue(constant);
        return limit != Numbers.LONG_NULL && limit < 0;
    }

    /**
     * Whether the LIMIT may keep the last rows of its input, see
     * {@link io.questdb.griffin.engine.LimitBounds.Values#getLastRowCount}: its lower bound may be negative, which
     * execution rejects under a positive upper bound.
     */
    public static boolean mayKeepLastRows(LimitPlan limit) {
        return mayBeNegativeLimit(limit.getLo()) && !(limit.getHi() instanceof ConstantExpression hi && limitValue(hi) > 0);
    }

    /**
     * The operation {@code c * k}, {@code c + k} or {@code c - k}, either operand order, as its factory declares it, see
     * {@link ArithmeticFunctionFactory}, of an aggregate of the grouping
     * that sums its argument, see {@link FunctionFactory#isArgumentSum}, where {@code c} is an uncast BYTE, SHORT, INT or
     * LONG column of the grouping's input and {@code k} an integer literal; a projection over the grouping can compute
     * such a sum from {@code sum(c)} and {@code count(c)}, see {@link #sumNormalisingGrouping}. Null for any other
     * aggregate.
     */
    public static FunctionExpression normalisableSumOperation(GroupingPlan grouping, FunctionExpression aggregate) {
        if (aggregate.getArgumentCount() != 1 || !aggregate.getOverload().getFactory().isArgumentSum()
                || !(aggregate.argumentAt(0) instanceof FunctionExpression operation) || operation.getArgumentCount() != 2
                || ArithmeticFunctionFactory.operationOf(operation) == null) {
            return null;
        }
        final boolean isColumnOnLeft = isIntegerLiteral(operation.argumentAt(1));
        if (!isColumnOnLeft && !isIntegerLiteral(operation.argumentAt(0))
                || !(operation.argumentAt(isColumnOnLeft ? 0 : 1) instanceof ColumnExpression column) || column.isCast()) {
            return null;
        }
        final OutputSchema input = grouping.getChild().getOutput();
        final int index = input.getColumnIndexById(column.getColumnId());
        if (index < 0) {
            return null;
        }
        final int type = input.getColumnType(index);
        return type == ColumnType.BYTE || type == ColumnType.SHORT || type == ColumnType.INT || type == ColumnType.LONG ? operation : null;
    }

    /**
     * How the factory of the join step finds the rows that pass its match filter, see {@link JoinInput#getMatchFilter},
     * the ON residual that NULL-extends the step, with a row whose keys are all NULL, see {@link NullKeyMatch}: per
     * slave row when the filter reads only the slave input, per master row when it reads only the master input, either
     * only when it takes the same value for a row on every evaluation, see {@link #isOrderIndependent}, and per pair of
     * rows otherwise; null for a step its keys NULL-extend.
     */
    public static @Nullable NullKeyMatch nullKeyMatch(JoinInput step) {
        if (step.getNullExtension() != JoinNullExtension.BY_ON_RESIDUAL) {
            return null;
        }
        final BoundExpression matchFilter = step.getMatchFilter();
        if (!isOrderIndependent(matchFilter)) {
            return NullKeyMatch.PER_PAIR;
        }
        final int reads = columnReads(matchFilter, step.getSourceOutput());
        if ((reads & ~READS_OUTPUT_COLUMN) == 0) {
            return NullKeyMatch.PER_SLAVE_ROW;
        }
        return reads == READS_OTHER_COLUMN ? NullKeyMatch.PER_MASTER_ROW : NullKeyMatch.PER_PAIR;
    }

    /**
     * The join's steps in the order the join runs them, or in binding order before the order is decided.
     */
    public static ObjList<JoinInput> orderedSteps(JoinPlan join) {
        return join.getOrderedInputs().size() > 0 ? join.getOrderedInputs() : join.getInputs();
    }

    /**
     * The input column whose order the projection's output column {@code columnId} keeps, see {@link #orderSourceIndex},
     * read as that column's own type; -1 for none.
     */
    public static int orderSourceColumnId(ProjectPlan project, int columnId) {
        final int index = project.getOutput().getColumnIndexById(columnId);
        final LogicalPlan input = project.getChild();
        final int inputIndex = index < 0 ? -1 : orderSourceIndex(input, project.getExpressions().getQuick(index));
        return inputIndex < 0 ? -1 : input.getOutput().getColumnId(inputIndex);
    }

    /**
     * The index of the column of {@code input} whose order the values of the expression keep, read as that column's
     * own type: the expression itself when it is a column, else the column under calls each of which keeps the order
     * of an argument, see {@link FunctionExpression#getOrderArgumentIndex}, over the values that argument takes, see
     * {@link #mapOrderRange}; -1 for any other expression.
     */
    public static int orderSourceIndex(LogicalPlan input, BoundExpression expression) {
        BoundExpression source = expression;
        while (source instanceof FunctionExpression call && call.getOrderArgumentIndex() >= 0) {
            source = call.argumentAt(call.getOrderArgumentIndex());
        }
        if (!(source instanceof ColumnExpression column)) {
            return -1;
        }
        final OutputSchema output = input.getOutput();
        final int index = output.getColumnIndexById(column.getColumnId());
        return index >= 0 && column.getDataType() == output.getColumnType(index)
                && (source == expression || mapOrderRange(input, expression, tlOrderRange.get())) ? index : -1;
    }

    /**
     * The column reference the projection selects as its output column {@code columnId}, or null when the projection
     * computes that column or does not select it. Every walk that follows a column down through projections takes
     * each step here and applies its own rule to the reference's cast and direct-reference flags.
     */
    public static ColumnExpression passedColumn(ProjectPlan project, int columnId) {
        final int index = project.getOutput().getColumnIndexById(columnId);
        return index >= 0 && project.getExpressions().getQuick(index) instanceof ColumnExpression column ? column : null;
    }

    public static int projectedColumnIndex(ProjectPlan project, int columnId) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (expressions.getQuick(i) instanceof ColumnExpression column && column.getColumnId() == columnId) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The input column the projection passes through as the given output column, resolving any intra-projection
     * aliases within {@code project}, or -1 when it computes that column.
     */
    public static int projectedSourceColumnId(ProjectPlan project, int columnId) {
        final OutputSchema output = project.getOutput();
        final OutputSchema input = project.getChild().getOutput();
        final int count = output.getColumnCount();
        for (int steps = 0; steps < count; steps++) {
            final int index = output.getColumnIndexById(columnId);
            if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column)) {
                return -1;
            }
            columnId = column.getColumnId();
            final int nextIndex = output.getColumnIndexById(columnId);
            if (nextIndex < 0 || nextIndex == index) {
                return input.getColumnIndexById(columnId) >= 0 ? columnId : -1;
            }
        }
        return -1;
    }

    /**
     * Whether the projection selects the window or window-join output directly.
     */
    public static boolean isWindowOutputProjection(ProjectPlan project) {
        final LogicalPlan input = project.getChild();
        return input instanceof WindowPlan window && isWindowOutputProjection(project, window)
                || input instanceof WindowJoinPlan && isColumnOnlyProjection(project);
    }

    /**
     * Whether the projection selects each window function result exactly once, with its original type.
     */
    public static boolean isWindowOutputProjection(ProjectPlan project, WindowPlan window) {
        if (project.hasTimestampDeclaration()) {
            return false;
        }
        final OutputSchema input = window.getOutput();
        final int functionCount = window.getFunctionColumnIds().size();
        final int distinctWindowCount = project.getDistinctWindowColumnCount();
        if (distinctWindowCount >= 0 && distinctWindowCount != functionCount) {
            return false;
        }
        final int firstFunctionIndex = input.getColumnCount() - functionCount;
        int windowCount = 0;
        int lastFunctionIndex = -1;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (!(project.getExpressions().getQuick(i) instanceof ColumnExpression column)) {
                return false;
            }
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index < 0 || column.isCast() || !column.isDirectReference() || input.getColumnType(index) != project.getOutput().getColumnType(i)) {
                return false;
            }
            if (index >= firstFunctionIndex) {
                if (distinctWindowCount < 0 && index <= lastFunctionIndex && isColumnSelectedBefore(project, i, column.getColumnId())) {
                    return false;
                }
                lastFunctionIndex = Math.max(lastFunctionIndex, index);
                if (++windowCount > functionCount) {
                    return false;
                }
            }
        }
        return windowCount == functionCount;
    }

    /**
     * The direct or filtered scan whose native timestamp is the LATEST BY timestamp, unless the scan or the filter
     * over it is a shared producer. Both IDs may be absent for a deprecated LATEST BY in physical row order.
     */
    public static ScanPlan latestByScan(LatestByPlan latest) {
        final LogicalPlan child = latest.getChild();
        if (child.isSharedProducer()) {
            return null;
        }
        final ScanPlan scan = scanThroughFilter(child);
        return scan != null && !scan.isSharedProducer() && scan.getNativeTimestampColumnId() == latest.getTimestampColumnId() ? scan : null;
    }

    /**
     * The result column name, including the canonical spelling of count through filters on a count aggregate.
     */
    public static CharSequence outputColumnName(LogicalPlan plan, int index) {
        final CharSequence name = plan.getOutput().getColumnName(index);
        return skipFilters(plan) instanceof AggregatePlan aggregate && isCount(aggregate) && SqlKeywords.isCountKeyword(name)
                ? "count" : name;
    }

    /**
     * The direct or filtered scan planned to read distinct keys from a posting index, or null.
     */
    public static ScanPlan postingDistinctScan(AggregatePlan aggregate) {
        final ScanPlan scan = scanThroughFilter(aggregate.getChild());
        return scan != null && scan.getAccessPath() == ScanPlan.AccessPath.POSTING_DISTINCT ? scan : null;
    }

    /**
     * The designated timestamp in the projection output, accounting for kept input timestamps
     * ({@link ProjectPlan#isInputTimestampKept}), the input's actual designated timestamp,
     * explicit timestamp declarations and requested order. Returns -1 when the output has none.
     */
    public static int projectedTimestampIndex(ProjectPlan project, int inputTimestampIndex) {
        if (project.isInputTimestampKept()) {
            return inputTimestampIndex;
        }
        final LogicalPlan input = project.getChild();
        final int timestampIndex = requestedTimestampIndex(project, inputTimestampIndex);
        if (timestampIndex < 0) {
            return -1;
        }
        if (!project.hasTimestampDeclaration() && inputTimestampIndex < 0 && !hasExplicitJoinTimestamp(input)
                && project.getExpressions().getQuick(timestampIndex) instanceof ColumnExpression timestamp
                && (input.getOutput().getTimestampIndex() < 0 || timestamp.getColumnId() == input.getOutput().getTimestampColumnId())) {
            return -1;
        }
        return timestampIndex;
    }

    /**
     * The input column an order of the projection's output column {@code columnId} is an order of: the column the
     * projection selects, see {@link #projectedSourceColumnId}, else the column whose order it keeps, see
     * {@link #orderSourceColumnId}; -1 for none.
     */
    public static int requestedSourceColumnId(ProjectPlan project, int columnId) {
        final int sourceId = projectedSourceColumnId(project, columnId);
        return sourceId >= 0 ? sourceId : orderSourceColumnId(project, columnId);
    }

    /**
     * Index of the first expression that passes the column through without a cast.
     */
    public static int projectedUncastColumnIndex(ProjectPlan project, int columnId) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (expressions.getQuick(i) instanceof ColumnExpression column && !column.isCast() && column.getColumnId() == columnId) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The projection passes every key of the sort below it through unchanged.
     */
    public static boolean projectsSortKeys(ProjectPlan project, SortPlan sort) {
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            if (projectedUncastColumnIndex(project, sort.getColumnIds().getQuick(i)) < 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the expression reads a column of its input.
     */
    public static boolean readsColumn(BoundExpression expression) {
        return expression != null && !expression.walk(COLUMN_READS);
    }

    /**
     * True when the expression reads the column.
     */
    public static boolean readsColumn(BoundExpression expression, int columnId) {
        if (expression instanceof ColumnExpression column) {
            return column.getColumnId() == columnId;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (readsColumn(call.argumentAt(i), columnId)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * True when every column the expression reads is a column of the output and the expression reads no sub-query.
     */
    public static boolean readsOnly(BoundExpression expression, OutputSchema output) {
        return (columnReads(expression, output) & ~READS_OUTPUT_COLUMN) == 0;
    }

    /**
     * True when every column the expression reads is a key of the map and the expression reads no sub-query.
     */
    public static boolean readsOnly(BoundExpression expression, IntIntHashMap columnIds) {
        if (expression instanceof ColumnExpression column) {
            return columnIds.keyIndex(column.getColumnId()) < 0;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!readsOnly(call.argumentAt(i), columnIds)) {
                    return false;
                }
            }
        }
        return !(expression instanceof CursorExpression);
    }

    /**
     * True when the call reads at least one outer column and no column of its own input.
     */
    public static boolean readsOnlyOuterColumns(FunctionExpression call) {
        return hasOuterColumn(call) && !readsColumn(call);
    }

    /**
     * The table scan the plan is, or the one directly under it when it is a filter; null otherwise.
     */
    public static ScanPlan scanThroughFilter(LogicalPlan plan) {
        return (plan instanceof FilterPlan filter ? filter.getChild() : plan) instanceof ScanPlan scan ? scan : null;
    }

    /**
     * The scan the single-input chain of the plan ends in; null when it ends in anything else.
     */
    public static ScanPlan scanUnderChain(LogicalPlan plan) {
        while (!(plan instanceof ScanPlan) && plan.inputCount() == 1) {
            plan = plan.inputAt(0);
        }
        return plan instanceof ScanPlan scan ? scan : null;
    }

    /**
     * The value a comparison of a column with itself folds to: {@link #SELF_COMPARISON_TRUE} for {@code =},
     * {@link #SELF_COMPARISON_FALSE} for {@code !=}, {@code <>}, {@code >} and {@code <}, otherwise
     * {@link #SELF_COMPARISON_NONE}.
     */
    public static int selfComparison(FunctionExpression call) {
        final ComparisonOperator operator = call.getComparisonOperator();
        if (operator != null && call.getArgumentCount() == 2 && call.argumentAt(0) instanceof ColumnExpression left
                && call.argumentAt(1) instanceof ColumnExpression right && left.isDirectReference() && right.isDirectReference()
                && left.getColumnId() == right.getColumnId()) {
            return switch (operator) {
                case EQUAL -> SELF_COMPARISON_TRUE;
                case NOT_EQUAL, LESS, GREATER -> SELF_COMPARISON_FALSE;
                case LESS_OR_EQUAL, GREATER_OR_EQUAL -> SELF_COMPARISON_NONE;
            };
        }
        return SELF_COMPARISON_NONE;
    }

    public static int setTimestampIndex(LogicalPlan plan) {
        final int timestampIndex = plan.getOutput().getTimestampIndex();
        if (timestampIndex >= 0) {
            return timestampIndex;
        }
        if (plan instanceof SetOperationPlan) {
            final int leftIndex = setTimestampIndex(plan.inputAt(0));
            return leftIndex >= 0 ? leftIndex : setTimestampIndex(plan.inputAt(1));
        }
        return -1;
    }

    /**
     * The GROUP BY whose factory hands out the shared cursors of the factory the generator builds for the plan: the
     * plan's own under column projections, when none of them, the GROUP BY included, is read through a copy of its
     * rows, see {@link LogicalPlan#getOutputCopy()}; null for any other plan.
     */
    public static @Nullable AggregatePlan sharedCursorAggregate(LogicalPlan plan) {
        while (plan.getOutputCopy() == null) {
            if (plan instanceof AggregatePlan aggregate) {
                return aggregate;
            }
            if (!(plan instanceof ProjectPlan project) || !isColumnOnlyProjection(project)) {
                return null;
            }
            plan = project.getChild();
        }
        return null;
    }

    /**
     * The GROUP BY that serves a source read of the plan a shared cursor, see {@link SourceReadPlan}: the plan's own
     * under column projections, or the head of its set operations, see {@link #leadingBranch}, unless it groups by
     * grouping sets; null for any other plan.
     */
    public static @Nullable AggregatePlan sharedReadTarget(LogicalPlan plan) {
        return unwrapColumnProjections(leadingBranch(plan)) instanceof AggregatePlan aggregate && !aggregate.hasGroupingSets()
                ? aggregate : null;
    }

    public static LogicalPlan skipFilters(LogicalPlan plan) {
        while (plan instanceof FilterPlan) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    /**
     * The expression past the outermost calls that are their order argument itself, see
     * {@link FunctionExpression#isOrderIdentity}.
     */
    public static BoundExpression skipIdentities(BoundExpression expression) {
        while (expression instanceof FunctionExpression call && call.isOrderIdentity()) {
            expression = call.argumentAt(call.getOrderArgumentIndex());
        }
        return expression;
    }

    public static LogicalPlan skipProjects(LogicalPlan plan) {
        while (plan instanceof ProjectPlan) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    public static LogicalPlan skipProjectsAndFilters(LogicalPlan plan) {
        while (plan instanceof ProjectPlan || plan instanceof FilterPlan) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    /**
     * Skips column projections that keep every input column at its position and type: only the names differ.
     */
    public static LogicalPlan skipRenames(LogicalPlan plan) {
        while (plan instanceof ProjectPlan project && !project.hasTimestampDeclaration()
                && project.getOutput().getTimestampIndex() == project.getChild().getOutput().getTimestampIndex()
                && isIdentityColumnMapping(project)) {
            plan = project.getChild();
        }
        return plan;
    }

    private static boolean isIdentityColumnMapping(ProjectPlan project) {
        if (project.hasUpdateConversions()) {
            return false;
        }
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        if (output.getColumnCount() != input.getColumnCount()) {
            return false;
        }
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!(project.getExpressions().getQuick(i) instanceof ColumnExpression column) || !column.isDirectReference() || column.isCast()
                    || column.getColumnId() != input.getColumnId(i) || output.getColumnType(i) != input.getColumnType(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Moves the sort of the grouping's rows above the projection that reads them, once the projection computes in
     * place of keys it passed through: the sort keys become the projection columns at the indexes
     * {@link #collectSortKeyIndexes} recorded before the projection changed. Returns the sort.
     */
    public static SortPlan sortAboveProjection(SortPlan sort, ProjectPlan project, GroupingPlan grouping, IntList sortKeyIndexes) {
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = sortKeyIndexes.size(); i < n; i++) {
            sort.getColumnIds().setQuick(i, output.getColumnId(sortKeyIndexes.getQuick(i)));
        }
        project.replaceInput(0, grouping);
        output.setTimestampIndex(projectedColumnIndex(project, grouping.getOutput().getTimestampColumnId()));
        sort.replaceInput(0, project);
        return sort;
    }

    /**
     * The grouping the projection reads directly, or through a sort of its rows whose keys it passes through
     * unchanged, when the grouping reads its tables directly and fills no gaps itself: the grouping whose
     * {@link #normalisableSumOperation normalisable sums} the projection computes from sums and counts of their
     * columns. Null otherwise.
     */
    public static GroupingPlan sumNormalisingGrouping(ProjectPlan project) {
        final GroupingPlan grouping;
        if (project.getChild() instanceof GroupingPlan direct) {
            grouping = direct;
        } else if (project.getChild() instanceof SortPlan sort && sort.getChild() instanceof GroupingPlan sorted && projectsSortKeys(project, sort)) {
            grouping = sorted;
        } else {
            return null;
        }
        return grouping.hasDirectTableInput() && !(grouping instanceof SampleByPlan sampleBy && sampleBy.getFillModes().size() > 0)
                ? grouping : null;
    }

    /**
     * The column that a timestamp offset, see {@link TimestampOffsetFunctionFactory}, with a constant unit and an INT
     * literal stride shifts: the column {@code timestampColumnId} by any unit, or another column by a unit that adds a
     * fixed duration, see {@link #isFixedDurationDateaddUnit}; null for any other expression. A
     * {@code timestampColumnId} of -1 admits only a fixed-duration unit.
     */
    public static @Nullable ColumnExpression timestampOffsetColumn(BoundExpression expression, int timestampColumnId) {
        final TimestampOffsetFunctionFactory offset = TimestampOffsetFunctionFactory.of(expression);
        if (offset == null) {
            return null;
        }
        final FunctionExpression call = (FunctionExpression) expression;
        final BoundExpression unit = call.argumentAt(offset.getOffsetUnitIndex());
        return unit instanceof ConstantExpression
                && call.argumentAt(offset.getOffsetStrideIndex()) instanceof ConstantExpression stride && stride.isLiteral()
                && stride.getDataType() == ColumnType.INT
                && call.argumentAt(offset.getOffsetTimestampIndex()) instanceof ColumnExpression column
                && (column.getColumnId() == timestampColumnId || isFixedDurationDateaddUnit(unit)) ? column : null;
    }

    /**
     * The column of the plan that holds the designated timestamp of the rows a sort by a key that is not a timestamp
     * reorders: the sort designates none, and the column projections and filters over it pass that column on; -1
     * otherwise.
     */
    public static int unorderedTimestampColumnId(LogicalPlan plan) {
        return switch (plan) {
            case SortPlan sort ->
                    sort.getOutput().getTimestampIndex() < 0 ? sort.getChild().getOutput().getTimestampColumnId() : -1;
            case FilterPlan filter -> unorderedTimestampColumnId(filter.getChild());
            case ProjectPlan project -> {
                if (!isColumnProjection(project)) {
                    yield -1;
                }
                final int index = projectedColumnIndex(project, unorderedTimestampColumnId(project.getChild()));
                yield index < 0 ? -1 : project.getOutput().getColumnId(index);
            }
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, JoinPlan _, LatestByPlan _, LimitPlan _, SampleByPlan _, ScanPlan _,
                 SetOperationPlan _, SharedReadPlan _, SourceReadPlan _, WindowJoinPlan _, WindowPlan _ -> -1;
        };
    }

    /**
     * The plan under the column-only projections over it, see {@link #isColumnOnlyProjection}.
     */
    public static LogicalPlan unwrapColumnProjections(LogicalPlan plan) {
        while (plan instanceof ProjectPlan project && isColumnOnlyProjection(project)) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    /**
     * The type an UPDATE stores a value of type {@code type} as in a column of type {@code targetType}: the target
     * type for a built-in widening cast, except into a timestamp column from a type with a timestamp precision of its
     * own (DATE, text), which the update converts from; the value's own type otherwise.
     */
    public static int updateColumnType(int type, int targetType) {
        return targetType < 0 || !ColumnType.isBuiltInWideningCast(type, targetType)
                || ColumnType.isTimestamp(targetType) && ColumnType.getTimestampType(type) != ColumnType.UNDEFINED ? type : targetType;
    }

    /**
     * The scan of the target of an UPDATE in the plan, see {@link ScanPlan#isUpdate}, or null.
     */
    public static @Nullable ScanPlan updateScan(LogicalPlan plan) {
        if (plan instanceof ScanPlan scan && scan.isUpdate()) {
            return scan;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            final ScanPlan scan = input != null ? updateScan(input) : null;
            if (scan != null) {
                return scan;
            }
        }
        return null;
    }

    private static boolean areStable(ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (!isStable(expressions.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when every expression that computes a read column is stable: expression {@code i} computes the output column
     * at {@code firstIndex + i}, and every column is read when {@code readColumnIds} is null.
     */
    private static boolean areStable(ObjList<? extends BoundExpression> expressions, OutputSchema output, int firstIndex, IntHashSet readColumnIds) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if ((readColumnIds == null || readColumnIds.contains(output.getColumnId(firstIndex + i))) && !isStable(expressions.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Walks the left-deep chain of set operations once: every operation keeps the column type and either declares
     * no timestamp or declares the column, and the bottom operation resolves its timestamp to the column.
     */
    private static boolean canPushSetTimestampThrough(SetOperationPlan operation, int columnIndex) {
        final int type = operation.getOutput().getColumnType(columnIndex);
        while (true) {
            final LogicalPlan left = operation.getLeft();
            final LogicalPlan right = operation.getRight();
            if (left.getOutput().getColumnType(columnIndex) != type || right.getOutput().getColumnType(columnIndex) != type
                    || !canPushSetTimestamp(right, columnIndex)) {
                return false;
            }
            if (!(left instanceof SetOperationPlan next)) {
                return setTimestampIndex(operation) == columnIndex && canPushSetTimestamp(left, columnIndex);
            }
            final int timestampIndex = operation.getOutput().getTimestampIndex();
            if (timestampIndex >= 0 && timestampIndex != columnIndex) {
                return false;
            }
            operation = next;
        }
    }

    private static boolean canPushSetTimestampThrough(UnaryPlan plan, int columnIndex) {
        final LogicalPlan input = plan.getChild();
        final int inputIndex = input.getOutput().getColumnIndexById(plan.getOutput().getColumnId(columnIndex));
        return inputIndex >= 0 && canPushSetTimestamp(input, inputIndex);
    }

    private static int deriveProjectTimestamp(ProjectPlan project) {
        if (project.hasTimestampDeclaration()) {
            return project.getOutput().getTimestampIndex();
        }
        if (project.isTimestampSuppressed()) {
            return -1;
        }
        final OutputSchema output = project.getOutput();
        final OutputSchema input = project.getChild().getOutput();
        final int childTsIdx = input.getTimestampIndex();
        final int childTsId = childTsIdx < 0 ? -1 : input.getColumnId(childTsIdx);
        final int currentTsIdx = output.getTimestampIndex();
        if (currentTsIdx >= 0 && currentTsIdx < project.getExpressions().size()) {
            if (childTsId < 0) {
                return -1;
            }
            final BoundExpression designated = project.getExpressions().getQuick(currentTsIdx);
            if (designated instanceof ColumnExpression col && col.getColumnId() == childTsId
                    && output.getColumnType(currentTsIdx) == input.getColumnType(childTsIdx)
                    || ColumnType.isTimestamp(output.getColumnType(currentTsIdx))
                    && (timestampOffsetColumn(designated, childTsId) != null
                    || orderSourceColumnId(project, output.getColumnId(currentTsIdx)) == childTsId)) {
                return currentTsIdx;
            }
        }
        if (childTsId < 0) {
            return -1;
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final int timestampType = input.getColumnType(childTsIdx);
        final CharSequence timestampName = input.getColumnName(childTsIdx);
        int result = -1;
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (expressions.getQuick(i) instanceof ColumnExpression col
                    && col.getColumnId() == childTsId
                    && col.isDirectReference()
                    && !col.isCast()
                    && output.getColumnType(i) == timestampType) {
                if (result < 0 || Chars.equalsIgnoreCase(output.getColumnName(i), timestampName)) {
                    result = i;
                }
            }
        }
        return result;
    }

    /**
     * A fill derives the rows it adds from the buckets before and after them, so it yields the same rows when its input
     * yields the same rows in the same order and its values and bounds are stable.
     */
    private static int fillStability(FillPlan fill, boolean isParallelGroupByEnabled, IntHashSet readColumnIds, boolean isTemporalJoinAllowed, @Nullable ObjIntHashMap<LogicalPlan> memo) {
        return stability(fill.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) == SEQUENCE_STABLE && areStable(fill.getValues())
                && isStable(fill.getFrom()) && isStable(fill.getTo()) && isStable(fill.getOffset()) && isStable(fill.getTimezone())
                ? RESULT_STABLE : 0;
    }

    private static LogicalPlan firstColumnSource(BoundExpression expression, LogicalPlan input) {
        if (expression instanceof ColumnExpression column) {
            return columnSource(input, column.getColumnId());
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final LogicalPlan source = firstColumnSource(call.argumentAt(i), input);
                if (source != null) {
                    return source;
                }
            }
        }
        return null;
    }

    /**
     * A GROUP BY yields the same groups when its input yields the same rows and every key and read aggregate is stable,
     * and, unless the input also yields them in the same order, every read aggregate is independent of their order,
     * see {@link #isOrderIndependentAggregate}. Keyless, it yields one row; keyed, its groups keep the order of their
     * first rows only when it reads the input in sequence, serially.
     */
    private static int groupingStability(AggregatePlan aggregate, boolean isParallelGroupByEnabled, IntHashSet readColumnIds, boolean isTemporalJoinAllowed, @Nullable ObjIntHashMap<LogicalPlan> memo) {
        final int inputStability = stability(aggregate.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
        final ObjList<FunctionExpression> aggregates = aggregate.getAggregates();
        final int keyCount = aggregate.getGroupingExpressions().size();
        if (inputStability == 0 || !areStable(aggregate.getGroupingExpressions())
                || !areStable(aggregates, aggregate.getOutput(), keyCount, readColumnIds)) {
            return 0;
        }
        if (inputStability != SEQUENCE_STABLE) {
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                if ((readColumnIds == null || readColumnIds.contains(aggregate.getOutput().getColumnId(keyCount + i)))
                        && !isOrderIndependentAggregate(aggregates.getQuick(i))) {
                    return 0;
                }
            }
        }
        return keyCount == 0 || inputStability == SEQUENCE_STABLE && !isParallelGroupByEnabled ? SEQUENCE_STABLE : RESULT_STABLE;
    }

    private static boolean holdsDecorrelatedStep(JoinPlan join) {
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            if (inputs.getQuick(i).isDecorrelated()) {
                return true;
            }
        }
        return false;
    }

    /**
     * An equality between the direct reference to the column and a key literal.
     */
    private static boolean isKeyEquality(BoundExpression expression, int columnId) {
        return expression instanceof FunctionExpression call && call.isEquality()
                && (isKeyColumn(call.argumentAt(0), columnId) && SymbolKeyExtractor.isKeyConstant(call.argumentAt(1))
                || isKeyColumn(call.argumentAt(1), columnId) && SymbolKeyExtractor.isKeyConstant(call.argumentAt(0)));
    }

    private static boolean isNeverMatchingKeyedStep(JoinInput step) {
        return step.isKeyed() && constantTruth(step.getOnResidual()) == 0;
    }

    /**
     * True when the value of the aggregate function does not depend on the order of its input rows: the function
     * has no order dependence, and its arguments depend on no row order.
     */
    private static boolean isOrderIndependentAggregate(FunctionExpression aggregate) {
        return aggregate.isAggregate() && aggregate.getOverload().getOrderDependence() == FunctionFactory.OrderDependence.NONE
                && areOrderIndependent(aggregate.getArguments());
    }

    private static boolean isStable(BoundExpression expression) {
        return expression == null || isStableWithinExecution(expression);
    }

    /**
     * A join yields the same rows on every evaluation when its WHERE and ON conjuncts are stable and every step is
     * {@link #isStableJoinStep stable} and independent of the steps before it. No step proves the order of the rows it
     * joins, and a temporal or UNNEST step depends on that order.
     */
    private static int joinStability(JoinPlan join, boolean isParallelGroupByEnabled, IntHashSet readColumnIds, boolean isTemporalJoinAllowed, @Nullable ObjIntHashMap<LogicalPlan> memo) {
        if (!areStable(join.getFilterConjuncts())) {
            return 0;
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            final JoinKind kind = input.getJoinType();
            if (input.getInput() == null || input.isDependent() || !hasStableConditions(input)
                    || !(kind.isRelational() || isTemporalJoinAllowed && (kind == JoinKind.ASOF || kind == JoinKind.LT || kind == JoinKind.SPLICE))
                    || (stability(input.getInput(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) & RESULT_STABLE) == 0) {
                return 0;
            }
        }
        return RESULT_STABLE;
    }

    /**
     * The input that passes the column on under the same id: the input of a filter, a LIMIT, a sort, a DISTINCT, a
     * LATEST BY or a window, the open input of a guarded read, or the first input of a join whose output holds the column; null for any other plan, or
     * when no input of the join holds the column.
     */
    private static LogicalPlan passingInput(LogicalPlan plan, int columnId) {
        return switch (plan) {
            case DistinctPlan _, FilterPlan _, LatestByPlan _, LimitPlan _, SortPlan _, WindowPlan _ -> plan.inputAt(0);
            case GuardedReadPlan read -> read.getOpen();
            case JoinPlan join -> {
                for (int i = 0, n = join.inputCount(); i < n; i++) {
                    if (join.inputAt(i).getOutput().getColumnIndexById(columnId) >= 0) {
                        yield join.inputAt(i);
                    }
                }
                yield null;
            }
            default -> null;
        };
    }

    private static boolean readsOnlySource(BoundExpression expression, LogicalPlan input, LogicalPlan source) {
        if (expression instanceof ColumnExpression column) {
            return columnSource(input, column.getColumnId()) == source;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!readsOnlySource(call.argumentAt(i), input, source)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * The designated timestamp a projection declares over an input whose factory designates
     * {@code inputTimestampIndex}: its own, else the column its requested order, or the first key of the order a sort
     * over it requests, reaches when that column is the input's timestamp, passed through or, for a TIMESTAMP column,
     * computed by calls that keep its order, see {@link #requestedSourceColumnId}.
     */
    private static int requestedTimestampIndex(ProjectPlan project, int inputTimestampIndex) {
        if (!project.getRequestedOrder().isEmpty() && inputTimestampIndex < 0 && hasFilteredScanInput(project)) {
            return -1;
        }
        final SortKeys requestedOrder = project.getRequestedOrder();
        final int orderColumnId = project.getRequestedOrderColumnId() >= 0 || requestedOrder.isEmpty()
                ? project.getRequestedOrderColumnId() : requestedOrder.getColumnIds().getQuick(0);
        final int orderIndex = project.getOutput().getColumnIndexById(orderColumnId);
        final int inputOrderId = orderIndex >= 0 && ColumnType.isTimestamp(project.getOutput().getColumnType(orderIndex))
                ? requestedSourceColumnId(project, orderColumnId) : projectedSourceColumnId(project, orderColumnId);
        return project.getOutput().getTimestampIndex() < 0 && inputOrderId >= 0
                && inputTimestampIndex == project.getChild().getOutput().getColumnIndexById(inputOrderId)
                ? project.getOutput().getColumnIndexById(orderColumnId) : project.getOutput().getTimestampIndex();
    }

    /**
     * A SAMPLE BY reads its input in timestamp order, so it yields the same rows when its input yields the same rows in
     * the same order and every expression it groups by, aggregates, fills with or buckets by is stable.
     */
    private static int sampleByStability(SampleByPlan sampleBy, boolean isParallelGroupByEnabled, IntHashSet readColumnIds, boolean isTemporalJoinAllowed, @Nullable ObjIntHashMap<LogicalPlan> memo) {
        return stability(sampleBy.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) == SEQUENCE_STABLE
                && areStable(sampleBy.getGroupingExpressions())
                && areStable(sampleBy.getAggregates())
                && areStable(sampleBy.getFillValues()) && isStable(sampleBy.getBucket()) && isStable(sampleBy.getFrom())
                && isStable(sampleBy.getTo()) && isStable(sampleBy.getOffset()) && isStable(sampleBy.getTimezone())
                ? RESULT_STABLE : 0;
    }

    private static int stability(
            LogicalPlan plan,
            boolean isParallelGroupByEnabled,
            IntHashSet readColumnIds,
            boolean isTemporalJoinAllowed,
            @Nullable ObjIntHashMap<LogicalPlan> memo
    ) {
        if (memo != null && readColumnIds == null) {
            final int cached = memo.get(plan);
            if (cached != -1) {
                return cached;
            }
            memo.put(plan, 0);
        }
        final int result = switch (plan) {
            case ScanPlan scan -> scan.getTableToken().isLiveView() ? 0 : SEQUENCE_STABLE;
            case FunctionSourcePlan source -> source.isDeterministic() ? SEQUENCE_STABLE : 0;
            case FilterPlan filter ->
                    isStable(filter.getPredicate()) ? stability(filter.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) : 0;
            case ProjectPlan project -> areStable(project.getExpressions(), project.getOutput(), 0, readColumnIds)
                    ? stability(project.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) : 0;
            case SortPlan sort ->
                    sort.isMarkoutHorizon() ? 0 : stability(sort.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
            case LimitPlan limit -> isStable(limit.getLo()) && isStable(limit.getHi())
                    && stability(limit.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) == SEQUENCE_STABLE ? SEQUENCE_STABLE : 0;
            case AggregatePlan aggregate ->
                    groupingStability(aggregate, isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
            case SampleByPlan sampleBy ->
                    sampleByStability(sampleBy, isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
            case FillPlan fill ->
                    fillStability(fill, isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
            case LatestByPlan latestBy ->
                    stability(latestBy.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) == SEQUENCE_STABLE ? RESULT_STABLE : 0;
            case JoinPlan join ->
                    joinStability(join, isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
            case WindowPlan window ->
                    windowStability(window, isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
            case DistinctPlan distinct ->
                    stability(distinct.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) & RESULT_STABLE;
            case SetOperationPlan operation ->
                    stability(operation.getLeft(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo)
                            & stability(operation.getRight(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
            case GuardedReadPlan read -> isStable(read.getGuard())
                    ? stability(read.getFiltered(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo)
                      & stability(read.getOpen(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo) : 0;
            case DomainReadPlan read -> isTemporalJoinAllowed && read.getProducer() != null
                    && (stability(read.getProducer(), isParallelGroupByEnabled, null, true, memo) & RESULT_STABLE) != 0
                    ? RESULT_STABLE : 0;
            case SourceReadPlan read ->
                    isTemporalJoinAllowed && read.getSource() != null && read.getSource().getInput() != null
                            && isStable(read.getSource().getKeyFilter())
                            && (stability(read.getSource().getInput(), isParallelGroupByEnabled, null, true, memo) & RESULT_STABLE) != 0
                            ? RESULT_STABLE : 0;
            case HorizonJoinPlan _, SharedReadPlan _, WindowJoinPlan _ -> 0;
        };
        if (memo != null && readColumnIds == null) {
            memo.put(plan, result);
        }
        return result;
    }

    /**
     * A window that computes no read column has the stability of its input. A read window result depends on the order
     * of the input rows, so the window is stable only when its input delivers the same rows in the same order and every
     * read window function and its partition keys are stable.
     */
    private static int windowStability(WindowPlan window, boolean isParallelGroupByEnabled, IntHashSet readColumnIds, boolean isTemporalJoinAllowed, @Nullable ObjIntHashMap<LogicalPlan> memo) {
        final int inputStability = stability(window.getChild(), isParallelGroupByEnabled, readColumnIds, isTemporalJoinAllowed, memo);
        boolean isComputing = false;
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            if (readColumnIds == null || readColumnIds.contains(window.getFunctionColumnIds().getQuick(i))) {
                if (!isStable(window.getFunctions().getQuick(i)) || !areStable(window.getSpecs().getQuick(i).getPartitionBy())) {
                    return 0;
                }
                isComputing = true;
            }
        }
        return isComputing && inputStability != SEQUENCE_STABLE ? 0 : inputStability;
    }

    /**
     * Sets the range of {@code scratch} to bounds of the values other than NULL of the column at {@code columnIndex} of
     * the plan: zero to the {@link ScanPlan#getNativeTimestampUpperBound()} for the
     * designated timestamp of a table, which the writer stores in that range; the range an expression of a projection
     * or a grouping key that keeps the order of a column maps that column's range to, see {@link #mapOrderRange}; the
     * range of the timestamp a SAMPLE BY buckets, below which a calendar bucket may start, see
     * {@link MonotonicTimestampFunctionFactory#bucketLowerBound}, and which a FILL extends to its FROM and TO, see
     * {@link #extendToFillRange}; the range of the column a filter, a LIMIT, a sort, a DISTINCT, a LATEST BY, a window
     * or a join passes on and the union of both branches of a set operation; the range of a LONG for any other column.
     */
    private static void columnRange(LogicalPlan plan, int columnIndex, OrderRange scratch) {
        final Interval range = scratch.range;
        range.of(MIN_NON_NULL, Long.MAX_VALUE);
        while (columnIndex >= 0) {
            final OutputSchema output = plan.getOutput();
            final int columnId = output.getColumnId(columnIndex);
            final int type = output.getColumnType(columnIndex);
            LogicalPlan input = null;
            int inputColumnId = columnId;
            switch (plan) {
                case ScanPlan scan -> {
                    if (columnId == scan.getNativeTimestampColumnId() && type == scan.getNativeTimestampType()) {
                        range.of(0, scan.getNativeTimestampUpperBound());
                    }
                    return;
                }
                case ProjectPlan project -> {
                    final BoundExpression expression = project.getExpressions().getQuick(columnIndex);
                    if (expression.getDataType() == type) {
                        mapOrderRange(project.getChild(), expression, scratch);
                    }
                    return;
                }
                case SampleByPlan sampleBy when output.getTimestampColumnId() == columnId -> {
                    input = sampleBy.getChild();
                    inputColumnId = sampleBy.getTimestampColumnId();
                    final int inputIndex = input.getOutput().getColumnIndexById(inputColumnId);
                    if (inputIndex >= 0 && input.getOutput().getColumnType(inputIndex) == type) {
                        columnRange(input, inputIndex, scratch);
                        final long stride = sampleBy.getStride();
                        final char unit = sampleBy.getPeriodUnit();
                        // without an offset or FROM, the first bucket starts at the first timestamp
                        if (sampleBy.getOffset() != null || sampleBy.getFrom() != null) {
                            range.of(MonotonicTimestampFunctionFactory.bucketLowerBound(ColumnType.getTimestampDriver(type), range.getLo(), stride, unit), range.getHi());
                        }
                        if (sampleBy.getFillModes().size() > 0) {
                            extendToFillRange(range, type, sampleBy.getFrom(), sampleBy.getTo(), stride, unit);
                        }
                    }
                    return;
                }
                case GroupingPlan grouping -> {
                    final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
                    if (columnIndex < keys.size() && keys.getQuick(columnIndex).getDataType() == type) {
                        mapOrderRange(grouping.getChild(), keys.getQuick(columnIndex), scratch);
                    }
                    return;
                }
                case FillPlan fill -> {
                    input = fill.getChild();
                    final int inputIndex = input.getOutput().getColumnIndexById(columnId);
                    if (inputIndex >= 0 && input.getOutput().getColumnType(inputIndex) == type) {
                        columnRange(input, inputIndex, scratch);
                        extendToFillRange(range, type, fill.getFrom(), fill.getTo(), fill.getStride(), fill.getPeriodUnit());
                    }
                    return;
                }
                case SetOperationPlan operation -> {
                    final LogicalPlan left = operation.getLeft();
                    final LogicalPlan right = operation.getRight();
                    if (left.getOutput().getColumnType(columnIndex) == type && right.getOutput().getColumnType(columnIndex) == type) {
                        columnRange(right, columnIndex, scratch);
                        final long rightLo = range.getLo();
                        final long rightHi = range.getHi();
                        columnRange(left, columnIndex, scratch);
                        range.of(Math.min(range.getLo(), rightLo), Math.max(range.getHi(), rightHi));
                    }
                    return;
                }
                default -> input = passingInput(plan, columnId);
            }
            if (input == null) {
                return;
            }
            columnIndex = input.getOutput().getColumnIndexById(inputColumnId);
            if (columnIndex >= 0 && input.getOutput().getColumnType(columnIndex) != type) {
                return;
            }
            plan = input;
        }
    }

    /**
     * The value of {@code bound}, the FROM or TO of a SAMPLE BY, in the unit of {@code driver};
     * {@link Numbers#LONG_NULL} for one that only execution knows or that converts to no timestamp.
     */
    private static long constantBound(BoundExpression bound, TimestampDriver driver) {
        if (!(bound instanceof ConstantExpression constant)) {
            return Numbers.LONG_NULL;
        }
        final int type = ColumnType.getTimestampType(constant.getDataType());
        if (type == ColumnType.UNDEFINED) {
            return Numbers.LONG_NULL;
        }
        try {
            return driver.from(constant.getTimestamp(), type);
        } catch (ImplicitCastException e) {
            return Numbers.LONG_NULL;
        }
    }

    /**
     * Extends {@code range}, bounds of the buckets of a SAMPLE BY that hold rows, to bounds of the buckets its FILL
     * emits: from the bucket of {@code from} up to {@code to}, each null when the clause states none. A bound that
     * only execution knows leaves that end of the range open.
     */
    private static void extendToFillRange(
            Interval range, int type, @Nullable BoundExpression from, @Nullable BoundExpression to, long stride, char unit
    ) {
        final TimestampDriver driver = ColumnType.getTimestampDriver(type);
        long lo = range.getLo();
        long hi = range.getHi();
        if (from != null) {
            final long value = constantBound(from, driver);
            lo = value == Numbers.LONG_NULL ? MIN_NON_NULL : Math.min(lo, MonotonicTimestampFunctionFactory.bucketLowerBound(driver, value, stride, unit));
        }
        if (to != null) {
            // buckets stop at TO, which an offset or a time zone moves by less than two days
            final long value = constantBound(to, driver);
            hi = value == Numbers.LONG_NULL ? Long.MAX_VALUE : Math.max(hi, Numbers.saturatedAddNonNegative(driver.fromDays(2), value));
        }
        range.of(lo, hi);
    }

    /**
     * Maps the range of the column of {@code input} whose order the expression keeps, see {@link #columnRange},
     * through the calls over it, each as its factory declares, see
     * {@link MonotonicTimestampFunctionFactory#mapTimestampRange}, into the range of {@code scratch}, and returns
     * whether every call keeps the order of its argument over the range that argument takes. A chain of calls each of
     * which keeps that order may still wrap around at the bounds of a LONG, which only this range rules out. False,
     * with the range of a LONG, for an expression that keeps the order of no column of {@code input}.
     */
    private static boolean mapOrderRange(LogicalPlan input, BoundExpression expression, OrderRange scratch) {
        if (expression instanceof FunctionExpression call && call.getOrderArgumentIndex() >= 0) {
            if (mapOrderRange(input, call.argumentAt(call.getOrderArgumentIndex()), scratch)
                    && (call.isOrderIdentity() || MonotonicTimestampFunctionFactory.mapsTimestampRange(call, scratch.arguments, scratch.range))) {
                return true;
            }
        } else if (expression instanceof ColumnExpression column) {
            final OutputSchema output = input.getOutput();
            final int index = output.getColumnIndexById(column.getColumnId());
            if (index >= 0 && column.getDataType() == output.getColumnType(index)) {
                columnRange(input, index, scratch);
                return true;
            }
        }
        scratch.range.of(MIN_NON_NULL, Long.MAX_VALUE);
        return false;
    }

    /**
     * The scratch state of an order proof, see {@link #mapOrderRange}, one per fiber that compiles.
     */
    private static final class OrderRange {
        private final MonotonicTimestampFunctionFactory.ConstantArguments arguments = new MonotonicTimestampFunctionFactory.ConstantArguments();
        private final Interval range = new Interval();
    }

    /**
     * Stops the walk of a plan at a node whose second evaluation may yield other rows, see {@link #isRewindStable}
     * and, over one open cursor, {@link #isStableAcrossRewinds}.
     */
    private static final class UnstableReads implements PlanExpressionVisitor, PlanVisitor {
        private final boolean isOneCursor;
        private boolean isUnstable;

        private UnstableReads(boolean isOneCursor) {
            this.isOneCursor = isOneCursor;
        }

        @Override
        public TreeWalk visit(LogicalPlan plan) {
            isUnstable = plan instanceof FunctionSourcePlan source
                    && !(isOneCursor ? source.isStableAcrossRewinds() : source.isDeterministic());
            plan.visitReads(this);
            return isUnstable ? TreeWalk.STOP : TreeWalk.CONTINUE;
        }

        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            isUnstable |= isUnstableWithinExecution(expression);
            return expression;
        }
    }
}
