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
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;

/**
 * Orders every join binding left a {@link JoinGraph} for and places the graph's filter conjuncts on the ordered steps.
 * Inner and cross joins commute, but a join that designates its first input's timestamp keeps that input first while
 * any part of the query requires the designated timestamp of the join's rows, and so their order: a statement that
 * stores the designated timestamp, or a node that reads it or depends on its order along a path of nodes that pass the
 * requirement on, see {@link #isInputTimestampRequired}. A node the rule does not name, including any that a later
 * change adds, requires it. A join that leads with another input designates no timestamp, and neither does a node on
 * the path that forwarded the join's.
 * A conjunct filters the step that joins the last input it reads, a conjunct that reads no input the last step. When
 * the join has an outer or temporal step, an ON conjunct filters its own step when it reads no input and otherwise no
 * earlier than its own step unless it reads one input and an ASOF, LT or SPLICE step anchors it, and a WHERE conjunct
 * filters no earlier than the last RIGHT or FULL step after it. The graph's constant conjuncts read no input and follow
 * the same rule, except that a false ON conjunct filters the last step before the next RIGHT, FULL or SPLICE step; a
 * true one drops out and a false one replaces the step's filter as a literal. A conjunct of the first step filters its
 * input.
 * An INNER or CROSS step joins after an earlier LEFT step only when its ON clause keys on the LEFT step's input; a
 * residual conjunct reading that input orders neither step, as a WHERE conjunct reading both does not. That is sound:
 * the ON clause filters the inner join of the rows before the step, a filter that commutes with a LEFT step whose
 * columns it does not read, and binding still joins every later RIGHT, FULL or SPLICE step after the step. A conjunct
 * that reads the LEFT input then filters the LEFT step, the one that joins the last input it reads, as that step's
 * post-join filter: it filters the joined rows, NULL-extended ones included, and never becomes part of the LEFT step's
 * ON clause, which would NULL-extend the rows it drops instead.
 */
final class JoinOrdering implements OptimiserPass {
    private final ColumnReads columnReads;
    private final OptimiserContext context;
    private final ObjectPool<FilterPlan> filters;
    private final ObjList<ConstantExpression> inAllCarriers = new ObjList<>();
    private final ObjList<BoundExpression> placed;
    private final IntHashSet readColumnIds = new IntHashSet();
    private final JoinOrderSolver solver;
    /**
     * The number of dependent join inputs, LATERAL bodies that decorrelation rewrites, around the plan being ordered.
     */
    private int dependentDepth;
    private int lastPosition;
    private JoinPlan readJoin;
    private final ExpressionVisitor orderedInputReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            final JoinPlan join = this.readJoin;
            final int source = LogicalPlans.joinColumnSource(join, column.getColumnId());
            this.lastPosition = Math.max(this.lastPosition, join.getOrderedInputs().indexOf(join.getInputs().getQuick(source)));
        }
        return TreeWalk.CONTINUE;
    };

    JoinOrdering(
            OptimiserContext context,
            ColumnReads columnReads,
            ObjectPool<FilterPlan> filters,
            JoinOrderSolver solver,
            ObjList<BoundExpression> placed
    ) {
        this.context = context;
        this.columnReads = columnReads;
        this.filters = filters;
        this.solver = solver;
        this.placed = placed;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        columnReads.of(plan, readColumnIds);
        orderJoins(plan, context.isTimestampRequired());
        return plan;
    }

    @Override
    public void clear() {
        solver.clear();
        columnReads.clear();
        inAllCarriers.clear();
        readColumnIds.clear();
        readJoin = null;
        dependentDepth = 0;
    }

    @Override
    public String getName() {
        return "join order";
    }

    @Override
    public PlanStage getProducedStage() {
        return PlanStage.JOINS_ORDERED;
    }

    @Override
    public PlanStage getRequiredStage() {
        return PlanStage.BOUND;
    }

    /**
     * The ordered step of the join whose rows the conjunct of the graph at {@code residual} filters, see the class
     * comment, 0 for the first input's; {@code hasBarriers} says whether the join has an outer or temporal step. The
     * steps filter their rows with the conjuncts they take in the order of the graph.
     */
    int residualTarget(JoinPlan join, JoinGraph graph, int residual, boolean hasBarriers) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int last = ordered.size() - 1;
        final BoundExpression conjunct = graph.getResiduals().getQuick(residual);
        int target = lastOrderedInput(conjunct, join);
        if (target < 0) {
            return inputFreeTarget(hasBarriers, originPosition(graph, residual, join), last);
        }
        if (hasBarriers) {
            final int origin = originPosition(graph, residual, join);
            if (origin >= 0) {
                if (!isTemporalAnchor(ordered, target, origin) || !LogicalPlans.hasSingleColumnSource(conjunct, join)) {
                    target = Math.max(target, origin);
                }
            } else {
                for (int k = target + 1; k <= last; k++) {
                    if (ordered.getQuick(k).getJoinType().isMasterNulling()) {
                        target = k;
                    }
                }
            }
        }
        return target;
    }

    /**
     * The ordered step that a constant conjunct filters, see {@link #inputFreeTarget}. A false one stated in the ON
     * clause of an inner step empties the rows of every step up to the next RIGHT, FULL or SPLICE step, and filters the
     * last of them.
     */
    private static int constantFilterTarget(ObjList<JoinInput> ordered, boolean hasBarriers, int originPosition, int last,
                                            BoundExpression constantFilter) {
        int target = inputFreeTarget(hasBarriers, originPosition, last);
        if (LogicalPlans.constantTruth(constantFilter) == 0) {
            while (target < last && !ordered.getQuick(target + 1).getJoinType().isMasterNulling()) {
                target++;
            }
        }
        return target;
    }

    /**
     * The ordered step that a conjunct reading no input filters: the step whose ON clause states it, at
     * {@code originPosition}, -1 for none, when the join has an outer or temporal step, otherwise the last step.
     */
    private static int inputFreeTarget(boolean hasBarriers, int originPosition, int last) {
        return hasBarriers && originPosition >= 0 ? originPosition : last;
    }

    /**
     * Whether an inner ON conjunct stated at {@code originPosition} filters the step at {@code target} instead: the
     * target precedes the origin, the origin step is INNER or CROSS, the target is an ASOF, LT or SPLICE step, and no
     * step between them nulls master rows.
     */
    private static boolean isTemporalAnchor(ObjList<JoinInput> ordered, int target, int originPosition) {
        if (target >= originPosition || ordered.getQuick(originPosition).getJoinType().isBarrier()
                || !ordered.getQuick(target).getJoinType().isTemporal()) {
            return false;
        }
        for (int i = target + 1; i < originPosition; i++) {
            if (ordered.getQuick(i).getJoinType().isMasterNulling()) {
                return false;
            }
        }
        return true;
    }

    /**
     * The ordered position of the input, -1 for none.
     */
    private static int orderedPosition(JoinPlan join, int input) {
        return input < 0 ? -1 : join.getOrderedInputs().indexOf(join.getInputs().getQuick(input));
    }

    /**
     * The ordered step whose ON clause states a conjunct that one or more clauses state: none, -1, when WHERE does,
     * otherwise the step the order joins last.
     */
    private static int originPosition(JoinGraph graph, int residual, JoinPlan join) {
        int position = -1;
        for (int i = 0, n = graph.getResidualOwnerCount(residual); i < n; i++) {
            final int owner = graph.getResidualOwner(residual, i);
            if (owner < 0) {
                return -1;
            }
            position = Math.max(position, orderedPosition(join, owner));
        }
        return position;
    }

    private boolean hasReadTimestampAggregate(AggregatePlan aggregate) {
        final int keyCount = aggregate.getGroupingExpressions().size();
        for (int i = 0, n = aggregate.getAggregates().size(); i < n; i++) {
            if (columnReads.isRead(aggregate.getOutput().getColumnId(keyCount + i))
                    && LogicalPlans.isTimestampAggregate(aggregate.getAggregates().getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private boolean hasReadTimestampWindow(WindowPlan window) {
        for (int i = 0, n = window.getFunctionColumnIds().size(); i < n; i++) {
            if (columnReads.isRead(window.getFunctionColumnIds().getQuick(i))
                    && ((window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0
                    || window.getSpecs().getQuick(i).isSubsampleKeepFlag())) {
                return true;
            }
        }
        return false;
    }

    private int inAllConstantTarget(
            JoinPlan join,
            JoinGraph graph,
            int constantIndex,
            boolean hasBarriers,
            ConstantExpression constant,
            int defaultTarget
    ) {
        final IntList foldedColumns = constant.getInAllFoldedColumns();
        if (foldedColumns == null || foldedColumns.size() == 0) {
            return defaultTarget;
        }
        int target = -1;
        for (int i = 0, n = foldedColumns.size(); i < n; i++) {
            final int source = LogicalPlans.findJoinColumnSource(join, foldedColumns.getQuick(i));
            if (source >= 0) {
                target = Math.max(target, orderedPosition(join, source));
            }
        }
        if (target < 0) {
            return defaultTarget;
        }
        if (hasBarriers) {
            final ObjList<JoinInput> ordered = join.getOrderedInputs();
            final int origin = orderedPosition(join, graph.getConstantFilterOrigin(constantIndex));
            if (origin >= 0 && !isTemporalAnchor(ordered, target, origin)) {
                target = Math.max(target, origin);
            }
        }
        return Math.min(target, defaultTarget);
    }

    /**
     * True when the plan requires the designated timestamp of its input at {@code inputIndex}, an index of a join's
     * {@link LogicalPlans#orderedSteps}, given whether its own consumer requires the plan's: {@code isTimestampRequired}.
     * A node requires it only through the columns the query reads from it, see {@link ColumnReads}: column pruning
     * removes the computations of every other column. A sort orders the rows itself, so it requires nothing of its
     * input, and an aggregate requires it only for a read aggregate function that reads the designated timestamp or
     * requires its ascending order. A filter, a LIMIT, a DISTINCT, a projection and a window pass the requirement on;
     * a projection that declares a designated timestamp requires it, and so does a window with a read function whose
     * factory relies on the designated timestamp or that keeps SUBSAMPLE rows. A set operation passes it on to its left
     * input and to each branch of a UNION, while EXCEPT and INTERSECT read their right input as a set. A join passes it
     * on to its first input and requires it of the inputs whose timestamp a temporal step reads. Any other node requires
     * it. Every other dependence on row order, such as an order-sensitive aggregate or a window over its input order,
     * reads the rows in the order the join chooses.
     */
    private boolean isInputTimestampRequired(LogicalPlan plan, int inputIndex, boolean isTimestampRequired) {
        return switch (plan) {
            case SortPlan _ -> false;
            case AggregatePlan aggregate -> hasReadTimestampAggregate(aggregate);
            case FilterPlan _, LimitPlan _, DistinctPlan _ -> isTimestampRequired;
            case ProjectPlan project -> isTimestampRequired || project.hasTimestampDeclaration();
            case WindowPlan window -> isTimestampRequired || hasReadTimestampWindow(window);
            case SetOperationPlan operation ->
                    isTimestampRequired && (inputIndex == 0 || operation.getOperation().isUnion());
            case JoinPlan join ->
                    inputIndex == 0 && isTimestampRequired || LogicalPlans.consumesInputTimestamp(join, inputIndex);
            default -> true;
        };
    }

    private int lastOrderedInput(BoundExpression expression, JoinPlan join) {
        readJoin = join;
        lastPosition = -1;
        expression.walk(orderedInputReads);
        readJoin = null;
        return lastPosition;
    }

    /**
     * Orders the joins under the input at {@code inputIndex} of the plan, whose consumer requires the plan's designated
     * timestamp when {@code isTimestampRequired}. Once the input designates no timestamp, the plan stops designating the
     * one it forwarded.
     */
    private void orderInputJoins(LogicalPlan plan, int inputIndex, LogicalPlan input, boolean isTimestampRequired) throws SqlException {
        final boolean isForwarded = LogicalPlans.isTimestampForwarded(plan, inputIndex, input.getOutput().getTimestampColumnId());
        orderJoins(input, isInputTimestampRequired(plan, inputIndex, isTimestampRequired));
        if (isForwarded && input.getOutput().getTimestampIndex() < 0) {
            plan.getOutput().setTimestampIndex(-1);
        }
    }

    /**
     * Orders every join under and at the plan, whose consumer requires its designated timestamp when
     * {@code isTimestampRequired}.
     */
    private void orderJoins(LogicalPlan plan, boolean isTimestampRequired) throws SqlException {
        columnReads.retainOutputs(plan);
        columnReads.collectInputReads(plan);
        if (plan instanceof JoinPlan join) {
            final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
            boolean hasDependentStep = false;
            for (int i = 0, n = steps.size(); i < n; i++) {
                final JoinInput step = steps.getQuick(i);
                final LogicalPlan input = step.getInput();
                if (input != null) {
                    final int dependentDepth = this.dependentDepth;
                    if (step.isDependent()) {
                        hasDependentStep = true;
                        this.dependentDepth++;
                    }
                    try {
                        orderInputJoins(join, i, input, isTimestampRequired);
                    } finally {
                        this.dependentDepth = dependentDepth;
                    }
                }
            }
            if (join.getGraph() != null) {
                solver.order(join, isTimestampRequired, readColumnIds, hasDependentStep || dependentDepth > 0);
                place(join, join.getGraph());
                join.setGraph(null);
            }
            return;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            orderInputJoins(plan, i, plan.inputAt(i), isTimestampRequired);
        }
    }

    private void place(JoinPlan join, JoinGraph graph) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int last = ordered.size() - 1;
        final boolean hasBarriers = LogicalPlans.hasBarrierInput(join);
        placed.clear();
        placed.setPos(ordered.size());
        final ObjList<BoundExpression> residuals = graph.getResiduals();
        for (int i = 0, n = residuals.size(); i < n; i++) {
            final BoundExpression residual = residuals.getQuick(i);
            final int target = residualTarget(join, graph, i, hasBarriers);
            placed.setQuick(target, context.getRewriter().combineConjunction(placed.getQuick(target), residual, residual.getPosition()));
        }
        final ObjList<BoundExpression> constantFilters = graph.getConstantFilters();
        inAllCarriers.clear();
        inAllCarriers.setPos(ordered.size());
        try {
            for (int i = 0, n = constantFilters.size(); i < n; i++) {
                final BoundExpression constantFilter = constantFilters.getQuick(i);
                final int target = constantFilterTarget(ordered, hasBarriers, orderedPosition(join, graph.getConstantFilterOrigin(i)), last, constantFilter);
                if (constantFilter instanceof ConstantExpression constant && constant.hasInAllFoldedColumns()) {
                    final int inAllTarget = inAllConstantTarget(join, graph, i, hasBarriers, constant, target);
                    final boolean isPureCarrier = constant.getLongValue() != 0
                            && constant.getAdministrativeFact() == null
                            && !constant.hasFoldedSubqueries();
                    if (inAllTarget < target || isPureCarrier) {
                        final int carrierSlot = Math.min(inAllTarget, target);
                        ConstantExpression carrier = inAllCarriers.getQuick(carrierSlot);
                        if (carrier == null) {
                            carrier = context.getRewriter().newInAllCarrier(constant);
                            inAllCarriers.setQuick(carrierSlot, carrier);
                        } else {
                            carrier.copyInAllFoldedColumnsFrom(constant);
                        }
                        if (isPureCarrier) {
                            continue;
                        }
                    }
                }
                placed.setQuick(target, context.getRewriter().combineConstantFilter(placed.getQuick(target), constantFilter, constantFilter.getPosition()));
            }
            for (int i = 0; i <= last; i++) {
                final ConstantExpression carrier = inAllCarriers.getQuick(i);
                if (carrier != null) {
                    placed.setQuick(i, context.getRewriter().combineConstantFilter(placed.getQuick(i), carrier, carrier.getPosition()));
                }
                final JoinInput input = ordered.getQuick(i);
                if (input.isKeyed()
                        && input.getOnResidual() instanceof ConstantExpression constant
                        && constant.isInAllFolded()
                        && constant.getLongValue() != 0
                        && constant.getAdministrativeFact() == null
                        && !constant.hasFoldedSubqueries()
                        && !constant.hasInAllFoldedColumns()) {
                    input.setOnResidual(null);
                }
                final BoundExpression predicate = placed.getQuick(i);
                if (predicate != null) {
                    if (i == 0) {
                        final FilterPlan filter = filters.next().of(input.getInput(), predicate, predicate.getPosition());
                        input.setInput(filter);
                    } else {
                        input.setPostJoinFilter(predicate);
                    }
                }
            }
        } finally {
            inAllCarriers.clear();
        }
    }
}
