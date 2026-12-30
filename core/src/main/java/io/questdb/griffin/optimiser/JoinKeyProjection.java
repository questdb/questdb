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
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinDependency;
import io.questdb.griffin.plan.logical.JoinEquality;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.ObjList;

/**
 * Computes the sides of an equality between two inputs of a join, as {@code a.x * 2 = b.y}, as columns of those inputs,
 * for the batch engine, so that the join looks its rows up by a key instead of testing every pair of rows. It runs
 * before the joins are ordered, as the order follows the keys.
 * <p>
 * A side qualifies when it reads one input alone, which can compute it, see {@link KeyColumns#hasColumn}, and the keys
 * of the two sides match exactly where {@code =} holds, see {@link KeyColumns#keyType}.
 */
final class JoinKeyProjection implements OptimiserPass {
    private static final int MANY_SOURCES = -2;
    private static final int NO_SOURCE = KeyColumns.NO_SOURCE;
    private final OptimiserContext context;
    private final PlanRewriter joins = this::keyJoin;
    private final KeyColumns keyColumns;
    private final PlanNodePools planNodes;
    private boolean isObservedKept;
    private JoinPlan join;
    // the columns and the inputs of the last equality that resolve() accepted
    private int leftId;
    private int leftSource;
    private int readSource;
    private final ExpressionVisitor sourceReads = expression -> switch (expression) {
        case ColumnExpression column -> {
            final int source = LogicalPlans.joinColumnSource(join, column.getColumnId());
            readSource = readSource == NO_SOURCE || readSource == source ? source : MANY_SOURCES;
            yield readSource == source ? TreeWalk.CONTINUE : TreeWalk.STOP;
        }
        case CursorExpression _, OuterColumnExpression _ -> {
            readSource = MANY_SOURCES;
            yield TreeWalk.STOP;
        }
        case BindVariableExpression _, ConstantExpression _, FunctionExpression _, TypeExpression _ ->
                TreeWalk.CONTINUE;
    };
    private int rightId;
    private int rightSource;
    // the outer, SEMI or ANTI input whose ON clause states the equality, NO_SOURCE for one that filters the joined rows
    private int step;
    private final ConjunctTest unkeyedConjuncts = conjunct -> !keyStep(conjunct);

    JoinKeyProjection(
            OptimiserContext context,
            PlanNodePools planNodes,
            KeyColumns keyColumns
    ) {
        this.context = context;
        this.planNodes = planNodes;
        this.keyColumns = keyColumns;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return context.isBatch() ? plan.rewriteBottomUp(joins) : plan;
    }

    @Override
    public void clear() {
        isObservedKept = false;
        join = null;
        keyColumns.clear();
    }

    @Override
    public String getName() {
        return "join key projection";
    }

    @Override
    public PlanStage getRequiredStage() {
        return PlanStage.BOUND;
    }

    /**
     * Has the later one of the two inputs of the equality wait for the other one and key on it. Returns the key, which
     * the caller gives its owners.
     */
    private JoinEquality addKey(int position) {
        final OutputSchema output = join.getOutput();
        final JoinEquality key = planNodes.joinEqualities.next().of(
                leftSource, leftId, context.joinedName(output, leftId), position,
                rightSource, rightId, context.joinedName(output, rightId), position
        );
        if (leftSource > rightSource) {
            key.reverse();
        }
        final ObjList<JoinDependency> dependencies = join.getGraph().getDependencies();
        final int slave = key.getRightSource();
        while (dependencies.size() <= slave) {
            dependencies.add(null);
        }
        JoinDependency dependency = dependencies.getQuick(slave);
        if (dependency == null) {
            dependency = planNodes.joinDependencies.next().of(slave);
            dependencies.setQuick(slave, dependency);
        }
        dependency.getKeys().add(key);
        dependency.getParents().add(key.getLeftSource());
        return key;
    }

    /**
     * Keys the inputs on the conjuncts that filter the joined rows. In a join with an outer, temporal or filtering step
     * the equality of the columns replaces the conjunct instead, and {@link FilterPushdown} keys a step on it where the
     * steps allow it.
     */
    private void keyFilters(JoinGraph graph) throws SqlException {
        final boolean hasBarriers = LogicalPlans.hasBarrierInput(join);
        final ObjList<BoundExpression> filters = graph.getResiduals();
        step = NO_SOURCE;
        boolean isKeyed = false;
        for (int i = 0, n = filters.size(); i < n; i++) {
            final BoundExpression filter = filters.getQuick(i);
            if (SqlExecutionRequirements.isObserved(filter)) {
                break;
            }
            if (!resolve(filter)) {
                continue;
            }
            if (hasBarriers) {
                filters.setQuick(i, context.bindEquality(leftId, rightId, join.getOutput(), filter.getPosition()));
                continue;
            }
            final JoinEquality key = addKey(filter.getPosition());
            for (int k = 0, count = graph.getResidualOwnerCount(i); k < count; k++) {
                key.getOwners().add(graph.getResidualOwner(i, k));
            }
            filters.setQuick(i, null);
            isKeyed = true;
        }
        if (isKeyed) {
            graph.removeNullResiduals();
        }
    }

    private LogicalPlan keyJoin(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof JoinPlan joinPlan) || joinPlan.getGraph() == null) {
            return plan;
        }
        join = joinPlan;
        final int columnCount = join.getOutput().getColumnCount();
        final ObjList<JoinInput> inputs = join.getInputs();
        final JoinGraph graph = join.getGraph();
        keyFilters(graph);
        for (step = 1; step < inputs.size(); step++) {
            final JoinInput input = inputs.getQuick(step);
            final JoinDependency dependency = graph.getDependencies().size() > step ? graph.getDependencies().getQuick(step) : null;
            // an outer step that keys on what a later INNER step implies has its whole ON clause in the residual
            if ((input.getJoinType().isOuter() || input.getJoinType().isFiltering()) && (dependency == null || !dependency.hasImpliedKeys())) {
                isObservedKept = false;
                input.setOnResidual(context.getRewriter().retainConjuncts(input.getOnResidual(), unkeyedConjuncts));
            }
        }
        clear();
        return context.withoutAddedColumns(plan, columnCount);
    }

    /**
     * Keys the input {@link #step} on the conjunct of its ON clause, and returns whether it does.
     */
    private boolean keyStep(BoundExpression conjunct) throws SqlException {
        if (isObservedKept) {
            return false;
        }
        if (SqlExecutionRequirements.isObserved(conjunct)) {
            isObservedKept = true;
            return false;
        }
        if (!resolve(conjunct)) {
            return false;
        }
        addKey(conjunct.getPosition()).getOwners().add(step);
        return true;
    }

    /**
     * Whether the conjunct equates values of two inputs, for {@link #step} one of its own and one of an input before it,
     * that columns of the inputs hold or may hold, which they then compute. The binder made the comparisons of two columns
     * keys already.
     */
    private boolean resolve(BoundExpression conjunct) throws SqlException {
        if (!KeyColumns.isEquality(conjunct)) {
            return false;
        }
        final FunctionExpression call = (FunctionExpression) conjunct;
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        leftSource = sourceOf(left);
        rightSource = sourceOf(right);
        if (leftSource < 0 || rightSource < 0 || leftSource == rightSource || step != NO_SOURCE && Math.max(leftSource, rightSource) != step) {
            return false;
        }
        if (step != NO_SOURCE && join.getInputs().getQuick(step).getJoinType().isFiltering()
                && KeyColumns.isPlainColumn(left) && KeyColumns.isPlainColumn(right)
                && KeyColumns.isFloatPair(left.getDataType(), right.getDataType())) {
            if (!keyColumns.hasNormalizedFloatColumn(join, leftSource, step)
                    || !keyColumns.hasNormalizedFloatColumn(join, rightSource, step)) {
                return false;
            }
            leftId = keyColumns.normalizedFloatColumnOf(join, join.getInputs().getQuick(leftSource), left, left.getDataType());
            rightId = keyColumns.normalizedFloatColumnOf(join, join.getInputs().getQuick(rightSource), right, right.getDataType());
            return true;
        }
        final int leftType = KeyColumns.keyType(left.getDataType(), right.getDataType());
        final int rightType = KeyColumns.keyType(right.getDataType(), left.getDataType());
        if (leftType < 0 || KeyColumns.isPlainColumn(left) && KeyColumns.isPlainColumn(right)
                || !keyColumns.hasColumn(join, leftSource, left, leftType, step) || !keyColumns.hasColumn(join, rightSource, right, rightType, step)) {
            return false;
        }
        leftId = keyColumns.columnOf(join, join.getInputs().getQuick(leftSource), left, leftType);
        rightId = keyColumns.columnOf(join, join.getInputs().getQuick(rightSource), right, rightType);
        return true;
    }

    /**
     * The one input that the expression reads, {@link #NO_SOURCE} for none and {@link #MANY_SOURCES} for several, or for
     * a sub-query or a row outside of the join.
     */
    private int sourceOf(BoundExpression expression) {
        readSource = NO_SOURCE;
        expression.walk(sourceReads);
        return readSource;
    }
}
