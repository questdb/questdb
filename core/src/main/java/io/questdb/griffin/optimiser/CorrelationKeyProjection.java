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
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Computes the sides of an equality between a value of a correlated sub-query, or of a LATERAL one, and a value of the
 * row outside, as {@code EXISTS (SELECT 1 FROM b WHERE b.y = a.x + 1)}, as columns of the input below the condition and
 * of the input outside, for the batch engine. {@link Decorrelation} joins a sub-query on a column that equals one of the
 * row outside; for any other condition it first joins the sub-query with the distinct values outside. See
 * {@link KeyColumns} for the sides that qualify. A side that reads several inputs outside, or one whose value of a
 * NULL-extended row the input does not hold, is a column over the join of the inputs up to the last one it takes.
 */
final class CorrelationKeyProjection implements OptimiserPass {
    private static final int BODY = -2;
    private static final int MANY = -5;
    private static final int MIXED = -3;
    private static final int NONE = -4;
    private final IntIntHashMap columnIds = new IntIntHashMap();
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final OptimiserContext context;
    // those of the steps of a join that read values of several of its inputs, which filter the rows of the whole join
    private final ObjList<BoundExpression> joinedEqualities = new ObjList<>();
    private final PlanRewriter joins = this::keyJoin;
    private final KeyColumns keyColumns;
    // the columns outside that the last side read
    private final IntList outerIds = new IntList();
    private final PlanNodePools planNodes;
    private final JoinRegrouping regrouping;
    // the rows the condition reads, the input of a filter or a join, and the projection over them that computes keys, null
    // for none
    private LogicalPlan body;
    private ProjectPlan bodyKeys;
    // whether a join step's conjunct can currently be lifted above the join into joinedEqualities
    private boolean canLift;
    // whether the filter rewrite replaced at least one conjunct
    private boolean hasRewritten;
    private boolean hasStepBarrier;
    // whether the condition is that of a filter, and whether lifting above the join is safe past later join steps
    private boolean isFilter;
    private boolean isOverBody;
    private JoinPlan join;
    // what a side reads: BODY, an input of the join, MANY of them, NONE, or MIXED for the body as well as the join
    private int source;
    private JoinInput step;
    private final PlanRewriter bodies = this::keyBody;
    private final PlanExpressionVisitor stepBarrierExpressions = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            if (!hasStepBarrier && isFallibleOrObserved(expression)) {
                hasStepBarrier = true;
            }
            return expression;
        }
    };
    private final PlanVisitor stepBarrierPlans = plan -> {
        plan.visitReads(stepBarrierExpressions);
        return hasStepBarrier ? TreeWalk.STOP : TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor sideReads = expression -> switch (expression) {
        case ColumnExpression _ -> read(BODY);
        case OuterColumnExpression outer -> {
            final int input = LogicalPlans.findJoinColumnSource(join, outer.getColumnId());
            columnIds.put(outer.getColumnId(), outer.getColumnId());
            outerIds.add(outer.getColumnId());
            yield read(input > -1 ? input : MIXED);
        }
        case CursorExpression _ -> read(MIXED);
        case BindVariableExpression _, ConstantExpression _, FunctionExpression _, TypeExpression _ ->
                TreeWalk.CONTINUE;
    };

    CorrelationKeyProjection(OptimiserContext context, PlanNodePools planNodes, JoinRegrouping regrouping, KeyColumns keyColumns) {
        this.context = context;
        this.planNodes = planNodes;
        this.regrouping = regrouping;
        this.keyColumns = keyColumns;
    }

    /**
     * The one input of the join whose columns the expression reads, -1 for several.
     */
    private static int columnSource(JoinPlan join, BoundExpression expression) {
        for (int i = 0, n = join.getInputs().size(); i < n; i++) {
            if (LogicalPlans.readsOnly(expression, join.getInputs().getQuick(i).getSourceOutput())) {
                return i;
            }
        }
        return -1;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return context.isBatch() ? plan.rewriteBottomUp(joins) : plan;
    }

    @Override
    public void clear() {
        body = null;
        bodyKeys = null;
        canLift = false;
        columnIds.clear();
        conjuncts.clear();
        hasRewritten = false;
        hasStepBarrier = false;
        join = null;
        joinedEqualities.clear();
        keyColumns.clear();
        outerIds.clear();
        step = null;
    }

    @Override
    public String getName() {
        return "correlation key projection";
    }

    @Override
    public PlanStage getRequiredStage() {
        return PlanStage.JOINS_ORDERED;
    }

    /**
     * The column that holds {@code side + 0.0} / {@code + 0.0f} in the rows the condition reads.
     */
    private int bodyNormalizedFloatColumnOf(BoundExpression side, int type) throws SqlException {
        if (side instanceof ColumnExpression col && context.isNormalizedFloatKey(col.getColumnId())
                && KeyColumns.isColumn(side, body.getOutput(), type)) {
            return col.getColumnId();
        }
        if (hasStepNormalizedFloatColumn(side)) {
            final JoinPlan joined = (JoinPlan) body;
            return keyColumns.normalizedFloatColumnOf(joined, joined.getInputs().getQuick(columnSource(joined, side)), side, type);
        }
        if (bodyKeys == null) {
            bodyKeys = context.firstColumns(body, body.getOutput().getColumnCount());
        }
        return keyColumns.projectNormalizedFloat(bodyKeys, side, type);
    }

    private boolean hasNormalizedBodyFloatColumn(BoundExpression side) {
        return hasStepNormalizedFloatColumn(side) || (isFilter ? isOverBody : canLift);
    }

    private boolean hasStepNormalizedFloatColumn(BoundExpression side) {
        if (!(body instanceof JoinPlan joined) || isFilter && bodyKeys != null) {
            return false;
        }
        final int input = columnSource(joined, side);
        return input > -1 && keyColumns.hasNormalizedFloatColumn(joined, input, KeyColumns.NO_SOURCE);
    }

    /**
     * The column that holds the side as {@code type} in the rows the condition reads.
     */
    private int bodyColumnOf(BoundExpression side, int type) throws SqlException {
        if (KeyColumns.isColumn(side, body.getOutput(), type)) {
            return ((ColumnExpression) side).getColumnId();
        }
        if (hasStepColumn(side, type)) {
            final JoinPlan joined = (JoinPlan) body;
            return keyColumns.columnOf(joined, joined.getInputs().getQuick(columnSource(joined, side)), side, type);
        }
        if (bodyKeys == null) {
            bodyKeys = context.firstColumns(body, body.getOutput().getColumnCount());
        }
        return keyColumns.project(bodyKeys, side, type);
    }

    /**
     * The first {@code columnCount} columns of the rows of the body that the predicate, which may read keys, keeps.
     */
    private LogicalPlan filtered(BoundExpression predicate, int columnCount, int position) {
        return context.withoutAddedColumns(planNodes.filters.next().of(bodyKeys == null ? body : bodyKeys, predicate, position), columnCount);
    }

    /**
     * Whether the rows the condition reads hold the side as {@code type} or can compute it.
     */
    private boolean hasBodyColumn(BoundExpression side, int type) {
        if (KeyColumns.isColumn(side, body.getOutput(), type)) {
            return true;
        }
        return hasStepColumn(side, type) || (isFilter ? isOverBody : canLift) && KeyColumns.isComputable(side);
    }

    /**
     * Whether the body is a join one input of which holds the side as {@code type} or can compute it. The projection over
     * a filter's body does not pass columns on that the body gets after it.
     */
    private boolean hasStepColumn(BoundExpression side, int type) {
        if (!(body instanceof JoinPlan joined) || isFilter && bodyKeys != null) {
            return false;
        }
        final int input = columnSource(joined, side);
        return input > -1 && keyColumns.hasColumn(joined, input, side, type, KeyColumns.NO_SOURCE);
    }

    /**
     * Rewrites {@code conjunct} if it equates a value of the body's rows with one of the row outside that columns hold
     * or may hold. Returns the replacement equality when it stays in place, {@code null} when it is lifted into
     * {@link #joinedEqualities}, or {@code conjunct} unchanged when it does not qualify.
     */
    private @Nullable BoundExpression keyConjunct(BoundExpression conjunct) throws SqlException {
        if (!KeyColumns.isEquality(conjunct)) {
            return conjunct;
        }
        final FunctionExpression call = (FunctionExpression) conjunct;
        final boolean isLeftInner = sourceOf(call.argumentAt(0)) == BODY;
        final BoundExpression inner = call.argumentAt(isLeftInner ? 0 : 1);
        final BoundExpression outer = call.argumentAt(isLeftInner ? 1 : 0);
        final boolean isPlainFloatPair = KeyColumns.isPlainColumn(inner)
                && outer instanceof OuterColumnExpression outerCol
                && KeyColumns.isFloatPair(inner.getDataType(), outer.getDataType())
                && !(context.isNormalizedFloatKey(((ColumnExpression) inner).getColumnId())
                && context.isNormalizedFloatKey(outerCol.getColumnId()));
        if (isPlainFloatPair) {
            final int floatType = inner.getDataType();
            if (sourceOf(inner) != BODY || !hasNormalizedBodyFloatColumn(inner)) {
                return conjunct;
            }
            columnIds.clear();
            outerIds.clear();
            final int outerSource = sourceOf(outer);
            if (outerSource < 0 && outerSource != MANY) {
                return conjunct;
            }
            final BoundExpression value = context.getRewriter().remapColumns(outer, columnIds);
            final JoinInput input = outerSource > -1 && keyColumns.hasNormalizedFloatColumn(join, outerSource, join.getInputs().indexOf(step))
                    ? join.getInputs().getQuick(outerSource)
                    : nestInputs();
            if (input == null) {
                return conjunct;
            }
            final int outerId = keyColumns.normalizedFloatColumnOf(join, input, value, floatType);
            final OutputSchema outerOutput = input.getSourceOutput();
            final int outerColumnType = outerOutput.getColumnType(outerOutput.getColumnIndexById(outerId));
            final int position = conjunct.getPosition();
            final int innerId = bodyNormalizedFloatColumnOf(inner, floatType);
            final boolean isBodyColumn = body.getOutput().getColumnIndexById(innerId) > -1;
            final OutputSchema output = isBodyColumn ? body.getOutput() : bodyKeys.getOutput();
            final ColumnExpression innerColumn = context.columnAt(output, output.getColumnIndexById(innerId), position);
            final BoundExpression equality = context.bindCall("=", position,
                    innerColumn, planNodes.outerColumns.next().of(outerId, outerColumnType, position), output);
            if (isFilter || isBodyColumn) {
                hasRewritten = true;
                return equality;
            }
            assert canLift;
            joinedEqualities.add(equality);
            return null;
        }
        final int innerType = KeyColumns.keyType(inner.getDataType(), outer.getDataType());
        final int outerType = KeyColumns.keyType(outer.getDataType(), inner.getDataType());
        if (sourceOf(inner) != BODY || innerType < 0 || !hasBodyColumn(inner, innerType)) {
            return conjunct;
        }
        columnIds.clear();
        outerIds.clear();
        final int outerSource = sourceOf(outer);
        final boolean isOuterColumn = outer instanceof OuterColumnExpression && outer.getDataType() == outerType;
        if (outerSource < 0 && outerSource != MANY || isOuterColumn && KeyColumns.isColumn(inner, body.getOutput(), innerType)) {
            return conjunct;
        }
        final BoundExpression value = context.getRewriter().remapColumns(outer, columnIds);
        final JoinInput input = outerSource > -1 && keyColumns.hasColumn(join, outerSource, value, outerType, join.getInputs().indexOf(step))
                ? join.getInputs().getQuick(outerSource)
                : KeyColumns.isComputable(value) ? nestInputs() : null;
        if (input == null) {
            return conjunct;
        }
        final int outerId = keyColumns.columnOf(join, input, value, outerType);
        final OutputSchema outerOutput = input.getSourceOutput();
        final int outerColumnType = outerOutput.getColumnType(outerOutput.getColumnIndexById(outerId));
        final int position = conjunct.getPosition();
        final int innerId = bodyColumnOf(inner, innerType);
        final boolean isBodyColumn = body.getOutput().getColumnIndexById(innerId) > -1;
        final OutputSchema output = isBodyColumn ? body.getOutput() : bodyKeys.getOutput();
        final ColumnExpression innerColumn = context.columnAt(output, output.getColumnIndexById(innerId), position);
        final BoundExpression equality = context.bindCall(LogicalPlans.keyEqualityName(innerColumn.getDataType(), outerColumnType), position,
                innerColumn, planNodes.outerColumns.next().of(outerId, outerColumnType, position), output);
        if (isFilter || isBodyColumn) {
            hasRewritten = true;
            return equality;
        }
        assert canLift;
        joinedEqualities.add(equality);
        return null;
    }

    /**
     * Rewrites the condition of a filter, or those of the steps of a join.
     */
    private LogicalPlan keyBody(LogicalPlan plan) throws SqlException {
        bodyKeys = null;
        if (plan instanceof FilterPlan filter) {
            body = filter.getChild();
            isFilter = true;
            isOverBody = true;
            canLift = false;
            hasRewritten = false;
            final int columnCount = body.getOutput().getColumnCount();
            final BoundExpression predicate = rewriteFilterCondition(filter.getPredicate());
            return hasRewritten ? filtered(predicate, columnCount, filter.getPosition()) : filter;
        }
        if (plan instanceof JoinPlan joined) {
            body = joined;
            isFilter = false;
            joinedEqualities.clear();
            final int columnCount = joined.getOutput().getColumnCount();
            final ObjList<JoinInput> ordered = joined.getOrderedInputs();
            isOverBody = true;
            for (int i = ordered.size() - 1; i > 0; i--) {
                final JoinInput input = ordered.getQuick(i);
                final BoundExpression filter = input.getPostJoinFilter();
                if (filter != null) {
                    canLift = isOverBody;
                    final int liftedBase = joinedEqualities.size();
                    input.setPostJoinFilter(rewriteJoinCondition(filter));
                    reverseEqualities(liftedBase);
                }
                isOverBody &= canLiftPastStep(input);
            }
            return joinedEqualities.size() > 0
                    ? filtered(withEqualities(null, joinedEqualities), columnCount, joined.getPosition())
                    : context.withoutAddedColumns(joined, columnCount);
        }
        return plan;
    }

    private static boolean isFallibleOrObserved(@Nullable BoundExpression expression) {
        return expression != null && (Fallibility.mayFailOnColumnValue(expression) || SqlExecutionRequirements.isObserved(expression));
    }

    private boolean canLiftPastStep(JoinInput input) {
        if (input.getJoinType().isMasterNulling()
                || input.isDependent()
                || input.getUnnest() != null
                || isFallibleOrObserved(input.getOnResidual())
                || isFallibleOrObserved(input.getPostJoinFilter())) {
            return false;
        }
        final LogicalPlan stepInput = input.getInput();
        if (stepInput == null) {
            return true;
        }
        hasStepBarrier = false;
        stepInput.walkTopDown(stepBarrierPlans);
        return !hasStepBarrier;
    }

    private void reverseEqualities(int from) {
        for (int lo = from, hi = joinedEqualities.size() - 1; lo < hi; lo++, hi--) {
            final BoundExpression tmp = joinedEqualities.getQuick(lo);
            joinedEqualities.setQuick(lo, joinedEqualities.getQuick(hi));
            joinedEqualities.setQuick(hi, tmp);
        }
    }

    private @Nullable BoundExpression rewriteFilterCondition(@Nullable BoundExpression condition) throws SqlException {
        if (condition == null) {
            return null;
        }
        if (condition instanceof FunctionExpression call && call.isAnd()) {
            conjuncts.clear();
            try {
                LogicalPlans.collectConjuncts(call, conjuncts);
                boolean isChanged = false;
                for (int i = 0, n = conjuncts.size(); i < n; i++) {
                    final BoundExpression argument = conjuncts.getQuick(i);
                    final BoundExpression next = keyConjunct(argument);
                    conjuncts.setQuick(i, next);
                    isChanged |= next != argument;
                }
                return isChanged ? context.getRewriter().replaceConjuncts(call, conjuncts) : call;
            } finally {
                conjuncts.clear();
            }
        }
        return keyConjunct(condition);
    }

    /**
     * Rewrites a join step's post-join filter right-to-left so lifting a conjunct into {@link #joinedEqualities} is
     * disabled once any trailing conjunct in the same filter is fallible or observed; non-lifted equalities are
     * rewritten in place so original short-circuit AND order is preserved.
     */
    private @Nullable BoundExpression rewriteJoinCondition(BoundExpression condition) throws SqlException {
        if (condition instanceof FunctionExpression call && call.isAnd()) {
            conjuncts.clear();
            try {
                LogicalPlans.collectConjuncts(call, conjuncts);
                boolean isChanged = false;
                for (int i = conjuncts.size() - 1; i >= 0; i--) {
                    final BoundExpression argument = conjuncts.getQuick(i);
                    final BoundExpression next = keyConjunct(argument);
                    if (next != null && isFallibleOrObserved(next)) {
                        canLift = false;
                    }
                    conjuncts.setQuick(i, next);
                    isChanged |= next != argument;
                }
                return isChanged ? context.getRewriter().replaceConjuncts(call, conjuncts) : call;
            } finally {
                conjuncts.clear();
            }
        }
        final BoundExpression rewritten = keyConjunct(condition);
        if (rewritten != null && isFallibleOrObserved(rewritten)) {
            canLift = false;
        }
        return rewritten;
    }

    private LogicalPlan keyJoin(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof JoinPlan joinPlan) || !joinPlan.hasDependentStep()) {
            return plan;
        }
        join = joinPlan;
        final int columnCount = join.getOutput().getColumnCount();
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1; i < ordered.size(); i++) {
            step = ordered.getQuick(i);
            if (step.isDependent() && step.getInput() != null) {
                step.setInput(step.getInput().rewriteBottomUp(bodies));
                i = ordered.indexOf(step);
            }
        }
        clear();
        return context.withoutAddedColumns(plan, columnCount);
    }

    /**
     * Joins the inputs of the join on their own up to the last one that the columns {@link #outerIds} holds take, and
     * the rest of a group that a hint joins on its own with it, and returns the input that holds their rows; null when
     * one of them reads the rows before it, or is the one whose sub-query reads the columns.
     */
    private @Nullable JoinInput nestInputs() throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int stepOrder = ordered.indexOf(step);
        int last = 0;
        for (int i = 0, n = outerIds.size(); i < n; i++) {
            final JoinInput input = join.getInputs().getQuick(LogicalPlans.joinColumnSource(join, outerIds.getQuick(i)));
            last = Math.max(last, ordered.indexOf(input));
            for (int k = last + 1; k < stepOrder; k++) {
                if (LogicalPlans.isNullingStep(join, ordered.getQuick(k), input)) {
                    last = k;
                }
            }
        }
        final ObjList<JoinInput> groups = join.getNestedGroups();
        for (int i = 0, n = groups.size(); i < n; i += 2) {
            if (ordered.indexOf(groups.getQuick(i)) <= last) {
                last = Math.max(last, ordered.indexOf(groups.getQuick(i + 1)));
            }
        }
        final JoinInput joined = last > 0 && last < stepOrder ? regrouping.nest(join, 0, last, false) : null;
        if (joined != null) {
            final JoinPlan nested = (JoinPlan) joined.getInput();
            int count = 0;
            for (int i = 0, n = groups.size(); i < n; i += 2) {
                if (nested.getInputs().indexOf(groups.getQuick(i)) > -1) {
                    nested.getNestedGroups().add(groups.getQuick(i));
                    nested.getNestedGroups().add(groups.getQuick(i + 1));
                } else {
                    groups.setQuick(count++, groups.getQuick(i));
                    groups.setQuick(count++, groups.getQuick(i + 1));
                }
            }
            groups.setPos(count);
        }
        return joined;
    }

    private TreeWalk read(int input) {
        source = source == NONE || source == input ? input : source > -1 && input > -1 || source == MANY && input > -1 ? MANY : MIXED;
        return source == MIXED ? TreeWalk.STOP : TreeWalk.CONTINUE;
    }

    private int sourceOf(BoundExpression side) {
        source = NONE;
        side.walk(sideReads);
        return source;
    }

    private BoundExpression withEqualities(BoundExpression condition, ObjList<BoundExpression> equalities) throws SqlException {
        for (int i = 0, n = equalities.size(); i < n; i++) {
            final BoundExpression equality = equalities.getQuick(i);
            condition = condition == null ? equality : context.getRewriter().combineConjunction(condition, equality, equality.getPosition());
        }
        return condition;
    }
}
