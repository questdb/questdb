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
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactory.EmptyGroupValue;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanReadIds;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

import static io.questdb.griffin.optimiser.DecorrelationContext.isTrue;
import static io.questdb.griffin.optimiser.DecorrelationContext.pairIndex;

/**
 * Restores the values a keyless aggregate takes over no rows once decorrelation keys it by the outer columns:
 * counts read zero, an aggregate that reads true over no rows reads true where a row marker of the scalar shows that
 * the LEFT join found no row, and a LIMIT or ON condition guards the restored values, as does a row marker of the
 * inputs before the step when a later step null-extends them. A count here is any aggregate that reads
 * {@link EmptyGroupValue#ZERO zero} over no rows, such as count().
 * <p>
 * The LIMIT of a scalar body of the step keeps or drops the body's single row at the step, per outer row, so the
 * body ranks nothing. The rule by which a correlated LIMIT keeps a row by its rank among the rows of its outer row
 * lives here too, with the check per outer row of the non-constant bounds the body ranks by.
 */
final class ScalarCompensation implements Mutable {
    private static final String CARRIER_PREFIX = "__qdb_count_carrier__";
    private static final String NEGATIVE_LIMIT_OVER_NON_CONSTANT = "negative LIMIT with a non-constant upper bound is not supported in a correlated lateral sub-query";
    private final IntList compensatedIds = new IntList();
    private final ObjList<CharSequence> compensatedNames = new ObjList<>();
    private final ObjList<ProjectPlan> compensatedScalars = new ObjList<>();
    private final ObjList<BoundExpression> compensations = new ObjList<>();
    private final LimitBounds.Values constantLimit = new LimitBounds.Values();
    private final IntIntHashMap consumerRemap;
    private final ObjList<JoinInput> drivenInputs = new ObjList<>();
    private final ObjList<ProjectPlan> drivenScalars = new ObjList<>();
    private final ObjList<AggregatePlan> scalarAggregates = new ObjList<>();
    private final ObjList<ProjectPlan> uncompensatedScalars = new ObjList<>();
    private final IntList carrierColumnIds = new IntList();
    private final OuterColumnMapping mapping;
    private final OptimiserContext context;
    private final PlanNodePools planNodes;
    private final ObjList<LogicalPlan> chain;
    private final IntList tmpColumnIds;
    private final IntIntHashMap substitution;
    private final PlanReadIds planReadIds;
    private final DecorrelationContext ctx;
    private final DecorrelationDomains domains;
    private final ObjList<JoinInput> markedInputs = new ObjList<>();
    private final ObjList<ProjectPlan> markedScalars = new ObjList<>();
    private final IntList markerColumnIds = new IntList();
    private final IntList scalarMarkerIds = new IntList();
    private final ConjunctTest uncompensatedConjuncts = this::keepsUncompensatedConjunct;
    private AggregatePlan checkedAggregate;
    private EmptyGroupValue checkedEmptyValue;
    private ProjectPlan checkedScalar;
    private final ExpressionVisitor aggregateColumnCheck = expression -> expression instanceof ColumnExpression column
            && checkedAggregate.getOutput().getColumnIndexById(column.getColumnId()) >= checkedAggregate.getGroupingExpressions().size()
            ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ExpressionVisitor emptyValueCheck = expression -> expression instanceof ColumnExpression column
            && emptyGroupValue(column.getColumnId(), checkedAggregate) == checkedEmptyValue
            ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ExpressionVisitor keepsEveryCountCheck = conjunct -> keepsEveryCountConjunct(conjunct, checkedScalar)
            ? TreeWalk.CONTINUE : TreeWalk.STOP;
    private final ExpressionVisitor rejectsZeroCountCheck = conjunct -> rejectsZeroCountConjunct(conjunct, checkedScalar)
            ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private AggregatePlan scalarAggregate;
    private BoundExpression boundChecks;
    private BoundExpression pendingConjuncts;
    private ProjectPlan scalarProjection;

    ScalarCompensation(
            DecorrelationContext ctx,
            DecorrelationDomains domains,
            OuterColumnMapping mapping,
            OptimiserContext context,
            PlanNodePools planNodes,
            ObjList<LogicalPlan> chain,
            IntList tmpColumnIds,
            IntIntHashMap substitution,
            PlanReadIds planReadIds,
            IntIntHashMap consumerRemap
    ) {
        this.ctx = ctx;
        this.mapping = mapping;
        this.context = context;
        this.planNodes = planNodes;
        this.chain = chain;
        this.tmpColumnIds = tmpColumnIds;
        this.substitution = substitution;
        this.planReadIds = planReadIds;
        this.domains = domains;
        this.consumerRemap = consumerRemap;
    }

    @Override
    public void clear() {
        carrierColumnIds.clear();
        compensatedIds.clear();
        compensatedNames.clear();
        compensatedScalars.clear();
        compensations.clear();
        drivenInputs.clear();
        drivenScalars.clear();
        markedInputs.clear();
        markedScalars.clear();
        markerColumnIds.clear();
        scalarAggregates.clear();
        scalarMarkerIds.clear();
        uncompensatedScalars.clear();
        boundChecks = null;
        checkedAggregate = null;
        checkedEmptyValue = null;
        pendingConjuncts = null;
        scalarAggregate = null;
        scalarProjection = null;
    }

    /**
     * The aggregate the projection reads through its sorts and FILLs, or null when it reads no aggregate.
     */
    private static AggregatePlan aggregateBelow(ProjectPlan project) {
        LogicalPlan input = project.getChild();
        while (input instanceof SortPlan || input instanceof FillPlan) {
            input = input.inputAt(0);
        }
        return input instanceof AggregatePlan aggregate ? aggregate : null;
    }

    /**
     * The comparison a count conjunct applies: the operand of a NOT, otherwise the conjunct itself.
     */
    private static FunctionExpression countComparison(FunctionExpression call) {
        return call.isNot() && call.argumentAt(0) instanceof FunctionExpression comparison
                ? comparison : call;
    }

    /**
     * The argument index of the count column in a comparison of a count of the scalar projection with an
     * integer constant, or -1.
     */
    private static int countComparisonSide(FunctionExpression call, ProjectPlan scalar) {
        if (call.getArgumentCount() != 2) {
            return -1;
        }
        for (int side = 0; side < 2; side++) {
            if (call.argumentAt(side) instanceof ColumnExpression column && isIntegerConstant(call.argumentAt(1 - side))) {
                final int index = scalar.getOutput().getColumnIndexById(column.getColumnId());
                if (index > -1 && scalar.getExpressions().getQuick(index) instanceof ColumnExpression count
                        && emptyGroupValue(count.getColumnId(), (AggregatePlan) scalar.getChild()) == EmptyGroupValue.ZERO) {
                    return side;
                }
            }
        }
        return -1;
    }

    /**
     * The comparison a count conjunct applies, or null when it applies none. A count is never NULL, so a negated
     * comparison applies the complementary comparison.
     */
    private static ComparisonOperator countOperator(FunctionExpression call, FunctionExpression comparison) {
        final ComparisonOperator operator = comparison.getComparisonOperator();
        return operator == null || call == comparison ? operator : operator.complement();
    }

    /**
     * The value over no rows of output {@code columnId} of the aggregate: its aggregate's, NULL for a key.
     */
    private static EmptyGroupValue emptyGroupValue(int columnId, AggregatePlan aggregate) {
        final int index = aggregate.getOutput().getColumnIndexById(columnId);
        final int keyCount = aggregate.getGroupingExpressions().size();
        return index < keyCount ? EmptyGroupValue.NULL : aggregate.getAggregates().getQuick(index - keyCount).getEmptyGroupValue();
    }

    private boolean hasAggregateColumn(BoundExpression expression, AggregatePlan aggregate) {
        checkedAggregate = aggregate;
        try {
            return !expression.walk(aggregateColumnCheck);
        } finally {
            checkedAggregate = null;
        }
    }

    /**
     * True when an expression of the projection, a hidden one included, may yield another value at each evaluation,
     * see {@link LogicalPlans#isUnstableWithinExecution}. Its callers restore none of the projection's values over the
     * join when one does, which is correct for any projection, so they need not tell the visible columns apart.
     */
    private static boolean hasUnstableExpression(ProjectPlan project) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (LogicalPlans.isUnstableWithinExecution(expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isIntegerConstant(BoundExpression expression) {
        if (!(expression instanceof ConstantExpression constant)) {
            return false;
        }
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.BYTE, ColumnType.SHORT -> true;
            case ColumnType.INT -> constant.getLongValue() != Numbers.INT_NULL;
            case ColumnType.LONG -> constant.getLongValue() != Numbers.LONG_NULL;
            default -> false;
        };
    }

    private static boolean isNegativeConstant(BoundExpression bound) {
        return bound instanceof ConstantExpression && LogicalPlans.mayBeNegativeLimit(bound);
    }

    /**
     * Whether the expression reads NULL over no rows whenever the aggregates it reads do: it reads only aggregates
     * that read NULL over no rows, through NULL-propagating calls.
     */
    private boolean isNullOnEmpty(BoundExpression expression, AggregatePlan aggregate) {
        return !readsAggregateOf(expression, aggregate, EmptyGroupValue.ZERO) && !readsAggregateOf(expression, aggregate, EmptyGroupValue.TRUE)
                && isNullPropagating(expression);
    }

    /**
     * Whether only execution can order two LIMIT bounds that are not negative constants: the first is not a constant,
     * or is a positive one over a second that is not.
     */
    private static boolean isOrderedAtExecution(BoundExpression lo, BoundExpression hi) {
        return !(lo instanceof ConstantExpression first) || !(hi instanceof ConstantExpression) && LogicalPlans.limitValue(first) > 0;
    }

    private static boolean keepsEveryCountConjunct(BoundExpression predicate, ProjectPlan scalar) {
        if (!(predicate instanceof FunctionExpression call)) {
            return false;
        }
        final FunctionExpression comparison = countComparison(call);
        final int countSide = countComparisonSide(comparison, scalar);
        if (countSide < 0 || !(comparison.argumentAt(1 - countSide) instanceof ConstantExpression constant)) {
            return false;
        }
        final ComparisonOperator operator = countOperator(call, comparison);
        if (operator == null) {
            return false;
        }
        final long value = constant.getLongValue();
        // compares the count, on the left, with the value
        return switch (countSide == 0 ? operator : operator.mirror()) {
            case NOT_EQUAL, GREATER -> value < 0;
            case GREATER_OR_EQUAL -> value <= 0;
            default -> false;
        };
    }

    private boolean keepsEveryCount(BoundExpression predicate, ProjectPlan scalar) {
        if (predicate == null) {
            return false;
        }
        checkedScalar = scalar;
        try {
            return LogicalPlans.walkConjuncts(predicate, keepsEveryCountCheck);
        } finally {
            checkedScalar = null;
        }
    }

    /**
     * Whether the expression reads an aggregate output of {@code aggregate} whose value over no rows is {@code value}.
     */
    private boolean readsAggregateOf(BoundExpression expression, AggregatePlan aggregate, EmptyGroupValue value) {
        checkedAggregate = aggregate;
        checkedEmptyValue = value;
        try {
            return !expression.walk(emptyValueCheck);
        } finally {
            checkedAggregate = null;
            checkedEmptyValue = null;
        }
    }

    private static boolean isCompensatedConstant(BoundExpression expression, int columnType) {
        if ((expression.getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
            return false;
        }
        return !(expression instanceof ConstantExpression constant && constant.isNull()
                && !ColumnType.isNoNullSentinelFixedType(columnType));
    }

    /**
     * Gives a column of a join input a fresh id, so a projection over the join can define the old one.
     */
    private static void renameJoinedColumn(JoinPlan join, OutputSchema output, int index, int columnId) {
        final OutputSchema joined = join.getOutput();
        joined.setColumnId(joined.getColumnIndexById(output.getColumnId(index)), columnId);
        output.setColumnId(index, columnId);
    }

    /**
     * The projection under the filters, windows, sorts and distincts at the top of the body, or null.
     */
    private static ProjectPlan topProjection(LogicalPlan body) {
        LogicalPlan node = body;
        while (node instanceof FilterPlan || node instanceof WindowPlan || node instanceof SortPlan || node instanceof DistinctPlan) {
            node = node.inputAt(0);
        }
        return node instanceof ProjectPlan project ? project : null;
    }

    private void addBoundCheck(BoundExpression bound) throws SqlException {
        if (bound == null || bound instanceof ConstantExpression) {
            return;
        }
        final int position = bound.getPosition();
        final BoundExpression check = limitComparison(">=", BoundReading.CHECKED, ctx.masterExpression(bound), 0, planNodes.constants.next().ofInt(0, position),
                ctx.master().getOutput());
        boundChecks = boundChecks == null ? check : context.getRewriter().combineConjunction(boundChecks, check, position);
    }

    private JoinPlan groupOuterKeys(AggregatePlan aggregate, LogicalPlan source, int base) throws SqlException {
        final ObjList<FunctionExpression> calls = aggregate.getAggregates();
        final int position = aggregate.getPosition();
        final int domainBase = mapping.mark();
        domains.coverMapping(base);
        final LogicalPlan domain = domains.buildDomain(position);
        final JoinPlan join = planNodes.joins.next().of(position);
        // The source leads the join, so each group reads its rows in the source's order, which an order-dependent
        // aggregate depends on; the domain keys without rows follow.
        final JoinInput sourceInput = planNodes.joinInputs.next().of(source, JoinKind.CROSS, null, position);
        final JoinInput domainInput = planNodes.joinInputs.next().of(domain, JoinKind.RIGHT_OUTER, ctx.domainAlias(), position);
        join.addInput(sourceInput);
        join.addInput(domainInput);
        join.getOutput().copyFrom(source.getOutput());
        join.getOutput().addMissingColumnsFrom(domain.getOutput());
        // the RIGHT step null-extends the source
        join.getOutput().setTimestampIndex(-1);
        for (int k = base; k < domainBase; k++) {
            final int key = mapping.columnIdAt(k);
            final int domainKey = mapping.columnIdAt(domainBase + k - base);
            domainInput.addKey(key, domainKey, source.getOutput().getColumnName(source.getOutput().getColumnIndexById(key)),
                    domain.getOutput().getColumnName(domain.getOutput().getColumnIndexById(domainKey)), position);
            mapping.setColumnIdAt(k, domainKey);
        }
        mapping.reset(domainBase);
        final BoundExpression present = rowGuard(join, sourceInput, position);
        for (int k = 0; k < calls.size(); k++) {
            final FunctionExpression call = calls.getQuick(k);
            final FunctionFactoryDescriptor descriptor = new FunctionFactoryDescriptor(new FilteredAggregateFactory(call.getOverload()));
            calls.setQuick(k, planNodes.functions.next().ofFiltered(call, descriptor, context.getRewriter().copy(present)));
        }
        return join;
    }

    /**
     * The value a column of the projection over a keyless aggregate takes over no rows, over {@code input}: each
     * aggregate reads its value over no rows, see {@link #restoredValue}, and the columns
     * {@link DecorrelationContext#substitution} holds read their substitutes. Null when the column reads only aggregates
     * that read NULL over no rows, through NULL-propagating calls: the LEFT join's NULL is then the value.
     */
    private BoundExpression emptyValue(ProjectPlan project, int index, OutputSchema input) throws SqlException {
        final BoundExpression expression = project.getExpressions().getQuick(index);
        final AggregatePlan aggregate = scalarAggregateBelow(project);
        if (aggregate == null) {
            return expression instanceof ColumnExpression column && scalarCountIndex(project.getChild(), column.getColumnId()) > -1
                    ? zeroCoalesce(planNodes.columns.next().of(project.getOutput().getColumnId(index), column.getDataType(), column.getPosition()), input)
                    : null;
        }
        if (hasAggregateColumn(expression, aggregate) && isNullOnEmpty(expression, aggregate)) {
            return null;
        }
        if (expression instanceof ColumnExpression column) {
            final int aggregateIndex = aggregate.getOutput().getColumnIndexById(column.getColumnId());
            final int keyCount = aggregate.getGroupingExpressions().size();
            if (aggregateIndex >= keyCount) {
                final EmptyGroupValue emptyGroupValue = aggregate.getAggregates().getQuick(aggregateIndex - keyCount).getEmptyGroupValue();
                return emptyGroupValue == EmptyGroupValue.NULL
                        ? null
                        : restoredValue(
                        planNodes.columns.next().of(project.getOutput().getColumnId(index), column.getDataType(), column.getPosition()),
                        emptyGroupValue,
                        project,
                        input
                );
            }
        }
        if ((expression.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
            if (!isCompensatedConstant(expression, project.getOutput().getColumnType(index))) {
                return null;
            }
            return markedConstantValue(project, index, expression, input);
        }
        final int columnBase = tmpColumnIds.size();
        ctx.collectColumnIds(expression, tmpColumnIds);
        BoundExpression value = expression;
        for (int i = columnBase, n = tmpColumnIds.size(); i < n; i++) {
            final int columnId = tmpColumnIds.getQuick(i);
            final int aggregateIndex = aggregate.getOutput().getColumnIndexById(columnId);
            final int keyCount = aggregate.getGroupingExpressions().size();
            final int type = aggregate.getOutput().getColumnType(aggregateIndex);
            final BoundExpression replacement;
            if (aggregateIndex >= keyCount) {
                final ColumnExpression carrier = planNodes.columns.next().of(carrierColumnIds.getQuick(pairIndex(carrierColumnIds, columnId) + 1), type,
                        expression.getPosition());
                replacement = restoredValue(carrier, aggregate.getAggregates().getQuick(aggregateIndex - keyCount).getEmptyGroupValue(), project, input);
            } else {
                final int substitute = substitution.get(columnId);
                if (substitute > -1) {
                    replacement = planNodes.columns.next().of(substitute, type, expression.getPosition());
                } else if (aggregate.getGroupingExpressions().getQuick(aggregateIndex) instanceof OuterColumnExpression outer) {
                    replacement = planNodes.outerColumns.next().of(outer.getColumnId(), type, expression.getPosition());
                } else {
                    replacement = null;
                }
            }
            if (replacement != null) {
                value = context.getRewriter().substituteColumnChecked(value, columnId, replacement);
            }
        }
        tmpColumnIds.setPos(columnBase);
        return value;
    }

    private LogicalPlan endCompensation(ProjectPlan project, IntIntHashMap hoistedColumnIds) {
        compensatedIds.clear();
        compensatedNames.clear();
        compensations.clear();
        final BoundExpression hoisted = pendingConjuncts;
        pendingConjuncts = null;
        if (hoisted == null) {
            return project;
        }
        return planNodes.filters.next().of(project, context.getRewriter().remapColumns(hoisted, hoistedColumnIds), hoisted.getPosition());
    }

    private BoundExpression guarded(BoundExpression condition, BoundExpression value, OutputSchema input, int position) throws SqlException {
        return ctx.caseWhen(condition, value, planNodes.constants.next().ofNull(position), input, position);
    }

    private boolean isWrappedScalarColumn(BoundExpression expression, LogicalPlan input) {
        if (expression instanceof ColumnExpression column) {
            final int index = scalarColumnIndex(input, column.getColumnId());
            return index > -1 && scalarEmptyGroupValue(index) != EmptyGroupValue.TRUE;
        }
        if (!isNullPropagating(expression)) {
            return false;
        }
        final int columnBase = tmpColumnIds.size();
        ctx.collectColumnIds(expression, tmpColumnIds);
        boolean hasAggregate = false;
        boolean hasNonNullEmptyValue = false;
        for (int i = columnBase, n = tmpColumnIds.size(); i < n; i++) {
            final int index = scalarColumnIndex(input, tmpColumnIds.getQuick(i));
            hasAggregate |= index > -1;
            hasNonNullEmptyValue |= index > -1 && scalarEmptyGroupValue(index) != EmptyGroupValue.NULL;
        }
        tmpColumnIds.setPos(columnBase);
        return hasAggregate && !hasNonNullEmptyValue;
    }

    /**
     * Keeps a conjunct that reads no compensated column; the consumer applies the others to its restored values.
     */
    private boolean keepsUncompensatedConjunct(BoundExpression conjunct) throws SqlException {
        if (ctx.readsAnyColumn(conjunct, compensatedIds)) {
            pendingConjuncts = pendingConjuncts == null ? conjunct
                    : context.getRewriter().combineConjunction(pendingConjuncts, conjunct, pendingConjuncts.getPosition());
            return false;
        }
        return true;
    }

    /**
     * Reads {@code value} where the row marker of the scalar projection shows that the LEFT join found no row of it,
     * and the projection column otherwise.
     */
    private BoundExpression markedConstantValue(ProjectPlan project, int index, BoundExpression value, OutputSchema input) throws SqlException {
        final int position = value.getPosition();
        final int markerIndex = markedScalars.indexOf(project);
        assert markerIndex > -1 : "the scalar projection carries no row marker";
        final OutputSchema output = project.getOutput();
        final BoundExpression column = planNodes.columns.next().of(output.getColumnId(index), output.getColumnType(index), position);
        return ctx.caseWhen(
                planNodes.columns.next().of(scalarMarkerIds.getQuick(markerIndex), ColumnType.BOOLEAN, position),
                column,
                value,
                input,
                position
        );
    }

    /**
     * Reads true where the row marker of the scalar projection shows that the LEFT join found no row of it, and
     * {@code value} otherwise: the LEFT join reads a BOOLEAN as false where it has no row.
     */
    private BoundExpression markedValue(ColumnExpression value, ProjectPlan project, OutputSchema input) throws SqlException {
        final int position = value.getPosition();
        final int index = markedScalars.indexOf(project);
        assert index > -1 : "the scalar projection carries no row marker";
        return ctx.caseWhen(planNodes.columns.next().of(scalarMarkerIds.getQuick(index), ColumnType.BOOLEAN, position), value,
                context.bindEmptyGroupValue(EmptyGroupValue.TRUE, value.getDataType(), position, input), input, position);
    }

    /**
     * The value over no rows of {@code value}, a column that reads an aggregate whose value over no rows is
     * {@code emptyGroupValue}: a count reads zero where the LEFT join reads NULL, an aggregate that reads true over
     * no rows reads true where the row marker shows no row, and any other aggregate reads the LEFT join's NULL.
     */
    private BoundExpression restoredValue(ColumnExpression value, EmptyGroupValue emptyGroupValue, ProjectPlan project, OutputSchema input)
            throws SqlException {
        return switch (emptyGroupValue) {
            case NULL -> value;
            case ZERO -> zeroCoalesce(value, input);
            case TRUE -> markedValue(value, project, input);
        };
    }

    private BoundExpression limitBound(BoundReading reading, BoundExpression limit, long nullLimit, OutputSchema input) throws SqlException {
        final int position = limit.getPosition();
        final ObjList<BoundExpression> arguments = context.getCallArguments();
        final int base = arguments.size();
        arguments.add(limit);
        arguments.add(planNodes.constants.next().ofLong(nullLimit, position));
        return context.bindCall(reading.function, position, base, input);
    }

    private BoundExpression limitComparison(CharSequence operator, BoundReading reading, BoundExpression limit, long nullLimit, BoundExpression rank,
                                            OutputSchema input) throws SqlException {
        return context.bindCall(operator, limit.getPosition(), limitBound(reading, limit, nullLimit, input), rank, input);
    }

    /**
     * Whether the LIMIT keeps the row at the 1-based rank of the {@code size} rows. A lone bound keeps the ranks up to
     * it, or every rank when it is NULL; two bounds keep the ranks after the first up to the second, each reading 0
     * when NULL, and two non-negative bounds that are not NULL apply in ascending order: the planner orders them when
     * it knows both, and execution through {@code least} and {@code greatest}, which skip a NULL second bound,
     * otherwise. A negative constant bound counts from the end of the rows, and so does the second bound after a
     * negative first one, which must then be a constant: the two resolve as {@link LimitBounds.Values#of} resolves
     * them. Reads {@code size} only when {@link #isTailLimit} holds; {@code reading} reads any other bound with its
     * NULL substitute.
     */
    private BoundExpression limitPredicate(BoundExpression lo, BoundExpression hi, BoundExpression rank, BoundExpression size, BoundReading reading,
                                           OutputSchema input) throws SqlException {
        final int position = lo.getPosition();
        if (!isNegativeConstant(lo)) {
            if (hi == null) {
                return limitComparison(">=", reading, lo, Long.MAX_VALUE, rank, input);
            }
            if (!isNegativeConstant(hi) && isOrderedAtExecution(lo, hi)) {
                final BoundExpression first = limitBound(reading, lo, 0, input);
                final BoundExpression second = reading == BoundReading.CHECKED ? limitBound(reading, hi, Numbers.LONG_NULL, input) : hi;
                final BoundExpression lower = context.bindCall("<", position, context.bindCall("least", position, first, second, input), rank, input);
                final BoundExpression greatest = context.bindCall("greatest", position, context.getRewriter().copy(first), context.getRewriter().copy(second), input);
                final BoundExpression upper = context.bindCall(">=", position, greatest, context.getRewriter().copy(rank), input);
                return context.getRewriter().combineConjunction(lower, upper, position);
            }
            final boolean isDescending = lo instanceof ConstantExpression first && hi instanceof ConstantExpression second
                    && LimitBounds.isDescending(LogicalPlans.limitValue(first), LogicalPlans.limitValue(second));
            final BoundExpression upper = isNegativeConstant(hi) ? tailComparison(">=", hi, context.getRewriter().copy(rank), size, input)
                    : limitComparison(">=", reading, isDescending ? lo : hi, 0, context.getRewriter().copy(rank), input);
            return context.getRewriter().combineConjunction(limitComparison("<", reading, isDescending ? hi : lo, 0, rank, input), upper, position);
        }
        long second = 0;
        if (hi != null) {
            if (!(hi instanceof ConstantExpression constant)) {
                throw SqlException.$(hi.getPosition(), NEGATIVE_LIMIT_OVER_NON_CONSTANT);
            }
            second = LogicalPlans.limitValue(constant);
        }
        constantLimit.of(LogicalPlans.limitValue((ConstantExpression) lo), second, hi != null, position);
        final long lowerLimit = constantLimit.getLo();
        final long upperLimit = constantLimit.getHi();
        final BoundExpression upper = upperLimit == 0 ? null
                : tailComparison(">=", planNodes.constants.next().ofLong(upperLimit, position), rank, size, input);
        if (lowerLimit == Numbers.LONG_NULL) {
            return upper;
        }
        final BoundExpression lower = tailComparison("<", planNodes.constants.next().ofLong(lowerLimit, position), rank, size, input);
        return upper == null ? lower : context.getRewriter().combineConjunction(lower, upper, position);
    }

    /**
     * A condition over the master join that holds on each row of the inputs before the step being decorrelated
     * and fails on a row a later step null-extends them on: each such row holds a row of the first input or of
     * an input that a step before joins RIGHT or FULL.
     */
    private BoundExpression outerRowMarker(int position) throws SqlException {
        final JoinPlan join = ctx.master();
        final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
        BoundExpression marker = null;
        for (int i = 0, n = steps.indexOf(join.getInputs().getQuick(ctx.stepIndex())); i < n; i++) {
            final JoinInput input = steps.getQuick(i);
            if (i == 0 || input.getJoinType().isMasterNulling()) {
                final BoundExpression guard = rowGuard(join, input, position);
                marker = marker == null ? guard : context.bindCall("or", position, marker, guard, join.getOutput());
            }
        }
        return marker;
    }

    /**
     * A condition that holds on each row of the join input and fails where the join null-extends it: its
     * native stored timestamp is not NULL, or its row marker, which a projection over the input defines.
     */
    private BoundExpression rowGuard(JoinPlan join, JoinInput input, int position) throws SqlException {
        final OutputSchema output = input.getInput().getOutput();
        final int timestampIndex = output.getTimestampIndex();
        if (timestampIndex > -1 && input.getInput() instanceof ScanPlan scan
                && scan.getNativeTimestampColumnId() == output.getColumnId(timestampIndex)) {
            return context.bindCall("!=", position,
                    planNodes.columns.next().of(output.getColumnId(timestampIndex), output.getColumnType(timestampIndex), position),
                    planNodes.constants.next().ofNull(position), join.getOutput());
        }
        final int index = markedInputs.indexOf(input);
        if (index > -1) {
            return planNodes.columns.next().of(markerColumnIds.getQuick(index), ColumnType.BOOLEAN, position);
        }
        final ProjectPlan project = planNodes.projects.next().of(input.getInput(), position);
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            project.getExpressions().add(planNodes.columns.next().of(output.getColumnId(i), output.getColumnType(i), position));
        }
        project.getOutput().copyFrom(output);
        final int markerId = ctx.markRows(project, position);
        input.setInput(project);
        join.addMissingInputColumns();
        markedInputs.add(input);
        markerColumnIds.add(markerId);
        return planNodes.columns.next().of(markerId, ColumnType.BOOLEAN, position);
    }

    /**
     * The index in the scalar projection, which {@link #scalarProjection} then holds, of the column {@code columnId}
     * of {@code node} reads through column projections and filters, or -1.
     */
    private int scalarColumnIndex(LogicalPlan node, int columnId) {
        int id = columnId;
        LogicalPlan current = node;
        while (true) {
            if (current instanceof ProjectPlan project) {
                final int index = project.getOutput().getColumnIndexById(id);
                if (index < 0) {
                    return -1;
                }
                if (uncompensatedScalars.indexOf(project) > -1 || isScalarProjection(project)) {
                    scalarProjection = project;
                    return index;
                }
                final ColumnExpression column = LogicalPlans.passedColumn(project, id);
                if (column == null) {
                    return -1;
                }
                id = column.getColumnId();
            } else if (!(current instanceof FilterPlan) && !(current instanceof WindowPlan)) {
                return -1;
            }
            current = current.inputAt(0);
        }
    }

    private int scalarCountIndex(LogicalPlan node, int columnId) {
        final int index = scalarColumnIndex(node, columnId);
        return index > -1 && scalarEmptyGroupValue(index) == EmptyGroupValue.ZERO ? index : -1;
    }

    /**
     * The value over no rows of column {@code index} of {@link #scalarProjection} when the column is a bare aggregate,
     * NULL otherwise.
     */
    private EmptyGroupValue scalarEmptyGroupValue(int index) {
        final BoundExpression expression = scalarProjection.getExpressions().getQuick(index);
        return expression instanceof ColumnExpression column ? emptyGroupValue(column.getColumnId(), (AggregatePlan) scalarProjection.getChild())
                : EmptyGroupValue.NULL;
    }

    /**
     * Compares a negative constant bound with the rank counted from the end of the {@code size} rows, from
     * {@code 1 - size} to 0.
     */
    private BoundExpression tailComparison(CharSequence operator, BoundExpression bound, BoundExpression rank, BoundExpression size, OutputSchema input)
            throws SqlException {
        final int position = bound.getPosition();
        return context.bindCall(operator, position, bound, context.bindCall("-", position, rank, size, input), input);
    }

    private BoundExpression zeroCoalesce(ColumnExpression value, OutputSchema input) throws SqlException {
        final int position = value.getPosition();
        return context.bindCall("coalesce", position, value, context.bindEmptyGroupValue(EmptyGroupValue.ZERO, value.getDataType(), position, input), input);
    }


    static boolean isImplicitlyKeyedByOuterColumns(AggregatePlan aggregate) {
        if (aggregate.hasExplicitGrouping() || aggregate.getBucketKeyIndex() >= 0) {
            return false;
        }
        for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n; i++) {
            if (!(aggregate.getGroupingExpressions().getQuick(i) instanceof OuterColumnExpression)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the expression is NULL whenever a column it reads is: a column whose type has a NULL sentinel, or a call
     * whose factory declares that it returns NULL when an argument is NULL, see
     * {@link FunctionExpression#isNullPropagating()}, over at least one argument that reads a column, each such argument
     * being such an expression. An argument that reads no column, such as the constant of {@code 0.2 * avg(x)}, leaves
     * the call NULL when another argument is.
     */
    static boolean isNullPropagating(BoundExpression expression) {
        if (expression instanceof ColumnExpression || expression instanceof OuterColumnExpression) {
            return !ColumnType.isNoNullSentinelFixedType(expression.getDataType());
        }
        if (!(expression instanceof FunctionExpression call) || !call.isNullPropagating()) {
            return false;
        }
        boolean readsColumn = false;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (LogicalPlans.readsColumn(argument) || LogicalPlans.hasOuterColumn(argument)) {
                if (!isNullPropagating(argument)) {
                    return false;
                }
                readsColumn = true;
            }
        }
        return readsColumn;
    }

    /**
     * True when a bound of the LIMIT counts from the end of the rows it limits: the bound is a negative constant.
     */
    static boolean isTailLimit(BoundExpression lo, BoundExpression hi) {
        return isNegativeConstant(lo) || hi != null && isNegativeConstant(hi);
    }

    private static boolean rejectsZeroCountConjunct(BoundExpression predicate, ProjectPlan scalar) {
        if (!(predicate instanceof FunctionExpression call)) {
            return false;
        }
        final FunctionExpression comparison = countComparison(call);
        final int countSide = countComparisonSide(comparison, scalar);
        if (countSide < 0 || !(comparison.argumentAt(1 - countSide) instanceof ConstantExpression constant)) {
            return false;
        }
        final ComparisonOperator operator = countOperator(call, comparison);
        final long value = constant.getLongValue();
        return operator != null && !operator.test(countSide == 0 ? 0 : value, countSide == 0 ? value : 0);
    }

    boolean rejectsZeroCount(BoundExpression predicate, ProjectPlan scalar) {
        if (predicate == null) {
            return false;
        }
        checkedScalar = scalar;
        try {
            return !LogicalPlans.walkConjuncts(predicate, rejectsZeroCountCheck);
        } finally {
            checkedScalar = null;
        }
    }

    void addCompensation(int columnId, CharSequence name, BoundExpression expression) {
        compensatedIds.add(columnId);
        compensatedNames.add(name);
        compensations.add(expression);
    }

    void addDriven(JoinInput input, ProjectPlan scalar) {
        drivenInputs.add(input);
        drivenScalars.add(scalar);
        keepUncompensated(scalar);
    }

    void beginStep() {
        scalarAggregate = null;
    }

    int drivenMark() {
        return drivenInputs.size();
    }

    void endStep(int uncompensatedBase, int scalarBase) {
        uncompensatedScalars.setPos(uncompensatedBase);
        scalarAggregates.setPos(scalarBase);
    }

    boolean hasCompensations() {
        return compensatedIds.size() > 0;
    }

    boolean isCompensated(LogicalPlan plan) {
        return compensatedScalars.indexOf(plan) > -1;
    }

    void keepUncompensated(ProjectPlan scalar) {
        uncompensatedScalars.add(scalar);
    }

    void keyAggregate(GroupingPlan aggregate) {
        if (aggregate instanceof AggregatePlan scalar && scalarAggregates.indexOf(scalar) > -1) {
            scalarAggregate = scalar;
        }
    }

    /**
     * The input of a keyless aggregate that the outer columns key: when one of its aggregates does not declare what
     * it returns over no rows, the outer rows that no inner row matches get an empty group, so that the aggregate
     * computes that value itself; otherwise {@code source}, and the projection supplies the declared value.
     */
    LogicalPlan includeEmptyGroups(AggregatePlan aggregate, LogicalPlan source, int base) throws SqlException {
        if (mapping.mark() > base) {
            final ObjList<FunctionExpression> calls = aggregate.getAggregates();
            for (int i = 0; i < calls.size(); i++) {
                if (calls.getQuick(i).getEmptyInputResult() == FunctionFactory.EmptyInputResult.UNKNOWN
                        && calls.getQuick(i).getEmptyGroupValue() == EmptyGroupValue.NULL) {
                    return groupOuterKeys(aggregate, source, base);
                }
            }
        }
        return source;
    }

    void recordScalar(AggregatePlan aggregate) {
        scalarAggregates.add(aggregate);
    }

    void remapConsumer(LogicalPlan plan) {
        if (consumerRemap.size() > 0) {
            ctx.remap(plan, consumerRemap);
        }
    }

    int scalarMark() {
        return scalarAggregates.size();
    }

    int uncompensatedMark() {
        return uncompensatedScalars.size();
    }

    /**
     * Records, for the step being decorrelated, a check per outer row of each non-constant bound of a LIMIT the body
     * ranks, which rejects a negative value: the ranking reads the bound over keys that may belong to no outer row.
     */
    void addBoundChecks(LimitPlan limit) throws SqlException {
        addBoundCheck(limit.getLo());
        addBoundCheck(limit.getHi());
    }

    ProjectPlan compensableScalar(LogicalPlan plan) {
        return plan instanceof ProjectPlan project && uncompensatedScalars.indexOf(project) < 0
                && scalarAggregate != null && scalarAggregateBelow(project) != null ? project : null;
    }

    /**
     * A keyless aggregate inside the body, now keyed by the outer columns, still yields one row per outer
     * row: its domain joins LEFT to the projection over it, and a projection above restores the empty-input
     * values. The outer columns map to the domain, which for a set-operation branch covers every outer column the
     * operation reads, see {@link DecorrelationDomains#coverOperation}.
     */
    LogicalPlan compensateBlock(ProjectPlan project, int base, boolean isBranch) throws SqlException {
        final int position = project.getPosition();
        final int columnCount = project.getOutput().getColumnCount() - (mapping.mark() - base);
        exposeCarriers(project);
        domains.coverMapping(base);
        if (isBranch) {
            domains.coverOperation();
        }
        final int domainBase = mapping.mark();
        final LogicalPlan domain = domains.buildDomain(position);
        final JoinPlan join = planNodes.joins.next().of(position);
        final JoinInput projectInput = planNodes.joinInputs.next().of(project, JoinKind.LEFT_OUTER, null, position);
        join.addInput(planNodes.joinInputs.next().of(domain, JoinKind.CROSS, ctx.domainAlias(), position));
        join.addInput(projectInput);
        join.getOutput().copyFrom(domain.getOutput());
        join.getOutput().addMissingColumnsFrom(project.getOutput());
        final OutputSchema output = project.getOutput();
        substitution.clear();
        for (int i = base; i < domainBase; i++) {
            final int columnId = mapping.columnIdAt(i);
            final int domainId = mapping.columnIdAt(i - base + domainBase);
            projectInput.addKey(domainId, columnId, domain.getOutput().getColumnName(domain.getOutput().getColumnIndexById(domainId)),
                    output.getColumnName(output.getColumnIndexById(columnId)), position);
            substitution.put(LogicalPlans.projectedSourceColumnId(project, columnId), domainId);
        }
        final ProjectPlan compensated = planNodes.projects.next().of(join, position);
        for (int i = 0; i < columnCount; i++) {
            final int columnId = output.getColumnId(i);
            renameJoinedColumn(join, output, i, context.newColumnId());
            final BoundExpression empty = emptyValue(project, i, join.getOutput());
            final BoundExpression value = empty != null ? empty : planNodes.columns.next().of(output.getColumnId(i), output.getColumnType(i), position);
            compensated.getExpressions().add(value);
            if (empty == null) {
                compensated.getOutput().addColumnAs(output, i, columnId, output.getColumnName(i), output.isVisible(i), output.getColumnQualifier(i));
                final int joinIndex = join.getOutput().getColumnIndexById(output.getColumnId(i));
                compensated.getOutput().setSymbolTableStatic(
                        i,
                        joinIndex >= 0 && join.getOutput().isSymbolTableStatic(joinIndex)
                );
            } else {
                compensated.getOutput().add(columnId, output.getColumnName(i), value.getDataType(), output.getMetadata(i), output.isVisible(i), output.getColumnQualifier(i));
                if (output.isNameProtected(i)) {
                    compensated.getOutput().protectName(i);
                }
            }
        }
        final int mappedEnd = domainBase + domainBase - base;
        for (int i = domainBase, n = mapping.mark(); i < n; i++) {
            mapping.setColumnIdAt(i < mappedEnd ? i - domainBase + base : i,
                    ctx.exposeColumn(compensated, join.getOutput(), mapping.columnIdAt(i), ctx.outerRefName(mapping.outerIdAt(i)), position));
        }
        for (int i = domainBase; i < mappedEnd; i++) {
            mapping.removeAt(domainBase);
        }
        scalarAggregate = null;
        compensatedScalars.add(compensated);
        return compensated;
    }

    /**
     * Restores the compensated values in the consumer projection of the join itself, reading the hoisted WHERE
     * conjuncts above it. Returns null, changing nothing, when a hoisted conjunct reads a column the projection
     * does not select as is.
     */
    LogicalPlan compensateConsumer(ProjectPlan project) throws SqlException {
        final BoundExpression hoisted = pendingConjuncts;
        substitution.clear();
        if (hoisted != null) {
            final int columnBase = tmpColumnIds.size();
            ctx.collectColumnIds(hoisted, tmpColumnIds);
            for (int i = columnBase, n = tmpColumnIds.size(); i < n; i++) {
                final int columnId = tmpColumnIds.getQuick(i);
                final int index = LogicalPlans.projectedUncastColumnIndex(project, columnId);
                if (index < 0) {
                    tmpColumnIds.setPos(columnBase);
                    return null;
                }
                substitution.put(columnId, project.getOutput().getColumnId(index));
            }
            tmpColumnIds.setPos(columnBase);
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            expressions.setQuick(i, context.getRewriter().substituteColumnsChecked(expressions.getQuick(i), compensatedIds, compensations));
        }
        return endCompensation(project, substitution);
    }

    /**
     * Restores, in the consumer projection, the values each driven scalar count takes over no rows; its key
     * columns read the columns they join to.
     */
    void compensateDrivenInputs(JoinPlan join, int drivenBase, ProjectPlan consumer) throws SqlException {
        for (int d = drivenBase, m = drivenInputs.size(); d < m; d++) {
            final JoinInput input = drivenInputs.getQuick(d);
            final ProjectPlan scalar = drivenScalars.getQuick(d);
            if (input.getJoinType() != JoinKind.LEFT_OUTER) {
                continue;
            }
            substitution.clear();
            for (int i = 0, n = input.getKeys().size(); i < n; i++) {
                final int keyId = LogicalPlans.projectedSourceColumnId(scalar, input.getKeys().getQuick(i).getSlaveColumnId());
                if (keyId > -1) {
                    substitution.put(keyId, input.getKeys().getQuick(i).getMasterColumnId());
                }
            }
            scalarAggregate = (AggregatePlan) scalar.getChild();
            final OutputSchema output = scalar.getOutput();
            for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                if (!output.isVisible(i)) {
                    continue;
                }
                final BoundExpression empty = emptyValue(scalar, i, join.getOutput());
                if (empty != null) {
                    final ObjList<BoundExpression> expressions = consumer.getExpressions();
                    for (int k = 0, e = expressions.size(); k < e; k++) {
                        expressions.setQuick(k, context.getRewriter().substituteColumnChecked(expressions.getQuick(k), output.getColumnId(i), empty));
                    }
                }
            }
            scalarAggregate = null;
        }
    }

    /**
     * Records, for the projection over the join, the empty-input value of each visible column of the scalar
     * body, guarded by the LIMIT and the ON condition of a LEFT LATERAL. The outer columns the body maps read
     * the master's columns.
     */
    void compensateStep(JoinInput step, ProjectPlan body, int base, BoundExpression guard, BoundExpression on) throws SqlException {
        final OutputSchema bodyOutput = body.getOutput();
        final OutputSchema input = ctx.master().getOutput();
        substitution.clear();
        for (int i = base, n = mapping.mark(); i < n; i++) {
            substitution.put(LogicalPlans.projectedSourceColumnId(body, mapping.columnIdAt(i)), ctx.masterColumn(mapping.outerIdAt(i)));
        }
        final int start = compensatedIds.size();
        for (int i = 0, n = bodyOutput.getColumnCount(); i < n; i++) {
            if (!bodyOutput.isVisible(i)) {
                continue;
            }
            final BoundExpression empty = emptyValue(body, i, input);
            if (empty != null || on != null || guard != null) {
                compensatedIds.add(bodyOutput.getColumnId(i));
                compensatedNames.add(null);
                compensations.add(empty != null ? empty
                        : planNodes.columns.next().of(bodyOutput.getColumnId(i), bodyOutput.getColumnType(i), step.getPosition()));
            }
        }
        if (on != null) {
            BoundExpression condition = on;
            for (int i = start, n = compensatedIds.size(); i < n; i++) {
                condition = context.getRewriter().substituteColumnChecked(condition, compensatedIds.getQuick(i), compensations.getQuick(i));
            }
            for (int i = start, n = compensations.size(); i < n; i++) {
                compensations.setQuick(i, guarded(condition, compensations.getQuick(i), input, step.getPosition()));
            }
        }
        if (guard != null) {
            for (int i = start, n = compensations.size(); i < n; i++) {
                compensations.setQuick(i, guarded(guard, compensations.getQuick(i), input, step.getPosition()));
            }
        }
        if (compensations.size() > start && ctx.isStepNullExtendedLater()) {
            final BoundExpression marker = outerRowMarker(step.getPosition());
            for (int i = start, n = compensations.size(); i < n; i++) {
                compensations.setQuick(i, guarded(marker, compensations.getQuick(i), input, step.getPosition()));
            }
        }
    }

    /**
     * Restores the compensated values in a projection over the join, for a consumer that is not a projection;
     * the consumers above read the projection's columns.
     */
    LogicalPlan consumerProjection(JoinPlan join) {
        final OutputSchema output = join.getOutput();
        final ProjectPlan project = ctx.forwardingProjection(join, consumerRemap, join.getPosition());
        for (int i = 0, n = compensatedIds.size(); i < n; i++) {
            final BoundExpression value = compensations.getQuick(i);
            final CharSequence name = compensatedNames.getQuick(i);
            if (name != null) {
                project.getExpressions().add(value);
                final int remappedId = context.newColumnId();
                if (value instanceof ColumnExpression col) {
                    project.getOutput().addColumnAs(output, output.getColumnIndexById(col.getColumnId()), remappedId, name, true);
                } else {
                    project.getOutput().add(remappedId, name, value.getDataType(), true);
                }
                consumerRemap.put(compensatedIds.getQuick(i), remappedId);
            } else {
                final int index = output.getColumnIndexById(compensatedIds.getQuick(i));
                project.getExpressions().setQuick(index, value);
                project.getOutput().setColumnType(index, value.getDataType());
                final boolean isStatic = value instanceof ColumnExpression col
                        && output.isSymbolTableStatic(output.getColumnIndexById(col.getColumnId()));
                project.getOutput().setSymbolTableStatic(index, isStatic);
            }
        }
        return endCompensation(project, consumerRemap);
    }

    /**
     * The projection of a scalar count the input joins without a condition, when only the consumer projection
     * of the join reads its columns; null otherwise.
     */
    ProjectPlan drivenScalar(JoinPlan join, JoinInput input) {
        if (!(input.getInput() instanceof ProjectPlan project) || !(project.getChild() instanceof AggregatePlan aggregate)
                || !isImplicitlyKeyedByOuterColumns(aggregate) || input.getPostJoinFilter() != null
                || input.getJoinType() != JoinKind.CROSS && (input.getJoinType() != JoinKind.INNER && input.getJoinType() != JoinKind.LEFT_OUTER
                || input.isKeyed() || !isTrue(input.getOnResidual()))) {
            return null;
        }
        if (hasUnstableExpression(project)) {
            return null;
        }
        boolean hasCount = false;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            hasCount |= project.getOutput().isVisible(i) && readsAggregateOf(project.getExpressions().getQuick(i), aggregate, EmptyGroupValue.ZERO);
        }
        if (!hasCount) {
            return null;
        }
        final OutputSchema output = project.getOutput();
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final JoinInput other = join.getInputs().getQuick(i);
            if (ctx.readsAnyColumn(other.getOnResidual(), output) || ctx.readsAnyColumn(other.getPostJoinFilter(), output)) {
                return null;
            }
        }
        for (int i = chain.size() - 1; chain.getQuick(i) instanceof FilterPlan filter; i--) {
            if (ctx.readsAnyColumn(filter.getPredicate(), output)) {
                return null;
            }
        }
        return project;
    }

    /**
     * The projection of a block over a join whose scalar count inputs the domain of a LEFT LATERAL drives: each
     * such input joins LEFT to the column that maps its outer columns, and the projection restores its values
     * over no rows. Null when the block is not the body of a LEFT LATERAL or its chain reads more than the
     * projection and filters.
     */
    ProjectPlan drivingConsumer(int chainBase, boolean hasProject) {
        if (!hasProject || ctx.master() == null || ctx.master().getInputs().getQuick(ctx.stepIndex()).getJoinType() != JoinKind.LEFT_OUTER
                || !(chain.getQuick(chainBase) instanceof ProjectPlan consumer)) {
            return null;
        }
        for (int i = chainBase + 1, n = chain.size(); i < n; i++) {
            if (!(chain.getQuick(i) instanceof FilterPlan)) {
                return null;
            }
        }
        return consumer;
    }

    /**
     * Exposes, as hidden columns of the projection, the aggregate outputs that the empty-input values of its
     * columns read through other expressions, recording each in {@link #carrierColumnIds}, and a row marker when a
     * column reads an aggregate that reads true over no rows.
     */
    void exposeCarriers(ProjectPlan project) {
        final AggregatePlan aggregate = scalarAggregateBelow(project);
        assert aggregate != null;
        final OutputSchema output = project.getOutput();
        final int keyCount = aggregate.getGroupingExpressions().size();
        boolean isMarkerRead = false;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final BoundExpression expression = project.getExpressions().getQuick(i);
            isMarkerRead |= readsAggregateOf(expression, aggregate, EmptyGroupValue.TRUE)
                    || isCompensatedConstant(expression, output.getColumnType(i));
            if (expression instanceof ColumnExpression || isNullOnEmpty(expression, aggregate)) {
                continue;
            }
            final int columnBase = tmpColumnIds.size();
            ctx.collectColumnIds(expression, tmpColumnIds);
            for (int k = columnBase, m = tmpColumnIds.size(); k < m; k++) {
                final int columnId = tmpColumnIds.getQuick(k);
                final int aggregateIndex = aggregate.getOutput().getColumnIndexById(columnId);
                if (aggregateIndex >= keyCount && pairIndex(carrierColumnIds, columnId) < 0) {
                    final int carrierId = ctx.exposeColumn(
                            project,
                            aggregate.getOutput(),
                            columnId,
                            ctx.sequencedName(CARRIER_PREFIX, project.getOutput()),
                            project.getPosition()
                    );
                    carrierColumnIds.add(columnId);
                    carrierColumnIds.add(carrierId);
                }
            }
            tmpColumnIds.setPos(columnBase);
        }
        if (isMarkerRead) {
            assert markedScalars.indexOf(project) < 0 : "the scalar projection already carries a row marker";
            markedScalars.add(project);
            scalarMarkerIds.add(ctx.markRows(project, project.getPosition()));
        }
    }

    /**
     * Takes the WHERE conjuncts of the join that read compensated values, which must apply to the restored values.
     */
    void hoistCompensatedConjuncts(JoinPlan join) throws SqlException {
        pendingConjuncts = null;
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final JoinInput input = join.getInputs().getQuick(i);
            input.setPostJoinFilter(context.getRewriter().retainConjuncts(input.getPostJoinFilter(), uncompensatedConjuncts));
        }
        final ObjList<BoundExpression> conjuncts = join.getFilterConjuncts();
        for (int i = conjuncts.size() - 1; i > -1; i--) {
            if (ctx.readsAnyColumn(conjuncts.getQuick(i), compensatedIds)) {
                conjuncts.remove(i);
                join.getFilterConjunctOrigins().removeIndex(i);
            }
        }
    }

    /**
     * True when the ON condition or WHERE of the step drops the row the scalar body yields over no rows, which then
     * needs no restoring: a conjunct compares a bare count of the body with a constant that 0 fails.
     */
    boolean isEmptyRowRejected(JoinInput step, ProjectPlan scalar) {
        return scalar.getChild() instanceof AggregatePlan
                && (rejectsZeroCount(step.getOnResidual(), scalar) || rejectsZeroCount(step.getPostJoinFilter(), scalar));
    }

    /**
     * True when restoring the values of the step's scalar body over the join, see {@link #compensateStep}, would
     * evaluate an expression that may yield another value at each evaluation, see
     * {@link LogicalPlans#isUnstableWithinExecution}, more than once per row: the projection over the join recomputes
     * each visible column of the body's top projection, which this checks with its hidden columns, see
     * {@link #hasUnstableExpression}, and a LEFT step guards each restored value with its ON condition and the bounds
     * of the body's LIMIT. The body then restores its own values, see {@link #compensateBlock}, which the step and its
     * consumers read as columns.
     */
    boolean isRestoredUnstably(JoinInput step) {
        final LogicalPlan body = step.getInput();
        final LimitPlan limit = body instanceof LimitPlan l ? l : null;
        if (step.getJoinType() == JoinKind.LEFT_OUTER && (LogicalPlans.isUnstableWithinExecution(step.getOnResidual())
                || limit != null && (LogicalPlans.isUnstableWithinExecution(limit.getLo())
                || LogicalPlans.isUnstableWithinExecution(limit.getHi())))) {
            return true;
        }
        final ProjectPlan project = topProjection(limit != null ? limit.getChild() : body);
        return project != null && hasUnstableExpression(project);
    }

    /**
     * True when the block chain from {@code chainBase} is a projection, under at most a LIMIT, of a keyless aggregate,
     * or one keyed only by outer columns, that the step does not keep uncompensated: once decorrelation keys the
     * aggregate, the block restores its values over no rows, see {@link #compensateBlock}.
     */
    boolean isScalarChain(int chainBase) {
        final int top = chainBase < chain.size() && chain.getQuick(chainBase) instanceof LimitPlan ? chainBase + 1 : chainBase;
        if (top >= chain.size() || !(chain.getQuick(top) instanceof ProjectPlan project) || uncompensatedScalars.indexOf(project) > -1) {
            return false;
        }
        final AggregatePlan aggregate = aggregateBelow(project);
        return aggregate != null && isImplicitlyKeyedByOuterColumns(aggregate);
    }

    /**
     * True when the projection reads a keyless aggregate, or one keyed only by outer columns, of a correlated
     * block, and selects only its aggregates.
     */
    boolean isScalarProjection(ProjectPlan project) {
        if (!(project.getChild() instanceof AggregatePlan aggregate) || !isImplicitlyKeyedByOuterColumns(aggregate)
                || !planReadIds.isOuterReadBy(project, tmpColumnIds)) {
            return false;
        }
        final int keyCount = aggregate.getGroupingExpressions().size();
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getOutput().isVisible(i) && !(project.getExpressions().getQuick(i) instanceof ColumnExpression column
                    && aggregate.getOutput().getColumnIndexById(column.getColumnId()) >= keyCount)) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the LIMIT tops the body of the step being decorrelated and the body is scalar: the step guards the
     * body's single row with {@link #limitGuard}, so the body needs no ranking.
     */
    boolean isStepGuarded(LimitPlan limit, LogicalPlan input) {
        return ctx.master().getInputs().getQuick(ctx.stepIndex()).getInput() == limit && scalarBody(input) != null;
    }

    /**
     * Whether the body's LIMIT keeps the single row a scalar body yields, per outer row or outer value; a negative
     * non-constant bound fails.
     */
    BoundExpression limitGuard(BoundExpression lo, BoundExpression hi, OutputSchema input) throws SqlException {
        final int position = lo.getPosition();
        return limitPredicate(lo, hi, planNodes.constants.next().ofInt(1, position), planNodes.constants.next().ofInt(1, position),
                BoundReading.CHECKED, input);
    }

    /**
     * The LIMIT of a scalar aggregate keyed per outer row, which keeps the one row of each key or none.
     */
    LogicalPlan limitGuardFilter(LimitPlan limit, LogicalPlan input) throws SqlException {
        return planNodes.filters.next().of(input, limitGuard(limit.getLo(), limit.getHi(), input.getOutput()), limit.getPosition());
    }

    /**
     * Whether the LIMIT keeps the row at the 1-based rank among the {@code size} rows of its key in the body. A key may
     * belong to no outer row, so a bound only substitutes NULL here; {@link #addBoundChecks} rejects a negative one.
     */
    BoundExpression rankPredicate(BoundExpression lo, BoundExpression hi, BoundExpression rank, BoundExpression size, OutputSchema input)
            throws SqlException {
        return limitPredicate(lo, hi, rank, size, BoundReading.UNCHECKED, input);
    }

    AggregatePlan scalarAggregateBelow(ProjectPlan project) {
        final AggregatePlan aggregate = aggregateBelow(project);
        return aggregate == scalarAggregate ? aggregate : null;
    }

    /**
     * The projection of a body that is a keyless aggregate keyed only by the decorrelation, or null.
     */
    ProjectPlan scalarBody(LogicalPlan body) {
        final ProjectPlan project = topProjection(body);
        return project != null && scalarAggregate != null && scalarAggregateBelow(project) != null ? project : null;
    }

    /**
     * The checks {@link #addBoundChecks} recorded for the step, which it then forgets.
     */
    BoundExpression takeBoundChecks() {
        final BoundExpression checks = boundChecks;
        boundChecks = null;
        return checks;
    }

    /**
     * Forgets the driven inputs above {@code drivenBase} and the uncompensated scalars above
     * {@code uncompensatedBase}.
     */
    void truncateDriven(int drivenBase, int uncompensatedBase) {
        drivenInputs.setPos(drivenBase);
        drivenScalars.setPos(drivenBase);
        uncompensatedScalars.setPos(uncompensatedBase);
    }

    /**
     * The projection at the top of a body that wraps {@code scalar}, once the scalar's aggregate is keyed by the
     * decorrelation, or null.
     */
    ProjectPlan wrappedBody(LogicalPlan body, ProjectPlan scalar) {
        return scalarAggregate != null && scalarAggregateBelow(scalar) != null ? topProjection(body) : null;
    }

    /**
     * The scalar projection a body wraps, when the LEFT join's NULL is the value of every column of the body
     * over no rows but the bare counts: the body projects NULL-propagating calls over the scalar's
     * aggregates and reads its counts only bare, through column projections and a WHERE that keeps every count.
     */
    ProjectPlan wrappedScalar(LogicalPlan body) {
        if (!(body instanceof ProjectPlan top)) {
            return null;
        }
        LogicalPlan node = top.getChild();
        FilterPlan filter = null;
        while (!(node instanceof ProjectPlan project && isScalarProjection(project))) {
            if (filter == null && node instanceof FilterPlan f) {
                filter = f;
            } else if (!(filter == null && node instanceof ProjectPlan project && LogicalPlans.isColumnProjection(project))) {
                return null;
            }
            node = node.inputAt(0);
        }
        if (filter != null && !keepsEveryCount(filter.getPredicate(), project)) {
            return null;
        }
        for (int i = 0, n = top.getExpressions().size(); i < n; i++) {
            if (top.getOutput().isVisible(i) && !isWrappedScalarColumn(top.getExpressions().getQuick(i), top.getChild())) {
                return null;
            }
        }
        return project;
    }

    /**
     * The scalar projection under the single-input chain of the body whose WHERE drops the row of a count over
     * no rows, which then needs no compensation.
     */
    ProjectPlan zeroRejectingScalar(LogicalPlan body) {
        LogicalPlan node = body;
        while (node.inputCount() == 1 && !(node instanceof JoinPlan)) {
            if (node instanceof FilterPlan filter && filter.getChild() instanceof ProjectPlan project && isScalarProjection(project)
                    && rejectsZeroCount(filter.getPredicate(), project)) {
                return project;
            }
            node = node.inputAt(0);
        }
        return null;
    }

    /**
     * How {@link #limitPredicate} reads a LIMIT bound: through {@link #function}, which reads the bound, or its NULL
     * substitute where the bound is NULL.
     */
    private enum BoundReading {
        /**
         * Fails a negative bound at execution, see {@link io.questdb.griffin.engine.functions.math.LateralLimitFunctionFactory}.
         */
        CHECKED("__lateral_limit"),
        /**
         * Reads a negative bound as it is.
         */
        UNCHECKED("coalesce");

        private final String function;

        BoundReading(String function) {
            this.function = function;
        }
    }
}
