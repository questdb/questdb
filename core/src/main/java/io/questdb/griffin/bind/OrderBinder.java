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

package io.questdb.griffin.bind;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.OrderDirection;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.bind.BindContext.*;
import static io.questdb.griffin.bind.TemporalJoinBinder.designateTimestampOffset;

final class OrderBinder implements Mutable {
    private final BindContext ctx;
    private final SampleByBinder sampleByBinder;
    private final ObjList<ExpressionNode> selectExpressions = new ObjList<>();

    OrderBinder(BindContext ctx, SampleByBinder sampleByBinder) {
        this.ctx = ctx;
        this.sampleByBinder = sampleByBinder;
    }

    @Override
    public void clear() {
        selectExpressions.clear();
    }

    private static boolean isRepeatedColumn(ProjectPlan project, int columnId) {
        int count = 0;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression column && column.getColumnId() == columnId) {
                count++;
            }
        }
        return count > 1;
    }

    private static int orderSourceIndex(ProjectPlan project, int index, OutputSchema input) {
        if (project.getExpressions().getQuick(index) instanceof ColumnExpression column) {
            return input.getColumnIndexById(column.getColumnId());
        }
        throw new IllegalStateException("source order over a computed projection");
    }

    private static void validateLimitType(int type, boolean isConstantOrRuntimeConstant, int position) throws SqlException {
        if (!isConstantOrRuntimeConstant || !ColumnType.isConvertibleFrom(type, ColumnType.LONG)) {
            throw SqlException.$(position, "LIMIT expressions must be convertible to INT");
        }
        switch (type) {
            case ColumnType.LONG, ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.UNDEFINED -> {
            }
            default -> throw SqlException.$(position, "invalid type: ").put(ColumnType.nameOf(type));
        }
    }

    private LogicalPlan bindOutputOrder(
            QueryModel model, LogicalPlan sourcePlan, ProjectPlan project, QueryModel source, CharSequence scopeAlias,
            ObjList<ExpressionNode> orderExpressions, @Nullable IntList orderColumnIds, ProjectPlan subsampleOrdering,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final IntList orderOutputIndexes = scope.orderOutputIndexes();
        final int visibleCount = project.getExpressions().size();
        final OutputSchema sourceScope = orderExpressions == null ? sourcePlan.getOutput() : ctx.windowBindingScope(sourcePlan.getOutput());
        ProjectPlan ordering = subsampleOrdering;
        orderOutputIndexes.clear();
        final SortPlan sort = ctx.planNodes.sorts.next().of(project, source.getOrderByPosition());
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode originalOrder = source.getOrderBy().getQuick(i);
            ExpressionNode order = orderExpressions == null ? originalOrder : orderExpressions.getQuick(i);
            final int directColumnId = orderColumnIds != null && i < orderColumnIds.size() ? orderColumnIds.getQuick(i) : -1;
            int index;
            if (directColumnId >= 0) {
                final int sourceIndex = sourcePlan.getOutput().getColumnIndexById(directColumnId);
                assert sourceIndex >= 0 : "order column id missing from source plan";
                int projectIndex = LogicalPlans.projectedColumnIndex(project, directColumnId);
                if (projectIndex < 0) {
                    projectIndex = project.getExpressions().size();
                    ctx.addProjection(
                            project,
                            ctx.planNodes.columns.next().of(directColumnId, sourcePlan.getOutput().getColumnType(sourceIndex), order.position),
                            sourcePlan.getOutput().getMetadata(sourceIndex),
                            sourcePlan.getOutput().getColumnName(sourceIndex),
                            false
                    );
                }
                if (ordering != null) {
                    final int projColId = project.getOutput().getColumnId(projectIndex);
                    index = LogicalPlans.projectedColumnIndex(ordering, projColId);
                    if (index < 0) {
                        index = ordering.getExpressions().size();
                        ctx.addProjection(
                                ordering,
                                ctx.planNodes.columns.next().of(projColId, project.getOutput().getColumnType(projectIndex), order.position),
                                project.getOutput().getMetadata(projectIndex),
                                project.getOutput().getColumnName(projectIndex),
                                false
                        );
                    }
                } else {
                    index = projectIndex;
                }
            } else {
                index = orderProjectionIndex(order, project.getOutput(), visibleCount);
                if (index < 0) {
                    index = resolveOrderIndex(originalOrder, model != null && originalOrder.type != ExpressionNode.LITERAL
                                    ? (orderColumnIds != null ? originalSelectExpressions(model) : selectExpressions(model)) : null,
                            sourcePlan.getOutput(), source, null, source.getOrderBy(), i);
                }
                if (index < 0 && isOuterOrderKey(order, sourceScope, scopeAlias, executionContext)) {
                    continue;
                }
                if (index < 0) {
                    if (ordering == null && hasOrderAliasReference(order, sourceScope, project, visibleCount)
                            && canBindOrderAliases(sourceScope, project, source, scopeAlias, visibleCount)) {
                        ordering = createOrderProjection(project, source.getOrderByPosition());
                    }
                    final BoundExpression expression;
                    OutputSchema nested = null;
                    CharSequence hiddenName = order.type == ExpressionNode.LITERAL ? unqualified(order, sourceScope) : order.token;
                    if (ordering != null) {
                        final BindScope.SubstitutionScope substitution = scope.substitution();
                        substitution.nodes.clear();
                        substitution.columns.clear();
                        collectOrderSubstitutions(order, sourceScope, scopeAlias, project, visibleCount,
                                source.getSubsample() != null && orderColumnIds == null, null, null);
                        expression = ctx.functionBinder.bind(order, project.getOutput(), null,
                                substitution.nodes, substitution.columns, executionContext);
                        if (expression instanceof ColumnExpression column) {
                            index = LogicalPlans.projectedColumnIndex(ordering, column.getColumnId());
                        }
                    } else if (order.type == ExpressionNode.LITERAL) {
                        final int sourceIndex = ctx.bindColumnIndex(order, sourceScope, scopeAlias);
                        final int columnId = sourcePlan.getOutput().getColumnId(sourceIndex);
                        index = LogicalPlans.projectedColumnIndex(project, columnId);
                        expression = index < 0 ? ctx.planNodes.columns.next().of(columnId, sourcePlan.getOutput().getColumnType(sourceIndex), order.position) : null;
                        nested = sourcePlan.getOutput().getMetadata(sourceIndex);
                        hiddenName = sourcePlan.getOutput().getColumnName(sourceIndex);
                    } else {
                        expression = ctx.functionBinder.bind(order, sourceScope, scopeAlias, executionContext);
                    }
                    if (index < 0) {
                        final ProjectPlan target = ordering == null ? project : ordering;
                        index = target.getExpressions().size();
                        ctx.addProjection(target, expression, nested, order.type == ExpressionNode.LITERAL ? hiddenName
                                : SqlUtil.createColumnAlias(ctx.characterStore, order.token, FunctionBinder.qualifierEnd(order, sourceScope), scope.aliases, scope.aliasSequences, true), false);
                    }
                }
            }
            orderOutputIndexes.add(index);
            addSortKey(sort, (ordering == null ? project : ordering).getOutput(), index, source.getOrderByDirection().getQuick(i), order.position);
        }
        if (subsampleOrdering != null) {
            subsampleOrdering.replaceInput(0, sampleByBinder.bindSubsample(project, sourcePlan, source, executionContext));
        }
        final ProjectPlan sortInput = ordering == null ? project : ordering;
        final OutputSchema output = sortInput.getOutput();
        final OutputSchema projectInput = project.getChild().getOutput();
        final int timestampIndex = projectInput.getTimestampIndex();
        if (timestampIndex >= 0) {
            final int timestampId = projectInput.getColumnId(timestampIndex);
            final CharSequence timestampName = projectInput.getColumnName(timestampIndex);
            final int firstOrderId = sort.getColumnIds().size() > 0 ? sort.getColumnIds().getQuick(0) : -1;
            boolean isTimestampSet = false;
            for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                if (project.getExpressions().getQuick(i) instanceof ColumnExpression column && column.getColumnId() == timestampId
                        && !scope.isNonTimestampReference(project.getOutput().getColumnId(i))
                        && (!isTimestampSet || project.getOutput().getColumnId(i) == firstOrderId
                        || Chars.equalsIgnoreCase(project.getOutput().getColumnName(i), timestampName))) {
                    project.getOutput().setTimestampIndex(i);
                    isTimestampSet = true;
                }
            }
        }
        if (ordering != null) {
            final int projectedTimestampId = project.getOutput().getTimestampColumnId();
            for (int i = 0, n = ordering.getExpressions().size(); i < n; i++) {
                if (ordering.getExpressions().getQuick(i) instanceof ColumnExpression column
                        && column.getColumnId() == projectedTimestampId) {
                    ordering.getOutput().setTimestampIndex(i);
                    break;
                }
            }
        }
        if (sort.getColumnIds().size() == 0) {
            return sortInput;
        }
        bindSortInput(sort, sortInput);
        if (visibleCount == output.getColumnCount()) {
            return sort;
        }
        return projectVisible(sort, sortInput, project);
    }

    private boolean canBindOrderAliases(
            OutputSchema input, ProjectPlan project, QueryModel source, CharSequence scopeAlias, int visibleCount
    ) throws SqlException {
        // ORDER BY exposes unselected bare source columns before resolving SELECT expressions. That scope
        // cannot reference computed output aliases, so the existing diagnostics apply.
        boolean isAvailable = true;
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            if (order.type != ExpressionNode.LITERAL || orderProjectionIndex(order, project.getOutput(), visibleCount) >= 0
                    || ctx.functionBinder.isOuterColumn(order, input, scopeAlias)) {
                continue;
            }
            final int projectedIndex = LogicalPlans.projectedColumnIndex(project, input.getColumnId(ctx.bindColumnIndex(order, input, scopeAlias)));
            isAvailable &= projectedIndex >= 0 && projectedIndex < visibleCount;
        }
        return isAvailable;
    }

    private ProjectPlan createOrderProjection(ProjectPlan input, int position) {
        ctx.scope().resetAliases(input.getOutput());
        return ctx.identityProjection(input, position);
    }

    private boolean hasOrderAliasReference(ExpressionNode expression, OutputSchema input, ProjectPlan project, int visibleCount) throws SqlException {
        if (expression == null) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return orderAliasIndex(expression, input, project, visibleCount, false) >= 0;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (hasOrderAliasReference(expression.operandAt(i), input, project, visibleCount)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the ORDER BY expression names a column of an enclosing LATERAL scope, which holds one value for all rows
     * the block returns and so orders none of them. Binds such a column, which validates its type and records the
     * reference.
     */
    private boolean isOuterOrderKey(ExpressionNode order, OutputSchema input, CharSequence scopeAlias, SqlExecutionContext executionContext) throws SqlException {
        if (!ctx.functionBinder.isOuterColumn(order, input, scopeAlias)) {
            return false;
        }
        validateOrderType(ctx.functionBinder.bind(order, input, scopeAlias, executionContext).getDataType(), order.position);
        return true;
    }

    private boolean isSameInputColumn(ExpressionNode left, ExpressionNode right, QueryModel source, OutputSchema groupingScope) {
        if (left.type != ExpressionNode.LITERAL || right.type != ExpressionNode.LITERAL || left.isWildcard() || right.isWildcard()) {
            return false;
        }
        return isSameColumn(left, right, groupingScope, source);
    }

    private int orderAliasIndex(
            ExpressionNode expression, OutputSchema input, ProjectPlan project, int visibleCount, boolean isAliasPreferred
    ) throws SqlException {
        // A bare ORDER BY name uses the output alias; names inside expressions prefer source columns,
        // except under SUBSAMPLE, whose ordering scope is the sampled output.
        return FunctionBinder.qualifierEnd(expression, project.getOutput()) < 0 && (isAliasPreferred || getColumnIndexQuiet(input, expression.token) < 0)
                ? orderProjectionIndex(expression, project.getOutput(), visibleCount) : -1;
    }

    /**
     * The projection index of the timestamp the ORDER BY sorts its sorted input by first, or -1 when the
     * input has no designated timestamp or the visible projection does not select the sorted column.
     */
    private int orderedTimestampIndex(ProjectPlan project, QueryModel source) throws SqlException {
        final BindScope scope = ctx.scope();
        final OutputSchema input = project.getChild().getOutput();
        final int inputTimestampIndex = input.getTimestampIndex();
        if (inputTimestampIndex < 0) {
            return -1;
        }
        final int index = orderProjectionIndex(source.getOrderBy().getQuick(0), project.getOutput(), project.getExpressions().size());
        if (index >= 0) {
            return index;
        }
        final int timestampId = input.getColumnId(inputTimestampIndex);
        final CharSequence timestampName = input.getColumnName(inputTimestampIndex);
        boolean hasOuterProjection = false;
        for (int i = 0, n = scope.projectionAliasIndexes.size(); i < n; i++) {
            if (scope.projectionAliasIndexes.getQuick(i) != i) {
                hasOuterProjection = true;
                break;
            }
        }
        int orderedIndex = -1;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression column && column.isDirectReference()
                    && column.getColumnId() == timestampId
                    && (!hasOuterProjection || Chars.equalsIgnoreCase(
                    project.getOutput().getColumnName(scope.projectionAliasIndexes.getQuick(i)), timestampName))) {
                orderedIndex = i;
            }
        }
        return orderedIndex;
    }

    static boolean hasComputedOrder(ProjectPlan project, QueryModel source) throws SqlException {
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            final int index = orderProjectionIndex(order, project.getOutput(), project.getExpressions().size());
            if (index >= 0 && !(project.getExpressions().getQuick(index) instanceof ColumnExpression)
                    || order.type != ExpressionNode.LITERAL && order.type != ExpressionNode.CONSTANT) {
                return true;
            }
        }
        return false;
    }

    static boolean hasProjectedOrder(ProjectPlan project, QueryModel source) throws SqlException {
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            final int dot = order.type == ExpressionNode.LITERAL ? FunctionBinder.qualifierEnd(order, project.getOutput()) : -1;
            if (orderProjectionIndex(order, project.getOutput(), project.getExpressions().size()) >= 0) {
                return true;
            }
            final int index = dot > 0 ? project.getOutput().getColumnIndexQuiet(order.token, dot + 1, order.token.length()) : -1;
            if (index >= 0 && project.getExpressions().getQuick(index) instanceof ColumnExpression column && !isRepeatedColumn(project, column.getColumnId())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether every ORDER BY expression of {@code source}, whose one select column {@code column} counts its rows, orders
     * one row as it is: a constant, a row count, see {@link BindContext#isRowCount}, or the name of the column.
     */
    boolean isRowCountOrder(QueryModel model, int columnIndex, QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        final CharSequence columnName = ctx.selectName(model, columnIndex);
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            if (order.type != ExpressionNode.CONSTANT && !ctx.isRowCount(order, executionContext)
                    && (order.type != ExpressionNode.LITERAL || FunctionBinder.qualifierEnd(order, null) >= 0
                    || !isNameSpelling(columnName, order.token))) {
                return false;
            }
        }
        return true;
    }

    static boolean isSelectedOrder(ProjectPlan project, QueryModel source, OutputSchema scope, CharSequence alias) throws SqlException {
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            if (orderProjectionIndex(order, project.getOutput(), project.getExpressions().size()) >= 0) {
                continue;
            }
            final int index = order.type == ExpressionNode.LITERAL ? FunctionBinder.findColumn(order, scope, alias) : -1;
            if (index < 0) {
                return false;
            }
            if (LogicalPlans.projectedColumnIndex(project, scope.getColumnId(index)) < 0) {
                return false;
            }
        }
        return source.getOrderBy().size() > 0;
    }

    static int orderProjectionIndex(ExpressionNode order, OutputSchema output, int visibleCount) throws SqlException {
        if (order.type == ExpressionNode.CONSTANT) {
            try {
                final int ordinal = Numbers.parseInt(order.token);
                if (ordinal < 1 || ordinal > visibleCount) {
                    final int index = getColumnIndexQuiet(output, order.token);
                    if (index >= 0 && index < visibleCount) {
                        return index;
                    }
                    throw SqlException.$(order.position, "order column position is out of range [max=")
                            .put(visibleCount).put(']');
                }
                return ordinal - 1;
            } catch (NumericException e) {
                final char first = order.token.charAt(0);
                if (first < '0' || first > '9') {
                    throw SqlException.invalidColumn(order.position, order.token);
                }
                if (Chars.indexOf(order.token, '.') >= 0) {
                    throw FunctionBinder.invalidQualifier(order.position);
                }
                final int index = getColumnIndexQuiet(output, order.token);
                if (index < 0 || index >= visibleCount) {
                    throw SqlException.invalidColumn(order.position, order.token);
                }
                return index;
            }
        }
        if (order.type == ExpressionNode.LITERAL && FunctionBinder.qualifierEnd(order, output) < 0) {
            final int index = getColumnIndexQuiet(output, order.token);
            return index < visibleCount ? index : -1;
        }
        return -1;
    }

    /**
     * Rejects a sort key of a type that does not compare.
     */
    static void validateOrderType(int type, int position) throws SqlException {
        if (!ColumnType.isComparable(type)) {
            throw SqlException.$(position, ColumnType.nameOf(type)).put(" is not a supported type in ORDER BY clause");
        }
    }

    /**
     * Adds column {@code index} of {@code output}, the sort's input, as a sort key in the model's {@code direction},
     * unless the sort has the key; the ORDER BY expression at {@code position} must be of a type that compares. A NULL
     * placement the direction carries stays only where it moves the NULLs from where the type sorts them, see
     * {@link SortKeyEncoder#isDefaultNullOrder}; {@link #bindSortInput} settles the rest once the sort's input is
     * final.
     */
    void addSortKey(SortPlan sort, OutputSchema output, int index, int direction, int position) throws SqlException {
        final int type = output.getColumnType(index);
        validateOrderType(type, position);
        final int columnId = output.getColumnId(index);
        if (!sort.getColumnIds().contains(columnId)) {
            final int key = sort.getColumnIds().size();
            final boolean isDescending = OrderDirection.isDescending(direction);
            final boolean isNullsFirst = OrderDirection.isNullsFirst(direction);
            sort.getColumnIds().add(columnId);
            sort.getDirections().add(isDescending ? SortDirection.DESCENDING : SortDirection.ASCENDING);
            sort.getKeyPositions().extendAndSet(key, position);
            if (OrderDirection.hasNullOrder(direction) && !SortKeyEncoder.isDefaultNullOrder(type, isDescending, isNullsFirst)) {
                sort.setNullPlacement(key, isNullsFirst ? NullPlacement.FIRST : NullPlacement.LAST);
            }
        }
    }

    BoundExpression bindLimit(ExpressionNode expression, SqlExecutionContext executionContext) throws SqlException {
        if (ctx.isAggregate(expression)) {
            throw SqlException.$(expression.position, "LIMIT expressions must be convertible to INT");
        }
        final BoundExpression bound = ctx.functionBinder.bind(expression, ctx.emptySchema, null, ColumnType.LONG, executionContext);
        validateLimitType(bound.getDataType(),
                (bound.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0 || LogicalPlans.hasOuterColumn(bound),
                expression.position);
        return bound;
    }

    LogicalPlan bindLimit(LogicalPlan input, QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        if (model.getLimitLo() == null && model.getLimitHi() == null) {
            // a sort of the batch engine keeps the rows of a LIMIT of an outer query too
            if (executionContext.getQueryEngine() != QueryEngine.BATCH && LogicalPlans.skipProjects(input) instanceof SortPlan sort) {
                sort.markUnlimited();
            }
            return input;
        }
        final int position = model.getLimitLo() != null ? model.getLimitLo().position : model.getLimitHi().position;
        final BoundExpression lo = model.getLimitLo() == null ? ctx.planNodes.constants.next().ofLong(0, position) : bindLimit(model.getLimitLo(), executionContext);
        final BoundExpression hi = model.getLimitHi() == null ? null : bindLimit(model.getLimitHi(), executionContext);
        final LimitPlan limit = ctx.planNodes.limits.next().of(input, lo, hi, position);
        limit.deriveOutput();
        ctx.stopTimestampIntrinsics(limit.getOutput());
        return limit;
    }

    LogicalPlan bindLimit(LogicalPlan input, QueryModel model, boolean isOrderBound, SqlExecutionContext executionContext) throws SqlException {
        return isOrderBound ? bindLimit(input, model, executionContext) : input;
    }

    /**
     * Sorts the block's output by its ORDER BY. A block with SUBSAMPLE samples its output below the sort.
     */
    LogicalPlan bindOutputOrder(
            QueryModel model, LogicalPlan sourcePlan, ProjectPlan project, QueryModel source,
            CharSequence scopeAlias, ObjList<ExpressionNode> orderExpressions, SqlExecutionContext executionContext
    ) throws SqlException {
        return bindOutputOrder(model, sourcePlan, project, source, scopeAlias, orderExpressions, null, executionContext);
    }

    LogicalPlan bindOutputOrder(
            QueryModel model, LogicalPlan sourcePlan, ProjectPlan project, QueryModel source,
            CharSequence scopeAlias, ObjList<ExpressionNode> orderExpressions, @Nullable IntList orderColumnIds,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ProjectPlan subsampleOrdering = source.getSubsample() != null ? createOrderProjection(project, source.getOrderByPosition()) : null;
        return bindOutputOrder(model, sourcePlan, project, source, scopeAlias, orderExpressions, orderColumnIds, subsampleOrdering, executionContext);
    }

    LogicalPlan bindProjectionOrder(
            @Nullable QueryModel model,
            LogicalPlan sourcePlan,
            ProjectPlan project,
            QueryModel source,
            @Nullable CharSequence scopeAlias,
            @Nullable ObjList<ExpressionNode> orderExpressions,
            boolean isOrderBound,
            boolean isOutputOrdered,
            boolean isSourceOrderAllowed,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bindProjectionOrder(
                model, sourcePlan, project, source, scopeAlias, orderExpressions, null,
                isOrderBound, isOutputOrdered, isSourceOrderAllowed, executionContext
        );
    }

    LogicalPlan bindProjectionOrder(
            @Nullable QueryModel model,
            LogicalPlan sourcePlan,
            ProjectPlan project,
            QueryModel source,
            @Nullable CharSequence scopeAlias,
            @Nullable ObjList<ExpressionNode> orderExpressions,
            @Nullable IntList orderColumnIds,
            boolean isOrderBound,
            boolean isOutputOrdered,
            boolean isSourceOrderAllowed,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (isOrderBound && isOutputOrdered) {
            return bindOutputOrder(model, sourcePlan, project, source, scopeAlias, orderExpressions, orderColumnIds, executionContext);
        }
        return isOrderBound && isSourceOrderAllowed
                ? bindSourceOrder(sourcePlan, project, source, scopeAlias, executionContext)
                : designateTimestamp(project);
    }

    /**
     * Applies post-projection ORDER BY (or timestamp designation) and optional LIMIT for a query block.
     */
    LogicalPlan finishProjection(
            QueryModel model,
            LogicalPlan sourcePlan,
            ProjectPlan project,
            QueryModel source,
            @Nullable CharSequence scopeAlias,
            @Nullable ObjList<ExpressionNode> orderExpressions,
            boolean isOrderBound,
            boolean isOutputOrdered,
            boolean isSourceOrderAllowed,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return finishProjection(
                model, sourcePlan, project, source, scopeAlias, orderExpressions, null,
                isOrderBound, isOutputOrdered, isSourceOrderAllowed, executionContext
        );
    }

    LogicalPlan finishProjection(
            QueryModel model,
            LogicalPlan sourcePlan,
            ProjectPlan project,
            QueryModel source,
            @Nullable CharSequence scopeAlias,
            @Nullable ObjList<ExpressionNode> orderExpressions,
            @Nullable IntList orderColumnIds,
            boolean isOrderBound,
            boolean isOutputOrdered,
            boolean isSourceOrderAllowed,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final LogicalPlan ordered = bindProjectionOrder(
                model, sourcePlan, project, source, scopeAlias, orderExpressions, orderColumnIds,
                isOrderBound, isOutputOrdered, isSourceOrderAllowed, executionContext
        );
        return bindLimit(ordered, model, isOrderBound, executionContext);
    }

    LogicalPlan bindRowCount(QueryModel model, QueryModel source, LogicalPlan input, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode expression = ctx.selectAst(model, 0);
        final FunctionExpression count = ctx.functionBinder.bindAggregate(ctx.rowCountCall(expression, executionContext), input.getOutput(), sourceAlias(source), executionContext);
        final AggregatePlan aggregate = ctx.aggregate(input, expression.position);
        aggregate.getAggregates().add(count);
        // The output keeps the SELECT name an enclosing query reads; the count factory names its column count under
        // any spelling, see PlanToFactoryRules.factoryColumnName.
        aggregate.getOutput().add(ctx.planNodes.nextColumnId(), ctx.createOutputName(ctx.selectName(model, 0)), count.getDataType(), true);
        final boolean isOrderBound = !ctx.hasDeferredOrder(source);
        LogicalPlan result = aggregate;
        if (isOrderBound && source.getOrderBy().size() > 0) {
            final SortPlan sort = ctx.planNodes.sorts.next().of(aggregate, source.getOrderByPosition());
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                final ExpressionNode order = source.getOrderBy().getQuick(i);
                if (orderProjectionIndex(order, aggregate.getOutput(), 1) < 0 && !ctx.isRowCount(order, executionContext)) {
                    throw new IllegalStateException("unresolved row count order");
                }
                if (i == 0) {
                    addSortKey(sort, aggregate.getOutput(), 0, source.getOrderByDirection().getQuick(i), order.position);
                }
            }
            bindSortInput(sort, aggregate);
            result = sort;
        }
        return bindLimit(result, model, isOrderBound, executionContext);
    }

    /**
     * Sets {@code input}, the final input of the sort, under the sort once its NULL placements hold: a placement on a key
     * that holds the designated timestamp of a table, which holds no NULL, see {@link LogicalPlans#isTableTimestamp},
     * changes nothing and goes; one that stays needs the encoded sort, the only sort that places NULLs, so every key
     * must encode, see {@link SortPlan#getNullPlacement}.
     */
    void bindSortInput(SortPlan sort, LogicalPlan input) throws SqlException {
        boolean isPlaced = false;
        for (int i = 0, n = sort.getNullPlacements().size(); i < n; i++) {
            if (sort.getNullPlacement(i) != null) {
                if (LogicalPlans.isTableTimestamp(input, sort.getColumnIds().getQuick(i))) {
                    sort.setNullPlacement(i, null);
                } else {
                    isPlaced = true;
                }
            }
        }
        if (isPlaced) {
            final OutputSchema output = input.getOutput();
            for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
                final int type = output.getColumnType(output.getColumnIndexById(sort.getColumnIds().getQuick(i)));
                if (!SortKeyEncoder.isEncodable(ColumnType.tagOf(type))) {
                    throw SqlException.$(sort.getKeyPosition(i), ColumnType.nameOf(type)).put(" is not a supported type in ORDER BY clause");
                }
            }
        }
        sort.replaceInput(0, input);
    }

    /**
     * Sorts the projection's input by the ORDER BY, so the projection keeps the order, and designates
     * the projected timestamp.
     */
    LogicalPlan bindSourceOrder(
            LogicalPlan sourcePlan, ProjectPlan project, QueryModel source, CharSequence scopeAlias, SqlExecutionContext executionContext
    ) throws SqlException {
        if (source.getOrderBy().size() == 0) {
            return designateTimestamp(project);
        }
        final SortPlan sort = ctx.planNodes.sorts.next().of(project.getChild(), source.getOrderByPosition());
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            final int projectionIndex = orderProjectionIndex(order, project.getOutput(), project.getExpressions().size());
            final int index;
            if (projectionIndex >= 0) {
                index = orderSourceIndex(project, projectionIndex, sourcePlan.getOutput());
            } else {
                if (order.type != ExpressionNode.LITERAL) {
                    throw new IllegalStateException("source order over an unresolved expression");
                }
                if (isOuterOrderKey(order, sourcePlan.getOutput(), scopeAlias, executionContext)) {
                    continue;
                }
                index = ctx.bindColumnIndex(order, sourcePlan.getOutput(), scopeAlias);
            }
            addSortKey(sort, sourcePlan.getOutput(), index, source.getOrderByDirection().getQuick(i), order.position);
        }
        if (sort.getColumnIds().size() == 0) {
            return designateTimestamp(project);
        }
        bindSortInput(sort, sort.getChild());
        if (sort.getChild() instanceof WindowPlan window) {
            window.markSelectOrdered();
        }
        project.replaceInput(0, sort);
        final int orderedIndex = orderedTimestampIndex(project, source);
        if (orderedIndex >= 0) {
            designateTimestamp(project, orderedIndex);
        } else {
            // Source ordering needed a hidden output absent from the visible projection;
            // projecting the same value through another alias does not retain its designation.
            project.getOutput().setTimestampIndex(-1);
            if (sort.getOutput().getTimestampIndex() >= 0) {
                project.markTimestampSuppressed();
            }
        }
        return project;
    }

    /**
     * Sorts the block's output that SUBSAMPLE then samples.
     */
    LogicalPlan bindSubsampleInputOrder(
            QueryModel model, LogicalPlan sourcePlan, ProjectPlan project, QueryModel source, CharSequence scopeAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bindOutputOrder(model, sourcePlan, project, source, scopeAlias, null, null, null, executionContext);
    }

    /**
     * Collects the substitutions that bind an ORDER BY expression over the columns of {@code project}. With
     * {@code selected}, a window call that spells a selected expression reads that expression's column.
     */
    void collectOrderSubstitutions(
            ExpressionNode expression, OutputSchema input, CharSequence scopeAlias, ProjectPlan project, int visibleCount,
            boolean isAliasPreferred, ObjList<ExpressionNode> selected, QueryModel source
    ) throws SqlException {
        final BindScope.SubstitutionScope substitution = ctx.scope().substitution();
        if (expression == null) {
            return;
        }
        if (selected != null && expression.windowExpression != null) {
            final int index = selectedOrderIndex(expression, selected, input, source, null);
            assert index >= 0;
            final OutputSchema output = project.getOutput();
            substitution.nodes.add(expression);
            substitution.columns.add(ctx.planNodes.columns.next().of(output.getColumnId(index), output.getColumnType(index), expression.position));
            return;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            int index = orderAliasIndex(expression, input, project, visibleCount, isAliasPreferred);
            if (index < 0 && ctx.functionBinder.isOuterColumn(expression, input, scopeAlias)) {
                return;
            }
            if (index < 0) {
                final int sourceIndex = ctx.bindColumnIndex(expression, input, scopeAlias);
                final int columnId = input.getColumnId(sourceIndex);
                index = LogicalPlans.projectedColumnIndex(project, columnId);
                if (index < 0) {
                    index = project.getExpressions().size();
                    ctx.addProjection(project, ctx.planNodes.columns.next().of(columnId, input.getColumnType(sourceIndex), expression.position),
                            input.getMetadata(sourceIndex), input.getColumnName(sourceIndex), false);
                }
            }
            final OutputSchema output = project.getOutput();
            substitution.nodes.add(expression);
            substitution.columns.add(ctx.planNodes.columns.next().of(output.getColumnId(index), output.getColumnType(index), expression.position));
            return;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            collectOrderSubstitutions(expression.operandAt(i), input, scopeAlias, project, visibleCount, isAliasPreferred, selected, source);
        }
    }

    /**
     * Designates the projected timestamp of a projection that keeps its input's order.
     */
    ProjectPlan designateTimestamp(ProjectPlan project) {
        designateTimestamp(project, -1);
        return project;
    }

    /**
     * Designates the projected timestamp of a projection that keeps its input's order, preferring the column at
     * {@code orderedProjectionIndex}, the key the rows are sorted by first, or -1 for none. Only a column that passes
     * the input's timestamp through with its type takes the designation. An UPDATE that assigns the timestamp to a
     * LONG column converts it there, see {@link LogicalPlans#updateColumnType}, so that column designates nothing; one
     * that assigns it to a TIMESTAMP_NS column passes it through unconverted and converts its precision as it writes.
     */
    void designateTimestamp(ProjectPlan project, int orderedProjectionIndex) {
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        // Projection keeps fresh output identities; timestamp designation maps through
        // its explicit column references.
        output.setTimestampIndex(-1);
        final int inputTimestampIndex = input.getTimestampIndex();
        if (inputTimestampIndex < 0) {
            return;
        }
        final int timestampId = input.getColumnId(inputTimestampIndex);
        final int timestampType = input.getColumnType(inputTimestampIndex);
        final CharSequence timestampName = input.getColumnName(inputTimestampIndex);
        final int preferredTimestampIndex = output.getColumnIndexById(ctx.scope().preferredTimestampColumnId);
        // A computed projection designates the last plain reference, as the virtual factory does.
        final boolean isLastReference = !LogicalPlans.isColumnReferenceProjection(project);
        boolean hasTimestampCandidate = false;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression column && column.getColumnId() == timestampId
                    && output.getColumnType(i) == timestampType) {
                if (!column.isCast()) {
                    hasTimestampCandidate = true;
                }
                if ((column.isDirectReference() || i == orderedProjectionIndex)
                        && (preferredTimestampIndex < 0 || orderedProjectionIndex >= 0 || i == preferredTimestampIndex)
                        && !ctx.scope().isTranslatingCopy(output.getColumnId(i))
                        && !ctx.scope().isNonTimestampReference(output.getColumnId(i))) {
                    if (i == orderedProjectionIndex
                            || output.getTimestampIndex() < 0
                            || orderedProjectionIndex < 0 && (isLastReference
                            || Chars.equalsIgnoreCase(output.getColumnName(i), timestampName))) {
                        output.setTimestampIndex(i);
                    }
                }
            }
        }
        designateTimestampOffset(project);
        if (output.getTimestampIndex() < 0 && hasTimestampCandidate) {
            project.markTimestampSuppressed();
        }
    }

    /**
     * The index an earlier ORDER BY expression, one of the first {@code i} of {@code orders} spelled as
     * {@code order}, resolved to, else -1.
     */
    int earlierOrderIndex(ExpressionNode order, ObjList<ExpressionNode> orders, int i) {
        for (int k = 0; k < i; k++) {
            if (ExpressionNode.compareNodesExact(order, orders.getQuick(k))) {
                return ctx.scope().orderOutputIndexes().getQuick(k);
            }
        }
        return -1;
    }

    LogicalPlan projectBeforeDeclaredOrder(LogicalPlan input) {
        if (!(input instanceof ProjectPlan project) || !(project.getChild() instanceof SortPlan sort) || project.hasTimestampDeclaration()) {
            return input;
        }
        if (!LogicalPlans.isColumnReferenceProjection(project)) {
            return input;
        }
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            if (LogicalPlans.projectedColumnIndex(project, sort.getColumnIds().getQuick(i)) < 0) {
                return input;
            }
        }
        // Preserve the declared source's translated sort keys and narrow its
        // record before sorting. Every key must survive this pure projection.
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            final int index = LogicalPlans.projectedColumnIndex(project, sort.getColumnIds().getQuick(i));
            sort.getColumnIds().setQuick(i, project.getOutput().getColumnId(index));
        }
        project.replaceInput(0, sort.getChild());
        project.getOutput().setTimestampIndex(LogicalPlans.projectedColumnIndex(project, project.getChild().getOutput().getTimestampColumnId()));
        sort.replaceInput(0, project);
        return sort;
    }

    /**
     * Projects, under fresh ids, the visible columns of {@code sortInput}, the projection that also carries hidden
     * ORDER BY keys, above {@code input}, the sort over it or that projection itself; the columns take the positions
     * of {@code positions}, the block's select projection, and the one {@code input} designates stays designated.
     */
    ProjectPlan projectVisible(LogicalPlan input, ProjectPlan sortInput, ProjectPlan positions) {
        final OutputSchema output = sortInput.getOutput();
        final ProjectPlan visible = ctx.planNodes.projects.next().of(input, positions.getPosition());
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (output.isVisible(i)) {
                visible.getExpressions().add(ctx.planNodes.columns.next().of(output.getColumnId(i), output.getColumnType(i), positions.getExpressions().getQuick(i).getPosition()));
                visible.getOutput().addColumnAs(output, i, ctx.planNodes.nextColumnId(), output.getColumnName(i), true);
                final int last = visible.getOutput().getColumnCount() - 1;
                ctx.inheritTimestampBinding(output.getColumnId(i), visible.getOutput().getColumnId(last));
                if (i == input.getOutput().getTimestampIndex()) {
                    visible.getOutput().setTimestampIndex(last);
                }
            }
        }
        return visible;
    }

    /**
     * The projection index the ORDER BY expression {@code order}, the {@code i}-th of {@code orders}, resolves to
     * beyond its ordinal or alias: that of the expression of {@code selected} it spells, when the block matches
     * its ORDER BY against its select list, else that of the earlier identical ORDER BY expression, else -1.
     */
    int resolveOrderIndex(
            ExpressionNode order, ObjList<ExpressionNode> selected, OutputSchema input, QueryModel source, GroupingPlan aggregate,
            ObjList<ExpressionNode> orders, int i
    ) {
        final int index = selected == null ? -1 : selectedOrderIndex(order, selected, input, source, aggregate);
        return index >= 0 ? index : earlierOrderIndex(order, orders, i);
    }

    /**
     * The select expressions of the model, in select order; a borrowed list the next call overwrites.
     */
    ObjList<ExpressionNode> selectExpressions(QueryModel model) {
        selectExpressions.clear();
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            selectExpressions.add(ctx.selectAst(model, i));
        }
        return selectExpressions;
    }

    ObjList<ExpressionNode> originalSelectExpressions(QueryModel model) {
        selectExpressions.clear();
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            selectExpressions.add(model.getColumns().getQuick(i).getAst());
        }
        return selectExpressions;
    }

    /**
     * The output index of the expression of {@code selected} that {@code order} spells, a wildcard counting the
     * columns it expands to in {@code input}; under {@code aggregate}, else of the selected column that names the
     * same input column. -1 when none does.
     */
    int selectedOrderIndex(ExpressionNode order, ObjList<ExpressionNode> selected, OutputSchema input, QueryModel source, GroupingPlan aggregate) {
        OutputSchema groupingScope = null;
        for (int pass = 0, passes = aggregate == null ? 1 : 2; pass < passes; pass++) {
            if (pass == 1) {
                groupingScope = AggregateBinder.groupingScope(ctx, aggregate);
            }
            int outputIndex = 0;
            for (int k = 0, n = selected.size(); k < n; k++) {
                final ExpressionNode expression = selected.getQuick(k);
                if (pass == 0 ? ExpressionNode.compareNodesExact(order, expression) : isSameInputColumn(order, expression, source, groupingScope)) {
                    return outputIndex;
                }
                outputIndex += expression.isWildcard() ? ctx.wildcardExpansionCount(expression, input, source) : 1;
            }
        }
        return -1;
    }
}
