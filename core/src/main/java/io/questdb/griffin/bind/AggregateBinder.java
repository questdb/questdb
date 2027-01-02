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
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.bind.BindContext.*;
import static io.questdb.griffin.bind.OrderBinder.orderProjectionIndex;

final class AggregateBinder implements Mutable {
    private final ObjList<ExpressionNode> aggregateNodeStack = new ObjList<>();
    private final IntHashSet columnIds = new IntHashSet();
    private final IntObjHashMap<ExpressionNode> columnSpellings = new IntObjHashMap<>();
    private final BindContext ctx;
    // the grouping key that each WHEN of a CASE repeats, null for none, see spellCaseConditions
    private final ObjList<ExpressionNode> conditionKeys = new ObjList<>();
    private final StringSink groupingSetForm = new StringSink();
    private final CharSequenceHashSet groupingSetForms = new CharSequenceHashSet();
    private final IntList groupingSetKeys = new IntList();
    private final ObjHashSet<ExpressionNode> havingValues = new ObjHashSet<>();
    private final ObjList<ExpressionNode> horizonGroupingKeys = new ObjList<>();
    // the calls and operators whose operands a walk of an expression has yet to visit
    private final ObjList<ExpressionNode> operandNodes = new ObjList<>();
    private final SqlBinder binder;
    private final OrderBinder orderBinder;
    private final SampleByBinder sampleByBinder;
    private final IntList windowAliasColumnIds = new IntList();
    private ProjectPlan windowAliasProject;
    private LogicalPlan windowBasePlan;

    AggregateBinder(BindContext ctx, SqlBinder binder, OrderBinder orderBinder, SampleByBinder sampleByBinder) {
        this.ctx = ctx;
        this.binder = binder;
        this.orderBinder = orderBinder;
        this.sampleByBinder = sampleByBinder;
    }

    @Override
    public void clear() {
        aggregateNodeStack.clear();
        columnIds.clear();
        columnSpellings.clear();
        conditionKeys.clear();
        groupingSetForm.clear();
        groupingSetForms.clear();
        groupingSetKeys.clear();
        havingValues.clear();
        horizonGroupingKeys.clear();
        operandNodes.clear();
        windowAliasColumnIds.clear();
        windowAliasProject = null;
        windowBasePlan = null;
    }

    /**
     * {@code bound}, the binding of {@code call}, a collected aggregate, see {@link #bindAggregateCall}, as the
     * aggregate it resolves to.
     *
     * @throws SqlException when {@code call} resolves to a function that does not aggregate
     */
    static FunctionExpression checkAggregate(BoundExpression bound, ExpressionNode call) throws SqlException {
        if (bound instanceof FunctionExpression function && function.isAggregate()) {
            return function;
        }
        throw SqlException.$(call.position, "expected aggregate function [col=").put(call).put(']');
    }

    /**
     * The scope expressions over the input of {@code aggregate} bind in: its input's output, or over a window input
     * the scope that also resolves its hidden columns, see {@link BindContext#windowBindingScope}.
     */
    static OutputSchema groupingScope(BindContext ctx, GroupingPlan aggregate) {
        final OutputSchema input = aggregate.getChild().getOutput();
        return aggregate.getChild() instanceof WindowPlan ? ctx.windowBindingScope(input) : input;
    }

    private static boolean containsNode(ExpressionNode expression, ExpressionNode node) {
        if (expression == null) {
            return false;
        }
        if (ExpressionNode.compareNodesExact(expression, node)) {
            return true;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (containsNode(expression.operandAt(i), node)) {
                return true;
            }
        }
        return false;
    }

    static boolean hasColumnOutsideQueries(@Nullable ExpressionNode expression) {
        if (expression == null || expression.type == ExpressionNode.QUERY) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return true;
        }
        if (SqlKeywords.isCastKeyword(expression.token) || Chars.equals(expression.token, "::")) {
            return hasColumnOutsideQueries(expression.lhs);
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (hasColumnOutsideQueries(expression.operandAt(i))) {
                return true;
            }
        }
        return false;
    }

    static boolean hasQuery(@Nullable ExpressionNode expression) {
        if (expression == null) {
            return false;
        }
        if (expression.type == ExpressionNode.QUERY) {
            return true;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (hasQuery(expression.operandAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether two constants spell one value: quoted text the same way, and a number, a type or a keyword such as TRUE in
     * any case, a number with any digit separators as well.
     */
    private static boolean equalConstants(CharSequence left, CharSequence right) {
        if (Chars.indexOf(left, '\'') > -1 || Chars.indexOf(right, '\'') > -1) {
            return Chars.equals(left, right);
        }
        final boolean isNumber = isNumberSpelling(left) && isNumberSpelling(right);
        final int leftLength = left.length();
        final int rightLength = right.length();
        int i = 0;
        int k = 0;
        while (true) {
            while (isNumber && i < leftLength && left.charAt(i) == '_') {
                i++;
            }
            while (isNumber && k < rightLength && right.charAt(k) == '_') {
                k++;
            }
            if (i == leftLength || k == rightLength) {
                return i == leftLength && k == rightLength;
            }
            if (Character.toLowerCase(left.charAt(i++)) != Character.toLowerCase(right.charAt(k++))) {
                return false;
            }
        }
    }

    /**
     * Whether two calls or operators name one function: the same name in any case, or the two spellings of inequality.
     */
    private static boolean equalOperators(CharSequence left, CharSequence right) {
        return Chars.equalsIgnoreCase(left, right)
                || FunctionResolver.isNotEqualsOperator(left) && FunctionResolver.isNotEqualsOperator(right);
    }

    private static int findAggregateProjection(ProjectPlan project, BoundExpression expression) {
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final BoundExpression candidate = project.getExpressions().getQuick(i);
            if (candidate == expression || candidate instanceof ColumnExpression left && expression instanceof ColumnExpression right
                    && left.getColumnId() == right.getColumnId()) {
                return i;
            }
        }
        return -1;
    }

    private static boolean hasDirectTableInput(QueryModel source) {
        final ObjList<QueryModel> joinModels = source.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            if (joinModels.getQuick(i).getNestedModel() != null) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasEmptyGroupingSet(ObjList<IntList> groupingSets) {
        for (int i = 0, n = groupingSets.size(); i < n; i++) {
            if (groupingSets.getQuick(i).size() == 0) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasUnprojectedGroupingKey(GroupingPlan aggregate, ProjectPlan project) {
        final OutputSchema output = aggregate.getOutput();
        for (int k = 0, n = aggregate.getGroupingExpressions().size(); k < n; k++) {
            if (LogicalPlans.projectedColumnIndex(project, output.getColumnId(k)) < 0) {
                return true;
            }
        }
        return false;
    }

    private static boolean isEquality(ExpressionNode expression) {
        return expression.type == ExpressionNode.OPERATION && Chars.equals(expression.token, '=');
    }

    /**
     * Whether no two groups select the same values: the projection selects every grouping key, or a value that tells
     * the values of the key apart, see {@link LogicalPlans#isColumnIdentified}.
     */
    private static boolean isGroupIdentified(GroupingPlan aggregate, ProjectPlan project) {
        final OutputSchema output = aggregate.getOutput();
        for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n; i++) {
            if (!LogicalPlans.isColumnIdentified(project, output.getColumnId(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isNumberSpelling(CharSequence constant) {
        return constant.length() > 0 && constant.charAt(0) >= '0' && constant.charAt(0) <= '9';
    }

    /**
     * True when the projection selects its input's designated timestamp as the column at the index, by a plain
     * reference without a cast.
     */
    private static boolean isPassedTimestamp(ProjectPlan project, int index) {
        final int timestampId = project.getChild().getOutput().getTimestampColumnId();
        return timestampId >= 0 && project.getExpressions().getQuick(index) instanceof ColumnExpression column
                && column.isDirectReference() && !column.isCast() && column.getColumnId() == timestampId;
    }

    private boolean isSelectAlias(ExpressionNode literal, QueryModel model) {
        if (FunctionBinder.qualifierEnd(literal, null) >= 0) {
            return false;
        }
        final CharSequence name = GenericLexer.unquote(literal.token);
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (isNameSpelling(ctx.selectName(model, i), name)) {
                return true;
            }
        }
        return false;
    }

    private boolean isSelectedExpression(ExpressionNode expression, QueryModel model) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (ExpressionNode.compareNodesExact(expression, ctx.selectAst(model, i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean readsProjectedColumns(BoundExpression expression, ProjectPlan project) {
        if (expression instanceof ColumnExpression column) {
            final int index = project.getOutput().getColumnIndexById(column.getColumnId());
            return index >= 0 && project.getExpressions().getQuick(index) instanceof ColumnExpression;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!readsProjectedColumns(call.argumentAt(i), project)) {
                    return false;
                }
            }
            return true;
        }
        return !(expression instanceof CursorExpression);
    }

    /**
     * Rejects a column name in {@code expression} that more than one column of {@code input} answers to.
     */
    private static void rejectAmbiguousColumns(ExpressionNode expression, OutputSchema input, CharSequence inputAlias) throws SqlException {
        if (expression == null || expression.type == ExpressionNode.QUERY) {
            return;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            if (FunctionBinder.findColumn(expression, input, inputAlias) == OutputSchema.COLUMN_AMBIGUOUS) {
                throw SqlException.ambiguousColumn(expression.position, expression.token);
            }
            return;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            rejectAmbiguousColumns(expression.operandAt(i), input, inputAlias);
        }
    }

    private static SqlException ungroupedColumn(ExpressionNode expression) {
        return SqlException.$(expression.position, "column must appear in GROUP BY clause or aggregate function");
    }

    /**
     * Records each column of the tuple a DISTINCT keys its rows by, see {@link BindContext#addKey}, at the expression
     * that computes it.
     */
    private void addDistinctKeys(ProjectPlan tuple) {
        final OutputSchema output = tuple.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            ctx.addKey(output.getColumnType(i), tuple.getExpressions().getQuick(i).getPosition());
        }
    }

    private void addGroupingExpression(ExpressionNode expression, QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context) throws SqlException {
        addGroupingExpression(expression, null, false, model, source, aggregate, context);
    }

    private void addGroupingExpression(
            ExpressionNode expression, CharSequence requestedName, boolean isDuplicateAllowed,
            QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope aggregateScope = scope.aggregate();
        final OutputSchema input = aggregate.getChild().getOutput();
        if (expression.isWildcard()) {
            ctx.validateWildcard(expression, input, source);
            for (int j = 0, n = input.getColumnCount(); j < n; j++) {
                final int i = aggregate.getChild() instanceof HorizonJoinPlan horizon ? TemporalJoinBinder.horizonWildcardIndex(horizon, j) : j;
                if (!isWildcardColumn(expression, input, i, sourceAlias(source))) {
                    continue;
                }
                if (LogicalPlans.groupingColumnIndex(aggregate, input.getColumnId(i)) < 0) {
                    aggregateScope.groupingNodes.add(null);
                    ctx.addWildcardColumn(addGroupingKey(aggregate, ctx.planNodes.columns.next().of(input.getColumnId(i), input.getColumnType(i), expression.position),
                            ctx.createOutputName(input.getColumnName(i)), false, expression.position));
                }
            }
            return;
        }
        final OutputSchema groupingScope = groupingScope(ctx, aggregate);
        if (!isDuplicateAllowed && findGroupingExpression(expression, source, aggregate, groupingScope) >= 0) {
            return;
        }
        final OutputSchema bindingScope = !(aggregate.getChild() instanceof WindowPlan) && expression.type != ExpressionNode.LITERAL
                && scope.hasReferenceScopeColumns() ? scope.referenceScope() : groupingScope;
        final int foldedReferenceMark = ctx.functionBinder.getFoldedReferenceCount();
        final BoundExpression bound;
        if (expression.type == ExpressionNode.LITERAL && !ctx.functionBinder.isOuterColumn(expression, bindingScope, sourceAlias(source))) {
            final int index = ctx.bindColumnIndex(expression, bindingScope, source);
            bound = ctx.planNodes.columns.next().of(input.getColumnId(index), input.getColumnType(index), expression.position);
        } else {
            final BindScope.CursorScope cursor = scope.cursorOrNull();
            bound = cursor != null && cursor.nodes.size() > 0
                    ? ctx.functionBinder.bindValue(expression, bindingScope, sourceAlias(source), cursor.nodes, cursor.columns, context)
                    : ctx.functionBinder.bindValue(expression, bindingScope, sourceAlias(source), context);
        }
        // A constant key groups every row into one group, as no key does, except over no rows: a key that reads a column
        // keeps the GROUP BY keyed, so that it returns no row, even when the key folds to a constant or reads the column
        // only in an argument its call discards, such as a CASE branch no key value selects.
        if (aggregateScope.isImplicitAggregation && ((bound.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0
                && !ctx.functionBinder.hasFoldedColumnSince(foldedReferenceMark, bindingScope)
                && (LogicalPlans.columnReads(bound, bindingScope) & LogicalPlans.READS_OUTPUT_COLUMN) == 0
                || bound instanceof FunctionExpression call && LogicalPlans.isStableWithinExecution(call)
                && LogicalPlans.readsOnlyOuterColumns(call) && LogicalPlans.readsOnly(call, bindingScope))) {
            aggregateScope.projectionExpressions.put(expression, bound);
            return;
        }
        aggregateScope.groupingNodes.add(expression);
        addGroupingKey(aggregate, bound, ctx.createOutputName(requestedName != null ? requestedName : aggregateOutputName(expression, model, bindingScope)), false,
                expression.position);
    }

    /**
     * Keys the rows of each grouping set apart for a FILL, by a hidden GROUPING_ID() over the keys some set rolls up.
     * A rolled-up key reads as NULL, or as false and 0 for BOOLEAN, BYTE, SHORT and CHAR, so rows of two sets can show
     * equal keys, and the fill keys its gap rows by the columns it reads.
     */
    private void addGroupingSetFillKey(
            QueryModel source, AggregatePlan aggregate, ObjList<ExpressionNode> groupBy, OutputSchema aggregateScope, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final IntList rolledKeys = groupingSetKeys;
        rolledKeys.clear();
        for (int k = 0, n = aggregate.getGroupingExpressions().size(); k < n; k++) {
            if (!LogicalPlans.isKeyInEveryGroupingSet(aggregate, k)) {
                rolledKeys.add(k);
            }
        }
        final int argumentCount = rolledKeys.size();
        if (argumentCount == 0) {
            return;
        }
        final int position = agg.groupingNodes.getQuick(rolledKeys.getQuick(0)).position;
        if (argumentCount > 31) {
            final IntList keyIndexes = agg.groupingKeyIndexes;
            final int group = keyIndexes.indexOf(rolledKeys.getQuick(31), 0, keyIndexes.size());
            throw SqlException.$(groupBy.getQuick(group).position, "SAMPLE BY FILL with grouping sets supports at most 31 rolled-up keys");
        }
        final ObjList<BoundExpression> arguments = ctx.functionBinder.getCallArguments();
        final int base = arguments.size();
        for (int a = 0; a < argumentCount; a++) {
            arguments.add(aggregate.getGroupingExpressions().getQuick(rolledKeys.getQuick(a)));
        }
        final BoundExpression bound = ctx.functionBinder.bindCall("grouping_id", position, base, aggregateScope, executionContext);
        aggregate.getAggregates().add((FunctionExpression) bound);
        aggregate.getOutput().add(ctx.planNodes.nextColumnId(), ctx.createOutputName("grouping_set_fill_key"), bound.getDataType(), false);
    }

    // keys the groups by a column that the non-aggregate part of an expression mixing aggregates reads
    private void addNestedGroupingColumn(int columnId, QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context)
            throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        if (agg.columnMappings.get(columnId) < 0) {
            final ExpressionNode spelling = columnSpellings.get(columnId);
            addGroupingExpression(spelling, model, source, aggregate, context);
            final int index = findGroupingExpression(spelling, source, aggregate);
            agg.columnMappings.put(columnId, aggregate.getOutput().getColumnId(index));
        }
    }

    /**
     * Adds the SAMPLE BY bucket as the next grouping key, under the name of the select expression at
     * {@code timestampIndex}, or of the timestamp when -1.
     */
    private void addSampleByBucket(QueryModel model, QueryModel source, GroupingPlan aggregate, BoundExpression bucket, int timestampIndex) {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final OutputSchema input = aggregate.getChild().getOutput();
        final ExpressionNode timestamp = timestampIndex < 0 ? sampleByBinder.sampleByTimestamp(input, source.getSampleBy().position)
                : agg.selectExpressions.getQuick(timestampIndex);
        final CharSequence name = timestampIndex < 0
                ? SqlUtil.createColumnAlias(ctx.characterStore, input.getColumnName(sampleByBinder.sampleByTimestampIndex(input)), -1,
                ctx.selectAliases(model), scope.aliasSequences, false)
                : ctx.selectName(model, timestampIndex);
        agg.groupingNodes.add(timestamp);
        aggregate.setBucketKeyIndex(aggregate.getGroupingExpressions().size());
        addGroupingKey(aggregate, bucket, ctx.createOutputName(name), false, bucket.getPosition());
    }

    /**
     * The name of a bound aggregate ORDER BY expression, from the expression as written, its
     * {@link #aggregateOrderSpelling}, unless that is null.
     */
    private CharSequence aggregateOrderName(ExpressionNode order, ExpressionNode written) {
        if (written == null) {
            return order.token;
        }
        final BindScope scope = ctx.scope();
        return written.type == ExpressionNode.LITERAL ? written.token
                : SqlUtil.createColumnAlias(ctx.characterStore, written.token, FunctionBinder.qualifierEnd(written, null), scope.aliases, scope.aliasSequences, true);
    }

    /**
     * The ORDER BY expression as written that a bound aggregate ORDER BY expression comes from, or null.
     */
    private ExpressionNode aggregateOrderSpelling(ExpressionNode order, QueryModel source) {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            if (agg.orderExpressions.getQuick(i) == order) {
                return source.getOrderBy().getQuick(i);
            }
        }
        return null;
    }

    private CharSequence aggregateOutputName(ExpressionNode expression, QueryModel model, OutputSchema columns) {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (expression == agg.selectExpressions.getQuick(i)) {
                return ctx.selectName(model, i);
            }
        }
        // An aggregate first seen inside an expression keeps its generated name.
        for (int i = 0, n = model.getColumns().size(); expression.type != ExpressionNode.LITERAL && !ctx.isAggregate(expression) && i < n; i++) {
            if (ExpressionNode.compareNodesExact(expression, agg.selectExpressions.getQuick(i))) {
                return ctx.selectName(model, i);
            }
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return unqualified(expression, columns);
        }
        return SqlUtil.createColumnAlias(ctx.characterStore, expression.token, -1, scope.aliases, scope.aliasSequences, true);
    }

    private int aggregateSelectedOrderIndex(ExpressionNode order, QueryModel source, GroupingPlan aggregate, ProjectPlan selected) throws SqlException {
        final int ordinal = orderProjectionIndex(order, selected.getOutput(), selected.getExpressions().size());
        return ordinal >= 0 ? ordinal
                : orderBinder.selectedOrderIndex(order, ctx.scope().aggregate().selectExpressions, aggregate.getChild().getOutput(), source, aggregate);
    }

    private int aggregateSubstitutionIndex(ExpressionNode expression, QueryModel source, GroupingPlan aggregate) throws SqlException {
        int index = findGroupingExpression(expression, source, aggregate);
        if (index < 0 && ctx.isAggregate(expression)) {
            final int aggregateIndex = findAggregate(expression);
            if (aggregateIndex >= 0) {
                index = aggregate.getGroupingExpressions().size() + aggregateIndex;
            }
        }
        return index;
    }

    private LogicalPlan bindAggregateOrder(
            QueryModel model, QueryModel source, GroupingPlan aggregate, ProjectPlan project, ObjList<ExpressionNode> orders,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final boolean isOrderBound = !ctx.hasDeferredOrder(source);
        LogicalPlan result = project;
        final int visibleCount = project.getExpressions().size();
        if (source.getSampleBy() != null && source.getOrderBy().size() == 0 && project.getChild() instanceof SortPlan sort) {
            int timestampIndex = project.getOutput().getTimestampIndex();
            if (timestampIndex < 0) {
                timestampIndex = sampleByTimestampAliasIndex(source, aggregate, project, visibleCount);
            }
            if (timestampIndex < 0) {
                final boolean hasRepeatedOrComputedColumns = !LogicalPlans.isColumnReferenceProjection(project) || LogicalPlans.hasRepeatedColumn(project, columnIds);
                for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
                    final ExpressionNode expression = agg.selectExpressions.getQuick(i);
                    if (hasRepeatedOrComputedColumns
                            || sampleByBinder.referencesSampleByTimestamp(expression, aggregate.getChild().getOutput(), source)) {
                        final OutputSchema output = sort.getOutput();
                        final int index = output.getTimestampIndex();
                        ctx.addProjection(project, ctx.planNodes.columns.next().of(output.getColumnId(index), output.getColumnType(index), expression.position),
                                output.getMetadata(index), output.getColumnName(index), false);
                        timestampIndex = visibleCount;
                        break;
                    }
                }
            }
            if (timestampIndex >= 0) {
                result = sortBySampleByTimestamp(sort, project, timestampIndex);
                if (project.getExpressions().size() > visibleCount) {
                    result = orderBinder.projectVisible(sort, project, project);
                }
            }
        }
        if (isOrderBound && source.getOrderBy().size() > 0) {
            final IntList orderOutputIndexes = scope.orderOutputIndexes();
            orderOutputIndexes.clear();
            ProjectPlan ordering = null;
            boolean isProjectExposed = false;
            final SortPlan sort = ctx.planNodes.sorts.next().of(project, source.getOrderByPosition());
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                final ExpressionNode order = agg.orderExpressions.getQuick(i);
                int index = orderProjectionIndex(order, project.getOutput(), visibleCount);
                if (index < 0) {
                    // Reuse an already selected expression before introducing a
                    // hidden sort value. Aggregate calls remain one occurrence.
                    index = orderBinder.resolveOrderIndex(order, agg.selectExpressions, aggregate.getChild().getOutput(), source, aggregate,
                            agg.orderExpressions, i);
                }
                if (index < 0 && ordering == null && hasComputedColumn(project) && order.type != ExpressionNode.LITERAL && !ctx.hasAggregate(order)) {
                    // A computed ORDER BY expression lives in the SELECT's own projection.
                    if (!isProjectExposed) {
                        exposeAggregateOutputs(aggregate, project);
                        isProjectExposed = true;
                    }
                    final BindScope.SubstitutionScope substitution = scope.substitution();
                    substitution.nodes.clear();
                    substitution.columns.clear();
                    agg.substitutions.clear();
                    collectAggregateOrderSubstitutions(order, source, aggregate, project, visibleCount);
                    final BoundExpression expression = substitution.nodes.size() == 1 && substitution.nodes.getQuick(0) == order
                            ? agg.substitutions.getQuick(0)
                            : ctx.functionBinder.bind(order, project.getOutput(), null, substitution.nodes, agg.substitutions, executionContext);
                    if (readsProjectedColumns(expression, project)) {
                        scope.resetAliases(project.getOutput());
                        index = project.getExpressions().size();
                        final BoundExpression substituted = ctx.expressionRewriter.substituteProjection(expression, project);
                        assert !ctx.expressionRewriter.isDeepened(expression, substituted) : "the expression reads only projected columns, which the substitution replaces with columns";
                        ctx.addProjection(project, substituted, null,
                                SqlUtil.createColumnAlias(ctx.characterStore, order.token, -1, scope.aliases, scope.aliasSequences, true), false);
                    }
                }
                if (index < 0) {
                    if (ordering == null) {
                        // Expose aggregate dependencies internally without adding
                        // ordering values to the grouping/equality tuple.
                        exposeAggregateOutputs(aggregate, project);
                        ordering = ctx.planNodes.projects.next().of(project, source.getOrderByPosition());
                        for (int k = 0; k < visibleCount; k++) {
                            final OutputSchema output = project.getOutput();
                            ordering.getExpressions().add(ctx.planNodes.columns.next().of(output.getColumnId(k), output.getColumnType(k),
                                    project.getExpressions().getQuick(k).getPosition()));
                            ordering.getOutput().addColumnAs(output, k, output.getColumnId(k), output.getColumnName(k), output.isVisible(k));
                        }
                        scope.resetAliases(ordering.getOutput());
                    }
                    final BoundExpression expression = bindAggregateOrderValue(order, model, source, aggregate, project, visibleCount, executionContext);
                    index = ordering.getExpressions().size();
                    final int projected = expression instanceof ColumnExpression column ? project.getOutput().getColumnIndexById(column.getColumnId()) : -1;
                    // The DISTINCT equality tuple includes a rewritten ORDER BY key, so it stays visible there.
                    ctx.addProjection(ordering, expression, null, projected < 0 ? aggregateOrderName(order, aggregateOrderSpelling(order, source)) : project.getOutput().getColumnName(projected),
                            model.isDistinct() && order != orders.getQuick(i));
                }
                orderOutputIndexes.add(index);
                orderBinder.addSortKey(sort, (ordering == null ? project : ordering).getOutput(), index, source.getOrderByDirection().getQuick(i), order.position);
            }
            if (ordering == null && isPassedTimestamp(project, orderOutputIndexes.getQuick(0))) {
                orderBinder.designateTimestamp(project, orderOutputIndexes.getQuick(0));
            }
            final ProjectPlan sortInput = ordering == null ? project : ordering;
            orderBinder.bindSortInput(sort, sortInput);
            result = sort;
            if (visibleCount < sortInput.getExpressions().size()) {
                result = orderBinder.projectVisible(result, sortInput, sortInput);
            }
        }
        return orderBinder.bindLimit(result, model, isOrderBound, executionContext);
    }

    private BoundExpression bindAggregateOrderValue(
            ExpressionNode order,
            QueryModel model,
            QueryModel source,
            GroupingPlan aggregate,
            ProjectPlan project,
            int visibleCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final BindScope.SubstitutionScope substitution = scope.substitution();
        substitution.nodes.clear();
        substitution.columns.clear();
        agg.substitutions.clear();
        collectAggregateOrderSubstitutions(order, source, aggregate, project,
                model.isDistinct() && !ctx.hasAggregation(model, source) ? visibleCount : 0);
        if (substitution.nodes.size() == 1 && substitution.nodes.getQuick(0) == order) {
            return agg.substitutions.getQuick(0);
        }
        return ctx.functionBinder.bind(order, project.getOutput(), null, substitution.nodes, agg.substitutions, executionContext);
    }

    private LogicalPlan bindDistinctAggregation(
            QueryModel model, QueryModel source, GroupingPlan aggregate, ProjectPlan selected,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final boolean isOrderBound = !ctx.hasDeferredOrder(source);
        final boolean hasOuterProjection = needsDistinctAggregateProjection(model, source, aggregate, selected);
        final int selectedCount = selected.getExpressions().size();
        final ProjectPlan tuple;
        if (hasOuterProjection) {
            tuple = selected;
        } else {
            tuple = ctx.planNodes.projects.next().of(aggregate, selected.getPosition());
            scope.resetAliases();
            final OutputSchema output = aggregate.getOutput();
            for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                final CharSequence name = i < aggregate.getGroupingExpressions().size()
                        ? distinctGroupingName(i, model, source, aggregate) : output.getColumnName(i);
                ctx.addProjection(tuple, ctx.planNodes.columns.next().of(output.getColumnId(i), output.getColumnType(i), aggregate.getPosition()),
                        output.getMetadata(i), name, true);
            }
        }
        final ProjectPlan visible = ctx.planNodes.projects.next().of(tuple, selected.getPosition());
        for (int i = 0; i < selectedCount; i++) {
            final int index = tuple == selected ? i : findAggregateProjection(tuple, selected.getExpressions().getQuick(i));
            if (index < 0) {
                throw new IllegalStateException("DISTINCT aggregate projection is outside its tuple");
            }
            final OutputSchema output = tuple.getOutput();
            visible.getExpressions().add(ctx.planNodes.columns.next().of(output.getColumnId(index), output.getColumnType(index),
                    selected.getExpressions().getQuick(i).getPosition()));
            visible.getOutput().addColumnAs(output, index, ctx.planNodes.nextColumnId(), selected.getOutput().getColumnName(i), true);
        }
        IntList orderOutputIndexes = null;
        boolean hasOrderWrapper = false;
        if (isOrderBound && source.getOrderBy().size() > 0) {
            orderOutputIndexes = scope.orderOutputIndexes();
            orderOutputIndexes.clear();
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                final ExpressionNode order = resolveDistinctOrderOrdinal(agg.orderExpressions.getQuick(i), source,
                        aggregate, selected, selectedCount);
                final int selectedIndex = aggregateSelectedOrderIndex(order, source, aggregate, selected);
                int index = selectedIndex < 0 ? -1 : tuple == selected ? selectedIndex
                                                     : findAggregateProjection(tuple, selected.getExpressions().getQuick(selectedIndex));
                if (index < 0) {
                    index = orderBinder.earlierOrderIndex(order, agg.orderExpressions, i);
                }
                if (index < 0) {
                    if (agg.isImplicitAggregation) {
                        retainSelectedColumns(order, aggregate, selected, selectedCount);
                    }
                    final BoundExpression expression = bindAggregateOutput(order, source, aggregate, executionContext);
                    index = findAggregateProjection(tuple, expression);
                    // An ORDER reference to a selected source column needs no
                    // wildcard wrapper, even when its qualification differs.
                    final int projected = findAggregateProjection(selected, expression);
                    if (projected < 0) {
                        hasOrderWrapper = true;
                    }
                    if (index < 0) {
                        final ExpressionNode written = aggregateOrderSpelling(order, source);
                        final ExpressionNode spelling = written != null ? written : order;
                        final CharSequence orderName = aggregateOrderName(order, written);
                        final CharSequence name = SqlUtil.createColumnAlias(ctx.characterStore, orderName,
                                spelling.type == ExpressionNode.LITERAL ? FunctionBinder.qualifierEnd(spelling, aggregate.getChild().getOutput())
                                        : Chars.indexOfLastUnquoted(orderName, '.'), scope.aliases, scope.aliasSequences, true);
                        index = tuple.getExpressions().size();
                        ctx.addProjection(tuple, expression, null, name, false);
                    }
                }
                OrderBinder.validateOrderType(tuple.getOutput().getColumnType(index), order.position);
                orderOutputIndexes.add(index);
            }
        }
        addDistinctKeys(tuple);
        LogicalPlan input = tuple;
        if (source.getSampleBy() != null && source.getOrderBy().size() == 0 && selected.getChild() instanceof SortPlan sort
                && selected.getOutput().getTimestampIndex() < 0) {
            final int timestampIndex = sampleByTimestampAliasIndex(source, aggregate, selected, selectedCount);
            if (timestampIndex >= 0) {
                assert tuple == selected : "a SAMPLE BY removes duplicates over its select list";
                input = sortBySampleByTimestamp(sort, selected, timestampIndex);
            }
        }
        final DistinctPlan distinct = ctx.planNodes.distincts.next().of(input, model.getModelPosition());
        distinct.deriveOutput();
        ctx.stopTimestampIntrinsics(distinct.getOutput());
        LogicalPlan result = distinct;
        if (orderOutputIndexes != null && orderOutputIndexes.size() > 0) {
            final SortPlan sort = ctx.planNodes.sorts.next().of(distinct, source.getOrderByPosition());
            for (int i = 0, n = orderOutputIndexes.size(); i < n; i++) {
                orderBinder.addSortKey(sort, distinct.getOutput(), orderOutputIndexes.getQuick(i), source.getOrderByDirection().getQuick(i),
                        source.getOrderBy().getQuick(i).position);
            }
            orderBinder.bindSortInput(sort, distinct);
            result = sort;
        }
        if (hasOrderWrapper) {
            visible.replaceInput(0, result);
            final int timestampIndex = LogicalPlans.projectedColumnIndex(visible, result.getOutput().getTimestampColumnId());
            if (timestampIndex >= 0) {
                visible.getOutput().setTimestampIndex(timestampIndex);
            }
            result = visible;
        }
        return orderBinder.bindLimit(result, model, isOrderBound, executionContext);
    }

    // Checks both operands of a node before it descends into either, lhs subtree first.
    private void collectAggregateChildSubstitutions(ExpressionNode expression, QueryModel source, GroupingPlan aggregate) throws SqlException {
        if (expression.paramCount < 3) {
            final boolean isRhsPending = expression.rhs != null && !substituteAggregateOperand(expression.rhs, source, aggregate);
            if (expression.lhs != null && !substituteAggregateOperand(expression.lhs, source, aggregate)) {
                collectAggregateChildSubstitutions(expression.lhs, source, aggregate);
            }
            if (isRhsPending) {
                collectAggregateChildSubstitutions(expression.rhs, source, aggregate);
            }
        } else {
            final ObjList<ExpressionNode> args = expression.args;
            for (int i = 1, n = args.size(); i < n; i++) {
                substituteAggregateOperand(args.getQuick(i), source, aggregate);
            }
            if (!substituteAggregateOperand(args.getQuick(0), source, aggregate)) {
                collectAggregateChildSubstitutions(args.getQuick(0), source, aggregate);
            }
            for (int i = args.size() - 1; i > 0; i--) {
                final ExpressionNode arg = args.getQuick(i);
                if (ctx.scope().aggregate().projectionExpressions.get(arg) == null && aggregateSubstitutionIndex(arg, source, aggregate) < 0) {
                    collectAggregateChildSubstitutions(arg, source, aggregate);
                }
            }
        }
    }

    private boolean collectAggregateNode(ExpressionNode expression, boolean isDeduplicationAllowed, boolean isNested, SqlExecutionContext executionContext)
            throws SqlException {
        if (!ctx.isAggregate(expression)) {
            return false;
        }
        // Without deduplication, an aggregate that also occurs inside an expression still shares its slot.
        if (findAggregate(expression, ctx.isRowCount(expression, executionContext)) < 0 || !isDeduplicationAllowed && !isNested && !hasNestedAggregate(expression)) {
            ctx.scope().aggregate().addNode(expression);
        }
        return true;
    }

    /**
     * The index of the aggregate of the block that is {@code expression} or computes the same value, given whether
     * {@code expression} counts every row of its group.
     */
    private int findAggregate(ExpressionNode expression, boolean isRowCount) {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final int index = agg.findNode(expression);
        if (index >= 0 || !isRowCount) {
            return index;
        }
        for (int i = 0, n = agg.nodes.size(); i < n; i++) {
            if (ctx.isCollectedRowCount(agg.nodes.getQuick(i))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Binds a GROUPING() or GROUPING_ID() call, whose every argument names a grouping key the way a GROUP BY list does:
     * by column, by select alias or by the expression. The argument then computes the same value as its key, which is
     * how the generator finds the key of the argument.
     */
    private BoundExpression bindGroupingCall(
            ExpressionNode call, QueryModel model, QueryModel source, GroupingPlan aggregate, OutputSchema aggregateScope, SqlExecutionContext executionContext
    ) throws SqlException {
        if (call.hasAggregateFilter) {
            throw SqlException.$(call.position, "FILTER requires an aggregate function");
        }
        if (!aggregate.hasGroupingSets()) {
            throw groupingCallOutsideGroupingSets(call);
        }
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final BindScope.SubstitutionScope substitution = scope.substitution();
        substitution.nodes.clear();
        agg.substitutions.clear();
        ExpressionNode nonKey = null;
        for (int i = 0, n = call.operandCount(); i < n; i++) {
            final ExpressionNode argument = call.operandAt(i);
            if (argument == null) {
                continue;
            }
            final ExpressionNode expression = argument.type == ExpressionNode.LITERAL ? resolveGroupBy(argument, model) : argument;
            final int keyIndex = findGroupingExpression(expression, source, aggregate);
            if (keyIndex < 0) {
                final ColumnExpression castKey = groupingCastKey(argument, source, aggregate, aggregateScope, executionContext);
                if (castKey != null) {
                    substitution.nodes.add(argument);
                    agg.substitutions.add(castKey);
                } else {
                    nonKey = nonKey == null || argument.position < nonKey.position ? argument : nonKey;
                }
            } else if (keyIndex == aggregate.getBucketKeyIndex()) {
                substitution.nodes.add(argument);
                agg.substitutions.add(ctx.expressionRewriter.copy(aggregate.getGroupingExpressions().getQuick(keyIndex)));
            } else if (expression != argument) {
                substitution.nodes.add(argument);
                agg.substitutions.add(ctx.functionBinder.bindValue(expression, aggregateScope, sourceAlias(source), executionContext));
            }
        }
        final BoundExpression bound = ctx.functionBinder.bindGroupByExpression(call, aggregateScope, sourceAlias(source),
                substitution.nodes, agg.substitutions, executionContext);
        if (nonKey != null) {
            throw SqlException.$(nonKey.position, nonKey.type == ExpressionNode.LITERAL
                    ? "argument must be a grouping key column" : "argument must be a column reference");
        }
        return bound;
    }

    /**
     * Binds the keys and sets of a ROLLUP, CUBE or GROUPING SETS: the keys of the GROUP BY list, each once, then the
     * SAMPLE BY bucket, which every set groups by. The parser lists a set by positions in the GROUP BY list, the plan by
     * keys. A name of the SAMPLE BY timestamp in the list names the bucket.
     */
    private void bindGroupingSets(
            QueryModel model, QueryModel source, AggregatePlan aggregate, ObjList<ExpressionNode> groupBy, ObjList<IntList> groupingSets,
            BoundExpression sampleByBucket, SqlExecutionContext executionContext
    ) throws SqlException {
        for (int s = 0, n = groupingSets.size(); s < n; s++) {
            aggregate.getGroupingSets().add(ctx.planNodes.groupingSets.next());
        }
        final OutputSchema input = aggregate.getChild().getOutput();
        final IntList keyIndexes = ctx.scope().aggregate().groupingKeyIndexes;
        keyIndexes.clear();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode group = groupBy.getQuick(i);
            final ExpressionNode expression = resolveGroupBy(group, model);
            if (sampleByBucket != null && expression.type == ExpressionNode.LITERAL && sampleByBinder.referencesSampleByTimestamp(expression, input, source)) {
                keyIndexes.add(-1);
            } else {
                addGroupingExpression(expression, explicitGroupingName(group, expression, model, input), false, model, source, aggregate, executionContext);
                keyIndexes.add(findGroupingExpression(expression, source, aggregate));
            }
        }
        if (sampleByBucket != null) {
            addSampleByBucket(model, source, aggregate, sampleByBucket, lastSelectedTimestamp(source, input));
        }
        final int bucketKeyIndex = aggregate.getBucketKeyIndex();
        for (int s = 0, n = groupingSets.size(); s < n; s++) {
            final IntList positions = groupingSets.getQuick(s);
            final IntList set = aggregate.getGroupingSets().getQuick(s);
            for (int i = 0, m = positions.size(); i < m; i++) {
                final int keyIndex = keyIndexes.getQuick(positions.getQuick(i));
                set.add(keyIndex < 0 ? bucketKeyIndex : keyIndex);
            }
            if (bucketKeyIndex >= 0) {
                set.add(bucketKeyIndex);
            }
        }
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final int keyIndex = keyIndexes.getQuick(i);
            if (keyIndex >= 0 && !LogicalPlans.isKeyInEveryGroupingSet(aggregate, keyIndex)
                    && !LogicalPlans.isColumnKey(aggregate, aggregate.getGroupingExpressions().getQuick(keyIndex))) {
                throw SqlException.$(groupBy.getQuick(i).position, GroupByUtils.EXPRESSION_GROUPING_KEY_MESSAGE);
            }
        }
    }

    /**
     * Binds {@code having}, the HAVING clause of the block as {@link #copyHaving} copies it, as a filter over
     * {@code groups}, see {@link #projectGroups}: its grouping keys and aggregate calls read the outputs of
     * {@code aggregate}, its select aliases the selected values, and any other column of the input is rejected as neither
     * grouped nor aggregated.
     */
    private FilterPlan bindHaving(
            ExpressionNode having, int position, QueryModel source, GroupingPlan aggregate, ProjectPlan groups, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final ObjList<ExpressionNode> nodes = scope.substitution().nodes;
        final ObjList<BoundExpression> substitutions = agg.substitutions;
        agg.isResolvingHaving = true;
        try {
            collectAggregateOutputs(having, source, aggregate);
        } finally {
            agg.isResolvingHaving = false;
        }
        final BoundExpression bound = nodes.size() == 1 && nodes.getQuick(0) == having
                ? substitutions.getQuick(0)
                : ctx.functionBinder.bindPredicate(having, groups.getOutput(), null, nodes, substitutions, executionContext);
        final BoundExpression predicate = ctx.functionBinder.toBooleanSubquery(bound);
        if (predicate.getDataType() != ColumnType.BOOLEAN) {
            throw nonBooleanConjunct(predicate.getDataType(), having.position, false);
        }
        groups.getOutput().showColumns();
        final FilterPlan filter = ctx.planNodes.filters.next().of(groups, predicate, position);
        filter.markHaving();
        return filter;
    }

    private void collectAggregateOrderSubstitutions(
            ExpressionNode expression, QueryModel source, GroupingPlan aggregate,
            ProjectPlan project, int visibleCount
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        if (expression == null) {
            return;
        }
        final BoundExpression retained = agg.projectionExpressions.get(expression);
        if (retained != null) {
            scope.substitution().nodes.add(expression);
            agg.substitutions.add(ctx.expressionRewriter.remapColumns(retained, agg.columnMappings));
            return;
        }
        if (expression.type == ExpressionNode.LITERAL
                && getColumnIndexQuiet(aggregate.getChild().getOutput(), expression.token) < 0
                && orderProjectionIndex(expression, project.getOutput(), visibleCount) >= 0) {
            return;
        }
        final int index = aggregateSubstitutionIndex(expression, source, aggregate);
        if (index >= 0) {
            final OutputSchema output = project.getOutput();
            final int projectedIndex = agg.projectionIndexes.getQuick(index);
            scope.substitution().nodes.add(expression);
            agg.substitutions.add(ctx.planNodes.columns.next().of(output.getColumnId(projectedIndex), output.getColumnType(projectedIndex), expression.position));
            return;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            if (!ctx.functionBinder.isOuterColumn(expression, groupingScope(ctx, aggregate), sourceAlias(source))) {
                throw orderNotSelected(expression);
            }
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            final ExpressionNode operand = expression.operandAt(i);
            if (!isConstantGroupingExpression(operand)) {
                collectAggregateOrderSubstitutions(operand, source, aggregate, project, visibleCount);
            }
        }
    }

    private void collectAggregateSubstitutions(ExpressionNode expression, QueryModel source, GroupingPlan aggregate) throws SqlException {
        if (expression != null && !substituteAggregateNode(expression, source, aggregate)) {
            collectAggregateChildSubstitutions(expression, source, aggregate);
        }
    }

    private void collectColumnSpellings(ExpressionNode node, OutputSchema input, CharSequence inputAlias) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            int index = FunctionBinder.findColumn(node, input, inputAlias);
            if (index < 0) {
                final BindScope.OuterScope outer = ctx.scope().outerOrNull();
                if (outer != null) {
                    final ObjList<OutputSchema> outerScopes = outer.scopes;
                    for (int i = outerScopes.size() - 1; i >= 0 && index < 0; i--) {
                        if (outer.isHidden(i)) {
                            continue;
                        }
                        input = outerScopes.getQuick(i);
                        index = FunctionBinder.findColumn(node, input, null);
                    }
                }
            }
            if (index >= 0 && columnSpellings.keyIndex(input.getColumnId(index)) > -1) {
                columnSpellings.put(input.getColumnId(index), node);
            }
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            collectColumnSpellings(node.operandAt(i), input, inputAlias);
        }
    }

    private void collectGroupingExpressions(ExpressionNode expression, QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context) throws SqlException {
        collectGroupingExpressions(expression, model, source, aggregate, context, false);
    }

    private void collectGroupingExpressions(
            ExpressionNode expression, QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context, boolean isNested
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        if (expression == null || expression.type == ExpressionNode.QUERY || ctx.isAggregate(expression) || agg.projectionExpressions.get(expression) != null) {
            return;
        }
        final boolean hasQuery = hasQuery(expression);
        if (agg.isImplicitAggregation && isNested && expression.type != ExpressionNode.LITERAL
                && !ctx.hasAggregate(expression) && !hasCursorColumn(expression) && !hasQuery) {
            if (!isConstantGroupingExpression(expression)) {
                final OutputSchema bindingScope = groupingScope(ctx, aggregate);
                final BindScope.CursorScope cursor = scope.cursorOrNull();
                final int foldedReferenceMark = ctx.functionBinder.getFoldedReferenceCount();
                final BoundExpression bound = cursor != null && cursor.nodes.size() > 0
                        ? ctx.functionBinder.bindValue(expression, bindingScope, sourceAlias(source), cursor.nodes, cursor.columns, context)
                        : ctx.functionBinder.bindValue(expression, bindingScope, sourceAlias(source), context);
                columnSpellings.clear();
                collectColumnSpellings(expression, bindingScope, sourceAlias(source));
                agg.columnMappings.clear();
                collectNestedGroupingColumns(bound, model, source, aggregate, context);
                // A column the expression reads groups the rows even when a fold drops it from the bound expression.
                for (int i = foldedReferenceMark, n = ctx.functionBinder.getFoldedReferenceCount(); i < n; i++) {
                    final int columnId = ctx.functionBinder.getFoldedReferenceColumnId(i);
                    if (bindingScope.getColumnIndexById(columnId) >= 0 && columnSpellings.get(columnId) != null) {
                        addNestedGroupingColumn(columnId, model, source, aggregate, context);
                    }
                }
                agg.projectionExpressions.put(expression, ctx.expressionRewriter.remapColumns(bound, agg.columnMappings));
                columnSpellings.clear();
            }
            return;
        }
        final boolean isDeferredScalarSubquery = hasQuery
                && context.getQueryEngine() == QueryEngine.BATCH
                && source.getSampleBy() == null
                && !hasColumnOutsideQueries(expression);
        if (!ctx.hasAggregate(expression) && (!isNested || expression.type == ExpressionNode.LITERAL) && !isDeferredScalarSubquery) {
            if (!isConstantGroupingExpression(expression) || !isNested && expression.type != ExpressionNode.BIND_VARIABLE
                    && aggregate.getChild() instanceof HorizonJoinPlan) {
                addGroupingExpression(expression, null, !isNested && expression.type == ExpressionNode.LITERAL
                        && FunctionBinder.qualifierEnd(expression, aggregate.getChild().getOutput()) > -1, model, source, aggregate, context);
            }
        } else {
            for (int i = 0, n = expression.operandCount(); i < n; i++) {
                collectGroupingExpressions(expression.operandAt(i), model, source, aggregate, context, true);
            }
        }
    }

    private void collectNestedGroupingColumns(
            BoundExpression expression, QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context
    ) throws SqlException {
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectNestedGroupingColumns(call.argumentAt(i), model, source, aggregate, context);
            }
        } else if (expression instanceof ColumnExpression || expression instanceof OuterColumnExpression) {
            addNestedGroupingColumn(expression instanceof ColumnExpression column ? column.getColumnId() : ((OuterColumnExpression) expression).getColumnId(),
                    model, source, aggregate, context);
        }
    }

    private void collectSampleByDependencies(
            ExpressionNode expression, QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context
    ) throws SqlException {
        if (expression == null || ctx.isAggregate(expression)) {
            return;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            if (!sampleByBinder.referencesSampleByTimestamp(expression, aggregate.getChild().getOutput(), source)) {
                addGroupingExpression(expression, model, source, aggregate, context);
            }
        } else {
            for (int i = 0, n = expression.operandCount(); i < n; i++) {
                collectSampleByDependencies(expression.operandAt(i), model, source, aggregate, context);
            }
        }
    }

    private void collectSampleByGrouping(
            QueryModel model, QueryModel source, GroupingPlan aggregate, BoundExpression bucket, SqlExecutionContext context
    ) throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final OutputSchema input = aggregate.getChild().getOutput();
        int firstTimestampIndex = -1;
        for (int i = 0, n = agg.selectExpressions.size(); i < n && firstTimestampIndex < 0; i++) {
            if (sampleByBinder.referencesSampleByTimestamp(agg.selectExpressions.getQuick(i), input, source)) {
                firstTimestampIndex = i;
            }
        }
        final int timestampIndex = lastSelectedTimestamp(source, input);
        // The bucket stays at the first timestamp position, named after the last alias.
        for (int i = 0, n = agg.selectExpressions.size(); i <= n; i++) {
            if (i == firstTimestampIndex || i == n && firstTimestampIndex < 0) {
                addSampleByBucket(model, source, aggregate, bucket, timestampIndex);
            } else if (i < n) {
                final ExpressionNode expression = agg.selectExpressions.getQuick(i);
                if (!sampleByBinder.referencesSampleByTimestamp(expression, input, source)) {
                    collectGroupingExpressions(expression, model, source, aggregate, context);
                }
            }
        }
        // Timestamp-dependent SELECT computations run on the bucket. Their
        // other column dependencies remain ordinary grouping keys.
        for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
            final ExpressionNode expression = agg.selectExpressions.getQuick(i);
            if (sampleByBinder.referencesSampleByTimestamp(expression, input, source)) {
                collectSampleByDependencies(expression, model, source, aggregate, context);
            }
        }
    }

    /**
     * Copies {@code having}, the HAVING clause of the block, for {@link #bindHaving}, records in the scope the names
     * outside an aggregate call or a sub-query that {@link #havingAliasIndex} resolves, and pushes NOT down as a WHERE
     * clause has it. The push-down keeps the grouping keys whole: rewritten, {@code x <> 1} or {@code NOT (x = 1)} would
     * no longer match the key it repeats.
     */
    private ExpressionNode copyHaving(ExpressionNode having, QueryModel model, QueryModel source, GroupingPlan aggregate) throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final OutputSchema groupingScope = groupingScope(ctx, aggregate);
        operandNodes.clear();
        havingValues.clear();
        agg.isResolvingHaving = true;
        try {
            final ExpressionNode root = ExpressionNode.deepClone(ctx.bindingExpressions, having);
            resolveHavingOperand(root, model, source, aggregate, groupingScope);
            while (operandNodes.size() > 0) {
                final ExpressionNode node = operandNodes.popLast();
                for (int i = 0, n = node.operandCount(); i < n; i++) {
                    resolveHavingOperand(node.operandAt(i), model, source, aggregate, groupingScope);
                }
            }
            return SqlUtil.optimiseBooleanNot(root, ctx.bindingExpressions, havingValues);
        } finally {
            agg.isResolvingHaving = false;
            operandNodes.clear();
            havingValues.clear();
        }
    }

    private CharSequence distinctGroupingName(int index, QueryModel model, QueryModel source, GroupingPlan aggregate) throws SqlException {
        final BindScope scope = ctx.scope();
        final ObjList<ExpressionNode> groupBy = groupingBlock(model, source).getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode group = groupBy.getQuick(i);
            if (findGroupingExpression(resolveGroupBy(group, model), source, aggregate) == index) {
                if (group.type == ExpressionNode.LITERAL) {
                    return GenericLexer.unquote(unqualified(group, aggregate.getChild().getOutput()));
                }
                if (group.type != ExpressionNode.CONSTANT || Numbers.parseIntQuiet(group.token) == Numbers.INT_NULL) {
                    return SqlUtil.createColumnAlias(ctx.characterStore, group.token, -1, scope.aliases, scope.aliasSequences, true);
                }
                return aggregate.getOutput().getColumnName(index);
            }
        }
        return aggregate.getOutput().getColumnName(index);
    }

    /**
     * Whether two expressions over {@code input}, the input of the grouping of {@code model}, spell one grouping key.
     * An outer column may be qualified in one of them only, unless the select list gives its name to a column: ORDER BY,
     * and without GROUP BY a later select expression, reads that column by the unqualified name, but HAVING the outer
     * one. A PIVOT, which has no {@code model}, keeps a key for each spelling. A HAVING name that reads a select alias
     * is no column of the input.
     */
    private boolean equalGroupingExpressions(ExpressionNode left, ExpressionNode right, QueryModel model, QueryModel source, OutputSchema input) {
        if (left == right) {
            return true;
        }
        if (left == null || right == null || left.type != right.type || left.paramCount != right.paramCount) {
            return false;
        }
        if (left.type == ExpressionNode.QUERY) {
            return ExpressionNode.compareNodesExact(left, right);
        }
        if (left.type == ExpressionNode.LITERAL) {
            if (isHavingAlias(left) || isHavingAlias(right)) {
                return false;
            }
            final CharSequence alias = sourceAlias(source);
            final int leftIndex = FunctionBinder.findColumn(left, input, alias);
            final int rightIndex = FunctionBinder.findColumn(right, input, alias);
            if (leftIndex == -1 && rightIndex == -1) {
                final int outerId = ctx.functionBinder.outerScopeColumnId(left);
                return outerId > -1 && outerId == ctx.functionBinder.outerScopeColumnId(right)
                        && (Chars.equalsIgnoreCase(left.token, right.token)
                        || model != null && (ctx.scope().aggregate().isResolvingHaving
                        || !isSelectAlias(left, model) && !isSelectAlias(right, model)));
            }
            return leftIndex >= 0 && leftIndex == rightIndex;
        }
        if (left.type == ExpressionNode.CONSTANT ? !equalConstants(left.token, right.token) : !equalOperators(left.token, right.token)) {
            return false;
        }
        for (int i = 0, n = left.operandCount(); i < n; i++) {
            if (!equalGroupingExpressions(left.operandAt(i), right.operandAt(i), model, source, input)) {
                return false;
            }
        }
        return true;
    }

    private CharSequence explicitGroupingName(ExpressionNode group, ExpressionNode expression, QueryModel model, OutputSchema columns) {
        final BindScope scope = ctx.scope();
        if (expression != group && (group.type != ExpressionNode.LITERAL || group.token.charAt(0) != '"'
                && (expression.type != ExpressionNode.LITERAL || !Chars.equals(group.token, expression.token)))) {
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                if (ctx.selectAst(model, i) == expression) {
                    return ctx.selectName(model, i);
                }
            }
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return unqualified(expression, columns);
        }
        return SqlUtil.createColumnAlias(ctx.characterStore, expression.token, -1, scope.aliases, scope.aliasSequences, true);
    }

    private void exposeAggregateOutputs(GroupingPlan aggregate, ProjectPlan project) {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final OutputSchema input = aggregate.getOutput();
        agg.projectionIndexes.setAll(input.getColumnCount(), -1);
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression column) {
                final int index = input.getColumnIndexById(column.getColumnId());
                if (index >= 0) {
                    agg.projectionIndexes.setQuick(index, i);
                }
            }
        }
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            if (agg.projectionIndexes.getQuick(i) < 0) {
                agg.projectionIndexes.setQuick(i, project.getExpressions().size());
                ctx.addProjection(project, ctx.planNodes.columns.next().of(input.getColumnId(i), input.getColumnType(i), aggregate.getPosition()),
                        input.getMetadata(i), input.getColumnName(i), false);
            }
        }
        agg.columnMappings.clear();
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            agg.columnMappings.put(input.getColumnId(i), project.getOutput().getColumnId(agg.projectionIndexes.getQuick(i)));
        }
    }

    /**
     * The grouping key that compares {@code left} and {@code right} for equality, in either order, or null.
     */
    private ExpressionNode findEqualityKey(ExpressionNode left, ExpressionNode right, QueryModel source, OutputSchema groupingScope) {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        for (int i = 0, n = agg.groupingNodes.size(); i < n; i++) {
            final ExpressionNode key = agg.groupingNodes.getQuick(i);
            if (key != null && isEquality(key)
                    && (equalGroupingExpressions(left, key.lhs, agg.model, source, groupingScope)
                    && equalGroupingExpressions(right, key.rhs, agg.model, source, groupingScope)
                    || equalGroupingExpressions(left, key.rhs, agg.model, source, groupingScope)
                    && equalGroupingExpressions(right, key.lhs, agg.model, source, groupingScope))) {
                return key;
            }
        }
        return null;
    }

    private ExpressionNode findGroupByViolation(ExpressionNode expression) {
        if (expression == null) {
            return null;
        }
        if (expression.type == ExpressionNode.FUNCTION
                && (ctx.functionFactoryCache.isGroupBy(expression.token) || ctx.functionFactoryCache.isWindow(expression.token))) {
            return expression;
        }
        ExpressionNode violation = findGroupByViolation(expression.rhs);
        if (violation == null) {
            violation = findGroupByViolation(expression.lhs);
        }
        for (int i = expression.args.size() - 1; violation == null && i > -1; i--) {
            violation = findGroupByViolation(expression.args.getQuick(i));
        }
        return violation;
    }

    /**
     * The index of the grouping key of {@code aggregate} that is {@code expression} or computes the same value, with
     * names resolved in {@code groupingScope}, see {@link #groupingScope}; -1 when there is none.
     */
    private int findGroupingExpression(ExpressionNode expression, QueryModel source, GroupingPlan aggregate, OutputSchema groupingScope)
            throws SqlException {
        final int nodeIndex = findGroupingNode(expression, source, groupingScope);
        if (nodeIndex >= 0) {
            return nodeIndex;
        }
        if (expression.type == ExpressionNode.LITERAL && !expression.isWildcard()
                && !ctx.functionBinder.isOuterColumn(expression, groupingScope, sourceAlias(source))) {
            final int index = ctx.bindColumnIndex(expression, groupingScope, source);
            return LogicalPlans.groupingColumnIndex(aggregate, groupingScope.getColumnId(index));
        }
        return -1;
    }

    /**
     * The index of the grouping key that {@code expression} spells, or -1.
     */
    private int findGroupingNode(ExpressionNode expression, QueryModel source, OutputSchema groupingScope) {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final int identity = agg.groupingNodes.indexOf(expression);
        if (identity >= 0) {
            return identity;
        }
        for (int i = 0, n = agg.groupingNodes.size(); i < n; i++) {
            final ExpressionNode key = agg.groupingNodes.getQuick(i);
            if (key != null && equalGroupingExpressions(expression, key, agg.model, source, groupingScope)) {
                return i;
            }
        }
        return -1;
    }

    private ColumnExpression groupColumn(ProjectPlan groups, int columnId, int position) {
        final OutputSchema output = groups.getOutput();
        return ctx.planNodes.columns.next().of(columnId, output.getColumnType(output.getColumnIndexById(columnId)), position);
    }

    /**
     * The grouping key column a GROUPING() argument casts to the type it already has, such as {@code a::INT} of an INT
     * key {@code a}, as a reference to the key; null when the argument is no such cast. A cast that the GROUP BY list
     * keys by itself is a key of its own, which the argument matches before it reaches here.
     */
    private ColumnExpression groupingCastKey(
            ExpressionNode argument, QueryModel source, GroupingPlan aggregate, OutputSchema aggregateScope, SqlExecutionContext executionContext
    ) throws SqlException {
        if (argument.type != ExpressionNode.FUNCTION || !SqlKeywords.isCastKeyword(argument.token)) {
            return null;
        }
        final BoundExpression cast = ctx.functionBinder.bindValue(argument, aggregateScope, sourceAlias(source), executionContext);
        return cast instanceof ColumnExpression column && LogicalPlans.groupingColumnIndex(aggregate, column.getColumnId()) >= 0
                ? ctx.planNodes.columns.next().of(column.getColumnId(), column.getDataType(), argument.position) : null;
    }

    private boolean hasAggregateComputation() {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
            final ExpressionNode expression = agg.selectExpressions.getQuick(i);
            if (!ctx.isAggregate(expression) && ctx.hasAggregate(expression)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the select list computes a column, in {@code project} or, for one the HAVING clause names, in the
     * projection of the groups below it, see {@link #projectGroups}.
     */
    private boolean hasComputedColumn(ProjectPlan project) {
        if (!LogicalPlans.isPlainColumnProjection(project)) {
            return true;
        }
        final IntList havingColumnIds = ctx.scope().aggregate().havingColumnIds;
        for (int i = 0, n = havingColumnIds.size(); i < n; i++) {
            if (havingColumnIds.getQuick(i) >= 0) {
                return true;
            }
        }
        return false;
    }

    private boolean hasCursorColumn(ExpressionNode expression) {
        final BindScope.CursorScope cursor = ctx.scope().cursorOrNull();
        if (cursor == null) {
            return false;
        }
        final ObjList<ExpressionNode> cursorNodes = cursor.nodes;
        for (int i = 0, n = cursorNodes.size(); i < n; i++) {
            if (containsNode(expression, cursorNodes.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private boolean hasEqualityKey() {
        final ObjList<ExpressionNode> groupingNodes = ctx.scope().aggregate().groupingNodes;
        for (int i = 0, n = groupingNodes.size(); i < n; i++) {
            final ExpressionNode key = groupingNodes.getQuick(i);
            if (key != null && isEquality(key)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasNestedAggregate(ExpressionNode aggregate) {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
            final ExpressionNode expression = agg.selectExpressions.getQuick(i);
            if (!ctx.isAggregate(expression) && containsNode(expression, aggregate)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasTimestampComputation(OutputSchema input, QueryModel source) throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
            final ExpressionNode expression = agg.selectExpressions.getQuick(i);
            if ((expression.type == ExpressionNode.FUNCTION || expression.type == ExpressionNode.OPERATION)
                    && sampleByBinder.referencesSampleByTimestamp(expression, input, source)) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the expression reads a value the aggregate does not produce: outside an aggregate, a column that is
     * neither a grouping key, a select alias nor computed by the aggregate's projection.
     */
    private boolean hasUngroupedReference(
            ExpressionNode expression, QueryModel model, QueryModel source, GroupingPlan aggregate, boolean hasSelectAliases
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        if (expression == null || ctx.isAggregate(expression) || scope.aggregate().projectionExpressions.get(expression) != null) {
            return false;
        }
        if (hasSelectAliases && expression.type == ExpressionNode.LITERAL
                && getColumnIndexQuiet(aggregate.getChild().getOutput(), expression.token) < 0 && isSelectAlias(expression, model)) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL && scope.hasReferenceScopeColumns()) {
            final OutputSchema referenceScope = scope.referenceScope();
            final int index = FunctionBinder.findColumn(expression, referenceScope, sourceAlias(source));
            if (index >= 0 && LogicalPlans.groupingColumnIndex(aggregate, referenceScope.getColumnId(index)) >= 0) {
                return false;
            }
        }
        if (findGroupingExpression(expression, source, aggregate) >= 0) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return true;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (hasUngroupedReference(expression.operandAt(i), model, source, aggregate, hasSelectAliases)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The select column a HAVING name that is not a grouping key reads: the one whose alias the unqualified name spells,
     * unless the name reads a column of an enclosing lateral scope, as it does in WHERE; -1 for any other node.
     */
    private int havingAliasIndex(ExpressionNode node, QueryModel model, QueryModel source, OutputSchema groupingScope) {
        if (node.type != ExpressionNode.LITERAL || FunctionBinder.qualifierEnd(node, null) >= 0
                || ctx.scope().isLateralBody() && ctx.functionBinder.isOuterColumn(node, groupingScope, sourceAlias(source))) {
            return -1;
        }
        final CharSequence name = GenericLexer.unquote(node.token);
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (isNameSpelling(ctx.selectAlias(model, i), name)) {
                return i;
            }
        }
        return -1;
    }

    private boolean isConstantGroupingExpression(ExpressionNode expression) {
        if (expression == null) {
            return true;
        }
        if (expression.type != ExpressionNode.OPERATION && expression.type != ExpressionNode.CONSTANT
                && expression.type != ExpressionNode.BIND_VARIABLE
                && !(expression.type == ExpressionNode.FUNCTION
                && (ctx.functionFactoryCache.isRuntimeConstant(expression.token) || SqlKeywords.isCastKeyword(expression.token)))) {
            return false;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (!isConstantGroupingExpression(expression.operandAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * The selected tuple determines the groups: every grouping key, including the SAMPLE BY bucket, is selected.
     */
    private boolean isDistinctGroupingSelected(QueryModel model, QueryModel source, OutputSchema input) throws SqlException {
        if (source.getSampleBy() != null && !isSampleByBucketSelected(model, source, input)) {
            return false;
        }
        final ObjList<ExpressionNode> groupBy = groupingBlock(model, source).getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode group = resolveGroupBy(groupBy.getQuick(i), model);
            if (!isSelectedExpression(group, model) && (group.type != ExpressionNode.LITERAL || isOmittedSourceColumn(group, model, source, input))) {
                return false;
            }
        }
        if (groupBy.size() == 0) {
            // Without GROUP BY, the columns that an expression reads next to its aggregates are keys too.
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                final ExpressionNode expression = ctx.selectAst(model, i);
                if (ctx.hasAggregate(expression) && readsOmittedColumn(expression, model, source, input)) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean isGroupingSelect(QueryModel model) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final QueryColumn column = model.getColumns().getQuick(i);
            if (column.isWindowExpression() || ctx.isAggregate(ctx.selectAst(model, i))) {
                return false;
            }
        }
        return true;
    }

    private boolean isHavingAlias(ExpressionNode literal) {
        return ctx.scope().aggregate().havingAliasColumns.get(literal) > -1;
    }

    /**
     * Whether the expression is an aggregate the projection computes from the sum and count of its column, see
     * {@link LogicalPlans#normalisableSumOperation}.
     */
    private boolean isNormalisedSum(ExpressionNode expression, GroupingPlan aggregate, ProjectPlan project) {
        final int index = findAggregate(expression);
        return index >= 0 && LogicalPlans.sumNormalisingGrouping(project) == aggregate
                && LogicalPlans.normalisableSumOperation(aggregate, aggregate.getAggregates().getQuick(index)) != null;
    }

    /**
     * The literal names a source column the select list leaves out; a select alias or an unknown name does not, and
     * binding reports the unknown one.
     */
    private boolean isOmittedSourceColumn(ExpressionNode literal, QueryModel model, QueryModel source, OutputSchema input) {
        final int index = FunctionBinder.findColumn(literal, input, sourceAlias(source));
        if (index < 0) {
            return false;
        }
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode column = ctx.selectAst(model, i);
            if (column.isWildcard() || column.type == ExpressionNode.LITERAL && FunctionBinder.findColumn(column, input, sourceAlias(source)) == index) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when no ORDER BY expression the block binds itself is an aggregate.
     */
    private boolean isOrderWithoutAggregate(QueryModel source) {
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            if (ctx.isAggregate(source.getOrderBy().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a SELECT expression reads the input column of the literal outside the arguments of aggregate calls.
     */
    private boolean isReadBySelectExpression(ExpressionNode literal, OutputSchema input) {
        final int index = FunctionBinder.findColumn(literal, input, null);
        final ObjList<ExpressionNode> selected = ctx.scope().aggregate().selectExpressions;
        for (int i = 0, n = selected.size(); i < n; i++) {
            if (readsColumn(selected.getQuick(i), input, index)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the DISTINCT of an aggregating block keys its rows by the selected values, rather than by the outputs of
     * {@code aggregate}: they differ, or the outputs hold values that only the HAVING clause reads.
     */
    private boolean needsDistinctAggregateProjection(
            QueryModel model, QueryModel source, GroupingPlan aggregate, ProjectPlan selected
    ) throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final QueryModel groupingBlock = groupingBlock(model, source);
        final ObjList<ExpressionNode> groupBy = groupingBlock.getGroupBy();
        if (groupBy.size() == 0 || groupingBlock.getHavingClause() != null || aggregate.hasGroupingSets()
                || hasUnprojectedGroupingKey(aggregate, selected)) {
            return true;
        }
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final QueryColumn column = model.getColumns().getQuick(i);
            final ExpressionNode expression = agg.selectExpressions.getQuick(i);
            if (ctx.isAggregate(expression)) {
                if (isNormalisedSum(expression, aggregate, selected)) {
                    return true;
                }
                for (int k = 0; k < i; k++) {
                    if (ExpressionNode.compareNodesExact(expression, agg.selectExpressions.getQuick(k))) {
                        return true;
                    }
                }
            } else if (expression.type == ExpressionNode.LITERAL && !expression.isWildcard()) {
                final int keyIndex = findGroupingExpression(expression, source, aggregate);
                if (keyIndex != i) {
                    return true;
                }
                for (int k = 0, count = groupBy.size(); k < count; k++) {
                    final ExpressionNode group = groupBy.getQuick(k);
                    if (findGroupingExpression(resolveGroupBy(group, model), source, aggregate) == keyIndex) {
                        if (group.type == ExpressionNode.LITERAL
                                && !Chars.equalsIgnoreCase(distinctGroupingName(keyIndex, model, source, aggregate), GenericLexer.unquote(ctx.selectName(model, i)))) {
                            return true;
                        }
                        break;
                    }
                }
            } else {
                return true;
            }
        }
        if (!ctx.hasDeferredOrder(source)) {
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                final ExpressionNode order = agg.orderExpressions.getQuick(i);
                if ((order.type == ExpressionNode.FUNCTION || order.type == ExpressionNode.OPERATION)
                        && (!ctx.isAggregate(order) || isNormalisedSum(order, aggregate, selected))
                        && aggregateSelectedOrderIndex(order, source, aggregate, selected) < 0) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * True when the query level reads the bucket of its SAMPLE BY over {@code input}, see
     * {@link GroupingPlan#isSampleByBucketRead()}: a fill steps through the buckets, or a SELECT expression, or an
     * ORDER BY expression other than the alias of a SELECT expression, reads the timestamp.
     */
    private boolean isSampleByBucketRead(QueryModel model, QueryModel source, OutputSchema input) throws SqlException {
        if (SampleByBinder.isFillPlanned(source)) {
            return true;
        }
        final ObjList<ExpressionNode> selected = ctx.scope().aggregate().selectExpressions;
        for (int i = 0, n = selected.size(); i < n; i++) {
            if (sampleByBinder.referencesSampleByTimestamp(selected.getQuick(i), input, source)) {
                return true;
            }
        }
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            if ((order.type != ExpressionNode.LITERAL || ctx.selectAliases(model).excludes(order.token))
                    && sampleByBinder.referencesSampleByTimestamp(order, input, source)) {
                return true;
            }
        }
        return false;
    }

    private boolean isSampleByBucketSelected(QueryModel model, QueryModel source, OutputSchema input) throws SqlException {
        final int timestampIndex = sampleByBinder.sampleByTimestampIndex(input);
        for (int i = 0, n = model.getColumns().size(); i < n && timestampIndex >= 0; i++) {
            final ExpressionNode column = ctx.selectAst(model, i);
            if (column.type == ExpressionNode.LITERAL && FunctionBinder.findColumn(column, input, sourceAlias(source)) == timestampIndex) {
                return true;
            }
        }
        return false;
    }

    /**
     * The select expression that last names the SAMPLE BY timestamp, or -1 when none does.
     */
    private int lastSelectedTimestamp(QueryModel source, OutputSchema input) throws SqlException {
        final ObjList<ExpressionNode> selected = ctx.scope().aggregate().selectExpressions;
        for (int i = selected.size() - 1; i > -1; i--) {
            final ExpressionNode expression = selected.getQuick(i);
            if (expression.type == ExpressionNode.LITERAL && sampleByBinder.referencesSampleByTimestamp(expression, input, source)) {
                return i;
            }
        }
        return -1;
    }

    private boolean readsColumn(ExpressionNode node, OutputSchema input, int index) {
        if (node == null || ctx.isAggregate(node)) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return FunctionBinder.findColumn(node, input, null) == index;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (readsColumn(node.operandAt(i), input, index)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Decorrelation keys an aggregate by the outer columns its query level reads, and no grouping set could roll them up.
     */
    void rejectCorrelatedGroupingSets(LogicalPlan plan, QueryModel model, QueryModel source, ObjList<ExpressionNode> groupBy) throws SqlException {
        final BindScope.OuterScope outer = ctx.scope().outerOrNull();
        if (outer == null || outer.scopes.size() == 0) {
            return;
        }
        final ObjList<OutputSchema> outerScopes = outer.scopes;
        final IntList readIds = ctx.tmpOuterColumns;
        final int base = readIds.size();
        try {
            ctx.planReadIds.collectSubtreeReadIds(plan, readIds);
            for (int i = base, n = readIds.size(); i < n; i++) {
                for (int s = 0, m = outerScopes.size(); s < m; s++) {
                    if (!outer.isHidden(s) && outerScopes.getQuick(s).getColumnIndexById(readIds.getQuick(i)) >= 0) {
                        final int groupByPosition = groupingBlock(model, source).getGroupByPosition();
                        throw SqlException.$(groupByPosition > 0 ? groupByPosition : groupBy.size() > 0 ? groupBy.getQuick(0).position : source.getSampleBy().position,
                                "correlated GROUPING SETS are not supported with LATERAL");
                    }
                }
            }
        } finally {
            readIds.setPos(base);
        }
    }

    /**
     * The fill tells the rows of two sets apart by the sets' GROUPING_ID(), which two sets with the same keys share. A
     * hash over sorted, distinct keys spares comparing every pair of a large CUBE.
     */
    private void rejectDuplicateGroupingSets(QueryModel source, AggregatePlan aggregate) throws SqlException {
        final ObjList<IntList> sets = aggregate.getGroupingSets();
        groupingSetForms.clear();
        for (int s = 0, n = sets.size(); s < n; s++) {
            final IntList keys = groupingSetKeys;
            keys.clear();
            keys.addAll(sets.getQuick(s));
            keys.sortGroups(1);
            groupingSetForm.clear();
            for (int k = 0, m = keys.size(); k < m; k++) {
                if (k == 0 || keys.getQuick(k) != keys.getQuick(k - 1)) {
                    groupingSetForm.put(keys.getQuick(k)).put(',');
                }
            }
            if (!groupingSetForms.add(groupingSetForm)) {
                throw SqlException.$(source.getSampleByFill().getQuick(0).position, "SAMPLE BY FILL is not supported with duplicate grouping sets");
            }
        }
    }

    private ExpressionNode resolveDistinctOrderOrdinal(
            ExpressionNode order, QueryModel source, GroupingPlan aggregate, ProjectPlan selected, int selectedCount
    ) throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        if (order.type != ExpressionNode.CONSTANT) {
            return order;
        }
        final int ordinal;
        try {
            ordinal = Numbers.parseInt(order.token);
        } catch (NumericException e) {
            return order;
        }
        if (ordinal > 0 && ordinal <= selectedCount || getColumnIndexQuiet(selected.getOutput(), order.token) >= 0) {
            return order;
        }
        // The parser appends ORDER expressions before the ordinal pass,
        // including expressions occurring after this ordinal.
        int count = selectedCount;
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode candidate = agg.orderExpressions.getQuick(i);
            if ((candidate.type != ExpressionNode.FUNCTION && candidate.type != ExpressionNode.OPERATION)
                    || aggregateSelectedOrderIndex(candidate, source, aggregate, selected) >= 0) {
                continue;
            }
            boolean isDuplicate = false;
            for (int k = 0; k < i; k++) {
                if (ExpressionNode.compareNodesExact(candidate, agg.orderExpressions.getQuick(k))) {
                    isDuplicate = true;
                    break;
                }
            }
            if (!isDuplicate && ++count == ordinal) {
                return candidate;
            }
        }
        throw SqlException.$(order.position, "order column position is out of range [max=").put(count).put(']');
    }

    private ExpressionNode resolveGroupBy(ExpressionNode group, QueryModel model) throws SqlException {
        if (group.type == ExpressionNode.CONSTANT) {
            try {
                final int ordinal = Numbers.parseInt(group.token);
                if (ordinal < 1 || ordinal > model.getColumns().size()) {
                    throw SqlException.$(group.position, "GROUP BY position ").put(ordinal).put(" is not in select list");
                }
                return ctx.selectAst(model, ordinal - 1);
            } catch (NumericException ignored) {
                return group;
            }
        }
        if (group.type == ExpressionNode.LITERAL && FunctionBinder.qualifierEnd(group, null) < 0) {
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                if (isNameSpelling(ctx.selectAlias(model, i), GenericLexer.unquote(group.token))) {
                    return ctx.selectAst(model, i);
                }
            }
        }
        return group;
    }

    /**
     * Whether {@code expression} reads, outside an aggregate call or a sub-query, a source column that the select list
     * leaves out, see {@link #isOmittedSourceColumn}.
     */
    private boolean readsOmittedColumn(ExpressionNode expression, QueryModel model, QueryModel source, OutputSchema input) {
        if (expression == null || expression.type == ExpressionNode.QUERY || ctx.isAggregate(expression)) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return isOmittedSourceColumn(expression, model, source, input);
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (readsOmittedColumn(expression.operandAt(i), model, source, input)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code expression} reads, outside an aggregate call or a sub-query, a column of the input of
     * {@code aggregate} that no grouping key provides.
     */
    private boolean readsUngroupedColumn(ExpressionNode expression, QueryModel source, GroupingPlan aggregate, OutputSchema groupingScope) {
        if (expression == null || expression.type == ExpressionNode.QUERY || ctx.isAggregate(expression)
                || findGroupingNode(expression, source, groupingScope) >= 0) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            final int index = FunctionBinder.findColumn(expression, groupingScope, sourceAlias(source));
            return index >= 0 && LogicalPlans.groupingColumnIndex(aggregate, groupingScope.getColumnId(index)) < 0;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (readsUngroupedColumn(expression.operandAt(i), source, aggregate, groupingScope)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves {@code operand} of the HAVING clause for {@link #copyHaving}. An operand that is a grouping key reads the
     * key, as standard SQL has it, whatever alias a name in it spells. A name of a select alias, see
     * {@link #havingAliasIndex}, reads the selected value. Any other operand leaves its own operands to resolve, unless
     * it is an aggregate call or a sub-query, whose names read their own input.
     *
     * @throws SqlException when the operand names a column of the input that is neither grouped nor aggregated
     */
    private void resolveHavingOperand(
            ExpressionNode operand, QueryModel model, QueryModel source, GroupingPlan aggregate, OutputSchema groupingScope
    ) throws SqlException {
        if (operand == null) {
            return;
        }
        if ((operand.type != ExpressionNode.LITERAL || FunctionBinder.findColumn(operand, groupingScope, sourceAlias(source)) >= 0)
                && findGroupingExpression(operand, source, aggregate, groupingScope) >= 0) {
            havingValues.add(operand);
            return;
        }
        if (operand.type == ExpressionNode.LITERAL) {
            final int aliasIndex = havingAliasIndex(operand, model, source, groupingScope);
            if (aliasIndex >= 0) {
                final BindScope.AggregateScope agg = ctx.scope().aggregate();
                agg.havingAliases.add(operand);
                agg.havingAliasColumns.put(operand, aliasIndex);
            } else if (!ctx.functionBinder.isOuterColumn(operand, groupingScope, sourceAlias(source))) {
                ctx.bindColumnIndex(operand, groupingScope, source);
                throw ungroupedColumn(operand);
            }
            return;
        }
        if (operand.type != ExpressionNode.QUERY && !ctx.isAggregate(operand)) {
            spellCaseConditions(operand, source, aggregate, groupingScope);
            operandNodes.add(operand);
        }
    }

    /**
     * The projection of the groups of {@code aggregate} that its HAVING clause filters. It passes the outputs of
     * {@code aggregate} through, under the ids the block reads them by, and computes each selected value the clause
     * names by its alias, which the select list then reads there, see {@link BindScope.AggregateScope#havingColumnIds},
     * rather than compute it once more. The clause so filters what a WHERE clause over the groups as a derived table
     * filters, and the optimiser treats the two alike.
     */
    private ProjectPlan projectGroups(QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final OutputSchema input = aggregate.getOutput();
        final ProjectPlan groups = ctx.planNodes.projects.next().of(aggregate, aggregate.getPosition());
        final OutputSchema output = groups.getOutput();
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            groups.getExpressions().add(ctx.planNodes.columns.next().of(input.getColumnId(i), input.getColumnType(i), aggregate.getPosition()));
            output.addColumnFrom(input, i);
        }
        output.setTimestampIndex(input.getTimestampIndex());
        agg.havingColumnIds.setAll(agg.selectExpressions.size(), -1);
        scope.resetAliases(output);
        for (int i = 0, n = agg.havingAliases.size(); i < n; i++) {
            final ExpressionNode alias = agg.havingAliases.getQuick(i);
            final int selectIndex = agg.havingAliasColumns.get(alias);
            int columnId = agg.havingColumnIds.getQuick(selectIndex);
            if (columnId < 0) {
                final BoundExpression value = bindAggregateOutput(agg.selectExpressions.getQuick(selectIndex), source, aggregate, executionContext);
                if (value instanceof ColumnExpression column && !column.isCast()) {
                    columnId = column.getColumnId();
                } else {
                    ctx.addProjection(groups, value, null, ctx.selectName(model, selectIndex), false);
                    columnId = output.getColumnId(output.getColumnCount() - 1);
                    agg.havingColumnIds.setQuick(selectIndex, columnId);
                }
            }
            agg.projectionExpressions.put(alias, groupColumn(groups, columnId, alias.position));
        }
        scope.resetAliases();
        return groups;
    }

    /**
     * Has each name of {@code order}, an ORDER BY expression of a DISTINCT, that is no column of the input read the
     * selected column whose alias it spells. Without GROUP BY the grouping has bound the expression already, so the
     * name is an alias of a plain column: an expression resolves no other one.
     */
    private void retainSelectedColumns(ExpressionNode order, GroupingPlan aggregate, ProjectPlan selected, int selectedCount) throws SqlException {
        if (order == null || order.type == ExpressionNode.QUERY || ctx.isAggregate(order)) {
            return;
        }
        if (order.type == ExpressionNode.LITERAL) {
            final int index = getColumnIndexQuiet(aggregate.getChild().getOutput(), order.token) < 0
                    ? orderProjectionIndex(order, selected.getOutput(), selectedCount) : -1;
            if (index >= 0) {
                ctx.scope().aggregate().projectionExpressions.put(order, ctx.expressionRewriter.copy(selected.getExpressions().getQuick(index)));
            }
            return;
        }
        for (int i = 0, n = order.operandCount(); i < n; i++) {
            retainSelectedColumns(order.operandAt(i), aggregate, selected, selectedCount);
        }
    }

    private boolean rewriteCountDistinct(
            QueryModel model, QueryModel source, GroupingPlan aggregate, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        if (source.getNestedModel() != null || ctx.planReadIds.isOuterReadBy(aggregate.getChild(), ctx.tmpOuterColumns)
                || source.getTableName() == null || source.getJoinModels().size() != 1
                || model.getJoinModels().size() != 1 || model.getWhereClause() != null
                || model.getSampleBy() != null || source.getSampleBy() != null
                || aggregate.getGroupingExpressions().size() != 0 || aggregate.hasGroupingSets() || agg.nodes.size() != 1) {
            return false;
        }
        final ExpressionNode expression = agg.nodes.getQuick(0);
        if (!Chars.equalsIgnoreCase(expression.token, "count_distinct") || expression.paramCount != 1
                || expression.rhs == null || expression.rhs.type == ExpressionNode.CONSTANT || expression.rhs.type == ExpressionNode.QUERY
                || ctx.isAggregate(expression.rhs)) {
            return false;
        }
        final ExpressionNode argument = expression.rhs;
        if (argument.type == ExpressionNode.ARRAY_CONSTRUCTOR) {
            throw SqlException.$(argument.position, "unsupported type of expression");
        }
        // An array cannot key the distinct values, so its count_distinct call binds unrewritten and reports its own error.
        final LogicalPlan input = aggregate.getChild();
        if (argument.type == ExpressionNode.LITERAL) {
            final int type = input.getOutput().getColumnType(ctx.bindColumnIndex(argument, input.getOutput(), source));
            if (ColumnType.isSymbol(type) || ColumnType.isArray(type)) {
                return false;
            }
        }
        final BoundExpression key = ctx.functionBinder.bindValue(argument, input.getOutput(), sourceAlias(source), executionContext);
        if (ColumnType.isArray(key.getDataType()) || !LogicalPlans.isStableWithinExecution(key)) {
            return false;
        }
        BoundExpression predicate = ctx.functionBinder.bindCall("!=", 0, ctx.planNodes.constants.next().ofNull(0).markLiteral(),
                ctx.expressionRewriter.copy(key), input.getOutput(), executionContext);
        LogicalPlan filtered = input;
        if (filtered instanceof FilterPlan previous) {
            predicate = ctx.combineConjunction(previous.getPredicate(), predicate, 0);
            filtered = previous.getChild();
        }
        final FilterPlan filter = ctx.planNodes.filters.next().of(filtered, predicate, 0);
        final AggregatePlan distinct = ctx.planNodes.aggregates.next().of(filter, expression.position);
        distinct.getGroupingExpressions().add(key);
        scope.resetAliases();
        final CharSequence name = SqlUtil.createColumnAlias(ctx.characterStore, argument.token,
                FunctionBinder.qualifierEnd(argument, filter.getOutput()), scope.aliases, scope.aliasSequences, true);
        distinct.getOutput().add(ctx.planNodes.nextColumnId(), ctx.createOutputName(name), key.getDataType(), false);
        aggregate.replaceInput(0, distinct);
        scope.resetAliases();
        return true;
    }

    /**
     * SAMPLE BY designates a selected expression aliased as the timestamp column when the bucket itself
     * is not selected, and orders by that expression.
     */
    private int sampleByTimestampAliasIndex(QueryModel source, GroupingPlan aggregate, ProjectPlan project, int visibleCount) throws SqlException {
        final BindScope.AggregateScope agg = ctx.scope().aggregate();
        final OutputSchema input = aggregate.getChild().getOutput();
        final int inputTimestampIndex = sampleByBinder.sampleByTimestampIndex(input);
        if (inputTimestampIndex < 0) {
            return -1;
        }
        final CharSequence timestampName = input.getColumnName(inputTimestampIndex);
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = Math.min(visibleCount, agg.selectExpressions.size()); i < n; i++) {
            if (ColumnType.isTimestamp(output.getColumnType(i)) && Chars.equalsIgnoreCase(output.getColumnName(i), timestampName)
                    && sampleByBinder.referencesSampleByTimestamp(agg.selectExpressions.getQuick(i), input, source)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Gives the outputs of {@code aggregate} ids of their own once the block is bound, which read them as columns of
     * {@code groups}, see {@link #projectGroups}, so that no two columns of the plan share an id. A key that a wildcard
     * selects stays one, see {@link BindContext#wildcardColumnIds}.
     */
    private void separateGroupIds(GroupingPlan aggregate, ProjectPlan groups) {
        final IntIntHashMap columnIds = ctx.scope().aggregate().columnMappings;
        columnIds.clear();
        final OutputSchema output = aggregate.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnId = ctx.planNodes.nextColumnId();
            columnIds.put(output.getColumnId(i), columnId);
            if (ctx.wildcardColumnIds.contains(output.getColumnId(i))) {
                ctx.addWildcardColumn(columnId);
            }
            output.setColumnId(i, columnId);
        }
        final ObjList<BoundExpression> expressions = groups.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            expressions.setQuick(i, ctx.expressionRewriter.remapColumns(expressions.getQuick(i), columnIds));
        }
        columnIds.clear();
    }

    /**
     * Moves {@code sort}, the sort by the SAMPLE BY bucket below {@code project}, above it, to sort by the projected
     * column at {@code timestampIndex}, which the sort then designates.
     */
    private SortPlan sortBySampleByTimestamp(SortPlan sort, ProjectPlan project, int timestampIndex) {
        sort.getColumnIds().setQuick(0, project.getOutput().getColumnId(timestampIndex));
        project.replaceInput(0, sort.getChild());
        sort.replaceInput(0, project);
        orderBinder.designateTimestamp(project, timestampIndex);
        return sort;
    }

    private boolean substituteAggregateNode(ExpressionNode expression, QueryModel source, GroupingPlan aggregate) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final BoundExpression retained = agg.projectionExpressions.get(expression);
        if (retained != null) {
            scope.substitution().nodes.add(expression);
            agg.substitutions.add(retained);
            return true;
        }
        final int index = aggregateSubstitutionIndex(expression, source, aggregate);
        if (index >= 0) {
            final OutputSchema output = aggregate.getOutput();
            scope.substitution().nodes.add(expression);
            agg.substitutions.add(ctx.planNodes.columns.next().of(output.getColumnId(index), output.getColumnType(index), expression.position,
                    expression.type == ExpressionNode.LITERAL));
            return true;
        }
        final BindScope.CursorScope cursor = scope.cursorOrNull();
        if (cursor != null && cursor.nodes.indexOf(expression) >= 0) {
            throw ungroupedColumn(expression);
        }
        if (expression.type == ExpressionNode.LITERAL) {
            if (!ctx.functionBinder.isOuterColumn(expression, groupingScope(ctx, aggregate), sourceAlias(source))) {
                throw ungroupedColumn(expression);
            }
        }
        return false;
    }

    /**
     * Substitutes an operand of an expression, see {@link #substituteAggregateNode}, unless it is a constant, which
     * stays one where a grouping key spells it too: IN, LIKE and other calls take no column in its place.
     */
    private boolean substituteAggregateOperand(ExpressionNode operand, QueryModel source, GroupingPlan aggregate) throws SqlException {
        return !isConstantGroupingExpression(operand) && substituteAggregateNode(operand, source, aggregate);
    }

    /**
     * Turns {@code node}, a CASE that compares one value, back into the CASE over conditions it abbreviates when a
     * condition repeats a grouping key and the value reads a column that no key groups: {@code CASE x WHEN 5 THEN ...},
     * which the parser also makes of {@code CASE WHEN x = 5 THEN ...}, reads the column {@code x}, which a key
     * {@code x = 5} does not group. A condition that is no key then compares the value by itself, which only a name, all
     * the parser makes such a CASE of, does without computing the value once per condition. Any other CASE stays: over a
     * grouped value it computes the same result with one lookup.
     */
    private void spellCaseConditions(ExpressionNode node, QueryModel source, GroupingPlan aggregate, OutputSchema groupingScope) {
        if (node.type != ExpressionNode.FUNCTION || !Chars.equalsIgnoreCase(node.token, "switch") || node.paramCount < 3) {
            return;
        }
        // The arguments are in reverse order: the value, then each WHEN before its THEN, then the ELSE, if any.
        final ObjList<ExpressionNode> args = node.args;
        final int valueIndex = args.size() - 1;
        final ExpressionNode value = args.getQuick(valueIndex);
        boolean hasKey = false;
        conditionKeys.clear();
        for (int i = valueIndex - 1; i > 0; i -= 2) {
            final ExpressionNode key = findEqualityKey(value, args.getQuick(i), source, groupingScope);
            if (key == null && value.type != ExpressionNode.LITERAL) {
                return;
            }
            hasKey |= key != null;
            conditionKeys.add(key);
        }
        if (!hasKey || !readsUngroupedColumn(value, source, aggregate, groupingScope)) {
            return;
        }
        for (int i = valueIndex - 1, k = 0; i > 0; i -= 2, k++) {
            final ExpressionNode operand = args.getQuick(i);
            final ExpressionNode key = conditionKeys.getQuick(k);
            final ExpressionNode condition;
            if (key != null) {
                condition = ExpressionNode.deepClone(ctx.bindingExpressions, key);
                condition.position = operand.position;
            } else {
                condition = ctx.bindingExpressions.next().of(ExpressionNode.OPERATION, "=", 0, operand.position);
                condition.paramCount = 2;
                condition.lhs = ExpressionNode.deepClone(ctx.bindingExpressions, value);
                condition.rhs = operand;
            }
            args.setQuick(i, condition);
        }
        args.remove(valueIndex);
        node.token = "case";
        node.paramCount = valueIndex;
        if (valueIndex < 3) {
            node.rhs = args.getQuick(0);
            node.lhs = args.getQuick(1);
            args.clear();
        }
    }

    /**
     * Applies {@link #spellCaseConditions(ExpressionNode, QueryModel, GroupingPlan, OutputSchema)} to every CASE of
     * {@code expression} that reads the grouping keys.
     */
    private void spellCaseConditions(ExpressionNode expression, QueryModel source, GroupingPlan aggregate) {
        final OutputSchema groupingScope = groupingScope(ctx, aggregate);
        operandNodes.clear();
        operandNodes.add(expression);
        while (operandNodes.size() > 0) {
            final ExpressionNode node = operandNodes.popLast();
            if (node == null || node.type == ExpressionNode.LITERAL || node.type == ExpressionNode.QUERY || ctx.isAggregate(node)
                    || findGroupingNode(node, source, groupingScope) >= 0) {
                continue;
            }
            spellCaseConditions(node, source, aggregate, groupingScope);
            for (int i = 0, n = node.operandCount(); i < n; i++) {
                operandNodes.add(node.operandAt(i));
            }
        }
    }

    private void validateDistinctOrder(
            ExpressionNode node, QueryModel model, QueryModel source, OutputSchema input, boolean isGroupingSelected
    ) throws SqlException {
        if (node == null || isSelectedExpression(node, model)) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (isOmittedSourceColumn(node, model, source, input)) {
                throw orderNotSelected(node);
            }
            return;
        }
        if (node.windowExpression != null) {
            throw orderNotSelected(node);
        }
        if (node.type != ExpressionNode.FUNCTION && node.type != ExpressionNode.OPERATION) {
            return;
        }
        if (ctx.isAggregate(node)) {
            if (!isGroupingSelected) {
                throw orderNotSelected(node);
            }
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            validateDistinctOrder(node.operandAt(i), model, source, input, isGroupingSelected);
        }
    }

    /**
     * Adds {@code key}, which the expression at {@code position} computes, as the next grouping key of
     * {@code aggregate}, an output column named {@code name}. A key of a type a map key cannot hold fails once the
     * statement has bound, see {@link BindContext#addKey}, and a key that passes a column of the aggregate's input
     * through keeps the nested schema and the symbol table capability of that column.
     *
     * @return the id of the key's output column
     */
    int addGroupingKey(GroupingPlan aggregate, BoundExpression key, CharSequence name, boolean isVisible, int position) {
        ctx.addKey(key.getDataType(), position);
        aggregate.getGroupingExpressions().add(key);
        final OutputSchema input = aggregate.getChild().getOutput();
        final OutputSchema output = aggregate.getOutput();
        final int index = key instanceof ColumnExpression column ? input.getColumnIndexById(column.getColumnId()) : -1;
        final int columnId = ctx.planNodes.nextColumnId();
        output.add(columnId, name, key.getDataType(), index < 0 ? null : input.getMetadata(index), isVisible);
        output.setSymbolTableStatic(output.getColumnCount() - 1, index >= 0 && input.isSymbolTableStatic(index));
        return columnId;
    }

    /**
     * Binds {@code call}, an aggregate the block collected, see {@link #collectAggregateNodes}, over {@code scope}: a
     * row count as the call without arguments, see {@link BindContext#rowCountCall}, and a window value
     * {@code windowNodes} lists as its column of {@code windowColumns}. A call of a name that also names a function
     * that does not aggregate, such as {@code array_elem_sum(a, b)}, can bind as that function, see
     * {@link #checkAggregate}.
     */
    BoundExpression bindAggregateCall(
            ExpressionNode call, OutputSchema scope, CharSequence alias, @Nullable ObjList<ExpressionNode> windowNodes,
            @Nullable ObjList<? extends BoundExpression> windowColumns, SqlExecutionContext executionContext
    ) throws SqlException {
        return ctx.functionBinder.bindGroupByExpression(ctx.rowCountCall(call, executionContext), scope, alias, windowNodes, windowColumns,
                executionContext);
    }

    /**
     * Binds an expression over the outputs of the aggregate: its grouping keys and aggregate calls read their output
     * columns, and any other column of the input is rejected as neither grouped nor aggregated.
     */
    BoundExpression bindAggregateOutput(ExpressionNode expression, QueryModel source, GroupingPlan aggregate, SqlExecutionContext context) throws SqlException {
        return bindAggregateOutput(expression, source, aggregate, aggregate.getOutput(), context);
    }

    BoundExpression bindAggregateOutput(ExpressionNode expression, QueryModel source, GroupingPlan aggregate, OutputSchema bindingOutput, SqlExecutionContext context) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final BindScope.SubstitutionScope substitution = scope.substitution();
        collectAggregateOutputs(expression, source, aggregate);
        if (substitution.nodes.size() == 1 && substitution.nodes.getQuick(0) == expression) {
            return agg.substitutions.getQuick(0);
        }
        return ctx.functionBinder.bindValue(expression, bindingOutput, null, substitution.nodes, agg.substitutions, context);
    }

    /**
     * Collects the subtrees of {@code expression} that read an output of {@code aggregate} into the scope's
     * substitution nodes, each with what {@link #bindAggregateOutput} replaces it with in the scope's aggregate
     * substitutions: the column of {@code aggregate} it reads, or the expression the query level retained for it.
     */
    void collectAggregateOutputs(ExpressionNode expression, QueryModel source, GroupingPlan aggregate) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.SubstitutionScope substitution = scope.substitution();
        substitution.nodes.clear();
        substitution.columns.clear();
        scope.aggregate().substitutions.clear();
        collectAggregateSubstitutions(expression, source, aggregate);
    }

    /**
     * Binds the aggregation of the query level over {@code input}. A SAMPLE BY lowers to {@code sampleBy}, the
     * grouping that records its grid, null without one, grouped by the bucket {@code sampleByBucket}, which is null
     * otherwise, below a sort by the bucket where the query states no order. Binding the grid creates {@code sampleBy}
     * before {@code input}, so it takes {@code input} here and not through {@link BindContext#aggregate}: a SAMPLE BY
     * never reads a HORIZON JOIN, which rejects it.
     */
    /**
     * Binds the GROUP BY / HAVING aggregation layer beneath window functions that evaluate over
     * grouped results (e.g., {@code SELECT k, sum(a), rank() OVER (ORDER BY sum(a)) FROM t GROUP BY k}).
     * Installs rewritten SELECT ASTs into {@link BindContext#selectOverrides(QueryModel)} and writes
     * rewritten ORDER BY ASTs into {@code outOrderExpressions} so {@link WindowBinder#bindWindows}
     * binds windows directly over the aggregated schema.
     */
    LogicalPlan bindWindowOverAggregateBase(
            QueryModel model,
            QueryModel source,
            LogicalPlan input,
            WindowBinder windowBinder,
            ObjList<ExpressionNode> outOrderExpressions,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        agg.clear();
        agg.model = model;
        scope.resetAliases();
        scope.clearReferenceScope();

        final QueryModel groupingBlock = groupingBlock(model, source);
        final ObjList<ExpressionNode> groupBy = groupingBlock.getGroupBy();
        final ObjList<IntList> groupingSets = groupingBlock.getGroupingSets();
        final boolean isOrderBound = !ctx.isSetOperationBranch;

        final AggregatePlan aggregate = ctx.aggregate(input, model.getModelPosition());
        aggregate.setExplicitGrouping(true);
        aggregate.setDirectTableInput(hasDirectTableInput(source));
        aggregate.setKeySpellingKept(true);

        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            agg.selectExpressions.add(ctx.selectAst(model, i));
        }
        if (isOrderBound) {
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                agg.orderExpressions.add(source.getOrderBy().getQuick(i));
            }
        }

        if (groupingSets != null) {
            bindGroupingSets(model, source, aggregate, groupBy, groupingSets, null, executionContext);
        } else {
            int remainingGroups = groupBy.size();
            for (int i = 0, n = groupBy.size(); i < n; i++) {
                final ExpressionNode group = groupBy.getQuick(i);
                final ExpressionNode expression = resolveGroupBy(group, model);
                if (remainingGroups > 1 && isConstantGroupingExpression(expression)) {
                    if (i == 0) {
                        aggregate.setConstantLeadingGroupBy(true);
                    }
                    remainingGroups--;
                    continue;
                }
                final int previousCount = aggregate.getGroupingExpressions().size();
                addGroupingExpression(expression, explicitGroupingName(group, expression, model, aggregate.getChild().getOutput()), false, model, source,
                        aggregate, executionContext);
                if (aggregate.getGroupingExpressions().size() == previousCount) {
                    remainingGroups--;
                }
            }
        }
        final int keyCount = aggregate.getGroupingExpressions().size();

        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            collectAggregatesInWindowExpr(ctx.selectAst(model, i), model, windowBinder, executionContext);
        }
        if (isOrderBound) {
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                collectAggregatesInWindowExpr(source.getOrderBy().getQuick(i), model, windowBinder, executionContext);
            }
        }
        final ExpressionNode having = groupingBlock.getHavingClause() == null ? null
                : copyHaving(groupingBlock.getHavingClause(), model, source, aggregate);
        int havingNodeStart = agg.nodes.size();
        collectAggregateNodes(having, true, executionContext);

        final OutputSchema aggregateScope = aggregate.getChild().getOutput();
        for (int i = 0; i < agg.nodes.size(); ) {
            final ExpressionNode expression = agg.nodes.getQuick(i);
            final BoundExpression bound;
            if (isGroupingCall(expression)) {
                bound = bindGroupingCall(expression, model, source, aggregate, aggregateScope, executionContext);
            } else {
                bound = bindAggregateCall(expression, aggregateScope, sourceAlias(source), null, null, executionContext);
            }
            if (bound instanceof FunctionExpression function && function.isAggregate()) {
                if (LogicalPlans.readsOnlyOuterColumns(function)) {
                    throw SqlException.$(expression.position, "aggregate functions are not allowed in FROM clause of their own query level");
                }
                aggregate.getAggregates().add(function);
                i++;
            } else if (i >= havingNodeStart) {
                agg.removeNode(i);
            } else {
                throw SqlException.$(expression.position, "not enough columns in group by");
            }
        }
        for (int i = 0, n = agg.nodes.size(); i < n; i++) {
            final ExpressionNode expression = agg.nodes.getQuick(i);
            final FunctionExpression bound = aggregate.getAggregates().getQuick(i);
            aggregate.getOutput().addFunctionColumn(
                    ctx.planNodes.nextColumnId(),
                    ctx.createOutputName(aggregateOutputName(expression, model, aggregateScope)),
                    bound,
                    false
            );
        }

        aggregate.getOutput().showColumns();
        LogicalPlan aggregated = aggregate;
        if (having != null) {
            if (agg.havingAliases.size() > 0) {
                final ProjectPlan groups = projectGroups(model, source, aggregate, executionContext);
                aggregated = bindHaving(having, groupingBlock.getHavingPosition(), source, aggregate, groups, executionContext);
            } else {
                final ObjList<ExpressionNode> subNodes = scope.substitution().nodes;
                final ObjList<BoundExpression> substitutions = agg.substitutions;
                subNodes.clear();
                substitutions.clear();
                agg.isResolvingHaving = true;
                try {
                    collectAggregateOutputs(having, source, aggregate);
                } finally {
                    agg.isResolvingHaving = false;
                }
                final BoundExpression boundHaving = subNodes.size() == 1 && subNodes.getQuick(0) == having
                        ? substitutions.getQuick(0)
                        : ctx.functionBinder.bindPredicate(having, aggregate.getOutput(), null, subNodes, substitutions, executionContext);
                final BoundExpression predicate = ctx.functionBinder.toBooleanSubquery(boundHaving);
                if (predicate.getDataType() != ColumnType.BOOLEAN) {
                    throw nonBooleanConjunct(predicate.getDataType(), having.position, false);
                }
                final FilterPlan filter = ctx.planNodes.filters.next().of(aggregate, predicate, groupingBlock.getHavingPosition());
                filter.markHaving();
                filter.getOutput().showColumns();
                aggregated = filter;
            }
        }

        final BindContext.SelectOverrides overrides = ctx.selectOverrides(model);
        overrides.ensureAsts(model);
        overrides.ensureAliases(model);
        final OutputSchema inputSchema = input.getOutput();
        final OutputSchema aggOut = aggregate.getOutput();
        windowBasePlan = aggregated;
        windowAliasProject = null;
        windowAliasColumnIds.setAll(model.getColumns().size(), -1);
        scope.resetAliases(aggregated.getOutput());
        try {
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                final ExpressionNode orig = ctx.selectAst(model, i);
                final ExpressionNode rewritten = rewriteForWindowOverAggregate(
                        orig, model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, i, -1, executionContext
                );
                overrides.asts.setQuick(i, rewritten);
            }
            outOrderExpressions.clear();
            agg.orderColumnIds.clear();
            if (isOrderBound) {
                for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                    final ExpressionNode orig = source.getOrderBy().getQuick(i);
                    agg.orderColumnIds.add(-1);
                    final ExpressionNode rewritten = rewriteForWindowOverAggregate(
                            orig, model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, model.getColumns().size(), i, executionContext
                    );
                    outOrderExpressions.add(rewritten);
                }
            }
            aggregated = windowBasePlan;
        } finally {
            windowBasePlan = null;
            windowAliasProject = null;
            windowAliasColumnIds.clear();
        }
        if (groupingSets != null) {
            rejectCorrelatedGroupingSets(aggregated, model, source, groupBy);
        }
        return aggregated;
    }

    private void collectAggregatesInWindowExpr(
            @Nullable ExpressionNode expression,
            QueryModel model,
            WindowBinder windowBinder,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (expression == null || expression.type == ExpressionNode.QUERY) {
            return;
        }
        if (expression.windowExpression == null && (ctx.isAggregate(expression) || isGroupingCall(expression))) {
            collectAggregateNode(expression, true, false, executionContext);
            return;
        }
        if (expression.windowExpression != null) {
            final WindowExpression resolved = windowBinder.resolveWindowSyntax(expression.windowExpression, model, executionContext);
            final ObjList<ExpressionNode> partBy = resolved.getPartitionBy();
            for (int i = 0, n = partBy.size(); i < n; i++) {
                collectAggregatesInWindowExpr(partBy.getQuick(i), model, windowBinder, executionContext);
            }
            final ObjList<ExpressionNode> ordBy = resolved.getOrderBy();
            for (int i = 0, n = ordBy.size(); i < n; i++) {
                collectAggregatesInWindowExpr(ordBy.getQuick(i), model, windowBinder, executionContext);
            }
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            collectAggregatesInWindowExpr(expression.operandAt(i), model, windowBinder, executionContext);
        }
    }

    private ExpressionNode rewriteForWindowOverAggregate(
            @Nullable ExpressionNode node,
            QueryModel model,
            QueryModel source,
            AggregatePlan aggregate,
            OutputSchema inputSchema,
            OutputSchema aggOut,
            int keyCount,
            WindowBinder windowBinder,
            BindContext.SelectOverrides overrides,
            int selectLimit,
            int orderIndex,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (node == null || node.type == ExpressionNode.QUERY) {
            return node;
        }
        final boolean isOrder = orderIndex >= 0;
        if (node.windowExpression != null) {
            final ExpressionNode copy = ctx.bindingExpressions.next().of(node.type, node.token, node.precedence, node.position);
            copy.paramCount = node.paramCount;
            copy.isQuoted = node.isQuoted;
            copy.hasAggregateFilter = node.hasAggregateFilter;
            final WindowExpression resolved = windowBinder.resolveWindowSyntax(node.windowExpression, model, executionContext);
            final ObjList<ExpressionNode> partBy = resolved.getPartitionBy();
            for (int i = 0, n = partBy.size(); i < n; i++) {
                partBy.setQuick(i, rewriteForWindowOverAggregate(
                        partBy.getQuick(i), model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext
                ));
            }
            final ObjList<ExpressionNode> ordBy = resolved.getOrderBy();
            for (int i = 0, n = ordBy.size(); i < n; i++) {
                ordBy.setQuick(i, rewriteForWindowOverAggregate(
                        ordBy.getQuick(i), model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext
                ));
            }
            resolved.setWindowName(null, 0);
            resolved.setBaseWindowName(null, 0);
            copy.windowExpression = resolved;
            copy.lhs = rewriteForWindowOverAggregate(node.lhs, model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext);
            copy.rhs = rewriteForWindowOverAggregate(node.rhs, model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext);
            for (int i = 0, n = node.args.size(); i < n; i++) {
                copy.args.add(rewriteForWindowOverAggregate(node.args.getQuick(i), model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext));
            }
            return copy;
        }
        if (ctx.isAggregate(node) || isGroupingCall(node)) {
            int aggIdx = findAggregate(node);
            if (aggIdx < 0) {
                final ObjList<ExpressionNode> nodes = ctx.scope().aggregate().nodes;
                for (int i = 0, n = nodes.size(); i < n; i++) {
                    if (ExpressionNode.compareNodesExact(nodes.getQuick(i), node)) {
                        aggIdx = i;
                        break;
                    }
                }
            }
            if (aggIdx >= 0) {
                final int outputIdx = keyCount + aggIdx;
                if (isOrder) {
                    ctx.scope().aggregate().orderColumnIds.setQuick(orderIndex, aggOut.getColumnId(outputIdx));
                }
                final ExpressionNode ref = ctx.bindingExpressions.next().ofColumn(aggOut.getColumnName(outputIdx), node.position);
                ref.isQuoted = true;
                return ref;
            }
        }
        if (isOrder && node.type == ExpressionNode.LITERAL) {
            if (isSelectAlias(node, model)) {
                return node;
            }
            if (!node.isQuoted) {
                try {
                    Numbers.parseInt(node.token);
                    return node;
                } catch (NumericException ignored) {
                }
            }
        }
        if (node.type == ExpressionNode.LITERAL && !node.isWildcard()
                && FunctionBinder.qualifierEnd(node, null) < 0
                && FunctionBinder.findColumn(node, inputSchema, sourceAlias(source)) < 0) {
            final CharSequence name = GenericLexer.unquote(node.token);
            for (int i = 0; i < selectLimit; i++) {
                final CharSequence alias = ctx.selectName(model, i);
                if (alias != null && isNameSpelling(alias, name)) {
                    final int aliasColId = resolveWindowAggregateAlias(i, model, windowBinder, overrides, executionContext);
                    if (aliasColId >= 0) {
                        return quotedColumnReference(windowBasePlan.getOutput(), aliasColId, node.position);
                    }
                    final ExpressionNode rewritten = overrides.asts.getQuick(i);
                    if (rewritten != null && !rewritten.isWildcard()) {
                        return ExpressionNode.deepClone(ctx.bindingExpressions, rewritten);
                    }
                    return node;
                }
            }
        }
        final int groupIdx = findGroupingExpression(node, source, aggregate);
        if (groupIdx >= 0) {
            if (isOrder) {
                ctx.scope().aggregate().orderColumnIds.setQuick(orderIndex, aggOut.getColumnId(groupIdx));
            }
            final ExpressionNode ref = ctx.bindingExpressions.next().ofColumn(aggOut.getColumnName(groupIdx), node.position);
            ref.isQuoted = true;
            return ref;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (!node.isWildcard() && FunctionBinder.findColumn(node, inputSchema, sourceAlias(source)) >= 0) {
                throw SqlException.$(node.position, "column must appear in GROUP BY clause or aggregate function");
            }
            return node;
        }
        final ExpressionNode copy = ctx.bindingExpressions.next().of(node.type, node.token, node.precedence, node.position);
        copy.paramCount = node.paramCount;
        copy.isQuoted = node.isQuoted;
        copy.hasAggregateFilter = node.hasAggregateFilter;
        copy.lhs = rewriteForWindowOverAggregate(node.lhs, model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext);
        copy.rhs = rewriteForWindowOverAggregate(node.rhs, model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            copy.args.add(rewriteForWindowOverAggregate(node.args.getQuick(i), model, source, aggregate, inputSchema, aggOut, keyCount, windowBinder, overrides, selectLimit, -1, executionContext));
        }
        return copy;
    }

    private ExpressionNode quotedColumnReference(OutputSchema schema, int columnId, int position) {
        final int idx = schema.getColumnIndexById(columnId);
        assert idx >= 0 : "window aggregate alias column missing from base plan";
        final ExpressionNode ref = ctx.bindingExpressions.next().ofColumn(schema.getColumnName(idx), position);
        ref.isQuoted = true;
        return ref;
    }

    private int resolveWindowAggregateAlias(
            int index,
            QueryModel model,
            WindowBinder windowBinder,
            BindContext.SelectOverrides overrides,
            SqlExecutionContext executionContext
    ) throws SqlException {
        int colId = windowAliasColumnIds.getQuick(index);
        if (colId >= 0) {
            return colId;
        }
        final ExpressionNode ast = overrides.asts.getQuick(index);
        if (ast == null || ast.isWildcard() || hasQuery(ast) || windowBinder.findWindowPosition(ast) >= 0) {
            return -1;
        }
        final OutputSchema currentOutput = windowBasePlan.getOutput();
        final BoundExpression bound = ctx.functionBinder.bindValue(ast, ctx.windowBindingScope(currentOutput), null, executionContext);
        if (bound instanceof ColumnExpression ref && !ref.isCast()) {
            colId = ref.getColumnId();
        } else {
            if (windowAliasProject == null || !LogicalPlans.readsOnly(bound, windowAliasProject.getChild().getOutput())) {
                windowAliasProject = ctx.identityProjection(windowBasePlan, ast.position);
                windowBasePlan = windowAliasProject;
            }
            colId = ctx.planNodes.nextColumnId();
            final CharSequence colName = ctx.createOutputName(ctx.selectName(model, index));
            windowAliasProject.getExpressions().add(bound);
            windowAliasProject.getOutput().add(colId, colName, bound.getDataType(), true);
            overrides.asts.setQuick(index, quotedColumnReference(windowBasePlan.getOutput(), colId, ast.position));
        }
        windowAliasColumnIds.setQuick(index, colId);
        return colId;
    }

    LogicalPlan bindAggregation(
            QueryModel model, QueryModel source, LogicalPlan input, ObjList<ExpressionNode> selectExpressions,
            ObjList<ExpressionNode> orders, BoundExpression sampleByBucket, GroupingPlan sampleBy, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final BindScope.AggregateScope agg = scope.aggregate();
        final boolean isOrderBound = !ctx.hasDeferredOrder(source);
        final GroupingPlan aggregate = sampleBy != null ? sampleBy.of(input, model.getModelPosition()) : ctx.aggregate(input, model.getModelPosition());
        final boolean hasSampleByFill = sampleBy != null && SampleByBinder.hasFill(source);
        agg.clearNodes();
        agg.postGroupScalarExpressions.clear();
        agg.projectionExpressions.clear();
        agg.groupingNodes.clear();
        agg.clearHaving();
        agg.model = model;
        final QueryModel groupingBlock = groupingBlock(model, source);
        final ObjList<IntList> groupingSets = groupingBlock.getGroupingSets();
        // DISTINCT stays over grouping sets: a set's row repeats another's when a key that the first set groups by is NULL.
        final boolean isDistinctRetained = model.isDistinct()
                && (groupingSets != null || !(isGroupingSelect(model) && (!isOrderBound || isOrderWithoutAggregate(source))));
        agg.selectExpressions.clear();
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode expression = selectExpressions == null
                    ? ctx.selectAst(model, i) : selectExpressions.getQuick(i);
            agg.selectExpressions.add(hasSampleByFill ? ExpressionNode.deepClone(ctx.bindingExpressions, expression) : expression);
        }
        agg.orderExpressions.clear();
        for (int i = 0, n = orders.size(); i < n; i++) {
            agg.orderExpressions.add(orders.getQuick(i));
        }
        final ObjList<ExpressionNode> groupBy = groupingBlock.getGroupBy();
        final boolean isGroupingExplicit = hasBlockGrouping(model, source);
        agg.isImplicitAggregation = !isGroupingExplicit && sampleBy == null
                && !(input instanceof HorizonJoinPlan) && ctx.hasAggregation(model, source);
        final int inputScalarMark = ctx.functionBinder.valueSubqueryMark();
        boolean hasLiftedGroupingScalars = false;
        try {
            if (agg.isImplicitAggregation && executionContext.getQueryEngine() == QueryEngine.BATCH) {
                final LogicalPlan lifted = binder.bindImplicitGroupingScalarSubqueries(
                        model, input, agg.selectExpressions, sourceAlias(source), executionContext
                );
                if (lifted != input) {
                    input = lifted;
                    aggregate.replaceInput(0, input);
                    hasLiftedGroupingScalars = true;
                }
            }
            aggregate.setExplicitGrouping(isGroupingExplicit);
            aggregate.setDirectTableInput(hasDirectTableInput(source) && !hasLiftedGroupingScalars);
            aggregate.setKeySpellingKept(isGroupingExplicit);
            scope.clearReferenceScope();
            if (groupingSets != null) {
                bindGroupingSets(model, source, (AggregatePlan) aggregate, groupBy, groupingSets, sampleByBucket, executionContext);
            } else if (sampleByBucket != null) {
                collectSampleByGrouping(model, source, aggregate, sampleByBucket, executionContext);
                aggregate.setSampleByBucketRead(isSampleByBucketRead(model, source, input.getOutput()));
            } else if (groupBy.size() > 0) {
                int remainingGroups = groupBy.size();
                for (int i = 0, n = groupBy.size(); i < n; i++) {
                    final ExpressionNode group = groupBy.getQuick(i);
                    final ExpressionNode expression = resolveGroupBy(group, model);
                    if (remainingGroups > 1 && isConstantGroupingExpression(expression)) {
                        if (i == 0) {
                            aggregate.setConstantLeadingGroupBy(true);
                        }
                        remainingGroups--;
                        continue;
                    }
                    final int previousCount = aggregate.getGroupingExpressions().size();
                    addGroupingExpression(expression, explicitGroupingName(group, expression, model, aggregate.getChild().getOutput()), false, model, source,
                            aggregate, executionContext);
                    if (aggregate.getGroupingExpressions().size() == previousCount) {
                        remainingGroups--;
                    }
                }
            } else {
                for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                    final ExpressionNode expression = agg.selectExpressions.getQuick(i);
                    collectGroupingExpressions(expression, model, source, aggregate, executionContext);
                    if (agg.isImplicitAggregation && selectExpressions == null && expression.type == ExpressionNode.LITERAL && !expression.isWildcard()) {
                        final OutputSchema schema = input.getOutput();
                        final CharSequence name = ctx.selectName(model, i);
                        final int index = FunctionBinder.findColumn(expression, schema, sourceAlias(source));
                        if (index >= 0 && getColumnIndexQuiet(schema, name) < 0
                                && (!scope.hasReferenceScopeColumns() || getColumnIndexQuiet(scope.referenceScope(), name) < 0)) {
                            final OutputSchema referenceScope = scope.referenceScope();
                            if (referenceScope.getColumnCount() == 0) {
                                referenceScope.copyFrom(schema);
                                if (!schema.hasColumnQualifiers() && sourceAlias(source) != null) {
                                    for (int k = 0, count = schema.getColumnCount(); k < count; k++) {
                                        referenceScope.setColumnName(k, schema.getColumnName(k), sourceAlias(source));
                                    }
                                }
                            }
                            referenceScope.addColumnAs(schema, index, schema.getColumnId(index), GenericLexer.unquote(name), true);
                        }
                    }
                }
            }
            if (isGroupingExplicit && hasEqualityKey()) {
                for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
                    spellCaseConditions(agg.selectExpressions.getQuick(i), source, aggregate);
                }
                // The parser keeps the ORDER BY of a set operation, which reads the output columns, in its last branch.
                for (int i = 0, n = isOrderBound ? agg.orderExpressions.size() : 0; i < n; i++) {
                    spellCaseConditions(agg.orderExpressions.getQuick(i), source, aggregate);
                }
            }
            // ORDER expressions act as SELECT expressions during grouping
            // normalization. A dependency already available from a grouped key can
            // stay above the aggregate; an additional input dependency becomes a key.
            final boolean isHorizonJoin = input instanceof HorizonJoinPlan;
            if ((!isGroupingExplicit || isHorizonJoin) && isOrderBound) {
                final boolean hasSelectAliases = model.isDistinct() && !ctx.hasAggregation(model, source);
                final boolean hasVirtualSelection = hasAggregateComputation()
                        || sampleByBucket != null && hasTimestampComputation(input.getOutput(), source);
                for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                    final ExpressionNode order = source.getOrderBy().getQuick(i);
                    if (sampleByBucket != null && (order.type == ExpressionNode.FUNCTION || order.type == ExpressionNode.OPERATION)
                            && !ctx.hasAggregate(order) && !sampleByBinder.referencesSampleByTimestamp(order, input.getOutput(), source)
                            && !isSelectedExpression(order, model) && !hasVirtualSelection) {
                        // SAMPLE BY groups by a computed ORDER BY expression.
                        addGroupingExpression(order, model, source, aggregate, executionContext);
                        continue;
                    }
                    if ((order.type == ExpressionNode.FUNCTION || order.type == ExpressionNode.OPERATION
                            || isHorizonJoin && order.type == ExpressionNode.LITERAL && FunctionBinder.findColumn(order, input.getOutput(), null) >= 0)
                            && (!isHorizonJoin && !hasSelectAliases && !ctx.hasAggregate(order) && findGroupingExpression(order, source, aggregate) < 0
                            && !hasVirtualSelection
                            || hasUngroupedReference(order, model, source, aggregate, hasSelectAliases))) {
                        if (order.type == ExpressionNode.LITERAL && !isReadBySelectExpression(order, input.getOutput())) {
                            throw orderNotSelected(order);
                        }
                        if (sampleBy != null && sampleByBinder.referencesSampleByTimestamp(order, input.getOutput(), source)) {
                            collectSampleByDependencies(order, model, source, aggregate, executionContext);
                        } else {
                            collectGroupingExpressions(order, model, source, aggregate, executionContext);
                        }
                    }
                }
            }
        } finally {
            ctx.functionBinder.truncateValueSubqueries(inputScalarMark);
        }
        scope.clearReferenceScope();
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            collectAggregateNodes(agg.selectExpressions.getQuick(i), !hasSampleByFill, executionContext);
        }
        if (isOrderBound) {
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                collectAggregateNodes(agg.orderExpressions.getQuick(i), true, executionContext);
            }
        }
        final ExpressionNode having = groupingBlock.getHavingClause() == null ? null
                : copyHaving(groupingBlock.getHavingClause(), model, source, aggregate);
        // The aggregates only the HAVING clause reads follow every other one.
        int havingNodeStart = agg.nodes.size();
        collectAggregateNodes(having, true, executionContext);

        final boolean isCountDistinctRewritten = rewriteCountDistinct(model, source, aggregate, executionContext);
        final OutputSchema aggregateScope = selectExpressions == null ? aggregate.getChild().getOutput() : ctx.windowBindingScope(aggregate.getChild().getOutput());
        for (int i = 0; i < agg.nodes.size(); ) {
            final ExpressionNode expression = agg.nodes.getQuick(i);
            final BoundExpression bound;
            if (isCountDistinctRewritten) {
                bound = ctx.functionBinder.bindCall("count", expression.position, ctx.functionBinder.getCallArguments().size(), aggregateScope,
                        executionContext);
            } else if (isGroupingCall(expression)) {
                bound = bindGroupingCall(expression, model, source, aggregate, aggregateScope, executionContext);
            } else {
                bound = bindAggregateCall(expression, aggregateScope, sourceAlias(source), null, null, executionContext);
            }
            if (bound instanceof FunctionExpression function && function.isAggregate()) {
                if (LogicalPlans.readsOnlyOuterColumns(function)) {
                    throw SqlException.$(expression.position, "aggregate functions are not allowed in FROM clause of their own query level");
                }
                aggregate.getAggregates().add(function);
                i++;
            } else if (i >= havingNodeStart) {
                // HAVING filters the groups and never adds one: the call reads the outputs, see bindHaving.
                agg.removeNode(i);
            } else {
                if (isGroupingExplicit) {
                    throw SqlException.$(expression.position, "not enough columns in group by");
                }
                agg.groupingNodes.add(expression);
                addGroupingKey(aggregate, bound, ctx.createOutputName(aggregateOutputName(expression, model, aggregateScope)), false, expression.position);
                agg.removeNode(i);
                havingNodeStart--;
            }
        }
        for (int i = 0, n = agg.nodes.size(); i < n; i++) {
            final ExpressionNode expression = agg.nodes.getQuick(i);
            final FunctionExpression bound = aggregate.getAggregates().getQuick(i);
            aggregate.getOutput().addFunctionColumn(
                    ctx.planNodes.nextColumnId(),
                    ctx.createOutputName(aggregateOutputName(expression, model, aggregateScope)),
                    bound,
                    false
            );
        }
        if (groupingSets != null && SampleByBinder.isFillPlanned(source) && !SampleByBinder.isEveryFillNone(source)) {
            rejectDuplicateGroupingSets(source, (AggregatePlan) aggregate);
            addGroupingSetFillKey(source, (AggregatePlan) aggregate, groupBy, aggregateScope, executionContext);
        }

        if (sampleBy instanceof SampleByPlan sample) {
            sampleByBinder.bindSampleByFill(source, sample, agg.nodes, executionContext);
        }

        scope.resetAliases();
        LogicalPlan aggregation = aggregate;
        ProjectPlan groups = null;
        if (having != null) {
            groups = projectGroups(model, source, aggregate, executionContext);
            aggregation = bindHaving(having, groupingBlock.getHavingPosition(), source, aggregate, groups, executionContext);
        }
        if (sampleBy != null && SampleByBinder.isFillPlanned(source)) {
            aggregation = sampleByBinder.bindFill(source, aggregate, agg.nodes, executionContext);
        }
        if (sampleByBucket != null && source.getOrderBy().size() == 0) {
            final SortPlan sort = ctx.planNodes.sorts.next().of(aggregation, source.getSampleBy().position);
            sort.getColumnIds().add(aggregate.getOutput().getColumnId(aggregate.getBucketKeyIndex()));
            sort.getDirections().add(SortDirection.ASCENDING);
            sort.markSampleByBucketOrder();
            sort.deriveOutput();
            aggregation = sort;
        }
        final int selectScalarMark = ctx.functionBinder.valueSubqueryMark();
        if (sampleBy == null) {
            agg.postGroupScalarExpressions.clear();
            for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
                final ExpressionNode expr = agg.selectExpressions.getQuick(i);
                if (findGroupingExpression(expr, source, aggregate) < 0) {
                    agg.postGroupScalarExpressions.add(expr);
                }
            }
            if (agg.postGroupScalarExpressions.size() > 0) {
                aggregation = binder.bindSelectScalarSubqueries(
                        model, aggregation, agg.postGroupScalarExpressions, null, aggregate, sourceAlias(source), true, executionContext
                );
            }
        }
        try {
            final ProjectPlan project = ctx.planNodes.projects.next().of(aggregation, model.getModelPosition());
            int nonAggregateCount = 0;
            for (int i = 0, n = agg.selectExpressions.size(); i < n; i++) {
                if (!ctx.isAggregate(agg.selectExpressions.getQuick(i))) {
                    nonAggregateCount++;
                }
            }
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                final QueryColumn column = model.getColumns().getQuick(i);
                final ExpressionNode expression = agg.selectExpressions.getQuick(i);
                if (expression.isWildcard()) {
                    final OutputSchema schema = input.getOutput();
                    ctx.validateWildcard(expression, schema, source);
                    for (int j = 0, count = schema.getColumnCount(); j < count; j++) {
                        final int k = input instanceof HorizonJoinPlan horizon ? TemporalJoinBinder.horizonWildcardIndex(horizon, j) : j;
                        if (!isWildcardColumn(expression, schema, k, sourceAlias(source))) {
                            continue;
                        }
                        final int index = LogicalPlans.groupingColumnIndex(aggregate, schema.getColumnId(k));
                        if (index < 0) {
                            if (groupBy.size() > 0 && (groupingSets == null || !hasEmptyGroupingSet(groupingSets))) {
                                throw SqlException.$(expression.position, "not enough columns in group by");
                            }
                            throw SqlException.$(expression.position + Chars.indexOfLastUnquoted(expression.token, '.') + 1, "column must appear in GROUP BY clause or aggregate function");
                        }
                        final OutputSchema output = aggregate.getOutput();
                        ctx.addProjection(project, ctx.planNodes.columns.next().of(output.getColumnId(index), output.getColumnType(index), expression.position),
                                output.getMetadata(index), schema.getColumnName(k), true);
                        ctx.addWildcardColumn(project.getOutput().getColumnId(project.getOutput().getColumnCount() - 1));
                    }
                } else {
                    final int havingColumnId = groups == null ? -1 : agg.havingColumnIds.getQuick(i);
                    BoundExpression bound = havingColumnId < 0 ? bindAggregateOutput(expression, source, aggregate, aggregation.getOutput(), executionContext)
                            : groupColumn(groups, havingColumnId, expression.position);
                    final CharSequence columnName = ctx.selectName(model, i);
                    if (ColumnType.isCursor(bound.getDataType())) {
                        throw SqlException.$(ctx.selectAst(model, i).position, "cursor function cannot be used as a column [column=").put(columnName).put(']');
                    }
                    final int index = bound instanceof ColumnExpression ref ? aggregate.getOutput().getColumnIndexById(ref.getColumnId()) : -1;
                    if (index >= 0 && i < groupBy.size() && nonAggregateCount == groupBy.size() && sampleBy == null && !((ColumnExpression) bound).isDirectReference()
                            && Chars.equalsIgnoreCase(expression.token, columnName)
                            && findGroupingExpression(resolveGroupBy(groupBy.getQuick(i), model), source, aggregate) == index) {
                        bound = ctx.planNodes.columns.next().of(((ColumnExpression) bound).getColumnId(), bound.getDataType(), bound.getPosition());
                    }
                    ctx.addProjection(project, bound, index < 0 ? null : aggregate.getOutput().getMetadata(index), columnName, true);
                }
            }
            for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                if (project.getExpressions().getQuick(i) instanceof ColumnExpression column
                        && column.getColumnId() == aggregation.getOutput().getTimestampColumnId()) {
                    project.getOutput().setTimestampIndex(i);
                }
            }
            final boolean isDistinctBound = isDistinctRetained || model.isDistinct() && !isGroupIdentified(aggregate, project);
            final LogicalPlan result = isDistinctBound
                    ? bindDistinctAggregation(model, source, aggregate, project, executionContext)
                    : bindAggregateOrder(model, source, aggregate, project, orders, executionContext);
            if (groups != null) {
                separateGroupIds(aggregate, groups);
            }
            if (groupingSets != null) {
                rejectCorrelatedGroupingSets(result, model, source, groupBy);
            }
            return result;
        } finally {
            ctx.functionBinder.truncateValueSubqueries(selectScalarMark);
        }
    }

    LogicalPlan bindDistinct(
            QueryModel model, QueryModel source, LogicalPlan sourcePlan, ProjectPlan project, SqlExecutionContext executionContext
    ) throws SqlException {
        return bindDistinct(model, source, sourcePlan, project, null, null, executionContext);
    }

    LogicalPlan bindDistinct(
            QueryModel model, QueryModel source, LogicalPlan sourcePlan, ProjectPlan project,
            @Nullable ObjList<ExpressionNode> orderExpressions, @Nullable IntList orderColumnIds, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        orderBinder.designateTimestamp(project);
        final int visibleCount = project.getOutput().getColumnCount();
        final OutputSchema sourceScope = orderExpressions == null ? sourcePlan.getOutput() : ctx.windowBindingScope(sourcePlan.getOutput());
        final ProjectPlan original = project;
        IntList orderOutputIndexes = null;
        if (!ctx.hasDeferredOrder(source) && source.getOrderBy().size() > 0) {
            orderOutputIndexes = scope.orderOutputIndexes();
            orderOutputIndexes.clear();
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                final ExpressionNode originalOrder = source.getOrderBy().getQuick(i);
                final ExpressionNode order = orderExpressions == null ? originalOrder : orderExpressions.getQuick(i);
                final int directColumnId = orderColumnIds != null && i < orderColumnIds.size() ? orderColumnIds.getQuick(i) : -1;
                int index = directColumnId >= 0
                        ? LogicalPlans.projectedColumnIndex(original, directColumnId)
                        : orderProjectionIndex(originalOrder, project.getOutput(), visibleCount);
                if (directColumnId >= 0 && index < 0) {
                    throw orderNotSelected(originalOrder);
                }
                if (index < 0 && originalOrder.type == ExpressionNode.LITERAL) {
                    final int sourceIndex = ctx.bindColumnIndex(originalOrder, sourceScope, sourceAlias(source));
                    index = LogicalPlans.projectedColumnIndex(original, sourcePlan.getOutput().getColumnId(sourceIndex));
                    if (index < 0) {
                        throw orderNotSelected(originalOrder);
                    }
                } else if (index < 0) {
                    final ObjList<ExpressionNode> selectExprs = orderColumnIds != null
                            ? orderBinder.originalSelectExpressions(model) : orderBinder.selectExpressions(model);
                    index = orderBinder.resolveOrderIndex(originalOrder, selectExprs, sourcePlan.getOutput(), source, null,
                            source.getOrderBy(), i);
                    if (index < 0) {
                        // A computed ORDER BY key evaluates above the DISTINCT, over the selected tuple.
                        if (project == original) {
                            project = ctx.planNodes.projects.next().of(original, original.getPosition());
                            scope.resetAliases();
                            for (int k = 0; k < visibleCount; k++) {
                                final OutputSchema inputSchema = original.getOutput();
                                ctx.addProjection(project, ctx.planNodes.columns.next().of(inputSchema.getColumnId(k), inputSchema.getColumnType(k),
                                                original.getExpressions().getQuick(k).getPosition()),
                                        inputSchema.getMetadata(k), inputSchema.getColumnName(k), inputSchema.isVisible(k));
                            }
                            project.getOutput().setTimestampIndex(original.getOutput().getTimestampIndex());
                        }
                        final BindScope.SubstitutionScope substitution = scope.substitution();
                        substitution.nodes.clear();
                        substitution.columns.clear();
                        orderBinder.collectOrderSubstitutions(order, sourceScope, sourceAlias(source), original, visibleCount, false,
                                orderExpressions == null ? orderBinder.selectExpressions(model) : null, source);
                        final BoundExpression bound = ctx.functionBinder.bind(order, original.getOutput(), null,
                                substitution.nodes, substitution.columns, executionContext);
                        final CharSequence name = SqlUtil.createColumnAlias(ctx.characterStore, order.token,
                                FunctionBinder.qualifierEnd(order, original.getOutput()), scope.aliases, scope.aliasSequences, true);
                        index = project.getExpressions().size();
                        ctx.addProjection(project, bound, null, name, false);
                    }
                }
                OrderBinder.validateOrderType(project.getOutput().getColumnType(index), originalOrder.position);
                orderOutputIndexes.add(index);
            }
        }
        addDistinctKeys(original);
        final DistinctPlan distinct = ctx.planNodes.distincts.next().of(original, model.getModelPosition());
        distinct.deriveOutput();
        ctx.stopTimestampIntrinsics(distinct.getOutput());
        if (orderOutputIndexes == null || orderOutputIndexes.size() == 0) {
            return distinct;
        }
        final LogicalPlan sortInput;
        if (project == original) {
            sortInput = distinct;
        } else {
            project.replaceInput(0, distinct);
            sortInput = project;
        }
        final SortPlan sort = ctx.planNodes.sorts.next().of(sortInput, source.getOrderByPosition());
        for (int i = 0, n = orderOutputIndexes.size(); i < n; i++) {
            orderBinder.addSortKey(sort, sortInput.getOutput(), orderOutputIndexes.getQuick(i), source.getOrderByDirection().getQuick(i),
                    source.getOrderBy().getQuick(i).position);
        }
        orderBinder.bindSortInput(sort, sortInput);
        return project == original ? sort : orderBinder.projectVisible(sort, project, project);
    }

    /**
     * Collects the aggregates of the expression in the order the aggregate outputs take: a node's right operand
     * before its left, the left subtree before deferred right subtrees, and n-ary arguments in storage order.
     */
    void collectAggregateNodes(ExpressionNode expression, boolean isDeduplicationAllowed, SqlExecutionContext executionContext) throws SqlException {
        if (expression == null || collectAggregateNode(expression, isDeduplicationAllowed, false, executionContext)) {
            return;
        }
        final int base = aggregateNodeStack.size();
        ExpressionNode node = expression;
        try {
            while (aggregateNodeStack.size() > base || node != null) {
                if (node == null) {
                    node = aggregateNodeStack.popLast();
                } else if (node.paramCount < 3) {
                    if (node.rhs != null
                            && !collectAggregateNode(node.rhs, isDeduplicationAllowed, true, executionContext)) {
                        aggregateNodeStack.add(node.rhs);
                    }
                    node = node.lhs == null
                            || collectAggregateNode(node.lhs, isDeduplicationAllowed, true, executionContext)
                            ? null : node.lhs;
                } else {
                    for (int i = 0, n = node.args.size(); i < n; i++) {
                        final ExpressionNode argument = node.args.getQuick(i);
                        if (!collectAggregateNode(argument, isDeduplicationAllowed, true, executionContext)) {
                            aggregateNodeStack.add(argument);
                        }
                    }
                    node = null;
                }
            }
        } finally {
            for (int i = aggregateNodeStack.size() - 1; i >= base; i--) {
                aggregateNodeStack.setQuick(i, null);
            }
            aggregateNodeStack.setPos(base);
        }
    }

    /**
     * The index of the aggregate of the block that is {@code expression}, an aggregate the block collected, or computes
     * the same value: the same node, an equal expression tree, or another row count, see
     * {@link BindContext#isCollectedRowCount}; -1 when there is none.
     */
    int findAggregate(ExpressionNode expression) {
        return findAggregate(expression, ctx.isCollectedRowCount(expression));
    }

    int findGroupingExpression(ExpressionNode expression, QueryModel source, GroupingPlan aggregate) throws SqlException {
        final int identity = ctx.scope().aggregate().groupingNodes.indexOf(expression);
        return identity >= 0 ? identity : findGroupingExpression(expression, source, aggregate, groupingScope(ctx, aggregate));
    }

    /**
     * Whether SELECT DISTINCT binds as a grouping of its select list: no selected value is a window or an
     * aggregate, and no ORDER BY the block binds itself is an aggregate.
     */
    boolean isDistinctRewritten(QueryModel model, QueryModel source) {
        return isGroupingSelect(model) && (ctx.isSetOperationBranch || isOrderWithoutAggregate(source));
    }

    /**
     * Rejects an ORDER BY expression of a SELECT DISTINCT that the selected tuple does not determine:
     * one that reads a source column the select list leaves out, or an aggregate whose groups the
     * select list does not fix.
     */
    void validateDistinctOrder(QueryModel model, QueryModel source, OutputSchema input) throws SqlException {
        final boolean isGroupingSelected = isDistinctGroupingSelected(model, source, input);
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            if (order.type == ExpressionNode.LITERAL && isSelectAlias(order, model)) {
                continue;
            }
            validateDistinctOrder(order, model, source, input, isGroupingSelected);
        }
    }

    /**
     * Rejects a GROUP BY of a HORIZON JOIN, which groups by the columns it selects, when a key or a select column without
     * an aggregate names a column that more than one input holds, when no select column equals one of its keys, see
     * {@link #equalGroupingExpressions}, or when it leaves out a select column without an aggregate.
     * {@link #validateGroupByKeys} has already rejected a key with an aggregate.
     */
    void validateHorizonGroupBy(QueryModel model, QueryModel source, OutputSchema input) throws SqlException {
        final ObjList<ExpressionNode> groupBy = groupingBlock(model, source).getGroupBy();
        if (groupBy.size() == 0) {
            return;
        }
        final CharSequence inputAlias = sourceAlias(source);
        final ObjList<ExpressionNode> keys = horizonGroupingKeys;
        keys.clear();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode key = resolveGroupBy(groupBy.getQuick(i), model);
            rejectAmbiguousColumns(key, input, inputAlias);
            keys.add(key);
        }
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = ctx.selectAst(model, i);
            if (!ctx.hasAggregate(ast)) {
                rejectAmbiguousColumns(ast, input, inputAlias);
            }
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            boolean isSelected = false;
            for (int k = 0, m = columns.size(); k < m && !isSelected; k++) {
                isSelected = equalGroupingExpressions(keys.getQuick(i), ctx.selectAst(model, k), model, source, input);
            }
            if (!isSelected) {
                throw SqlException.$(groupBy.getQuick(i).position, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = ctx.selectAst(model, i);
            boolean isGrouped = ctx.hasAggregate(ast);
            for (int k = 0, m = keys.size(); k < m && !isGrouped; k++) {
                isGrouped = equalGroupingExpressions(keys.getQuick(k), ast, model, source, input);
            }
            if (!isGrouped) {
                throw SqlException.$(ast.position, "non-aggregate column must be included in HORIZON JOIN GROUP BY clause");
            }
        }
    }

    void validateHorizonProjectionOrder(QueryModel model, QueryModel source, OutputSchema input) throws SqlException {
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode order = source.getOrderBy().getQuick(i);
            if (order.type != ExpressionNode.LITERAL || isSelectAlias(order, model)) {
                continue;
            }
            // HORIZON rejects an unselected bare column, but permits a computed hidden sort key.
            if (isOmittedSourceColumn(order, model, source, input)) {
                throw orderNotSelected(order);
            }
        }
    }

    void validateGroupByKeys(QueryModel model, QueryModel source) throws SqlException {
        final ObjList<ExpressionNode> groupBy = groupingBlock(model, source).getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode group = groupBy.getQuick(i);
            final ExpressionNode expression = resolveGroupBy(group, model);
            if (expression.isWildcard()) {
                throw SqlException.$(expression.position, "'*' is not allowed in GROUP BY");
            }
            final ExpressionNode violation = findGroupByViolation(expression);
            if (violation != null) {
                final int position = expression != group ? group.position : violation.position;
                throw SqlException.$(position, ctx.functionFactoryCache.isGroupBy(violation.token)
                        ? "aggregate functions are not allowed in GROUP BY" : "window functions are not allowed in GROUP BY");
            }
        }
    }
}
