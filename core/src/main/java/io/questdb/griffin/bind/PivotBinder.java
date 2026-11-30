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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.conditional.DoubleKeyIndex;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.PivotForColumn;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BoolList;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.bind.BindContext.sourceAlias;
import static io.questdb.griffin.bind.TemporalJoinBinder.joinIndex;

final class PivotBinder implements Mutable {
    private final AggregateBinder aggregateBinder;
    private final SqlBinder binder;
    // per PIVOT cell, the value the cell reads when no row reaches it, or null when the merge already reads it
    private final ObjList<BoundExpression> cellFillers = new ObjList<>();
    // per combination of IN values, whether a row reaches the cell, or null when no measure of the cell needs it
    private final ObjList<FunctionExpression> cellPresences = new ObjList<>();
    private final SqlCompilerImpl compiler;
    private final CairoConfiguration configuration;
    private final BindContext ctx;
    // the FOR columns of each PIVOT this compile binds, with their IN values; a PIVOT nested in another takes its own
    private final ObjectPool<ForColumns> forColumnsPool = new ObjectPool<>(ForColumns::new, 4);
    // the arguments of the calls the PIVOT builds over bound expressions, stacked, see bindStackedCall()
    private final ObjList<BoundExpression> callArguments = new ObjList<>();
    // the IN values of a floating-point key or IN sub-query that = tells apart, see snapToInValue()
    private final DoubleKeyIndex inKeys = new DoubleKeyIndex();
    private final JoinBinder joinBinder;
    // per measure of each PIVOT being bound, the filler its cells copy when it reads no FOR key, see bindPivotFiller()
    private final ObjList<BoundExpression> measureFillers = new ObjList<>();
    private final StringSink pivotValueSink;
    private final CharSequenceHashSet pivotValues;
    private final TemporalJoinBinder temporalJoinBinder;
    private final WindowBinder windowBinder;
    private final ObjList<ColumnExpression> windowColumns = new ObjList<>();
    private final ObjectPool<WindowJoinPivotAggregate> windowJoinPivotAggregatePool;
    private final ObjList<ExpressionNode> windowNodes = new ObjList<>();

    PivotBinder(
            BindContext ctx,
            SqlBinder binder,
            CairoConfiguration configuration,
            WindowBinder windowBinder,
            TemporalJoinBinder temporalJoinBinder,
            AggregateBinder aggregateBinder,
            JoinBinder joinBinder,
            CompilerTemporaries temporaries,
            SqlCompilerImpl compiler
    ) {
        this.ctx = ctx;
        this.binder = binder;
        this.configuration = configuration;
        this.windowJoinPivotAggregatePool = new ObjectPool<>(WindowJoinPivotAggregate::new, 4, configuration.getSqlColumnPoolCapacity());
        this.windowBinder = windowBinder;
        this.temporalJoinBinder = temporalJoinBinder;
        this.aggregateBinder = aggregateBinder;
        this.joinBinder = joinBinder;
        this.pivotValueSink = temporaries.sink;
        this.pivotValues = temporaries.tokens;
        this.compiler = compiler;
    }

    @Override
    public void clear() {
        cellFillers.clear();
        cellPresences.clear();
        forColumnsPool.clear();
        callArguments.clear();
        inKeys.clear();
        measureFillers.clear();
        windowColumns.clear();
        windowJoinPivotAggregatePool.clear();
        windowNodes.clear();
    }

    /**
     * Whether a PIVOT over a WINDOW JOIN merges the window values of its rows by one aggregate of the same values: sums,
     * least or greatest values, see {@link FunctionFactory.PartialMerge}.
     */
    private static boolean isDirectMerge(FunctionFactory.PartialMerge merge) {
        return merge == FunctionFactory.PartialMerge.SUM || merge == FunctionFactory.PartialMerge.MIN || merge == FunctionFactory.PartialMerge.MAX;
    }

    /**
     * Whether the PIVOT merge of a cell reads {@code filler} where no row reaches the cell: a NULL, or false for a
     * BOOLEAN, which the merge reads as false. Answers false for a value it cannot classify, which costs a presence
     * test the cell does not need but never a wrong value.
     */
    private static boolean isNullOverNoRows(BoundExpression filler) {
        return filler instanceof ConstantExpression constant
                && (constant.isNull() || ColumnType.isBoolean(constant.getDataType()) && constant.getLongValue() == 0);
    }

    /**
     * The index of the inner aggregate that measure column {@code measureIndex} of {@code measured} reads alone, or -1
     * for a measure that computes over aggregates and keys.
     */
    private static int measureAggregateIndex(LogicalPlan measured, AggregatePlan grouped, int measureIndex) {
        final int keyCount = grouped.getGroupingExpressions().size();
        if (measured == grouped) {
            return measureIndex - keyCount;
        }
        if (!(((ProjectPlan) measured).getExpressions().getQuick(measureIndex) instanceof ColumnExpression column)) {
            return -1;
        }
        final int index = grouped.getOutput().getColumnIndexById(column.getColumnId());
        // SqlParser requires an aggregate in every measure, so a measure that binds to a lone column reads an aggregate.
        assert index >= keyCount : "a PIVOT measure reads a grouping key alone";
        return index - keyCount;
    }

    private static CharSequence pivotAggregateName(ExpressionNode aggregate, ObjList<QueryColumn> measures) {
        for (int i = 0, n = measures.size(); i < n; i++) {
            if (measures.getQuick(i).getAst() == aggregate) {
                return SqlUtil.toColumnName(measures.getQuick(i).getAlias());
            }
        }
        return aggregate.token;
    }

    private static SqlException unmergedWindowJoinMeasure(ExpressionNode call) {
        return SqlException.$(call.position, "PIVOT over WINDOW JOIN supports only sum, count, min, max, avg, first and last aggregates");
    }

    private static FunctionExpression windowJoinAggregate(WindowJoinPlan plan, int columnId) {
        final WindowJoinStep step = windowJoinAggregateStep(plan, columnId);
        final IntList columnIds = step.getAggregateColumnIds();
        return step.getAggregates().getQuick(columnIds.indexOf(columnId, 0, columnIds.size()));
    }

    private static WindowJoinStep windowJoinAggregateStep(WindowJoinPlan plan, int columnId) {
        for (int s = 0, m = plan.getSteps().size(); s < m; s++) {
            final WindowJoinStep step = plan.getSteps().getQuick(s);
            for (int i = 0, n = step.getAggregateColumnIds().size(); i < n; i++) {
                if (step.getAggregateColumnIds().getQuick(i) == columnId) {
                    return step;
                }
            }
        }
        throw new IllegalStateException("window join aggregate not found");
    }

    /**
     * Adds grouping key {@code key} of the PIVOT, a GROUP BY key or, when {@code forColumn} is not negative, the key of
     * that FOR column of {@code columns}, to the inner aggregation, unless the aggregation already groups by it.
     */
    private void addPivotKey(AggregatePlan grouped, ExpressionNode key, ForColumns columns, int forColumn, CharSequence alias, QueryModel input,
                             SqlExecutionContext executionContext) throws SqlException {
        final BindScope bindScope = ctx.scope();
        final CharSequence name = SqlUtil.toColumnName(alias);
        bindScope.pivotKeyAliases.add(name);
        final int existing = aggregateBinder.findGroupingExpression(key, input, grouped);
        if (existing >= 0) {
            bindScope.pivotKeyIndexes.add(existing);
            if (forColumn >= 0) {
                columns.readValuesAs(forColumn, grouped.getGroupingExpressions().getQuick(existing), grouped.getChild().getOutput(), executionContext);
            }
            return;
        }
        bindScope.pivotKeyIndexes.add(grouped.getGroupingExpressions().size());
        final OutputSchema scope = grouped.getChild().getOutput();
        BoundExpression bound = bindPivotKey(key, scope, sourceAlias(input), executionContext);
        final int index = bound instanceof ColumnExpression column ? scope.getColumnIndexById(column.getColumnId()) : -1;
        final int keyType = ColumnType.tagOf(bound.getDataType());
        if (forColumn >= 0) {
            columns.readValuesAs(forColumn, bound, scope, executionContext);
            if (keyType == ColumnType.DOUBLE || keyType == ColumnType.FLOAT) {
                bound = snapToInValue(bound, columns, forColumn, scope, executionContext);
            }
        }
        bindScope.groupingNodes.add(key);
        grouped.getGroupingExpressions().add(bound);
        grouped.getOutput().add(ctx.planNodes.nextColumnId(), name, bound.getDataType(), index < 0 ? null : scope.getMetadata(index), true);
        grouped.getOutput().setSymbolTableStatic(grouped.getOutput().getColumnCount() - 1, index >= 0 && scope.isSymbolTableStatic(index));
    }

    private void addPivotKeyProjection(ProjectPlan project, AggregatePlan grouped, int key, int position) {
        final BindScope scope = ctx.scope();
        final OutputSchema keys = grouped.getOutput();
        final int index = scope.pivotKeyIndexes.getQuick(key);
        addPivotProjection(project, ctx.planNodes.columns.next().of(keys.getColumnId(index), keys.getColumnType(index), position),
                keys.getMetadata(index), scope.pivotKeyAliases.getQuick(key));
        project.getOutput().setSymbolTableStatic(project.getOutput().getColumnCount() - 1, keys.isSymbolTableStatic(index));
    }

    private void addPivotMeasureProjection(ProjectPlan project, QueryColumn measure, QueryModel input, AggregatePlan grouped,
                                           SqlExecutionContext executionContext) throws SqlException {
        addPivotProjection(project, aggregateBinder.bindAggregateOutput(measure.getAst(), input, grouped, executionContext), null,
                SqlUtil.toColumnName(measure.getAlias()));
    }

    private void addPivotProjection(ProjectPlan project, BoundExpression expression, OutputSchema metadata, CharSequence name) {
        project.getExpressions().add(expression);
        project.getOutput().add(ctx.planNodes.nextColumnId(), name, expression.getDataType(), metadata, true);
    }

    /**
     * Adds to {@code columns} the IN values that the IN sub-query of {@code column} returns, each once, named by the
     * text of the value.
     */
    private void addPivotSubqueryValues(ForColumns columns, PivotForColumn column, int combinations, int limit, SqlExecutionContext executionContext)
            throws SqlException {
        final BindScope scope = ctx.scope();
        final ExpressionNode subquery = column.getSelectSubqueryExpr();
        final int position = subquery.position;
        // The values of the sub-query become output columns, so it is generated and run while binding. A view compile
        // runs it again detached from any caller whenever it recompiles the view, so it flags the sub-query.
        final boolean wasViewMetadataSubquery = executionContext.isViewMetadataSubquery();
        executionContext.setViewMetadataSubquery(wasViewMetadataSubquery || executionContext.isViewCompile());
        try (RecordCursorFactory factory = compiler.compileSubqueryFactory(subquery.queryModel, position, executionContext)) {
            final RecordMetadata metadata = factory.getMetadata();
            if (metadata.getColumnCount() != 1) {
                throw SqlException.$(position, "PIVOT IN subquery must return exactly one column, got ").put(metadata.getColumnCount());
            }
            final int type = metadata.getColumnType(0);
            final int tag = ColumnType.tagOf(type);
            final Function value = FunctionResolver.createColumn(position, 0, tag == ColumnType.ARRAY_STRING ? ColumnType.STRING : type, false);
            final boolean isFloating = tag == ColumnType.DOUBLE || tag == ColumnType.FLOAT;
            final int base = columns.values.size();
            boolean hasNull = false;
            pivotValues.clear();
            inKeys.clear();
            scope.resetAliases();
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    final boolean isNull = SqlUtil.printPivotValue(record, metadata, pivotValueSink, position);
                    final CharacterStoreEntry entry = ctx.characterStore.newEntry();
                    entry.put(pivotValueSink);
                    final CharSequence text = entry.toImmutable();
                    // = finds a NULL equal to a NULL, and two floating-point values within its tolerance equal
                    if (isNull ? hasNull : isFloating ? inKeys.add(value.getDouble(record)) > -1 : !pivotValues.add(text)) {
                        continue;
                    }
                    hasNull |= isNull;
                    final CharSequence alias = SqlUtil.createExprColumnAlias(ctx.characterStore, text, scope.aliases,
                            scope.aliasSequences, configuration.getColumnAliasGeneratedMaxSize(), true);
                    scope.aliases.add(alias);
                    columns.addValue(pivotInConstant(value, record, isNull, position), alias);
                    final long count = columns.values.size() - base;
                    if (combinations * count > limit) {
                        throw SqlException.$(position, "PIVOT produces too many columns: ").put(combinations * count).put(", limit is ").put(limit);
                    }
                }
            }
            if (columns.values.size() == base) {
                throw SqlException.$(position, "PIVOT IN subquery returned empty result set");
            }
        } finally {
            executionContext.setViewMetadataSubquery(wasViewMetadataSubquery);
        }
    }

    /**
     * Adds {@code aggregate}, bound over the scope of step {@code step} of the WINDOW JOIN, to the step, and returns its
     * output column, or the column of an equal aggregate the step already computes.
     */
    private ColumnExpression addWindowJoinPivotAggregate(WindowJoinPlan plan, int step, BoundExpression aggregate, CharSequence name, int position) {
        assert aggregate instanceof FunctionExpression call && call.isAggregate() : "a PIVOT window aggregate binds as an aggregate";
        final FunctionExpression function = (FunctionExpression) aggregate;
        final WindowJoinStep target = plan.getSteps().getQuick(step);
        for (int i = 0, n = target.getAggregates().size(); i < n; i++) {
            if (LogicalPlans.isSameExpression(target.getAggregates().getQuick(i), function)) {
                return ctx.planNodes.columns.next().of(target.getAggregateColumnIds().getQuick(i), function.getDataType(), position);
            }
        }
        return temporalJoinBinder.addWindowJoinAggregate(plan, step, function, name, position);
    }

    private void addWindowJoinPivotMerges(AggregatePlan grouped, OutputSchema input, boolean isDirect,
                                          SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final OutputSchema output = grouped.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            scope.aliases.add(output.getColumnName(i));
        }
        for (int i = 0, n = scope.windowJoinPivotAggregates.size(); i < n; i++) {
            final WindowJoinPivotAggregate aggregate = scope.windowJoinPivotAggregates.getQuick(i);
            if (isDirectMerge(aggregate.merge)) {
                continue;
            }
            if (!isDirect) {
                throw SqlException.$(aggregate.position, "PIVOT over WINDOW JOIN supports avg, first and last only as direct measures");
            }
            final FunctionExpression merged = bindWindowJoinPivotMerge(scope.aggregateNodes.getQuick(i), aggregate, true, input, executionContext);
            grouped.getAggregates().add(merged);
            final int columnId = ctx.planNodes.nextColumnId();
            final CharSequence name = SqlUtil.createColumnAlias(ctx.characterStore, "merged", -1, scope.aliases, scope.aliasSequences, false);
            scope.aliases.add(name);
            output.add(columnId, name, merged.getDataType(), false);
            aggregate.merged = ctx.planNodes.columns.next().of(columnId, merged.getDataType(), aggregate.position);
        }
    }

    /**
     * Binds the filter of FOR column {@code column} of {@code columns} over {@code output}, whose source {@code alias}
     * names: its key is IN the list of its IN values that a key can equal, and false when there is none.
     */
    private BoundExpression bindForFilter(ForColumns columns, int column, OutputSchema output, CharSequence alias, SqlExecutionContext executionContext)
            throws SqlException {
        final ExpressionNode keyNode = columns.getColumn(column).getInExpr();
        final BoundExpression key = bindPivotKey(keyNode, output, alias, executionContext);
        columns.readValuesAs(column, key, output, executionContext);
        final int base = callArguments.size();
        callArguments.add(key);
        for (int k = 0, n = columns.getValueCount(column); k < n; k++) {
            if (columns.isMatchable(column, k)) {
                callArguments.add(columns.copyValue(column, k));
            }
        }
        if (callArguments.size() == base + 1) {
            callArguments.setPos(base);
            return ctx.planNodes.constants.next().ofBoolean(false, keyNode.position);
        }
        return bindStackedCall("IN", keyNode.position, base, output, executionContext);
    }

    /**
     * Binds the condition that selects the rows of {@code measured} in the cell of the current combination of IN
     * values: each FOR key, which follows the GROUP BY keys, equals its IN value.
     */
    private BoundExpression bindPivotCellCondition(ForColumns columns, OutputSchema measured, int groupByCount, int position,
                                                   SqlExecutionContext executionContext) throws SqlException {
        BoundExpression condition = null;
        for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
            final BoundExpression key = pivotForKey(measured, groupByCount + i, position);
            final BoundExpression equals = ctx.functionBinder.bindCall("=", position, key, pivotInValue(columns, i), measured, executionContext);
            condition = condition == null ? equals : ctx.functionBinder.bindCall("and", position, condition, equals, measured, executionContext);
        }
        return condition;
    }

    /**
     * Binds whether a row of {@code measured} reaches the cell of the current combination of IN values, as an
     * aggregate of the PIVOT: false over a group with no such row, including the one group of a PIVOT without GROUP BY
     * over no rows.
     */
    private FunctionExpression bindPivotCellPresence(ForColumns columns, OutputSchema measured, int groupByCount, int position,
                                                     SqlExecutionContext executionContext) throws SqlException {
        final BoundExpression condition = bindPivotCellCondition(columns, measured, groupByCount, position, executionContext);
        return (FunctionExpression) bindUnaryCall("bool_or", position, condition, measured, executionContext);
    }

    /**
     * Binds the value {@code measure} takes over a group of no rows, the value of a cell no row reaches, over
     * {@code output}, the output of the PIVOT: each aggregate reads the value its factory declares over no rows, a
     * GROUP BY key reads the column of the PIVOT, and a FOR key the IN value of the current combination. A filler that
     * reads no FOR key is the same in every combination, so it lands in slot {@code fillerSlot} of
     * {@link #measureFillers} for the other cells of the measure to copy. The measure binds again rather than taking
     * the IN values into a bound filler, as constant folding would then lose the presence test a FOR key needs.
     */
    private BoundExpression bindPivotFiller(QueryColumn measure, QueryModel input, AggregatePlan grouped, @Nullable WindowJoinPlan windowJoin,
                                            OutputSchema output, ForColumns columns, int groupByCount, int fillerSlot,
                                            SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final ExpressionNode ast = measure.getAst();
        final ObjList<ExpressionNode> fillerNodes = columns.fillerNodes;
        final ObjList<BoundExpression> fillerValues = columns.fillerValues;
        fillerNodes.clear();
        fillerValues.clear();
        boolean readsForKey = false;
        try {
            aggregateBinder.collectAggregateOutputs(ast, input, grouped);
            final OutputSchema groupedOutput = grouped.getOutput();
            final int keyCount = grouped.getGroupingExpressions().size();
            for (int i = 0, n = scope.substitutionNodes.size(); i < n; i++) {
                // Only the aggregation of a query level retains a projection, keyed by the nodes of its own select list.
                assert scope.aggregateSubstitutions.getQuick(i) instanceof ColumnExpression : "a PIVOT measure reads a retained projection";
                final ColumnExpression column = (ColumnExpression) scope.aggregateSubstitutions.getQuick(i);
                final ExpressionNode node = scope.substitutionNodes.getQuick(i);
                final int index = groupedOutput.getColumnIndexById(column.getColumnId());
                final int type = groupedOutput.getColumnType(index);
                fillerNodes.add(node);
                if (index < keyCount) {
                    readsForKey |= scope.pivotKeyIndexes.indexOf(index, 0, scope.pivotKeyIndexes.size()) >= groupByCount;
                    fillerValues.add(pivotKeySubstitute(index, type, node.position, output, columns, groupByCount, executionContext));
                } else {
                    fillerValues.add(ctx.functionBinder.bindEmptyGroupValue(emptyGroupValue(grouped, index - keyCount, windowJoin), type, node.position,
                            output, executionContext));
                }
            }
        } finally {
            scope.substitutionNodes.clear();
            scope.aggregateSubstitutions.clear();
        }
        final BoundExpression filler = ctx.functionBinder.bindValue(ast, output, null, fillerNodes, fillerValues, executionContext);
        if (!readsForKey) {
            measureFillers.setQuick(fillerSlot, filler);
        }
        return filler;
    }

    /**
     * Binds the aggregate of the PIVOT that merges {@code value}, the measure of the current combination of IN values,
     * from the rows of {@code measured}: a cell matches at most one row, and the merge reads {@code emptyValue} where
     * none does. A switch picks the value of a lone FOR key with a constant IN value that a key can equal, and CASE that
     * of any other cell.
     */
    private FunctionExpression bindPivotMeasure(ForColumns columns, OutputSchema measured, int groupByCount, BoundExpression value,
                                                FunctionFactory.EmptyGroupValue emptyValue, int position, SqlExecutionContext executionContext) throws SqlException {
        final int valueType = value.getDataType();
        final BoundExpression widened = widenNarrowMeasure(value, position, measured, executionContext);
        final BoundExpression otherwise = ctx.functionBinder.bindEmptyGroupValue(emptyValue, widened.getDataType(), position, measured, executionContext);
        final int inValue = ctx.scope().pivotIndexes.getQuick(0);
        final boolean isSwitch = columns.getColumnCount() == 1 && columns.isConstant(0, inValue) && columns.isMatchable(0, inValue);
        final int base = callArguments.size();
        if (isSwitch) {
            callArguments.add(pivotForKey(measured, groupByCount, position));
            callArguments.add(pivotInValue(columns, 0));
        } else {
            callArguments.add(bindPivotCellCondition(columns, measured, groupByCount, position, executionContext));
        }
        callArguments.add(widened);
        callArguments.add(otherwise);
        final BoundExpression choice = bindStackedCall(isSwitch ? "switch" : "case", position, base, measured, executionContext);
        // A cell matches at most one row, so sum and bool_and read the zero and the true of an absent cell; BOOLEAN has no
        // NULL for first_not_null to skip, and bool_or reads an absent cell as false.
        final CharSequence merge = switch (emptyValue) {
            case ZERO -> "sum";
            case TRUE -> "bool_and";
            case NULL -> ColumnType.isBoolean(valueType) ? "bool_or" : "first_not_null";
        };
        return (FunctionExpression) bindUnaryCall(merge, position, choice, measured, executionContext);
    }

    /**
     * Binds each window call of {@code node}, a measure of the PIVOT, into {@code window}, over the input of the PIVOT,
     * and records the window column that stands for it where the measure's aggregate reads it, see {@link #windowNodes}.
     */
    private void bindPivotWindowCalls(ExpressionNode node, LogicalPlan source, WindowPlan window, QueryModel pivot, QueryModel windowScope,
                                      SqlExecutionContext executionContext) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.windowExpression == null) {
            for (int i = 0, n = node.operandCount(); i < n; i++) {
                bindPivotWindowCalls(node.operandAt(i), source, window, pivot, windowScope, executionContext);
            }
            return;
        }
        final WindowExpression syntax = windowBinder.resolveWindowSyntax(node.windowExpression, windowScope, executionContext);
        node.windowExpression = syntax;
        final QueryModel input = pivot.getNestedModel();
        final OutputSchema scope = source.getOutput();
        final CharSequence alias = sourceAlias(input);
        final WindowSpec spec = windowBinder.newSpec(syntax);
        for (int k = 0, count = syntax.getPartitionBy().size(); k < count; k++) {
            spec.getPartitionBy().add(ctx.functionBinder.bind(syntax.getPartitionBy().getQuick(k), scope, alias, executionContext));
        }
        for (int k = 0, count = syntax.getOrderBy().size(); k < count; k++) {
            final ExpressionNode order = syntax.getOrderBy().getQuick(k);
            if (!(ctx.functionBinder.bind(order, scope, alias, executionContext) instanceof ColumnExpression column)) {
                throw SqlException.invalidColumn(order.position, order.token);
            }
            spec.addOrderBy(column.getColumnId(), SqlBinder.sortDirection(syntax.getOrderByDirection().getQuick(k)),
                    scope.getColumnName(scope.getColumnIndexById(column.getColumnId())), order.position);
        }
        final FunctionExpression function = windowBinder.bindWindowFunction(node, spec, scope, input, executionContext);
        final int columnId = ctx.planNodes.nextColumnId();
        final CharacterStoreEntry entry = ctx.characterStore.newEntry();
        entry.put("__pivot_window_").put(columnId);
        window.getFunctions().add(function);
        window.getSpecs().add(spec);
        window.getFunctionColumnIds().add(columnId);
        window.getOutput().add(columnId, entry.toImmutable(), function.getDataType(), true);
        windowNodes.add(node);
        windowColumns.add(ctx.planNodes.columns.next().of(columnId, function.getDataType(), node.position));
    }

    /**
     * An aggregate over a window function ranks the pivot input first; the measure then
     * aggregates the window output column.
     */
    private LogicalPlan bindPivotWindows(QueryModel pivot, QueryModel windowScope, LogicalPlan source, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<QueryColumn> measures = pivot.getPivotGroupByColumns();
        WindowPlan window = null;
        for (int i = 0, n = measures.size(); i < n; i++) {
            final QueryColumn measure = measures.getQuick(i);
            final ExpressionNode ast = measure.getAst();
            if (ast.windowExpression != null || windowBinder.findWindowPosition(ast) < 0) {
                continue;
            }
            windowBinder.validateAggregateOverWindow(ast);
            if (window == null) {
                window = ctx.planNodes.windowPlans.next().of(source, pivot.getModelPosition());
                window.getOutput().copyFrom(source.getOutput());
            }
            bindPivotWindowCalls(ast, source, window, pivot, windowScope, executionContext);
        }
        return window == null ? source : window;
    }

    /**
     * Binds {@code key}, a GROUP BY or FOR key of the PIVOT, over {@code scope}, whose source {@code alias} names: a
     * column reads the column, and any other expression binds as a value.
     */
    private BoundExpression bindPivotKey(ExpressionNode key, OutputSchema scope, CharSequence alias, SqlExecutionContext executionContext)
            throws SqlException {
        if (key.type == ExpressionNode.LITERAL) {
            final int index = ctx.bindColumnIndex(key, scope, alias);
            return ctx.planNodes.columns.next().of(scope.getColumnId(index), scope.getColumnType(index), key.position);
        }
        return ctx.functionBinder.bindValue(key, scope, alias, executionContext);
    }

    /**
     * Binds call {@code name} over the arguments {@link #callArguments} stacks from {@code base} on, which it pops. A
     * call that binds while the arguments of another stack, as an argument of it does, stacks its own above them.
     */
    private BoundExpression bindStackedCall(CharSequence name, int position, int base, OutputSchema input, SqlExecutionContext executionContext)
            throws SqlException {
        try {
            return ctx.functionBinder.bindCall(name, position, callArguments, base, callArguments.size(), input, executionContext);
        } finally {
            callArguments.setPos(base);
        }
    }

    private BoundExpression bindUnaryCall(CharSequence name, int position, BoundExpression argument, OutputSchema input,
                                          SqlExecutionContext executionContext) throws SqlException {
        final int base = callArguments.size();
        callArguments.add(argument);
        return bindStackedCall(name, position, base, input, executionContext);
    }

    /**
     * Binds into the steps of the WINDOW JOIN the window aggregates the PIVOT merges its measures from, one per
     * aggregate call the PIVOT collected from its measures, at the call's index, see
     * {@link FunctionFactory#getPartialMerge}: a measure that merges by one aggregate of its window values reads the
     * measure itself; avg reads the sum and the count of its argument as DOUBLE; first and last read the measure and the
     * count of the rows of its window, which tells an empty window from a NULL value. Each step takes the aggregates of
     * the measures that read its window in the order of the measures, and an aggregate equal to one the step already
     * computes reads that one.
     */
    private void bindWindowJoinPivotAggregates(QueryModel pivot, WindowJoinPlan plan, SqlExecutionContext executionContext) throws SqlException {
        final BindScope bindScope = ctx.scope();
        final ObjList<ExpressionNode> calls = bindScope.aggregateNodes;
        bindScope.windowJoinPivotAggregates.clear();
        for (int i = 0, n = calls.size(); i < n; i++) {
            final ExpressionNode call = calls.getQuick(i);
            if (call.paramCount > 1) {
                throw unmergedWindowJoinMeasure(call);
            }
            bindScope.windowJoinPivotAggregates.add(windowJoinPivotAggregatePool.next().of(call.position));
        }
        bindScope.resetAliases(plan.getOutput());
        final ObjList<QueryColumn> measures = pivot.getPivotGroupByColumns();
        for (int s = 0, m = plan.getSteps().size(); s < m; s++) {
            final OutputSchema scope = temporalJoinBinder.windowJoinStepScope(plan, s);
            for (int i = 0, n = calls.size(); i < n; i++) {
                final ExpressionNode call = calls.getQuick(i);
                if (temporalJoinBinder.windowJoinStepOf(call, plan) != s) {
                    continue;
                }
                final int position = call.position;
                final CharSequence name = pivotAggregateName(call, measures);
                final FunctionExpression measure = (FunctionExpression) ctx.functionBinder.bindGroupByExpression(call, scope, null, executionContext);
                final FunctionFactory.PartialMerge merge = measure.getPartialMerge();
                final WindowJoinPivotAggregate aggregate = bindScope.windowJoinPivotAggregates.getQuick(i);
                switch (merge) {
                    case NONE -> throw unmergedWindowJoinMeasure(call);
                    case AVERAGE -> {
                        final BoundExpression argument = ctx.functionBinder.bind(call.rhs, scope, null, executionContext);
                        final int type = ColumnType.tagOf(argument.getDataType());
                        if (type != ColumnType.DOUBLE && type != ColumnType.FLOAT && type != ColumnType.INT
                                && type != ColumnType.LONG && type != ColumnType.SHORT) {
                            throw SqlException.$(position, "PIVOT over WINDOW JOIN supports avg only over DOUBLE, FLOAT, INT, LONG and SHORT values");
                        }
                        final BoundExpression copy = ctx.expressionRewriter.copy(argument);
                        final BoundExpression sum = bindUnaryCall("sum", position, castTo(argument, ColumnType.DOUBLE, position, scope, executionContext),
                                scope, executionContext);
                        final BoundExpression count = bindUnaryCall("count", position, castTo(copy, ColumnType.DOUBLE, position, scope, executionContext),
                                scope, executionContext);
                        aggregate.ofWindow(merge, addWindowJoinPivotAggregate(plan, s, sum, "sum", position),
                                addWindowJoinPivotAggregate(plan, s, count, "count", position));
                    }
                    case FIRST, LAST -> {
                        final ColumnExpression value = addWindowJoinPivotAggregate(plan, s, measure, name, position);
                        final BoundExpression count = bindStackedCall("count", position, callArguments.size(), scope, executionContext);
                        aggregate.ofWindow(merge, value, addWindowJoinPivotAggregate(plan, s, count, "count", position));
                    }
                    default ->
                            aggregate.ofWindow(merge, addWindowJoinPivotAggregate(plan, s, measure, name, position), null);
                }
            }
        }
    }

    private FunctionExpression bindWindowJoinPivotMerge(ExpressionNode call, WindowJoinPivotAggregate aggregate, boolean isHidden,
                                                        OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        final int position = call.position;
        final CharSequence merge = aggregate.merge.getMergeFunctionName();
        assert merge != null : "a PIVOT window measure that does not merge fails to bind";
        final BoundExpression argument = switch (aggregate.merge) {
            case AVERAGE -> copyColumn(isHidden ? aggregate.count : aggregate.value, position);
            case FIRST, LAST -> isHidden ? windowJoinPivotNullFlag(aggregate, position, input, executionContext)
                    : windowJoinPivotFirstLastValue(aggregate, position, input, executionContext);
            default -> copyColumn(aggregate.value, position);
        };
        final BoundExpression bound = bindUnaryCall(merge, position, argument, input, executionContext);
        if (!(bound instanceof FunctionExpression function) || !function.isAggregate()) {
            throw SqlException.$(position, "expected aggregate function [col=").put(call).put(']');
        }
        return function;
    }

    private BoundExpression castTo(BoundExpression value, int type, int position, OutputSchema input, SqlExecutionContext executionContext)
            throws SqlException {
        return ctx.functionBinder.bindCall("cast", position, value, ctx.planNodes.types.next().of(type, position), input, executionContext);
    }

    private BoundExpression castToInt(BoundExpression value, int position, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        return castTo(value, ColumnType.INT, position, input, executionContext);
    }

    private ColumnExpression copyColumn(ColumnExpression column, int position) {
        return ctx.planNodes.columns.next().of(column.getColumnId(), column.getDataType(), position);
    }

    /**
     * The value aggregate {@code index} of the inner aggregation reports over no rows, as its resolved overload declares
     * it; over a WINDOW JOIN, the value of the window aggregate it merges, as the merge of a count sums it.
     */
    private FunctionFactory.EmptyGroupValue emptyGroupValue(AggregatePlan grouped, int index, @Nullable WindowJoinPlan windowJoin) {
        if (windowJoin != null) {
            return windowJoinAggregate(windowJoin, ctx.scope().windowJoinPivotAggregates.getQuick(index).value.getColumnId()).getEmptyGroupValue();
        }
        return grouped.getAggregates().getQuick(index).getEmptyGroupValue();
    }

    /**
     * Advances the IN value index of each FOR column to the next combination, the last column fastest.
     */
    private void nextPivotCombination(ForColumns columns) {
        final IntList indexes = ctx.scope().pivotIndexes;
        for (int i = columns.getColumnCount() - 1; i >= 0; i--) {
            final int next = indexes.getQuick(i) + 1;
            if (next < columns.getValueCount(i)) {
                indexes.setQuick(i, next);
                return;
            }
            indexes.setQuick(i, 0);
        }
    }

    private CharSequence pivotAlias(ExpressionNode expression) {
        final BindScope scope = ctx.scope();
        final CharSequence alias = SqlUtil.createExprColumnAlias(ctx.characterStore, expression, scope.aliases, scope.aliasSequences,
                configuration.getColumnAliasGeneratedMaxSize());
        scope.aliases.add(alias);
        return alias;
    }

    private ColumnExpression pivotForKey(OutputSchema measured, int index, int position) {
        return ctx.planNodes.columns.next().of(measured.getColumnId(index), measured.getColumnType(index), position);
    }

    /**
     * The literal of the value {@code value} reads from {@code record}, a row of an IN sub-query, which stands for the
     * literal an IN list spells: text, as a text literal binds, is a STRING, and a NULL is untyped.
     */
    private ConstantExpression pivotInConstant(Function value, Record record, boolean isNull, int position) {
        final ConstantExpression constant = isNull ? ctx.planNodes.constants.next().ofNull(position) : switch (ColumnType.tagOf(value.getType())) {
            case ColumnType.SYMBOL, ColumnType.VARCHAR ->
                    ctx.planNodes.constants.next().ofString(Chars.toString(value.getStrA(record)), position);
            default -> ctx.functionBinder.constant(value, record, position);
        };
        return constant.markLiteral();
    }

    /**
     * A copy of the IN value of FOR column {@code column} of {@code columns} in the current combination of IN values.
     */
    private BoundExpression pivotInValue(ForColumns columns, int column) {
        return columns.copyValue(column, ctx.scope().pivotIndexes.getQuick(column));
    }

    /**
     * The value grouping key {@code index} of the inner aggregate reads in a cell no row reaches, over {@code output}:
     * the column of a GROUP BY key, or the IN value of the current combination for a FOR key, as a value of the key's
     * {@code type}.
     */
    private BoundExpression pivotKeySubstitute(int index, int type, int position, OutputSchema output, ForColumns columns,
                                               int groupByCount, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final int key = scope.pivotKeyIndexes.indexOf(index, 0, scope.pivotKeyIndexes.size());
        assert key >= 0 : "a grouping key of the PIVOT is no GROUP BY or FOR key";
        if (key < groupByCount) {
            return ctx.planNodes.columns.next().of(output.getColumnId(key), output.getColumnType(key), position);
        }
        final BoundExpression value = pivotInValue(columns, key - groupByCount);
        return value.getDataType() == type ? value : castTo(value, type, position, output, executionContext);
    }

    /**
     * Binds the IN values of each FOR column into {@code columns}, once: an expression of an IN list, which must be
     * constant or constant within an execution, or a value an IN sub-query returns. Returns how many combinations of
     * IN values the PIVOT has.
     */
    private int preparePivotValues(QueryModel pivot, ForColumns columns, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<PivotForColumn> forColumns = pivot.getPivotForColumns();
        final int limit = configuration.getSqlPivotMaxProducedColumns();
        int combinations = 1;
        for (int i = 0, n = forColumns.size(); i < n; i++) {
            final PivotForColumn column = forColumns.getQuick(i);
            if (column.isValueList()) {
                final ObjList<ExpressionNode> list = column.getValueList();
                for (int k = 0, m = list.size(); k < m; k++) {
                    final BoundExpression value = ctx.functionBinder.bindValue(list.getQuick(k), ctx.emptySchema, null, executionContext);
                    if ((value.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) == 0) {
                        throw SqlException.$(value.getPosition(), "constant expected");
                    }
                    columns.addValue(value, column.getValueAliases().getQuick(k));
                }
            } else {
                addPivotSubqueryValues(columns, column, combinations, limit, executionContext);
                pivot.setCacheable(false);
            }
            columns.endColumn();
            combinations *= columns.getValueCount(i);
            if (combinations > limit) {
                throw SqlException.$(column.getInExpr().position, "PIVOT produces too many columns: ").put(combinations)
                        .put(", limit is ").put(limit);
            }
        }
        final int columnCount = combinations * pivot.getPivotGroupByColumns().size();
        if (columnCount > limit) {
            throw SqlException.$(pivot.getModelPosition(), "PIVOT produces too many columns: ").put(columnCount)
                    .put(", limit is ").put(limit);
        }
        return combinations;
    }

    /**
     * Projects the output of the PIVOT, reading the filler of each cell that has one where no row reaches the cell:
     * the PIVOT appends the presence test of each combination of IN values that needs one as a hidden aggregate, and
     * the projection reads the merge where the test holds and the filler otherwise. The merge alone cannot tell a cell
     * no row reaches from one whose value is NULL.
     */
    private ProjectPlan projectPivotFillers(AggregatePlan pivoted, int groupByCount, int measureCount, int fillerBase, int presenceBase,
                                            SqlExecutionContext executionContext) throws SqlException {
        final OutputSchema output = pivoted.getOutput();
        final int columnCount = output.getColumnCount();
        final int position = pivoted.getPosition();
        ctx.scope().resetAliases(output);
        for (int i = presenceBase, n = cellPresences.size(); i < n; i++) {
            final FunctionExpression presence = cellPresences.getQuick(i);
            if (presence != null) {
                pivoted.getAggregates().add(presence);
                output.add(ctx.planNodes.nextColumnId(), ctx.createOutputName("pivot_cell_present"), presence.getDataType(), false);
            }
        }
        final ProjectPlan project = ctx.planNodes.projects.next().of(pivoted, position);
        final OutputSchema projected = project.getOutput();
        int presenceIndex = columnCount - 1;
        for (int i = 0; i < columnCount; i++) {
            final ColumnExpression column = ctx.planNodes.columns.next().of(output.getColumnId(i), output.getColumnType(i), position);
            final int cell = i - groupByCount;
            if (cell >= 0 && cell % measureCount == 0 && cellPresences.getQuick(presenceBase + cell / measureCount) != null) {
                presenceIndex++;
            }
            final BoundExpression filler = cell < 0 ? null : cellFillers.getQuick(fillerBase + cell);
            if (filler == null) {
                project.getExpressions().add(column);
                projected.addColumnAs(output, i, ctx.planNodes.nextColumnId(), output.getColumnName(i), true);
                continue;
            }
            final int base = callArguments.size();
            callArguments.add(ctx.planNodes.columns.next().of(output.getColumnId(presenceIndex), output.getColumnType(presenceIndex), position));
            callArguments.add(column);
            callArguments.add(filler);
            final BoundExpression value = bindStackedCall("case", position, base, output, executionContext);
            project.getExpressions().add(value);
            projected.add(ctx.planNodes.nextColumnId(), output.getColumnName(i), value.getDataType(), true);
            if (output.isNameProtected(i)) {
                projected.protectName(projected.getColumnCount() - 1);
            }
        }
        return project;
    }

    /**
     * Binds {@code key}, the DOUBLE or FLOAT key of FOR column {@code column} of {@code columns}, as the first IN value
     * it equals, of the key's type, or as itself where it equals none: = compares such keys within a tolerance, so
     * distinct keys can equal one IN value, and the cell of the value reads the rows of all of them as one group. Each
     * IN value compares with the key as a DOUBLE, as = compares them. Over constant IN values a switch picks the value,
     * see {@link DoubleKeyIndex}, and otherwise the searched form of CASE, which takes the first branch that holds as
     * the switch does. A constant IN value equal to an earlier one never matches a key first, so it stays out, and the
     * switch never finds two of its WHEN values equal. = is not transitive, so a key can equal two IN values that =
     * tells apart, and the snap would leave the rows of the key out of the cell of the second: such constant IN values
     * are rejected. A value that is only constant within an execution escapes that check.
     */
    private BoundExpression snapToInValue(BoundExpression key, ForColumns columns, int column, OutputSchema scope, SqlExecutionContext executionContext)
            throws SqlException {
        final int position = key.getPosition();
        final int keyType = key.getDataType();
        final int valueCount = columns.getValueCount(column);
        boolean isSwitch = true;
        for (int k = 0; k < valueCount; k++) {
            isSwitch &= columns.getValue(column, k) instanceof ConstantExpression;
        }
        final int base = callArguments.size();
        if (isSwitch) {
            callArguments.add(key);
        }
        inKeys.clear();
        for (int k = 0; k < valueCount; k++) {
            final BoundExpression value = columns.copyValue(column, k);
            final int valueTag = ColumnType.tagOf(value.getDataType());
            final BoundExpression when = valueTag == ColumnType.DOUBLE || valueTag == ColumnType.FLOAT
                    ? value : castTo(value, ColumnType.DOUBLE, value.getPosition(), scope, executionContext);
            assert !isSwitch || when instanceof ConstantExpression : "a cast of a constant folds to a constant";
            if (when instanceof ConstantExpression constant) {
                if (constant.isNull()) {
                    continue;
                }
                final double inKey = valueTag == ColumnType.FLOAT ? constant.getFloatValue() : constant.getDoubleValue();
                if (inKeys.indexOf(inKey) > -1) {
                    continue;
                }
                final int indistinct = inKeys.indexOfIndistinct(inKey, ColumnType.tagOf(keyType) == ColumnType.FLOAT);
                if (indistinct > -1) {
                    throw SqlException.$(value.getPosition(), "PIVOT IN values ").put(inKeys.getKey(indistinct)).put(" and ").put(inKey)
                            .put(" are too close to tell apart");
                }
                inKeys.add(inKey);
            }
            final BoundExpression copy = ctx.expressionRewriter.copy(when);
            callArguments.add(isSwitch ? when : ctx.functionBinder.bindCall("=", position, ctx.expressionRewriter.copy(key), when, scope, executionContext));
            callArguments.add(copy.getDataType() == keyType ? copy : castTo(copy, keyType, position, scope, executionContext));
        }
        callArguments.add(isSwitch ? ctx.expressionRewriter.copy(key) : key);
        return bindStackedCall(isSwitch ? "switch" : "case", position, base, scope, executionContext);
    }

    private void validatePivotColumnNames(QueryModel pivot) throws SqlException {
        final BindScope scope = ctx.scope();
        scope.resetAliases();
        final ObjList<ExpressionNode> groupBy = pivot.getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode key = groupBy.getQuick(i);
            if (key.type == ExpressionNode.CONSTANT) {
                throw SqlException.$(key.position, "cannot use positional group by inside `PIVOT`");
            }
            pivotAlias(key);
        }
        final ObjList<PivotForColumn> forColumns = pivot.getPivotForColumns();
        for (int i = 0, n = forColumns.size(); i < n; i++) {
            pivotAlias(forColumns.getQuick(i).getInExpr());
        }
        final ObjList<QueryColumn> measures = pivot.getPivotGroupByColumns();
        for (int i = 0, n = measures.size(); i < n; i++) {
            final CharSequence name = measures.getQuick(i).getName();
            if (scope.aliases.contains(name)) {
                throw SqlException.duplicateColumn(0, name);
            }
            scope.aliases.add(name);
        }
    }

    /**
     * A PIVOT merge marks an absent measure with NULL, which BYTE and SHORT cannot hold, so such a measure widens
     * to INT, the type the merge returns.
     */
    private BoundExpression widenNarrowMeasure(BoundExpression measure, int position, OutputSchema input, SqlExecutionContext executionContext)
            throws SqlException {
        return switch (ColumnType.tagOf(measure.getDataType())) {
            case ColumnType.BYTE, ColumnType.SHORT -> castToInt(measure, position, input, executionContext);
            default -> measure;
        };
    }

    /**
     * The window value a first or last measure merges; a BYTE, SHORT or BOOLEAN value widens to INT, which reads NULL
     * for an empty window.
     */
    private BoundExpression windowJoinPivotFirstLastValue(WindowJoinPivotAggregate aggregate, int position, OutputSchema input,
                                                          SqlExecutionContext executionContext) throws SqlException {
        final ColumnExpression value = copyColumn(aggregate.value, position);
        final BoundExpression widened = aggregate.carriedType != value.getDataType()
                ? castToInt(value, position, input, executionContext) : widenNarrowMeasure(value, position, input, executionContext);
        if (widened == value) {
            return value;
        }
        final int base = callArguments.size();
        callArguments.add(windowJoinPivotIsEmpty(aggregate, position, input, executionContext));
        callArguments.add(ctx.planNodes.constants.next().ofNull(position));
        callArguments.add(widened);
        return bindStackedCall("case", position, base, input, executionContext);
    }

    private BoundExpression windowJoinPivotIsEmpty(WindowJoinPivotAggregate aggregate, int position, OutputSchema input,
                                                   SqlExecutionContext executionContext) throws SqlException {
        return ctx.functionBinder.bindCall("=", position, copyColumn(aggregate.count, position), ctx.planNodes.constants.next().ofInt(0, position),
                input, executionContext);
    }

    private BoundExpression windowJoinPivotNullFlag(WindowJoinPivotAggregate aggregate, int position, OutputSchema input,
                                                    SqlExecutionContext executionContext) throws SqlException {
        final int base = callArguments.size();
        callArguments.add(windowJoinPivotIsEmpty(aggregate, position, input, executionContext));
        callArguments.add(ctx.planNodes.constants.next().ofNull(position));
        callArguments.add(ctx.functionBinder.bindCall("=", position, copyColumn(aggregate.value, position),
                ctx.planNodes.constants.next().ofNull(position), input, executionContext));
        callArguments.add(ctx.planNodes.constants.next().ofInt(1, position));
        callArguments.add(ctx.planNodes.constants.next().ofInt(0, position));
        return bindStackedCall("case", position, base, input, executionContext);
    }

    private BoundExpression windowJoinPivotValue(WindowJoinPivotAggregate aggregate, OutputSchema measured, int measureIndex, int position,
                                                 SqlExecutionContext executionContext) throws SqlException {
        final ColumnExpression value = pivotForKey(measured, measureIndex, position);
        switch (aggregate.merge) {
            case AVERAGE -> {
                return ctx.functionBinder.bindCall("/", position, value, copyColumn(aggregate.merged, position), measured, executionContext);
            }
            case FIRST, LAST -> {
                final int base = callArguments.size();
                callArguments.add(ctx.functionBinder.bindCall("=", position, copyColumn(aggregate.merged, position),
                        ctx.planNodes.constants.next().ofInt(1, position), measured, executionContext));
                callArguments.add(ctx.planNodes.constants.next().ofNull(position));
                callArguments.add(value);
                final BoundExpression choice = bindStackedCall("case", position, base, measured, executionContext);
                // "= 1" reads a BOOLEAN back from its INT, and the NULL of all-empty windows as false.
                return aggregate.carriedType != aggregate.value.getDataType() ? ctx.functionBinder.bindCall("=", position, choice,
                        ctx.planNodes.constants.next().ofInt(1, position), measured, executionContext) : choice;
            }
            default -> {
                return value;
            }
        }
    }

    LogicalPlan bindPivot(QueryModel pivot, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final QueryModel windowScope = scope.namedWindowScope != null && scope.namedWindowScope.getNestedModel() == pivot
                ? scope.namedWindowScope : pivot;
        final QueryModel input = pivot.getNestedModel();
        final ForColumns columns = forColumnsPool.next().of(pivot.getPivotForColumns());
        final int combinations = preparePivotValues(pivot, columns, executionContext);
        validatePivotColumnNames(pivot);
        final ExpressionNode where = binder.copyWhereClause(input);
        LogicalPlan source;
        WindowJoinPlan windowJoin = null;
        if (joinIndex(input, QueryModel.JOIN_WINDOW) > 0) {
            source = windowJoin = temporalJoinBinder.bindWindowJoin(pivot, null, input, where, columns, executionContext);
        } else if (joinIndex(input, QueryModel.JOIN_HORIZON) > 0) {
            source = temporalJoinBinder.bindHorizonJoin(pivot, input, where, columns, executionContext);
        } else if (input.getJoinModels().size() > 1) {
            source = joinBinder.bindJoins(input, where, columns, executionContext);
        } else {
            source = binder.bindSource(input, executionContext);
            final BoundExpression filter = binder.bindWhereConjuncts(columns, source.getOutput(), sourceAlias(input), executionContext);
            source = input.getLatestBy().size() > 0 ? binder.bindLatestBy(source, where, filter, input, executionContext)
                    : binder.bindWhere(where, filter, source, null, input, executionContext);
        }
        source = bindPivotWindows(pivot, windowScope, source, executionContext);

        final AggregatePlan grouped = ctx.aggregate(source, pivot.getModelPosition());
        grouped.setExplicitGrouping(true);
        scope.groupingNodes.clear();
        scope.clearAggregateNodes();
        scope.resetAliases();
        scope.pivotKeyAliases.clear();
        scope.pivotKeyIndexes.clear();
        final ObjList<ExpressionNode> groupBy = pivot.getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode key = groupBy.getQuick(i);
            if (windowJoin != null) {
                temporalJoinBinder.rejectWindowJoinReads(key, windowJoin);
            }
            addPivotKey(grouped, key, columns, -1, pivotAlias(key), input, executionContext);
        }
        scope.pivotForAliases.clear();
        final int forCount = columns.getColumnCount();
        for (int i = 0; i < forCount; i++) {
            final ExpressionNode expression = columns.getColumn(i).getInExpr();
            final CharSequence alias = pivotAlias(expression);
            scope.pivotForAliases.add(alias);
            addPivotKey(grouped, expression, columns, i, alias, input, executionContext);
        }
        final int keyCount = grouped.getGroupingExpressions().size();
        final ObjList<QueryColumn> measures = pivot.getPivotGroupByColumns();
        for (int i = 0, n = measures.size(); i < n; i++) {
            final ExpressionNode measure = measures.getQuick(i).getAst();
            final int windowPosition = windowBinder.findUnaggregatedWindowFunctionPosition(measure);
            if (windowPosition >= 0) {
                throw WindowBinder.windowInAggregation(windowPosition);
            }
            aggregateBinder.collectAggregateNodes(measure, true, executionContext);
        }
        if (windowJoin != null) {
            bindWindowJoinPivotAggregates(pivot, windowJoin, executionContext);
        }
        for (int i = 0, n = scope.aggregateNodes.size(); i < n; i++) {
            final ExpressionNode call = scope.aggregateNodes.getQuick(i);
            final BoundExpression bound = windowJoin != null
                    ? bindWindowJoinPivotMerge(call, scope.windowJoinPivotAggregates.getQuick(i), false, source.getOutput(), executionContext)
                    : ctx.functionBinder.bindGroupByExpression(call, source.getOutput(), sourceAlias(input), windowNodes, windowColumns, executionContext);
            if (!(bound instanceof FunctionExpression function) || !function.isAggregate()) {
                throw SqlException.$(call.position, "expected aggregate function [col=").put(call).put(']');
            }
            grouped.getAggregates().add(function);
        }
        boolean isDirect = scope.aggregateNodes.size() == measures.size() && scope.pivotKeyIndexes.size() == keyCount;
        for (int i = 0, n = measures.size(); i < n && isDirect; i++) {
            isDirect = scope.aggregateNodes.getQuick(i) == measures.getQuick(i).getAst();
        }
        if (!isDirect) {
            // Two aggregates of one name, such as count(x) and count(), read as columns of distinct names.
            scope.resetAliases(grouped.getOutput());
        }
        for (int i = 0, n = scope.aggregateNodes.size(); i < n; i++) {
            final CharSequence name = isDirect ? SqlUtil.toColumnName(measures.getQuick(i).getAlias())
                    : ctx.createOutputName(pivotAggregateName(scope.aggregateNodes.getQuick(i), measures));
            grouped.getOutput().add(ctx.planNodes.nextColumnId(), name, grouped.getAggregates().getQuick(i).getDataType(), isDirect);
        }
        if (windowJoin != null) {
            addWindowJoinPivotMerges(grouped, source.getOutput(), isDirect, executionContext);
        }

        LogicalPlan measured = grouped;
        final int firstMeasureIndex = groupBy.size() + forCount;
        if (!isDirect) {
            final ProjectPlan project = ctx.planNodes.projects.next().of(grouped, pivot.getModelPosition());
            for (int i = 0, n = scope.pivotKeyIndexes.size(); i < n; i++) {
                addPivotKeyProjection(project, grouped, i, pivot.getModelPosition());
            }
            for (int i = 0, n = measures.size(); i < n; i++) {
                addPivotMeasureProjection(project, measures.getQuick(i), input, grouped, executionContext);
            }
            measured = project;
        }

        final AggregatePlan pivoted = ctx.planNodes.aggregates.next().of(measured, pivot.getModelPosition());
        pivoted.setExplicitGrouping(groupBy.size() > 0);
        final OutputSchema measuredOutput = measured.getOutput();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            pivoted.getGroupingExpressions().add(ctx.planNodes.columns.next().of(measuredOutput.getColumnId(i), measuredOutput.getColumnType(i), groupBy.getQuick(i).position));
            pivoted.getOutput().add(ctx.planNodes.nextColumnId(), measuredOutput.getColumnName(i), measuredOutput.getColumnType(i), measuredOutput.getMetadata(i), true);
        }
        final int fillerBase = cellFillers.size();
        final int presenceBase = cellPresences.size();
        final int measureFillerBase = measureFillers.size();
        for (int k = 0, m = measures.size(); k < m; k++) {
            measureFillers.add(null);
        }
        boolean hasFiller = false;
        scope.pivotIndexes.setAll(forCount, 0);
        for (int combination = 0; combination < combinations; combination++) {
            FunctionExpression presence = null;
            for (int k = 0, m = measures.size(); k < m; k++) {
                final QueryColumn measure = measures.getQuick(k);
                final int measureIndex = firstMeasureIndex + k;
                final ExpressionNode ast = measure.getAst();
                final int position = ast.position;
                // Only a lone aggregate in a group, which always has rows, merges its value over no rows without a presence test.
                final int aggregateIndex = measureAggregateIndex(measured, grouped, measureIndex);
                final FunctionFactory.EmptyGroupValue emptyValue = aggregateIndex >= 0
                        ? emptyGroupValue(grouped, aggregateIndex, windowJoin) : FunctionFactory.EmptyGroupValue.NULL;
                BoundExpression filler = null;
                if (aggregateIndex < 0) {
                    final BoundExpression shared = measureFillers.getQuick(measureFillerBase + k);
                    filler = shared != null ? ctx.expressionRewriter.copy(shared)
                            : bindPivotFiller(measure, input, grouped, windowJoin, pivoted.getOutput(), columns, groupBy.size(), measureFillerBase + k,
                            executionContext);
                } else if (groupBy.size() == 0 && emptyValue != FunctionFactory.EmptyGroupValue.NULL) {
                    filler = ctx.functionBinder.bindEmptyGroupValue(emptyValue, measuredOutput.getColumnType(measureIndex), position, pivoted.getOutput(),
                            executionContext);
                }
                if (filler != null && isNullOverNoRows(filler)) {
                    filler = null;
                }
                cellFillers.add(filler);
                if (filler != null) {
                    hasFiller = true;
                    if (presence == null) {
                        presence = bindPivotCellPresence(columns, measuredOutput, groupBy.size(), pivot.getModelPosition(), executionContext);
                    }
                }
                final WindowJoinPivotAggregate aggregate = windowJoin != null && isDirect ? scope.windowJoinPivotAggregates.getQuick(k) : null;
                final BoundExpression value = aggregate != null
                        ? windowJoinPivotValue(aggregate, measuredOutput, measureIndex, position, executionContext)
                        : pivotForKey(measuredOutput, measureIndex, position);
                pivoted.getAggregates().add(bindPivotMeasure(columns, measuredOutput, groupBy.size(), value,
                        filler != null ? FunctionFactory.EmptyGroupValue.NULL : emptyValue, position, executionContext));
            }
            cellPresences.add(presence);
            nextPivotCombination(columns);
        }
        scope.pivotIndexes.setAll(forCount, 0);
        for (int combination = 0; combination < combinations; combination++) {
            for (int k = 0, m = measures.size(); k < m; k++) {
                final CharacterStoreEntry name = ctx.characterStore.newEntry();
                for (int i = 0; i < forCount; i++) {
                    if (i > 0) {
                        name.put('_');
                    }
                    name.put(SqlUtil.toColumnName(columns.getAlias(i, scope.pivotIndexes.getQuick(i))));
                }
                if (!pivot.isPivotGroupByColumnHasNoAlias()) {
                    name.put('_').put(SqlUtil.toColumnName(measures.getQuick(k).getAlias()));
                }
                final int index = pivoted.getOutput().getColumnCount() - groupBy.size();
                final CharSequence columnName = name.toImmutable();
                pivoted.getOutput().add(ctx.planNodes.nextColumnId(), columnName, pivoted.getAggregates().getQuick(index).getDataType(), true);
                if (SqlUtil.protectColumnAlias(ctx.characterStore, columnName) != columnName) {
                    pivoted.getOutput().protectName(pivoted.getOutput().getColumnCount() - 1);
                }
            }
            nextPivotCombination(columns);
        }
        try {
            return hasFiller ? projectPivotFillers(pivoted, groupBy.size(), measures.size(), fillerBase, presenceBase, executionContext) : pivoted;
        } finally {
            cellFillers.setPos(fillerBase);
            cellPresences.setPos(presenceBase);
            measureFillers.setPos(measureFillerBase);
        }
    }

    /**
     * The FOR columns of one PIVOT, with the IN values of each, bound once, and the aliases that name them in the
     * columns of the PIVOT. The binders of its source place the filters of the FOR columns as conjuncts of its WHERE.
     */
    private final class ForColumns implements WhereConjuncts, Mutable {
        private final ObjList<CharSequence> aliases = new ObjList<>();
        // the index in values of the first IN value of each FOR column, then the count of all of them
        private final IntList bases = new IntList();
        // the aggregate and key nodes of the measure whose filler binds, and the values they read over no rows
        private final ObjList<ExpressionNode> fillerNodes = new ObjList<>();
        private final ObjList<BoundExpression> fillerValues = new ObjList<>();
        // per FOR column, the type of its key, which its IN values read as once the key binds, see readValuesAs()
        private final IntList keyTypes = new IntList();
        // per IN value, whether a key can equal it, see readValuesAs()
        private final BoolList matchable = new BoolList();
        private final ObjList<BoundExpression> values = new ObjList<>();
        private ObjList<PivotForColumn> forColumns;

        @Override
        public BoundExpression bindConjunct(int index, OutputSchema output, CharSequence alias, SqlExecutionContext executionContext)
                throws SqlException {
            return bindForFilter(this, index, output, alias, executionContext);
        }

        @Override
        public void clear() {
            aliases.clear();
            bases.clear();
            fillerNodes.clear();
            fillerValues.clear();
            keyTypes.clear();
            matchable.clear();
            values.clear();
            forColumns = null;
        }

        @Override
        public ExpressionNode getConjunctColumns(int index) {
            return forColumns.getQuick(index).getInExpr();
        }

        @Override
        public int getConjunctCount() {
            return forColumns.size();
        }

        @Override
        public CharSequence getConjunctOrigin() {
            return "PIVOT FOR key";
        }

        /**
         * Adds an IN value of the FOR column the PIVOT prepares, named {@code alias} in the columns of the PIVOT.
         */
        void addValue(BoundExpression value, CharSequence alias) {
            values.add(value);
            aliases.add(alias);
            matchable.add(true);
        }

        /**
         * A copy of IN value {@code value} of FOR column {@code column}, which its reader owns.
         */
        BoundExpression copyValue(int column, int value) {
            return ctx.expressionRewriter.copy(getValue(column, value));
        }

        /**
         * Ends the IN values of the FOR column the PIVOT prepares, see {@link #preparePivotValues}.
         */
        void endColumn() {
            bases.add(values.size());
            keyTypes.add(ColumnType.UNDEFINED);
        }

        CharSequence getAlias(int column, int value) {
            return aliases.getQuick(bases.getQuick(column) + value);
        }

        PivotForColumn getColumn(int column) {
            return forColumns.getQuick(column);
        }

        int getColumnCount() {
            return forColumns.size();
        }

        /**
         * IN value {@code value} of FOR column {@code column}, which its readers copy, see {@link #copyValue}.
         */
        BoundExpression getValue(int column, int value) {
            return values.getQuick(bases.getQuick(column) + value);
        }

        int getValueCount(int column) {
            return bases.getQuick(column + 1) - bases.getQuick(column);
        }

        ForColumns of(ObjList<PivotForColumn> forColumns) {
            this.forColumns = forColumns;
            bases.add(0);
            return this;
        }

        /**
         * Whether IN value {@code value} of FOR column {@code column} is constant, rather than constant within an
         * execution.
         */
        boolean isConstant(int column, int value) {
            return (getValue(column, value).getFunctionFlags() & BoundExpression.CONSTANT) != 0;
        }

        /**
         * Whether a key can equal IN value {@code value} of FOR column {@code column}, see {@link #readValuesAs}.
         */
        boolean isMatchable(int column, int value) {
            return matchable.get(bases.getQuick(column) + value);
        }

        /**
         * Reads the IN values of FOR column {@code column} as {@code key}, its key over {@code input}, reads them, from
         * the first bind of the key on: a text value of a TIMESTAMP or DATE key becomes the argument that {@code key =}
         * the value converts it to, so that the FOR filter, which reads a lone text value as intervals, the switch
         * and the cells select the rows = selects, and the value fails where = fails. A value that = finds equal to
         * no key, as it does text finer than the key holds, matches no row.
         */
        void readValuesAs(int column, BoundExpression key, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
            final int keyType = key.getDataType();
            final int knownType = keyTypes.getQuick(column);
            if (knownType != ColumnType.UNDEFINED) {
                assert knownType == keyType : "a FOR key binds to one type";
                return;
            }
            keyTypes.setQuick(column, keyType);
            if (ColumnType.tagOf(keyType) != ColumnType.DATE && !ColumnType.isTimestamp(keyType)) {
                return;
            }
            for (int i = bases.getQuick(column), n = bases.getQuick(column + 1); i < n; i++) {
                final BoundExpression value = values.getQuick(i);
                final int type = value.getDataType();
                if (!ColumnType.isVarcharOrString(type) && !ColumnType.isSymbol(type)) {
                    continue;
                }
                final int mark = ctx.preparedFunctions.mark();
                try {
                    final BoundExpression equality = ctx.functionBinder.bindCall("=", value.getPosition(), ctx.expressionRewriter.copy(key), value, input,
                            executionContext);
                    if (equality instanceof FunctionExpression call) {
                        assert call.argumentAt(1).getDataType() == keyType : "= reads text as a value of the key";
                        values.setQuick(i, call.argumentAt(1));
                    } else if (((ConstantExpression) equality).getLongValue() != 0) {
                        // = folds over a constant key, which then is the value the text spells
                        values.setQuick(i, ctx.expressionRewriter.copy(key));
                    } else {
                        matchable.set(i, false);
                    }
                } finally {
                    ctx.preparedFunctions.closeSince(mark, null);
                }
            }
        }
    }

    static final class WindowJoinPivotAggregate implements Mutable {
        /**
         * The type the merge carries the window value as: INT for a BOOLEAN first or last, since the merge marks an
         * empty window with NULL, which BOOLEAN cannot hold; the value's own type otherwise.
         */
        private int carriedType;
        private ColumnExpression count;
        private FunctionFactory.PartialMerge merge;
        private ColumnExpression merged;
        private int position;
        private ColumnExpression value;

        @Override
        public void clear() {
            count = null;
            merge = null;
            merged = null;
            value = null;
        }

        private WindowJoinPivotAggregate of(int position) {
            this.merge = null;
            this.value = null;
            this.count = null;
            this.merged = null;
            this.position = position;
            return this;
        }

        private void ofWindow(FunctionFactory.PartialMerge merge, ColumnExpression value, @Nullable ColumnExpression count) {
            this.merge = merge;
            this.value = value;
            this.count = count;
            this.carriedType = (merge == FunctionFactory.PartialMerge.FIRST || merge == FunctionFactory.PartialMerge.LAST) && ColumnType.isBoolean(value.getDataType())
                    ? ColumnType.INT : value.getDataType();
        }
    }
}
