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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.NonDeterministicCalls;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.OrderDirection;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.Decimal256;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import java.math.RoundingMode;

import static io.questdb.griffin.bind.BindContext.*;

final class WindowBinder implements Mutable {
    private static final int MAX_WINDOW_NESTING_DEPTH = 8;

    private final BindContext ctx;
    private final StringSink decimalLiteralSink = new StringSink();
    private final NonDeterministicCalls nonDeterministicCalls = new NonDeterministicCalls();
    private final Decimal256 rangeDecimal = new Decimal256();
    private final long[] rangeHiLimbs = new long[4];
    private final long[] rangeLoLimbs = new long[4];
    private final StringSink signatureExpressionSink = new StringSink();
    private final StringSink signatureSink = new StringSink();
    private final IntList selectAggregateStates = new IntList();
    // the windows of the block no call reads, each at the index of its name, and null for one a call reads
    private final ObjList<WindowSpec> unreadWindowSpecs = new ObjList<>();
    private final ObjList<WindowExpression> unreadWindowSyntaxes = new ObjList<>();
    private final IntList windowGroupMembers;
    private final IntHashSet windowInheritancePositions = new IntHashSet();
    private int windowLevelCount;

    WindowBinder(BindContext ctx, CompilerTemporaries temporaries) {
        this.ctx = ctx;
        this.windowGroupMembers = temporaries.newIntList();
    }

    @Override
    public void clear() {
        decimalLiteralSink.clear();
        nonDeterministicCalls.clear();
        signatureExpressionSink.clear();
        signatureSink.clear();
        selectAggregateStates.clear();
        unreadWindowSpecs.clear();
        unreadWindowSyntaxes.clear();
        windowInheritancePositions.clear();
        windowLevelCount = 0;
    }

    /**
     * The expressions as written, with their directions when given, in the form live-view checkpoints carry.
     */
    private String signature(ObjList<ExpressionNode> expressions, IntList directions) {
        signatureSink.clear();
        signatureSink.put(expressions.size()).putAscii(':');
        for (int i = 0, n = expressions.size(); i < n; i++) {
            signatureExpressionSink.clear();
            expressions.getQuick(i).toSink(signatureExpressionSink);
            signatureSink.put(signatureExpressionSink.length()).putAscii(':').put(signatureExpressionSink);
            if (directions != null) {
                signatureSink.putAscii(':').put(directions.getQuick(i));
            }
            signatureSink.putAscii(';');
        }
        return signatureSink.toString();
    }

    private static void validateWindowNesting(ExpressionNode expression, int depth) throws SqlException {
        if (expression == null) {
            return;
        }
        if (expression.windowExpression != null) {
            if (depth > MAX_WINDOW_NESTING_DEPTH) {
                throw SqlException.$(expression.position, "too many levels of nested window functions [max=")
                        .put(MAX_WINDOW_NESTING_DEPTH).put(']');
            }
            depth++;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            validateWindowNesting(expression.operandAt(i), depth);
        }
    }

    private void addWindowCopies(ExpressionNode copy, ExpressionNode occurrence) {
        final BindScope.WindowScope window = ctx.scope().window();
        if (copy == null || occurrence == null) {
            return;
        }
        if (copy.windowExpression != null) {
            window.occurrences.putIfAbsent(copy, windowOccurrence(occurrence));
        }
        addWindowCopies(copy.lhs, occurrence.lhs);
        addWindowCopies(copy.rhs, occurrence.rhs);
        for (int i = 0, n = Math.min(copy.args.size(), occurrence.args.size()); i < n; i++) {
            addWindowCopies(copy.args.getQuick(i), occurrence.args.getQuick(i));
        }
    }

    private void addWindowInnerColumn(ProjectPlan project, OutputSchema input, int index) {
        final int columnId = input.getColumnId(index);
        final OutputSchema output = project.getOutput();
        if (output.getColumnIndexById(columnId) >= 0) {
            return;
        }
        ctx.scope().aliases.add(input.getColumnName(index));
        project.getExpressions().add(ctx.planNodes.columns.next().of(columnId, input.getColumnType(index), project.getPosition()));
        output.addColumnFrom(input, index);
        if (index == input.getTimestampIndex()) {
            output.setTimestampIndex(output.getColumnCount() - 1);
        }
    }

    private void addWindowInnerLiterals(ProjectPlan project, OutputSchema input, ExpressionNode node, QueryModel source, boolean isSpecIncluded) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            final int index = FunctionBinder.findColumn(node, input, sourceAlias(source));
            if (index >= 0) {
                addWindowInnerColumn(project, input, index);
            }
            return;
        }
        final boolean isWindow = node.windowExpression != null;
        addWindowInnerLiterals(project, input, node.rhs, source, isSpecIncluded && !isWindow);
        addWindowInnerLiterals(project, input, node.lhs, source, isSpecIncluded && !isWindow);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            addWindowInnerLiterals(project, input, node.args.getQuick(i), source, isSpecIncluded && !isWindow);
        }
        if (isSpecIncluded && isWindow) {
            addWindowInnerLiterals(project, input, node.windowExpression.getPartitionBy(), source);
            addWindowInnerLiterals(project, input, node.windowExpression.getOrderBy(), source);
        }
    }

    private void addWindowInnerLiterals(ProjectPlan project, OutputSchema input, ObjList<ExpressionNode> nodes, QueryModel source) {
        for (int i = 0, n = nodes.size(); i < n; i++) {
            addWindowInnerLiterals(project, input, nodes.getQuick(i), source, true);
        }
    }

    private void addWindowTranslationColumn(ProjectPlan project, OutputSchema input, int index, CharSequence name) {
        project.getExpressions().add(ctx.planNodes.columns.next().of(input.getColumnId(index), input.getColumnType(index), project.getPosition()));
        project.getOutput().addColumnAs(input, index, input.getColumnId(index), name, input.isVisible(index));
        if (index == input.getTimestampIndex()) {
            project.getOutput().setTimestampIndex(project.getOutput().getColumnCount() - 1);
        }
    }

    private int appendWindowInputExpression(BoundExpression expression, CharSequence name, int position) {
        final BindScope.WindowScope window = ctx.scope().window();
        final ProjectPlan project = ctx.identityProjection(window.input, position);
        final int id = ctx.planNodes.nextColumnId();
        project.getExpressions().add(expression);
        project.getOutput().add(id, ctx.createOutputName(name), expression.getDataType(), false);
        window.input = project;
        return id;
    }

    private boolean areWindowsBound(ExpressionNode expression) {
        if (expression == null) {
            return true;
        }
        if (expression.windowExpression != null && ctx.scope().window().columnIds.getQuick(findWindowNode(expression)) < 0) {
            return false;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (!areWindowsBound(expression.operandAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Binds the value of the ANCHOR clause of a live-view window against the input of the window, as its PARTITION BY
     * keys bind, and rejects a value the anchor cannot reset its window by: one that aggregates, holds a window,
     * non-deterministic, random or runtime-constant call, is constant or is not a TIMESTAMP, LONG or INT. The value of
     * ANCHOR DAILY is the call the parser builds for it, see {@code ExpressionParser.dailyAnchor}.
     */
    private BoundExpression bindAnchor(WindowExpression syntax, QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        final int position = syntax.getAnchorPosition();
        final ExpressionNode node = syntax.getAnchorExpression();
        if (ctx.isAggregate(node)) {
            throw SqlException.$(position, "ANCHOR EXPRESSION must not contain aggregation; ")
                    .put(Chars.toLowerCaseAscii(node.token)).put("() is not allowed");
        }
        final int aggregatePosition = findAggregatePosition(node);
        if (aggregatePosition >= 0) {
            throw SqlException.$(aggregatePosition, "Aggregate function cannot be passed as an argument");
        }
        final int windowPosition = findWindowPosition(node);
        if (windowPosition >= 0) {
            throw SqlException.$(windowPosition, "window function is not allowed in ANCHOR EXPRESSION");
        }
        // The anchor refuses a non-deterministic call in words of its own, which the statement's refusal of the
        // first non-deterministic call it creates would replace, so the anchor binds as a context that allows them.
        final boolean isNonDeterministicAllowed = executionContext.allowNonDeterministicFunctions();
        executionContext.setAllowNonDeterministicFunction(true);
        final BoundExpression anchor;
        try {
            anchor = ctx.functionBinder.bind(node, windowInputScope(), sourceAlias(source), executionContext);
        } finally {
            executionContext.setAllowNonDeterministicFunction(isNonDeterministicAllowed);
        }
        CharSequence offender = nonDeterministicCalls.findOffender(anchor, BoundExpression.NON_DETERMINISTIC);
        if (offender == null) {
            // a random or runtime-constant call keeps state between calls
            offender = nonDeterministicCalls.findOffender(anchor, BoundExpression.RANDOM | BoundExpression.RUNTIME_CONSTANT);
        }
        if (offender != null) {
            throw SqlException.$(nonDeterministicCalls.getOffenderPosition(), "ANCHOR EXPRESSION must be deterministic; ")
                    .put(offender).put("() is not allowed");
        }
        if ((anchor.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
            throw SqlException.$(position, "ANCHOR EXPRESSION must not be a constant");
        }
        final int tag = ColumnType.tagOf(anchor.getDataType());
        if (tag != ColumnType.TIMESTAMP && tag != ColumnType.LONG && tag != ColumnType.INT) {
            throw SqlException.$(position, "ANCHOR EXPRESSION must return TIMESTAMP, LONG, or INT; got ")
                    .put(ColumnType.nameOf(anchor.getDataType()));
        }
        return anchor;
    }

    /**
     * The expression bound over the window input when it evaluates a volatile function, otherwise null.
     */
    private BoundExpression bindVolatile(ExpressionNode expression, QueryModel source, SqlExecutionContext executionContext) {
        if (hasSubQuery(expression) || !ctx.scope().hasOuterScopes() && !hasPotentiallyVolatileCall(expression)) {
            return null;
        }
        final int bareCallsBase = ctx.bareNoArgCallPositions != null ? ctx.bareNoArgCallPositions.size() : 0;
        try {
            final BoundExpression bound = ctx.functionBinder.bind(expression, windowInputScope(),
                    sourceAlias(source), ColumnType.UNDEFINED, executionContext);
            return LogicalPlans.isVolatile(bound) ? bound : null;
        } catch (SqlException e) {
            if (ctx.bareNoArgCallPositions != null && ctx.bareNoArgCallPositions.size() > bareCallsBase) {
                ctx.bareNoArgCallNames.setPos(bareCallsBase);
                ctx.bareNoArgCallPositions.setPos(bareCallsBase);
            }
            return null;
        }
    }

    private boolean hasPotentiallyVolatileCall(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.FUNCTION || node.type == ExpressionNode.OPERATION || node.type == ExpressionNode.LITERAL) {
            final ObjList<FunctionFactoryDescriptor> overloads = ctx.functionFactoryCache.getOverloadList(node.token);
            if (overloads != null) {
                for (int i = 0, n = overloads.size(); i < n; i++) {
                    final FunctionFactoryDescriptor descriptor = overloads.getQuick(i);
                    if ((node.type != ExpressionNode.LITERAL || descriptor.getSigArgCount() == 0)
                            && !descriptor.getFactory().isStableWithinExecution()) {
                        return true;
                    }
                }
            }
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (hasPotentiallyVolatileCall(node.operandAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Computes, as a column under the next window level, an aliased expression that holds windows of
     * lower levels and a volatile function, once a window argument reads it; the argument and the
     * aliased column then read that one value.
     */
    private void bindVolatileAliasCopies(QueryModel model, QueryModel source, SqlExecutionContext executionContext) {
        final BindScope.WindowScope window = ctx.scope().window();
        for (int i = 0, n = window.aliasCopies.size(); i < n; i++) {
            final ExpressionNode copy = window.aliasCopies.getQuick(i);
            final int column = window.aliasCopyColumns.getQuick(i);
            if (window.aliasIds.getQuick(column) < 0 && areWindowsBound(copy)) {
                final BoundExpression bound = bindVolatile(replaceWindowReferences(copy), source, executionContext);
                if (bound != null) {
                    window.aliasIds.setQuick(column, appendWindowInputExpression(bound, ctx.selectName(model, column), copy.position));
                }
            }
        }
    }

    private FunctionExpression bindWindowFunction(ExpressionNode expression, WindowSpec spec, OutputSchema input, OutputSchema bindingScope,
                                                  QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        try {
            configureWindowContext(executionContext, spec, input, ctx.scope().window().keyTypes);
            return ctx.functionBinder.bindWindow(expression, bindingScope, sourceAlias(source), executionContext);
        } finally {
            executionContext.clearWindowContext();
        }
    }

    /**
     * Evaluates the SELECT columns that hold no window function in a projection under the window plans,
     * together with the columns the window functions read, in the order they appear.
     */
    private ProjectPlan bindWindowInnerProjection(QueryModel model, QueryModel source, LogicalPlan input,
                                                  SqlExecutionContext executionContext) throws SqlException {
        final BindScope.WindowScope windowScope = ctx.scope().window();
        final OutputSchema output = input.getOutput();
        final ProjectPlan project = ctx.planNodes.projects.next().of(input, model.getModelPosition());
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = ctx.selectAst(model, i);
            if (ast.isWildcard()) {
                for (int k = 0, count = output.getColumnCount(); k < count; k++) {
                    if (isWildcardColumn(ast, output, k, sourceAlias(source))) {
                        addWindowInnerColumn(project, output, k);
                    }
                }
            } else if (ast.type == ExpressionNode.LITERAL) {
                addWindowInnerColumn(project, output, ctx.bindColumnIndex(ast, output, source));
            } else if (isPureComputedColumn(ast)) {
                final BoundExpression bound = ctx.functionBinder.bindValue(ast, windowInputScope(), sourceAlias(source), executionContext);
                final int id = ctx.planNodes.nextColumnId();
                project.getExpressions().add(bound);
                project.getOutput().add(id, ctx.createOutputName(ctx.selectName(model, i)), bound.getDataType(), false);
                windowScope.aliasIds.setQuick(i, id);
            } else {
                addWindowInnerLiterals(project, output, ast, source, ast.windowExpression == null);
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final WindowExpression window = ctx.selectAst(model, i).windowExpression;
            if (window != null) {
                addWindowInnerLiterals(project, output, window.getPartitionBy(), source);
                addWindowInnerLiterals(project, output, window.getOrderBy(), source);
            }
        }
        addWindowInnerLiterals(project, output, source.getOrderBy(), source);
        return project;
    }

    /**
     * Binds the partition and order expressions of a window. An order expression that is not a column keeps its
     * place in the spec unbound, and fails once the window call has bound: a window orders by input columns only.
     */
    private ExpressionNode bindWindowSpec(int windowIndex, WindowSpec spec, QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        final BindScope.WindowScope window = ctx.scope().window();
        final ExpressionNode node = window.nodes.getQuick(windowIndex);
        final WindowExpression syntax = node.windowExpression;
        for (int k = 0, count = syntax.getPartitionBy().size(); k < count; k++) {
            final ExpressionNode partition = replaceWindowReferences(syntax.getPartitionBy().getQuick(k));
            if (ctx.isAggregate(partition)) {
                throw SqlException.$(node.position, "aggregate functions in partition by are not supported");
            }
            final int aggregatePosition = findAggregatePosition(partition);
            if (aggregatePosition >= 0) {
                throw SqlException.$(aggregatePosition, "Aggregate function cannot be passed as an argument");
            }
            final BoundExpression bound = ctx.functionBinder.bind(partition, windowInputScope(), sourceAlias(source), executionContext);
            ctx.addKey(bound.getDataType(), partition.position);
            spec.getPartitionBy().add(bound);
        }
        final boolean isBatchExtended = supportsBatchExtendedFrames(executionContext);
        ExpressionNode orderViolation = null;
        for (int k = 0, count = syntax.getOrderBy().size(); k < count; k++) {
            final ExpressionNode order = replaceWindowReferences(syntax.getOrderBy().getQuick(k));
            if (order.type != ExpressionNode.LITERAL) {
                if (!isBatchExtended) {
                    if (orderViolation == null) {
                        orderViolation = order;
                    }
                    spec.addOrderBy(-1, SqlBinder.sortDirection(syntax.getOrderByDirection().getQuick(k)), order.token, order.position);
                    continue;
                }
                if (ctx.isAggregate(order)) {
                    throw SqlException.$(order.position, "aggregate functions in order by are not supported");
                }
                final int aggregatePosition = findAggregatePosition(order);
                if (aggregatePosition >= 0) {
                    throw SqlException.$(aggregatePosition, "Aggregate function cannot be passed as an argument");
                }
                final BoundExpression bound = ctx.functionBinder.bindValue(order, windowInputScope(), sourceAlias(source), executionContext);
                OrderBinder.validateOrderType(bound.getDataType(), order.position);
                final int id = bound instanceof ColumnExpression column && !column.isCast() ? column.getColumnId()
                        : appendWindowInputExpression(bound, "__window_order", order.position);
                final OutputSchema input = window.input.getOutput();
                final int colIdx = input.getColumnIndexById(id);
                final int modelDir = syntax.getOrderByDirection().getQuick(k);
                spec.addOrderBy(id, SqlBinder.sortDirection(modelDir),
                        orderNullPlacement(input.getColumnType(colIdx), modelDir),
                        input.getColumnName(colIdx), order.position);
                continue;
            }
            final BoundExpression bound = ctx.functionBinder.bind(order, windowInputScope(), sourceAlias(source), executionContext);
            // Only an outer column of a LATERAL body is not an input column of the window.
            final int id = bound instanceof ColumnExpression column && !column.isCast() ? column.getColumnId()
                    : appendWindowInputExpression(bound, "__window_order", order.position);
            final OutputSchema input = window.input.getOutput();
            final int colIdx = input.getColumnIndexById(id);
            final int modelDir = syntax.getOrderByDirection().getQuick(k);
            spec.addOrderBy(id, SqlBinder.sortDirection(modelDir),
                    orderNullPlacement(input.getColumnType(colIdx), modelDir),
                    input.getColumnName(colIdx), order.position);
        }
        return orderViolation;
    }

    /**
     * Carries the designated timestamp of the rows under the projection that evaluates the computed columns beneath the
     * windows into it, for a window call that reads it, see {@link WindowPlan#readsDesignatedTimestamp}, as the windows
     * carry it when they read those rows directly: the windows from the projection up to {@code top} lay their outputs
     * out again, designating it.
     */
    private void carryDesignatedTimestamp(ProjectPlan project, WindowPlan top) {
        final OutputSchema input = project.getChild().getOutput();
        final int timestampIndex = input.getTimestampIndex();
        if (timestampIndex < 0) {
            return;
        }
        addWindowInnerColumn(project, input, timestampIndex);
        deriveWindowOutputs(project, top, input.getColumnId(timestampIndex));
    }

    private void clearSelectAliasIndexes() {
        ctx.scope().clearSelectAliasIndexes();
    }

    private void clearWindowAliases() {
        final BindScope.WindowScope window = ctx.scope().window();
        window.aliasCopies.clear();
        window.aliasCopyColumns.clear();
        window.aliasReferences.clear();
        window.aliasReferenceColumns.clear();
        window.aliasResolutions.clear();
    }

    private void closeWindowGroup(int mark) {
        boolean hasMember = false;
        for (int i = mark, n = windowGroupMembers.size(); i < n && !hasMember; i++) {
            hasMember = windowGroupMembers.getQuick(i) >= 0;
        }
        if (hasMember) {
            windowLevelCount++;
            final IntList windowLevels = ctx.scope().window().levels;
            for (int i = mark, n = windowGroupMembers.size(); i < n; i++) {
                final int member = windowGroupMembers.getQuick(i);
                if (member >= 0) {
                    windowLevels.setQuick(member, windowLevelCount);
                }
            }
        }
        windowGroupMembers.setPos(mark);
    }

    private void collectWindowNodes(ExpressionNode expression) throws SqlException {
        validateWindowNesting(expression, 0);
        collectWindowNodes0(expression);
    }

    private void collectWindowNodes0(ExpressionNode expression) {
        if (expression == null) {
            return;
        }
        if (expression.windowExpression != null) {
            final BindScope.WindowScope window = ctx.scope().window();
            if (window.nodeIndexes.putIfAbsent(windowOccurrence(expression), window.nodes.size())) {
                window.nodes.add(expression);
            }
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            collectWindowNodes0(expression.operandAt(i));
        }
    }

    /**
     * Copies a SELECT or ORDER BY expression for binding; each window call in the copy stays the
     * occurrence it was written as, so an alias reference and a repeated SELECT expression in
     * ORDER BY denote the same window value.
     */
    private ExpressionNode copyWindowSyntax(ExpressionNode syntax, ExpressionNode occurrence) {
        final ExpressionNode copy = ExpressionNode.deepClone(ctx.bindingExpressions, syntax);
        addWindowCopies(copy, occurrence);
        return copy;
    }

    /**
     * Lays the outputs of the windows from the one over {@code bottom} up to {@code window} out again over their inputs,
     * designating column {@code timestampId}.
     */
    private void deriveWindowOutputs(LogicalPlan bottom, LogicalPlan plan, int timestampId) {
        final LogicalPlan child = plan.inputAt(0);
        if (child != bottom) {
            deriveWindowOutputs(bottom, child, timestampId);
        }
        if (plan instanceof WindowPlan window) {
            window.deriveOutput(ctx.tmpScope);
            window.getOutput().setTimestampColumnId(timestampId);
        } else if (plan instanceof ProjectPlan project) {
            final OutputSchema childOutput = project.getChild().getOutput();
            final int tsIdx = childOutput.getTimestampIndex();
            if (tsIdx >= 0) {
                addWindowInnerColumn(project, childOutput, tsIdx);
            }
        }
    }

    private int findAggregateOverWindowPosition(ExpressionNode expression) {
        if (expression == null) {
            return -1;
        }
        if (expression.type == ExpressionNode.FUNCTION && expression.windowExpression == null
                && ctx.functionFactoryCache.isGroupBy(expression.token)) {
            return findWindowPosition(expression) >= 0 ? expression.position : -1;
        }
        int position = findAggregateOverWindowPosition(expression.lhs);
        if (position < 0) {
            position = findAggregateOverWindowPosition(expression.rhs);
        }
        for (int i = expression.args.size() - 1; position < 0 && i >= 0; i--) {
            position = findAggregateOverWindowPosition(expression.args.getQuick(i));
        }
        return position;
    }

    int findAggregateOverWindowPosition(QueryModel model, QueryModel source) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final int pos = findAggregateOverWindowPosition(ctx.selectAst(model, i));
            if (pos >= 0) {
                return pos;
            }
        }
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final int pos = findAggregateOverWindowPosition(source.getOrderBy().getQuick(i));
            if (pos >= 0) {
                return pos;
            }
        }
        return -1;
    }

    private boolean hasAggregateOrGrouping(ExpressionNode node, QueryModel model, int selectLimit) {
        if (node == null || node.type == ExpressionNode.QUERY) {
            return false;
        }
        if (node.windowExpression == null && (ctx.isAggregate(node) || isGroupingCall(node))) {
            return true;
        }
        if (node.type == ExpressionNode.LITERAL && selectLimit > 0 && !node.isWildcard()) {
            final CharSequence name = GenericLexer.unquote(node.token);
            for (int i = 0; i < selectLimit; i++) {
                final CharSequence alias = ctx.selectAlias(model, i);
                if (alias != null && Chars.equalsIgnoreCase(alias, name)) {
                    final int state = selectAggregateStates.getQuick(i);
                    if (state != 0) {
                        return state == 2;
                    }
                    final boolean result = hasAggregateOrGrouping(ctx.selectAst(model, i), model, i);
                    selectAggregateStates.setQuick(i, result ? 2 : 1);
                    return result;
                }
            }
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (hasAggregateOrGrouping(node.operandAt(i), model, selectLimit)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasAggregateInsideWindowNode(ExpressionNode node, QueryModel model, int selectLimit) {
        if (node == null || node.type == ExpressionNode.QUERY) {
            return false;
        }
        if (node.windowExpression != null) {
            for (int i = 0, n = node.operandCount(); i < n; i++) {
                if (hasAggregateOrGrouping(node.operandAt(i), model, selectLimit)) {
                    return true;
                }
            }
            if (hasAggregateInsideWindowSpec(node.windowExpression, model, selectLimit)) {
                return true;
            }
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (hasAggregateInsideWindowNode(node.operandAt(i), model, selectLimit)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasAggregateInsideWindowSpec(WindowExpression spec, QueryModel model, int selectLimit) {
        final ObjList<ExpressionNode> partitionBy = spec.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            if (hasAggregateOrGrouping(partitionBy.getQuick(i), model, selectLimit)) {
                return true;
            }
        }
        final ObjList<ExpressionNode> orderBy = spec.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            if (hasAggregateOrGrouping(orderBy.getQuick(i), model, selectLimit)) {
                return true;
            }
        }
        if (spec.isNamedWindowReference()) {
            final int pos = spec.getWindowNamePosition();
            if (windowInheritancePositions.add(pos)) {
                try {
                    final QueryModel definer = lookupWindowDefiner(model, spec.getWindowName());
                    if (definer != null) {
                        final WindowExpression named = definer.getNamedWindows().get(spec.getWindowName());
                        if (named != null && hasAggregateInsideWindowSpec(named, model, selectLimit)) {
                            return true;
                        }
                    }
                } finally {
                    windowInheritancePositions.remove(pos);
                }
            }
        }
        if (spec.hasBaseWindow()) {
            final int pos = spec.getBaseWindowNamePosition();
            if (windowInheritancePositions.add(pos)) {
                try {
                    final QueryModel definer = lookupWindowDefiner(model, spec.getBaseWindowName());
                    if (definer != null) {
                        final WindowExpression base = definer.getNamedWindows().get(spec.getBaseWindowName());
                        if (base != null && hasAggregateInsideWindowSpec(base, model, selectLimit)) {
                            return true;
                        }
                    }
                } finally {
                    windowInheritancePositions.remove(pos);
                }
            }
        }
        return false;
    }

    boolean hasAggregateInsideWindow(QueryModel model, QueryModel source) {
        windowInheritancePositions.clear();
        final int colCount = model.getColumns().size();
        selectAggregateStates.setAll(colCount, 0);
        try {
            for (int i = 0; i < colCount; i++) {
                if (hasAggregateInsideWindowNode(ctx.selectAst(model, i), model, i)) {
                    return true;
                }
            }
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                if (hasAggregateInsideWindowNode(source.getOrderBy().getQuick(i), model, colCount)) {
                    return true;
                }
            }
            return false;
        } finally {
            windowInheritancePositions.clear();
            selectAggregateStates.clear();
        }
    }

    private int findAggregatePosition(ExpressionNode expression) {
        if (expression == null) {
            return -1;
        }
        if (ctx.isAggregate(expression)) {
            return expression.position;
        }
        int position = -1;
        for (int i = 0, n = expression.operandCount(); position < 0 && i < n; i++) {
            position = findAggregatePosition(expression.operandAt(i));
        }
        return position;
    }

    private int findWindowNode(ExpressionNode expression) {
        return ctx.scope().window().nodeIndexes.get(windowOccurrence(expression));
    }

    private int findWindowPosition(ExpressionNode expression, WindowSearch search) {
        if (expression == null) {
            return -1;
        }
        if (expression.windowExpression != null || search.isPureWindowFunctionMatched
                && expression.type == ExpressionNode.FUNCTION && ctx.functionFactoryCache.isPureWindowFunction(expression.token)) {
            return expression.position;
        }
        if (search.isAggregateSkipped && ctx.isAggregate(expression)) {
            return -1;
        }
        int position = findWindowPosition(expression.lhs, search);
        if (position < 0) {
            position = findWindowPosition(expression.rhs, search);
        }
        for (int i = expression.args.size() - 1; position < 0 && i >= 0; i--) {
            position = findWindowPosition(expression.args.getQuick(i), search);
        }
        return position;
    }

    private long frameBoundValue(ExpressionNode bound, SqlExecutionContext executionContext) throws SqlException {
        if (bound == null) {
            return Long.MAX_VALUE;
        }
        final BoundExpression expression = ctx.functionBinder.bindStandalone(bound, executionContext);
        if ((expression.getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
            throw SqlException.$(bound.position, "constant expression expected");
        }
        return constantBoundValue(expression, bound.position);
    }

    private boolean hasPureComputedColumn(QueryModel model) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (isPureComputedColumn(ctx.selectAst(model, i))) {
                return true;
            }
        }
        return false;
    }

    private boolean isPureComputedColumn(ExpressionNode ast) {
        return ast.type != ExpressionNode.LITERAL && findWindowFunctionPosition(ast) < 0 && !ctx.hasAggregate(ast) && !ctx.isCursorCall(ast);
    }

    /**
     * Whether a window call of the block reads the named window: names it in its OVER clause, rather than inheriting
     * from it.
     */
    private boolean isWindowRead(CharSequence name) {
        final BindScope.WindowScope window = ctx.scope().window();
        for (int i = 0, n = window.nodes.size(); i < n; i++) {
            final CharSequence readName = window.nodes.getQuick(i).windowExpression.getResolvedWindowName();
            if (readName != null && Chars.equalsIgnoreCase(readName, name)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The block whose WINDOW clause defines the named window, or null.
     */
    private QueryModel lookupWindowDefiner(QueryModel model, CharSequence name) {
        while (model != null) {
            if (model.getNamedWindows().keyIndex(name) < 0) {
                return model;
            }
            if (model.isNestedModelIsSubQuery()) {
                break;
            }
            model = model.getNestedModel();
        }
        return null;
    }

    private boolean nameWindowNode(ExpressionNode node, QueryModel model) {
        final BindScope.WindowScope window = ctx.scope().window();
        if (node == null || node.windowExpression == null) {
            return false;
        }
        final int mark = windowGroupMembers.size();
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            nameWindows(node.operandAt(i), model);
        }
        closeWindowGroup(mark);
        final int index = findWindowNode(node);
        if (window.names.getQuick(index) == null) {
            final CharSequence name = windowOutputName(window.nodes.getQuick(index), model);
            window.names.setQuick(index, ctx.createOutputName(name));
            windowGroupMembers.add(index);
        } else if (window.levels.getQuick(index) == 0) {
            // an enclosing group still holds it; the innermost open group needs it first
            windowGroupMembers.setQuick(windowGroupMembers.indexOf(index, 0, windowGroupMembers.size()), -1);
            windowGroupMembers.add(index);
        }
        return true;
    }

    /**
     * Names window functions and assigns their levels: the windows nested directly in one window form
     * a level below it, levels stack in the order they complete, and the SELECT-list windows form the
     * top level. Returns the number of levels.
     */
    private int nameWindowNodes(QueryModel model) {
        final BindScope.WindowScope window = ctx.scope().window();
        window.names.setAll(window.nodes.size(), null);
        window.levels.setAll(window.nodes.size(), 0);
        windowGroupMembers.clear();
        windowLevelCount = 0;
        for (int i = 0, n = window.selectExpressions.size(); i < n; i++) {
            nameWindows(window.selectExpressions.getQuick(i), model);
        }
        for (int i = 0, n = window.orderExpressions.size(); i < n; i++) {
            nameWindows(window.orderExpressions.getQuick(i), model);
        }
        closeWindowGroup(0);
        return windowLevelCount;
    }

    private void nameWindows(ExpressionNode node, QueryModel model) {
        if (node == null || nameWindowNode(node, model)) {
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            nameWindows(node.operandAt(i), model);
        }
    }

    private boolean readsWindowResult(ExpressionNode expression) {
        return expression != null && (windowAliasCopyId(expression) >= 0 || windowAliasReferenceIndex(expression) >= 0 || windowResultId(expression) >= 0
                || hasOperandReadingWindowResult(expression));
    }

    private boolean hasOperandReadingWindowResult(ExpressionNode expression) {
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (readsWindowResult(expression.operandAt(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * A window function argument may name an earlier computed column, which it reads as a column of the inner
     * projection.
     */
    private boolean referencesEarlierAlias(ExpressionNode node, QueryModel model, int columnIndex, OutputSchema source,
                                           boolean isWindowArgument) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (FunctionBinder.qualifierEnd(node, null) >= 0 || getColumnIndexQuiet(source, node.token) >= 0) {
                return false;
            }
            final int index = selectAliasIndex(model, GenericLexer.unquote(node.token));
            return index >= 0 && index < columnIndex && (!isWindowArgument || !isPureComputedColumn(ctx.selectAst(model, index)));
        }
        isWindowArgument |= node.windowExpression != null;
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (referencesEarlierAlias(node.operandAt(i), model, columnIndex, source, isWindowArgument)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Gives the columns under a window unique names: the window factory's metadata cannot hold the
     * duplicate names a join's qualified columns may carry.
     */
    private void renameQualifiedWindowInput(ProjectPlan project) {
        final BindScope scope = ctx.scope();
        if (!project.getChild().getOutput().hasColumnQualifiers()) {
            return;
        }
        scope.resetAliases();
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final CharSequence name = SqlUtil.createColumnAlias(ctx.characterStore, output.getColumnName(i), -1,
                    scope.aliases, scope.aliasSequences, false);
            scope.aliases.add(name);
            output.setColumnName(i, name, null);
        }
    }

    private ExpressionNode replaceAliasReference(ExpressionNode expression) {
        final int aliasId = windowAliasCopyId(expression);
        if (aliasId >= 0) {
            return windowColumnReference(aliasId, expression.position);
        }
        final int index = windowAliasReferenceIndex(expression);
        return index < 0 ? null : ctx.scope().window().aliasResolutions.getQuick(index);
    }

    /**
     * The call itself when no argument reads a window result, otherwise a copy that reads the results as columns.
     */
    private ExpressionNode replaceWindowCallReferences(ExpressionNode call) {
        final ExpressionNode alias = replaceAliasReference(call);
        if (alias != null) {
            return alias;
        }
        return hasOperandReadingWindowResult(call) ? replaceWindowReferencesInCopy(call) : call;
    }

    private ExpressionNode replaceWindowReferences(ExpressionNode expression) {
        if (expression == null) {
            return null;
        }
        final ExpressionNode alias = replaceAliasReference(expression);
        if (alias != null) {
            return alias;
        }
        final int id = windowResultId(expression);
        return id >= 0 ? windowColumnReference(id, expression.position) : replaceWindowReferencesInCopy(expression);
    }

    private ExpressionNode replaceWindowReferencesInCopy(ExpressionNode expression) {
        final ExpressionNode copy = ctx.bindingExpressions.next().of(expression.type, expression.token, expression.precedence, expression.position);
        // of() reads a literal named like a bind variable, such as "$1", as one
        copy.type = expression.type;
        copy.paramCount = expression.paramCount;
        copy.queryModel = expression.queryModel;
        copy.isQuoted = expression.isQuoted;
        copy.isTimestampOrderInherited = expression.isTimestampOrderInherited;
        copy.hasAggregateFilter = expression.hasAggregateFilter;
        copy.windowExpression = expression.windowExpression;
        copy.lhs = replaceWindowReferences(expression.lhs);
        copy.rhs = replaceWindowReferences(expression.rhs);
        for (int i = 0, n = expression.args.size(); i < n; i++) {
            copy.args.add(replaceWindowReferences(expression.args.getQuick(i)));
        }
        return copy;
    }

    private WindowExpression resolveWindow(WindowExpression syntax, QueryModel model) throws SqlException {
        final WindowExpression result = syntax.deepCloneSpec(ctx.windowSyntax, ctx.bindingExpressions);
        if (syntax.isNamedWindowReference()) {
            final QueryModel definer = lookupWindowDefiner(model, syntax.getWindowName());
            if (definer == null) {
                throw SqlException.$(syntax.getWindowNamePosition(), "window '").put(syntax.getWindowName()).put("' is not defined");
            }
            final LowerCaseCharSequenceObjHashMap<WindowExpression> windows = definer.getNamedWindows();
            final int index = windows.keyIndex(syntax.getWindowName());
            final WindowExpression resolved = resolveWindow(windows.valueAtQuick(index), model);
            result.copySpecFrom(resolved, ctx.bindingExpressions);
            result.copyAnchorFrom(resolved);
            // the name as the WINDOW clause spells it
            result.setResolvedWindowName(windows.getKey(-index - 1));
        }
        if (syntax.hasBaseWindow()) {
            final int position = syntax.getBaseWindowNamePosition();
            if (!windowInheritancePositions.add(position)) {
                throw SqlException.$(position, "circular window reference");
            }
            try {
                final QueryModel definer = lookupWindowDefiner(model, syntax.getBaseWindowName());
                if (definer == null) {
                    throw SqlException.$(position, "window '").put(syntax.getBaseWindowName()).put("' is not defined");
                }
                final WindowExpression base = resolveWindow(definer.getNamedWindows().get(syntax.getBaseWindowName()), model);
                if (result.getPartitionBy().size() == 0) {
                    result.getPartitionBy().addAll(base.getPartitionBy());
                }
                if (result.getOrderBy().size() == 0) {
                    result.getOrderBy().addAll(base.getOrderBy());
                    result.getOrderByDirection().addAll(base.getOrderByDirection());
                    result.getOrderByNullsPos().addAll(base.getOrderByNullsPos());
                }
                if (!result.isNonDefaultFrame()) {
                    result.setFramingMode(base.getFramingMode());
                    result.setFrameModePos(base.getFrameModePos());
                    result.setRowsLoExpr(base.getRowsLoExpr(), base.getRowsLoExprPos());
                    result.setRowsLoExprTimeUnit(base.getRowsLoExprTimeUnit());
                    result.setRowsLoKind(base.getRowsLoKind(), base.getRowsLoKindPos());
                    result.setRowsHiExpr(base.getRowsHiExpr(), base.getRowsHiExprPos());
                    result.setRowsHiExprTimeUnit(base.getRowsHiExprTimeUnit());
                    result.setRowsHiKind(base.getRowsHiKind(), base.getRowsHiKindPos());
                    result.setExclusionKind(base.getExclusionKind(), base.getExclusionKindPos());
                }
                result.setBaseWindowName(null, 0);
            } finally {
                windowInheritancePositions.remove(position);
            }
        }
        return result;
    }

    /**
     * A SELECT column naming an earlier column that holds a window reads that column's value when it
     * evaluates a volatile function, and otherwise computes the aliased expression again.
     */
    private void resolveWindowAliasReferences(QueryModel source, SqlExecutionContext executionContext) {
        final BindScope.WindowScope window = ctx.scope().window();
        for (int i = 0, n = window.aliasReferences.size(); i < n; i++) {
            final ExpressionNode reference = window.aliasReferences.getQuick(i);
            final int column = window.aliasReferenceColumns.getQuick(i);
            final int aliasId = window.aliasIds.getQuick(column);
            if (aliasId >= 0) {
                window.aliasResolutions.add(windowColumnReference(aliasId, reference.position));
            } else {
                final ExpressionNode aliased = replaceWindowReferences(window.selectExpressions.getQuick(column));
                window.aliasResolutions.add(bindVolatile(aliased, source, executionContext) != null ? reference : aliased);
            }
        }
    }

    private ExpressionNode rewriteOrderWindowAliases(ExpressionNode expression, QueryModel model, QueryModel source,
                                                     SqlExecutionContext executionContext) throws SqlException {
        if (expression == null) {
            return null;
        }
        if (expression.windowExpression != null) {
            return rewriteWindowAliases(expression, model, source, -1, AliasContext.SELECT_ITEM, executionContext);
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            expression.setOperandAt(i, rewriteOrderWindowAliases(expression.operandAt(i), model, source, executionContext));
        }
        return expression;
    }

    /**
     * Rewrites the names in an expression that name SELECT aliases to the columns that compute them. Within the
     * expression of SELECT column {@code columnIndex}, or of no SELECT column when -1, the column's own alias names
     * no SELECT column: the name reads an outer column of a LATERAL body, and is otherwise invalid. Within a
     * PARTITION BY, ORDER BY or ANCHOR item of a window, the alias of a column that holds a window function names
     * no column either: no window function computes those items.
     */
    private ExpressionNode rewriteWindowAliases(ExpressionNode expression, QueryModel model, QueryModel source, int columnIndex,
                                                AliasContext context, SqlExecutionContext executionContext) throws SqlException {
        final BindScope.WindowScope window = ctx.scope().window();
        if (expression == null) {
            return null;
        }
        final OutputSchema input = window.input.getOutput();
        final boolean isLiteral = expression.type == ExpressionNode.LITERAL && !expression.isWildcard();
        if (isLiteral && FunctionBinder.isQualifiedInputColumn(expression, input, sourceAlias(source))
                && selectAliasIndex(model, expression.token) >= 0) {
            // the input column comes before the alias of that spelling, which the input may hold as a column
            final int index = FunctionBinder.findColumn(expression, input, sourceAlias(source));
            return windowColumnReference(input.getColumnId(index), expression.position);
        }
        final boolean isAlias = isLiteral && FunctionBinder.qualifierEnd(expression, null) < 0 && getColumnIndexQuiet(input, expression.token) < 0;
        final boolean isOuter = isLiteral && ctx.functionBinder.isOuterColumn(expression, input, sourceAlias(source));
        final boolean isWindowArgument = context != AliasContext.SELECT_ITEM;
        if (!isWindowArgument && isLiteral && !isAlias && !isOuter) {
            ctx.bindColumnIndex(expression, input, source);
        }
        if (isAlias) {
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                final ExpressionNode selected = ctx.selectAst(model, i);
                if (window.aliasIds.getQuick(i) >= 0 && selected.type == ExpressionNode.LITERAL && Chars.equalsIgnoreCase(selected.token, expression.token)) {
                    return windowColumnReference(window.aliasIds.getQuick(i), expression.position);
                }
            }
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                final CharSequence columnName = ctx.selectName(model, i);
                if (!isNameSpelling(columnName, expression.token)) {
                    continue;
                }
                if (i == columnIndex && isOuter) {
                    return expression;
                }
                int id = window.aliasIds.getQuick(i);
                if (id == -2 || i == columnIndex) {
                    throw SqlException.invalidColumn(expression.position, expression.token);
                }
                final ExpressionNode columnAst = ctx.selectAst(model, i);
                if (id < 0 && !isWindowArgument && i < window.selectExpressions.size()
                        && findWindowPosition(columnAst) >= 0 && !ctx.hasAggregation(model, source)) {
                    window.aliasReferences.add(expression);
                    window.aliasReferenceColumns.add(i);
                    return expression;
                }
                if (id < 0) {
                    final ExpressionNode aliased;
                    window.aliasIds.setQuick(i, -2);
                    try {
                        aliased = rewriteWindowAliases(copyWindowSyntax(columnAst, columnAst),
                                model, source, i, AliasContext.WINDOW_ARGUMENT, executionContext);
                    } finally {
                        window.aliasIds.setQuick(i, -1);
                    }
                    if (ctx.hasAggregate(aliased)) {
                        return aliased;
                    }
                    if (findWindowPosition(aliased) >= 0) {
                        if (context == AliasContext.WINDOW_SPEC_ITEM) {
                            throw SqlException.invalidColumn(expression.position, expression.token);
                        }
                        window.aliasCopies.add(aliased);
                        window.aliasCopyColumns.add(i);
                        return aliased;
                    }
                    final BoundExpression bound = ctx.functionBinder.bindValue(aliased, windowInputScope(), sourceAlias(source), executionContext);
                    if (bound instanceof ColumnExpression ref) {
                        id = ref.getColumnId();
                    } else {
                        assert aliased != null;
                        id = appendWindowInputExpression(bound, columnName, aliased.position);
                    }
                    window.aliasIds.setQuick(i, id);
                }
                return windowColumnReference(id, expression.position);
            }
            if (!isWindowArgument && !isOuter) {
                ctx.bindColumnIndex(expression, input, source);
            }
        }
        if (expression.windowExpression != null) {
            final WindowExpression syntax = resolveWindowSyntax(expression.windowExpression, model, executionContext);
            expression.windowExpression = syntax;
            for (int i = 0, n = syntax.getPartitionBy().size(); i < n; i++) {
                syntax.getPartitionBy().setQuick(i, rewriteWindowAliases(syntax.getPartitionBy().getQuick(i), model, source, columnIndex,
                        AliasContext.WINDOW_SPEC_ITEM, executionContext));
            }
            for (int i = 0, n = syntax.getOrderBy().size(); i < n; i++) {
                syntax.getOrderBy().setQuick(i, rewriteWindowAliases(syntax.getOrderBy().getQuick(i), model, source, columnIndex,
                        AliasContext.WINDOW_SPEC_ITEM, executionContext));
            }
            if (syntax.getAnchorExpression() != null) {
                syntax.replaceAnchorExpression(rewriteWindowAliases(syntax.getAnchorExpression(), model, source, columnIndex,
                        AliasContext.WINDOW_SPEC_ITEM, executionContext));
            }
        }
        final AliasContext operandContext = expression.windowExpression != null && context == AliasContext.SELECT_ITEM
                ? AliasContext.WINDOW_ARGUMENT
                : context;
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            expression.setOperandAt(i, rewriteWindowAliases(expression.operandAt(i), model, source, columnIndex, operandContext, executionContext));
        }
        return expression;
    }

    /**
     * The first SELECT column the alias, a name the parser unquoted, names, or -1. A SELECT name keeps the quotes of
     * an alias with a dot, see {@link SqlUtil#isQuoteProtectedAlias}, which the lookup leaves out.
     */
    private int selectAliasIndex(QueryModel model, CharSequence alias) {
        final LowerCaseCharSequenceIntHashMap indexes = ctx.scope().selectAliasIndexes();
        if (indexes.size() == 0) {
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                indexes.putIfAbsent(GenericLexer.unquote(ctx.selectName(model, i)), i);
            }
        }
        return indexes.get(alias);
    }

    /**
     * The SELECT expression an ORDER BY expression repeats, or the ORDER BY expression itself.
     */
    private ExpressionNode selectedOrderExpression(QueryModel model, ExpressionNode order) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode selected = ctx.selectAst(model, i);
            if (ExpressionNode.compareNodesExact(order, selected)) {
                return selected;
            }
        }
        return order;
    }

    /**
     * Rejects a window function in the FILTER condition of an aggregate, as PostgreSQL does.
     */
    private void validateAggregateFilters(ExpressionNode expression) throws SqlException {
        if (expression == null) {
            return;
        }
        if (expression.hasAggregateFilter) {
            final int position = findWindowFunctionPosition(expression.paramCount < 3 ? expression.rhs : expression.args.getQuick(0));
            if (position >= 0) {
                throw SqlException.$(position, "window functions are not allowed in FILTER");
            }
        }
        validateAggregateFilters(expression.lhs);
        validateAggregateFilters(expression.rhs);
        for (int i = 0, n = expression.args.size(); i < n; i++) {
            validateAggregateFilters(expression.args.getQuick(i));
        }
    }

    /**
     * The id of the input column a name in the ORDER BY of a window no call reads binds to, or -1 when it binds to
     * none. A SELECT alias reads as in the ORDER BY of a window a call reads, see {@link #rewriteWindowAliases}: the
     * alias of a column names that column, the alias of a computed column names no column of the input, and the alias
     * of a window call names nothing the window can order by.
     */
    private int unreadWindowOrderColumnId(
            ExpressionNode order,
            QueryModel model,
            QueryModel source,
            OutputSchema scope,
            SqlExecutionContext executionContext
    ) throws SqlException {
        ExpressionNode name = order;
        if (FunctionBinder.qualifierEnd(order, null) < 0 && getColumnIndexQuiet(scope, order.token) < 0) {
            final int index = selectAliasIndex(model, order.token);
            if (index > -1) {
                final ExpressionNode selected = ctx.selectAst(model, index);
                if (selected.type == ExpressionNode.LITERAL) {
                    name = selected;
                } else if (findWindowPosition(selected) < 0) {
                    return -1;
                }
            }
        }
        return ctx.functionBinder.bind(name, scope, sourceAlias(source), executionContext) instanceof ColumnExpression column
                ? column.getColumnId()
                : -1;
    }

    /**
     * The position of the expression when it is itself a window call, -1 otherwise.
     */
    private int validateWindowAggregation(ExpressionNode expression) throws SqlException {
        validateAggregateFilters(expression);
        if (expression.windowExpression != null) {
            return expression.position;
        }
        final int position = findUnaggregatedWindowFunctionPosition(expression);
        if (position >= 0) {
            throw windowInAggregation(position);
        }
        validateAggregateOverWindow(expression);
        return -1;
    }

    private void validateWindowClause(ExpressionNode expression, CharSequence name) throws SqlException {
        final int position = findWindowFunctionPosition(expression);
        if (position >= 0) {
            throw SqlException.$(position, "window function is not allowed in ").put(name).put(" clause");
        }
    }

    private void validateWindowSpec(ObjList<ExpressionNode> expressions, String message) throws SqlException {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final ExpressionNode expression = expressions.getQuick(i);
            if (findWindowPosition(expression) >= 0) {
                throw SqlException.$(expression.position, message);
            }
        }
    }

    /**
     * The column of the window value the alias copy computes, or -1.
     */
    private int windowAliasCopyId(ExpressionNode expression) {
        final BindScope.WindowScope window = ctx.scope().window();
        for (int i = 0, n = window.aliasCopies.size(); i < n; i++) {
            final int aliasId = window.aliasIds.getQuick(window.aliasCopyColumns.getQuick(i));
            if (window.aliasCopies.getQuick(i) == expression && aliasId >= 0) {
                return aliasId;
            }
        }
        return -1;
    }

    private int windowAliasReferenceIndex(ExpressionNode expression) {
        final BindScope.WindowScope window = ctx.scope().window();
        for (int i = 0, n = window.aliasResolutions.size(); i < n; i++) {
            if (window.aliasReferences.getQuick(i) == expression) {
                return i;
            }
        }
        return -1;
    }

    private ExpressionNode windowColumnReference(int id, int position) {
        final OutputSchema output = ctx.scope().window().input.getOutput();
        final int index = output.getColumnIndexById(id);
        if (index < 0) {
            throw new IllegalStateException("window dependency is outside its input");
        }
        final ExpressionNode reference = ctx.bindingExpressions.next().ofColumn(output.getColumnName(index), position);
        // the reference names the whole column, so a dot in the name is no table qualifier
        reference.isQuoted = true;
        return reference;
    }

    /**
     * The scope expressions over the current window input bind in, see {@link BindContext#windowBindingScope}, built
     * once per input.
     */
    private OutputSchema windowInputScope() {
        final BindScope.WindowScope window = ctx.scope().window();
        if (window.inputScopePlan != window.input) {
            windowBindingScope(window.input.getOutput(), window.inputScope);
            window.inputScopePlan = window.input;
        }
        return window.inputScope;
    }

    /**
     * The window call, as written in the query, that a bound copy of it stands for.
     */
    private ExpressionNode windowOccurrence(ExpressionNode node) {
        final ExpressionNode occurrence = ctx.scope().window().occurrences.get(node);
        return occurrence != null ? occurrence : node;
    }

    /**
     * Names a window column after the SELECT alias it implements, or after its function.
     */
    private CharSequence windowOutputName(ExpressionNode node, QueryModel model) {
        final int index = ctx.scope().window().selectIndexes.get(node);
        if (index < 0) {
            return node.token;
        }
        final CharSequence alias = ctx.selectName(model, index);
        return Chars.indexOf(alias, '.') < 0 ? alias : node.token;
    }

    /**
     * The column of the bound window the window call reads, or -1.
     */
    private int windowResultId(ExpressionNode expression) {
        if (expression.windowExpression == null) {
            return -1;
        }
        final int index = findWindowNode(expression);
        return index < 0 ? -1 : ctx.scope().window().columnIds.getQuick(index);
    }

    /**
     * Configures the window context of {@code executionContext} to bind a call of the window {@code spec} over
     * {@code input}: the window partitions by every key of the spec, whose types {@code keyTypes} receives, and its rows
     * arrive in the order of the designated timestamp of the input when it orders by that column alone.
     */
    static void configureWindowContext(
            SqlExecutionContext executionContext,
            WindowSpec spec,
            OutputSchema input,
            ArrayColumnTypes keyTypes
    ) throws SqlException {
        keyTypes.clear();
        for (int i = 0, n = spec.getPartitionBy().size(); i < n; i++) {
            keyTypes.add(spec.getPartitionBy().getQuick(i).getDataType());
        }
        final boolean isTimestampOrdered = spec.getOrderByColumnIds().size() == 1
                && spec.getOrderByColumnIds().getQuick(0) == input.getTimestampColumnId()
                && !spec.hasNullPlacement();
        final int direction = isTimestampOrdered
                ? spec.getOrderByDirections().getQuick(0) == SortDirection.ASCENDING ? RecordCursorFactory.SCAN_DIRECTION_FORWARD : RecordCursorFactory.SCAN_DIRECTION_BACKWARD
                : RecordCursorFactory.SCAN_DIRECTION_OTHER;
        final int timestampIndex = input.getTimestampIndex();
        final boolean isBatchEngine = supportsBatchExtendedFrames(executionContext);
        executionContext.getWindowContext().setBatchEngine(isBatchEngine);
        executionContext.getWindowContext().setBatchExtendedFrame(isBatchEngine && spec.isBatchExtendedFrame());
        FunctionInstantiator.configureWindowContext(executionContext, spec, null, null, keyTypes, direction, timestampIndex,
                timestampIndex < 0 ? ColumnType.UNDEFINED : input.getColumnType(timestampIndex));
    }

    static @Nullable NullPlacement orderNullPlacement(int columnType, int modelDirection) {
        if (!OrderDirection.hasNullOrder(modelDirection)) {
            return null;
        }
        final boolean isDescending = OrderDirection.isDescending(modelDirection);
        final boolean isNullsFirst = OrderDirection.isNullsFirst(modelDirection);
        if (SortKeyEncoder.isDefaultNullOrder(columnType, isDescending, isNullsFirst)) {
            return null;
        }
        return isNullsFirst ? NullPlacement.FIRST : NullPlacement.LAST;
    }

    static boolean supportsBatchExtendedFrames(SqlExecutionContext executionContext) {
        return executionContext.getQueryEngine() == QueryEngine.BATCH && !executionContext.isLiveViewCompile();
    }

    static SqlException windowInAggregation(int position) {
        return SqlException.$(position, "Window function is not allowed in context of aggregation. Use sub-query.");
    }

    FunctionExpression bindWindowFunction(ExpressionNode expression, WindowSpec spec, OutputSchema input,
                                          QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        return bindWindowFunction(expression, spec, input, ctx.windowBindingScope(input), source, executionContext);
    }

    LogicalPlan bindWindows(QueryModel model, QueryModel source, LogicalPlan input, SqlExecutionContext executionContext) throws SqlException {
        return bindWindows(model, source, input, null, executionContext);
    }

    LogicalPlan bindWindows(
            QueryModel model,
            QueryModel source,
            LogicalPlan input,
            @Nullable ObjList<ExpressionNode> orderOverrides,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope bindScope = ctx.scope();
        final BindScope.WindowScope windowScope = bindScope.window();
        windowScope.input = input;
        windowScope.inputScopePlan = null;
        windowScope.nodeIndexes.clear();
        windowScope.nodes.clear();
        windowScope.orderExpressions.clear();
        windowScope.levels.clear();
        windowScope.columnIds.clear();
        clearWindowAliases();
        windowScope.occurrences.clear();
        windowScope.selectExpressions.clear();
        windowScope.selectIndexes.clear();
        windowScope.aliasIds.setAll(model.getColumns().size(), -1);
        bindScope.resetAliases();
        ProjectPlan innerProject = null;
        if (orderOverrides == null && hasPureComputedColumn(model) && model.getNamedWindows().size() == 0
                && !bindScope.hasOuterScopes() && !ctx.hasAggregation(model, source)
                && !hasProjectionReferences(model, input.getOutput())) {
            innerProject = bindWindowInnerProjection(model, source, input, executionContext);
            windowScope.input = innerProject;
        }
        bindScope.resetAliases(windowScope.input.getOutput());
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode selected = ctx.selectAst(model, i);
            final ExpressionNode ast = copyWindowSyntax(selected, selected);
            if (ast.windowExpression != null && ctx.isConstantRowCount(ast, executionContext)) {
                ast.rhs = null;
                ast.paramCount = 0;
            }
            final ExpressionNode expression = windowScope.aliasIds.getQuick(i) >= 0 ? ast
                    : rewriteWindowAliases(ast, model, source, i, AliasContext.SELECT_ITEM, executionContext);
            windowScope.selectIndexes.putIfAbsent(expression, i);
            windowScope.selectExpressions.add(expression);
            collectWindowNodes(expression);
        }
        final ObjList<ExpressionNode> orderList = orderOverrides != null ? orderOverrides : source.getOrderBy();
        for (int i = 0, n = orderList.size(); i < n; i++) {
            final ExpressionNode order = orderList.getQuick(i);
            final ExpressionNode expression = rewriteOrderWindowAliases(copyWindowSyntax(order, selectedOrderExpression(model, order)),
                    model, source, executionContext);
            windowScope.orderExpressions.add(expression);
            collectWindowNodes(expression);
        }
        final int levels = nameWindowNodes(model);
        WindowPlan bottomWindow = null;
        windowScope.columnIds.setAll(windowScope.nodes.size(), -1);
        int orderViolationIndex = -1;
        ExpressionNode orderViolation = null;
        final int secondAnchorPosition = executionContext.isLiveViewDefinitionCompile()
                ? LiveViewWindowRules.secondAnchorPosition(model.getNamedWindows())
                : -1;
        for (int level = 1; level <= levels; level++) {
            bindVolatileAliasCopies(model, source, executionContext);
            windowScope.levelSpecs.clear();
            for (int i = 0, n = windowScope.nodes.size(); i < n; i++) {
                if (windowScope.levels.getQuick(i) != level) {
                    continue;
                }
                final ExpressionNode node = windowScope.nodes.getQuick(i);
                final WindowExpression syntax = node.windowExpression;
                final WindowSpec spec = newSpec(syntax, executionContext);
                windowScope.levelSpecs.add(spec);
                final ExpressionNode violation = bindWindowSpec(i, spec, source, executionContext);
                if (orderViolation == null && violation != null) {
                    orderViolationIndex = i;
                    orderViolation = violation;
                }
                bindRangeFrameBounds(
                        syntax,
                        spec,
                        windowScope.input.getOutput(),
                        input.getOutput().getTimestampIndex() >= 0,
                        executionContext
                );
                if (syntax.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE) {
                    // SqlParser reads an ANCHOR only in the SELECT of a live view, which binds under a live-view compile
                    assert spec.isCheckpointed() : "an ANCHOR bound outside a live-view compile";
                    if (executionContext.isLiveViewDefinitionCompile()) {
                        LiveViewWindowRules.validateAnchor(spec, syntax.getAnchorPosition(), secondAnchorPosition,
                                windowScope.input.getOutput());
                    }
                    spec.ofAnchor(bindAnchor(syntax, source, executionContext), syntax.getAnchorKind(), syntax.getAnchorPosition(),
                            syntax.getAnchorDailyTimeUs(), syntax.getAnchorDailyTimeZone());
                }
            }
            final WindowPlan window = ctx.planNodes.windowPlans.next().of(windowScope.input, model.getModelPosition());
            if (level == 1) {
                bottomWindow = window;
            }
            window.getOutput().copyFrom(windowScope.input.getOutput());
            int specIndex = 0;
            for (int i = 0, n = windowScope.nodes.size(); i < n; i++) {
                if (windowScope.levels.getQuick(i) != level) {
                    continue;
                }
                final ExpressionNode node = windowScope.nodes.getQuick(i);
                final WindowSpec spec = windowScope.levelSpecs.getQuick(specIndex++);
                if (spec.isCheckpointed()) {
                    final OutputSchema windowInput = windowScope.input.getOutput();
                    if (isLiveViewDefinitionQuery(executionContext)) {
                        LiveViewWindowRules.validateCall(spec, node.token, ctx.functionFactoryCache, windowInput, node.position);
                    }
                    LiveViewWindowRules.validateRange(spec, node.token, ctx.functionFactoryCache, windowInput, node.position);
                }
                final FunctionExpression function = bindWindowFunction(replaceWindowCallReferences(node), spec, windowScope.input.getOutput(), windowInputScope(),
                        source, executionContext);
                if (i == orderViolationIndex) {
                    throw SqlException.invalidColumn(orderViolation.position, orderViolation.token);
                }
                if (innerProject != null && innerProject.getOutput().getTimestampIndex() < 0 && WindowPlan.readsDesignatedTimestamp(function, spec)) {
                    carryDesignatedTimestamp(innerProject, window);
                }
                final int id = ctx.planNodes.nextColumnId();
                window.getFunctions().add(function);
                window.getSpecs().add(spec);
                window.getFunctionColumnIds().add(id);
                window.getOutput().addFunctionColumn(id, windowScope.names.getQuick(i), function, false);
                windowScope.columnIds.setQuick(i, id);
            }
            if (window.getFunctions().size() > 0) {
                windowScope.input = window;
            } else if (level == 1) {
                bottomWindow = null;
            }
        }
        if (isLiveViewDefinitionQuery(executionContext)) {
            validateUnreadLiveViewWindows(model, source, input.getOutput(), true, executionContext);
        }
        resolveWindowAliasReferences(source, executionContext);
        for (int i = 0, n = windowScope.selectExpressions.size(); i < n; i++) {
            final ExpressionNode expression = windowScope.selectExpressions.getQuick(i);
            if (windowScope.aliasIds.getQuick(i) < 0) {
                windowScope.aliasIds.setQuick(i, windowResultId(expression));
            }
            windowScope.selectExpressions.setQuick(i, windowScope.aliasIds.getQuick(i) >= 0
                    ? windowColumnReference(windowScope.aliasIds.getQuick(i), expression.position)
                    : replaceWindowReferences(expression));
        }
        for (int i = 0, n = windowScope.orderExpressions.size(); i < n; i++) {
            windowScope.orderExpressions.setQuick(i, replaceWindowReferences(windowScope.orderExpressions.getQuick(i)));
        }
        if (innerProject != null) {
            renameQualifiedWindowInput(innerProject);
        } else if (bottomWindow != null && bottomWindow.getChild() == input && input.getOutput().hasColumnQualifiers()) {
            final OutputSchema output = input.getOutput();
            final ProjectPlan project = ctx.planNodes.projects.next().of(input, bottomWindow.getPosition());
            for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                addWindowTranslationColumn(project, output, i, output.getColumnName(i));
            }
            bottomWindow.replaceInput(0, project);
            renameQualifiedWindowInput(project);
        }
        final LogicalPlan result = windowScope.input;
        windowScope.input = null;
        ctx.stopTimestampIntrinsics(result.getOutput());
        return result;
    }

    /**
     * The value of a window frame bound or a WINDOW JOIN bound that binds to a constant, read as a LONG; a character
     * reads as the digit it spells, otherwise as NULL. Rejects a value that reads as no integer, and a negative one.
     */
    long constantBoundValue(BoundExpression bound, int position) throws SqlException {
        if (!(bound instanceof ConstantExpression constant)) {
            throw SqlException.$(position, "integer expression expected");
        }
        final long value;
        try {
            if (ColumnType.tagOf(constant.getDataType()) == ColumnType.CHAR) {
                final long digit = constant.getCharValue() - '0';
                value = digit > -1 && digit < 10 ? digit : Numbers.LONG_NULL;
            } else {
                value = constant.getLong();
            }
        } catch (UnsupportedOperationException | ImplicitCastException e) {
            throw SqlException.$(position, "integer expression expected");
        }
        if (value < 0) {
            throw SqlException.$(position, "non-negative integer expression expected");
        }
        return value;
    }

    /**
     * The position of the first window call or call of a function that only windows compute, outside the
     * arguments of aggregate calls, otherwise -1.
     */
    int findUnaggregatedWindowFunctionPosition(ExpressionNode expression) {
        return findWindowPosition(expression, WindowSearch.UNAGGREGATED_WINDOW_FUNCTIONS);
    }

    /**
     * The position of the first window call outside the arguments of aggregate calls, otherwise -1.
     */
    int findUnaggregatedWindowPosition(ExpressionNode expression) {
        return findWindowPosition(expression, WindowSearch.UNAGGREGATED_WINDOW_CALLS);
    }

    /**
     * The position of the first window call or call of a function that only windows compute, otherwise -1.
     */
    int findWindowFunctionPosition(ExpressionNode expression) {
        return findWindowPosition(expression, WindowSearch.WINDOW_FUNCTIONS);
    }

    /**
     * The position of the first window call, a call with an OVER clause, otherwise -1.
     */
    int findWindowPosition(ExpressionNode expression) {
        return findWindowPosition(expression, WindowSearch.WINDOW_CALLS);
    }

    /**
     * Whether a SELECT column names an earlier column's alias that no source column shadows.
     * Such a reference reads the earlier column's value rather than evaluating it again.
     */
    boolean hasProjectionReferences(QueryModel model, OutputSchema source) {
        final ObjList<QueryColumn> columns = model.getColumns();
        clearSelectAliasIndexes();
        try {
            boolean hasReferences = false;
            for (int i = 1, n = columns.size(); i < n && !hasReferences; i++) {
                hasReferences = referencesEarlierAlias(ctx.selectAst(model, i), model, i, source, false);
            }
            return hasReferences;
        } finally {
            clearSelectAliasIndexes();
        }
    }

    /**
     * Whether a SELECT column over windows names an earlier column's alias; such a column reads the earlier
     * window function's value.
     */
    boolean hasWindowProjectionReferences(QueryModel model, OutputSchema source) {
        final ObjList<QueryColumn> columns = model.getColumns();
        clearSelectAliasIndexes();
        try {
            boolean hasReferences = false;
            final BindScope.WindowScope window = ctx.scope().window();
            for (int i = 1, n = columns.size(); i < n && !hasReferences; i++) {
                if (window.aliasIds.getQuick(i) < 0) {
                    hasReferences = referencesEarlierAlias(window.selectExpressions.getQuick(i), model, i, source, false);
                }
            }
            return hasReferences;
        } finally {
            clearSelectAliasIndexes();
        }
    }

    boolean hasWindows(QueryModel model, QueryModel source) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (findWindowPosition(ctx.selectAst(model, i)) >= 0) {
                return true;
            }
        }
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            if (findWindowPosition(source.getOrderBy().getQuick(i)) >= 0) {
                return true;
            }
        }
        return false;
    }

    boolean isAggregationFree(QueryModel model, QueryModel source) {
        if (hasBlockGrouping(model, source) || ctx.hasAggregate(groupingBlock(model, source).getHavingClause())) {
            return false;
        }
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode expression = ctx.selectAst(model, i);
            if (expression.windowExpression == null && ctx.hasAggregate(expression)) {
                return false;
            }
        }
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode expression = source.getOrderBy().getQuick(i);
            if (expression.windowExpression == null && ctx.hasAggregate(expression)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the block binding now is the SELECT a live view refreshes, in a compile that checks it, see
     * {@link SqlExecutionContext#isLiveViewDefinitionCompile()}: the window calls the refresh keeps state for are its
     * own. A sub-query of an expression runs whole each time the refresh evaluates the expression.
     */
    boolean isLiveViewDefinitionQuery(SqlExecutionContext executionContext) {
        return executionContext.isLiveViewDefinitionCompile() && ctx.isStatementQuery();
    }

    /**
     * The spec of the window, keys aside. A live view records the window part of the identity of its functions'
     * checkpoint state as the window is written, as the checkpoints its earlier compiles wrote carry it.
     */
    WindowSpec newSpec(WindowExpression syntax, SqlExecutionContext executionContext) {
        final byte loBoundKind = toLoBoundKind(syntax);
        final byte hiBoundKind = toHiBoundKind(syntax);
        final WindowSpec spec = ctx.planNodes.windowSpecs.next().ofFrame(
                syntax.getResolvedWindowName(),
                syntax.getFramingMode(),
                syntax.getRowsLo(),
                loBoundKind,
                syntax.getRowsLoKind(),
                syntax.getRowsLoKindPos(),
                syntax.getRowsLoExprPos(),
                syntax.getRowsLoExprTimeUnit(),
                syntax.getRowsHi(),
                hiBoundKind,
                syntax.getRowsHiKind(),
                syntax.getRowsHiKindPos(),
                syntax.getRowsHiExprPos(),
                syntax.getRowsHiExprTimeUnit(),
                syntax.getExclusionKind(),
                syntax.getExclusionKindPos(),
                syntax.isIgnoreNulls(),
                syntax.getNullsDescPos(),
                syntax.isSubsampleKeepFlag()
        );
        if (executionContext.isLiveViewCompile()) {
            spec.ofCheckpointIdentity(
                    syntax.getResolvedWindowName() == null ? "" : Chars.toLowerCaseAscii(syntax.getResolvedWindowName()),
                    signature(syntax.getPartitionBy(), null),
                    signature(syntax.getOrderBy(), syntax.getOrderByDirection())
            );
        }
        return spec;
    }

    /**
     * Resolves the frame bounds of the window to their offsets, see {@link SqlUtil#normalizeWindowFrame}; each bound
     * must be a constant, non-negative integer, see {@link #constantBoundValue}. A frame end of Long.MAX_VALUE
     * FOLLOWING fails as any other number FOLLOWING at the frame's end does, rather than read as UNBOUNDED FOLLOWING.
     * The functions that keep the rows of a ROWS frame check its width when they bind, see
     * {@code AbstractWindowFunctionFactory.validateRowsBounds()}.
     */
    void normalizeWindowFrame(WindowExpression syntax, SqlExecutionContext executionContext) throws SqlException {
        if (supportsBatchExtendedFrames(executionContext)) {
            if (syntax.getFramingMode() == WindowExpression.FRAMING_RANGE) {
                // Defer typed RANGE offset binding until after ORDER BY binds in bindRangeFrameBounds().
                final long rowsLo = syntax.getRowsLoKind() == WindowExpression.PRECEDING && syntax.getRowsLoExpr() == null
                        ? Long.MIN_VALUE : 0;
                final long rowsHi = syntax.getRowsHiKind() == WindowExpression.FOLLOWING && syntax.getRowsHiExpr() == null
                        ? Long.MAX_VALUE : 0;
                syntax.setRowsLo(rowsLo);
                syntax.setRowsHi(rowsHi);
                return;
            }
            final long rowsLo = frameBoundValue(syntax.getRowsLoExpr(), executionContext);
            final long rowsHi = frameBoundValue(syntax.getRowsHiExpr(), executionContext);
            final boolean isLegacyFollowingRows = syntax.getFramingMode() == WindowExpression.FRAMING_ROWS
                    && syntax.getExclusionKind() == WindowExpression.EXCLUDE_NO_OTHERS
                    && syntax.getRowsLoKind() != WindowExpression.FOLLOWING
                    && syntax.getRowsHiExpr() != null
                    && syntax.getRowsHiKind() == WindowExpression.FOLLOWING;
            if (isLegacyFollowingRows && rowsHi == Long.MAX_VALUE) {
                WindowContextImpl.checkFollowingRowsBound(rowsHi, syntax.getRowsHiExprPos(), "end");
            }
            final boolean isLegacyRowsShape = syntax.getFramingMode() == WindowExpression.FRAMING_ROWS
                    && (syntax.getExclusionKind() == WindowExpression.EXCLUDE_NO_OTHERS
                    || syntax.getExclusionKind() == WindowExpression.EXCLUDE_CURRENT_ROW)
                    && syntax.getRowsLoKind() != WindowExpression.FOLLOWING
                    && (syntax.getRowsHiKind() != WindowExpression.FOLLOWING
                    || syntax.getExclusionKind() == WindowExpression.EXCLUDE_NO_OTHERS
                    && (syntax.getRowsHiExpr() != null || syntax.getRowsLoKind() == WindowExpression.PRECEDING && syntax.getRowsLoExpr() == null));
            if (isLegacyRowsShape) {
                SqlUtil.normalizeWindowFrame(syntax, rowsLo, rowsHi);
                return;
            }
            // Batch-extended ROWS or GROUPS: keep exact non-negative 64-bit offsets without aliasing
            // finite Long.MAX_VALUE PRECEDING onto Long.MIN_VALUE.
            final long normalizedLo = switch (syntax.getRowsLoKind()) {
                case WindowExpression.PRECEDING -> syntax.getRowsLoExpr() == null ? Long.MIN_VALUE : -rowsLo;
                case WindowExpression.FOLLOWING -> rowsLo;
                default -> 0;
            };
            final long normalizedHi = switch (syntax.getRowsHiKind()) {
                case WindowExpression.PRECEDING -> -rowsHi;
                case WindowExpression.FOLLOWING -> syntax.getRowsHiExpr() == null ? Long.MAX_VALUE : rowsHi;
                default -> 0;
            };
            syntax.setRowsLo(normalizedLo);
            syntax.setRowsHi(normalizedHi);
            return;
        }
        final long rowsLo = frameBoundValue(syntax.getRowsLoExpr(), executionContext);
        final long rowsHi = frameBoundValue(syntax.getRowsHiExpr(), executionContext);
        if (syntax.getRowsHiExpr() != null && syntax.getRowsHiKind() == WindowExpression.FOLLOWING && rowsHi == Long.MAX_VALUE) {
            if (syntax.getFramingMode() == WindowExpression.FRAMING_ROWS
                    && syntax.getExclusionKind() == WindowExpression.EXCLUDE_NO_OTHERS
                    && !executionContext.isLiveViewCompile()
                    && syntax.getRowsLoKind() != WindowExpression.FOLLOWING) {
                WindowContextImpl.checkFollowingRowsBound(rowsHi, syntax.getRowsHiExprPos(), "end");
            }
            throw WindowContextImpl.unsupportedFrameEnd(syntax.getRowsHiKindPos());
        }
        SqlUtil.normalizeWindowFrame(syntax, rowsLo, rowsHi);
    }

    /**
     * Binds RANGE frame bounds after the window's ORDER BY columns have bound against {@code inputSchema}.
     * Preserves Legacy designated-timestamp RANGE shapes verbatim while binding all newly supported Tier 1
     * and Tier 2 SQL:2011 peer-aware RANGE frames (all numeric, temporal, and decimal ORDER BY types).
     */
    void bindRangeFrameBounds(
            WindowExpression syntax,
            WindowSpec spec,
            OutputSchema inputSchema,
            boolean hasSourceDesignatedTimestamp,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (!supportsBatchExtendedFrames(executionContext) || syntax.getFramingMode() != WindowExpression.FRAMING_RANGE) {
            return;
        }
        final byte loKind = toLoBoundKind(syntax);
        final byte hiKind = toHiBoundKind(syntax);
        final boolean hasLoExpr = syntax.getRowsLoExpr() != null;
        final boolean hasHiExpr = syntax.getRowsHiExpr() != null;
        final boolean hasOffset = hasLoExpr || hasHiExpr;
        final int exclusionKind = spec.getExclusionKind();
        final int orderCount = spec.getOrderByColumnIds().size();
        final boolean isDesignatedTsOrder = orderCount == 1
                && inputSchema.getTimestampColumnId() >= 0
                && spec.getOrderByColumnIds().getQuick(0) == inputSchema.getTimestampColumnId()
                && !spec.hasNullPlacement();
        final boolean isUnorderedWithDesignatedTs = orderCount == 0
                && (inputSchema.getTimestampIndex() >= 0 || hasSourceDesignatedTimestamp);

        // 1. Existing Legacy-compatible RANGE shapes:
        //    - whole partition (UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING, EXCLUDE NO OTHERS)
        //    - default running / unordered partition frame (UNBOUNDED PRECEDING .. CURRENT ROW, EXCLUDE NO OTHERS)
        //    - unordered UNBOUNDED PRECEDING .. CURRENT ROW EXCLUDE CURRENT ROW
        //    - designated-timestamp RANGE with lo <= 0, hi <= 0, exclusion in {NO_OTHERS, CURRENT_ROW}
        final boolean isLegacyWhole = loKind == WindowSpec.BOUND_UNBOUNDED_PRECEDING
                && hiKind == WindowSpec.BOUND_UNBOUNDED_FOLLOWING
                && exclusionKind == WindowExpression.EXCLUDE_NO_OTHERS;
        final boolean isLegacyDefault = loKind == WindowSpec.BOUND_UNBOUNDED_PRECEDING
                && hiKind == WindowSpec.BOUND_CURRENT_ROW
                && (exclusionKind == WindowExpression.EXCLUDE_NO_OTHERS
                || orderCount == 0 && exclusionKind == WindowExpression.EXCLUDE_CURRENT_ROW);
        final boolean isLegacyDesignatedRange = (loKind == WindowSpec.BOUND_UNBOUNDED_PRECEDING
                || loKind == WindowSpec.BOUND_PRECEDING || loKind == WindowSpec.BOUND_CURRENT_ROW)
                && (hiKind == WindowSpec.BOUND_PRECEDING || hiKind == WindowSpec.BOUND_CURRENT_ROW)
                && (exclusionKind == WindowExpression.EXCLUDE_NO_OTHERS
                || exclusionKind == WindowExpression.EXCLUDE_CURRENT_ROW)
                && (isDesignatedTsOrder || !hasOffset && isUnorderedWithDesignatedTs);

        if (isLegacyWhole || isLegacyDefault || isLegacyDesignatedRange) {
            final long rowsLo = frameBoundValue(syntax.getRowsLoExpr(), executionContext);
            final long rowsHi = frameBoundValue(syntax.getRowsHiExpr(), executionContext);
            SqlUtil.normalizeWindowFrame(syntax, rowsLo, rowsHi);
            spec.setLegacyRangeBounds(syntax.getRowsLo(), toLoBoundKind(syntax), syntax.getRowsHi(), toHiBoundKind(syntax));
            return;
        }

        // 2. SQL:2011 peer-aware RANGE (all Tier 1 new bounds/exclusions and all Tier 2 generic ORDER BY types).
        final long placeholderLo = placeholderBoundValue(loKind);
        final long placeholderHi = placeholderBoundValue(hiKind);
        if (!hasOffset) {
            spec.setPeerRange(
                    loKind, hiKind, placeholderLo, placeholderHi, ColumnType.UNDEFINED,
                    0, 0, 0, 0,
                    0, 0, 0, 0
            );
            return;
        }

        assert orderCount == 1 : "RANGE with offset requires exactly one ORDER BY column";
        final int orderColId = spec.getOrderByColumnIds().getQuick(0);
        final int orderColIdx = inputSchema.getColumnIndexById(orderColId);
        final int orderType = inputSchema.getColumnType(orderColIdx);
        final int orderPos = spec.getOrderByPositions().getQuick(0);
        validateRangeOrderType(orderType, orderPos);

        rangeLoLimbs[0] = 0;
        rangeLoLimbs[1] = 0;
        rangeLoLimbs[2] = 0;
        rangeLoLimbs[3] = 0;
        rangeHiLimbs[0] = 0;
        rangeHiLimbs[1] = 0;
        rangeHiLimbs[2] = 0;
        rangeHiLimbs[3] = 0;

        if (hasLoExpr) {
            bindTypedRangeOffset(
                    syntax.getRowsLoExpr(),
                    syntax.getRowsLoExprPos(),
                    syntax.getRowsLoExprTimeUnit(),
                    loKind,
                    true,
                    orderType,
                    executionContext,
                    rangeLoLimbs
            );
        }
        if (hasHiExpr) {
            bindTypedRangeOffset(
                    syntax.getRowsHiExpr(),
                    syntax.getRowsHiExprPos(),
                    syntax.getRowsHiExprTimeUnit(),
                    hiKind,
                    false,
                    orderType,
                    executionContext,
                    rangeHiLimbs
            );
        }
        spec.setPeerRange(
                loKind, hiKind, placeholderLo, placeholderHi, orderType,
                rangeLoLimbs[0], rangeLoLimbs[1], rangeLoLimbs[2], rangeLoLimbs[3],
                rangeHiLimbs[0], rangeHiLimbs[1], rangeHiLimbs[2], rangeHiLimbs[3]
        );
    }

    private static long placeholderBoundValue(byte boundKind) {
        return switch (boundKind) {
            case WindowSpec.BOUND_UNBOUNDED_PRECEDING -> Long.MIN_VALUE;
            case WindowSpec.BOUND_PRECEDING -> -1L;
            case WindowSpec.BOUND_CURRENT_ROW -> 0L;
            case WindowSpec.BOUND_FOLLOWING -> 1L;
            case WindowSpec.BOUND_UNBOUNDED_FOLLOWING -> Long.MAX_VALUE;
            default -> throw new AssertionError("unexpected bound kind: " + boundKind);
        };
    }

    private static byte toHiBoundKind(WindowExpression syntax) {
        return switch (syntax.getRowsHiKind()) {
            case WindowExpression.PRECEDING -> WindowSpec.BOUND_PRECEDING;
            case WindowExpression.FOLLOWING ->
                    syntax.getRowsHiExpr() == null ? WindowSpec.BOUND_UNBOUNDED_FOLLOWING : WindowSpec.BOUND_FOLLOWING;
            default -> WindowSpec.BOUND_CURRENT_ROW;
        };
    }

    private static byte toLoBoundKind(WindowExpression syntax) {
        return switch (syntax.getRowsLoKind()) {
            case WindowExpression.PRECEDING -> syntax.getRowsLoExpr() == null || syntax.getRowsLo() == Long.MIN_VALUE
                    ? WindowSpec.BOUND_UNBOUNDED_PRECEDING
                    : WindowSpec.BOUND_PRECEDING;
            case WindowExpression.FOLLOWING -> WindowSpec.BOUND_FOLLOWING;
            default -> WindowSpec.BOUND_CURRENT_ROW;
        };
    }

    private static void validateRangeOrderType(int orderType, int orderPos) throws SqlException {
        switch (ColumnType.tagOf(orderType)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG,
                 ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> {
            }
            default ->
                    throw SqlException.$(orderPos, "RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type: ")
                            .put(ColumnType.nameOf(orderType));
        }
    }

    private void bindTypedRangeOffset(
            ExpressionNode expr,
            int exprPos,
            char timeUnit,
            byte boundKind,
            boolean isLower,
            int orderType,
            SqlExecutionContext executionContext,
            long[] outLimbs
    ) throws SqlException {
        final int orderTag = ColumnType.tagOf(orderType);
        if (timeUnit != 0 && orderTag != ColumnType.TIMESTAMP && orderTag != ColumnType.DATE) {
            throw SqlException.$(exprPos, "time unit is not supported for numeric RANGE ORDER BY type: ")
                    .put(ColumnType.nameOf(orderType));
        }
        final BoundExpression bound = ctx.functionBinder.bindStandalone(expr, executionContext);
        if ((bound.getFunctionFlags() & BoundExpression.CONSTANT) == 0 || !(bound instanceof ConstantExpression constant)) {
            throw SqlException.$(exprPos, "constant expression expected");
        }
        final int constType = constant.getDataType();
        final int constTag = ColumnType.tagOf(constType);
        // Check NaN / +/-Infinity explicitly before constant.isNull(), which collapses all non-finite floats.
        if (constTag == ColumnType.DOUBLE) {
            final double d = constant.getDoubleValue();
            if (Double.isNaN(d)) {
                throw SqlException.$(exprPos, "RANGE frame offset cannot be NaN");
            }
            if (Double.isInfinite(d)) {
                if (d < 0.0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                throw SqlException.$(exprPos, "RANGE frame offset must be finite");
            }
        } else if (constTag == ColumnType.FLOAT) {
            final float f = constant.getFloatValue();
            if (Float.isNaN(f)) {
                throw SqlException.$(exprPos, "RANGE frame offset cannot be NaN");
            }
            if (Float.isInfinite(f)) {
                if (f < 0.0f) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                throw SqlException.$(exprPos, "RANGE frame offset must be finite");
            }
        } else if (constant.isNull()) {
            throw SqlException.$(exprPos, "RANGE frame offset cannot be NULL");
        }

        switch (orderTag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG ->
                    outLimbs[0] = readNonNegativeIntegralOffset(constant, exprPos, orderType);
            case ColumnType.FLOAT, ColumnType.DOUBLE -> {
                final double d = readNonNegativeDoubleOffset(constant, exprPos, orderType);
                outLimbs[0] = Double.doubleToRawLongBits(d == 0.0 ? 0.0 : d);
            }
            case ColumnType.DATE, ColumnType.TIMESTAMP ->
                    outLimbs[0] = readNonNegativeTemporalOffset(constant, exprPos, timeUnit, boundKind, isLower, orderType);
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 ->
                    readNonNegativeDecimalOffset(constant, exprPos, boundKind, isLower, orderType, outLimbs);
            default -> throw new AssertionError("unexpected RANGE order type: " + ColumnType.nameOf(orderType));
        }
    }

    private static long readNonNegativeIntegralOffset(ConstantExpression constant, int exprPos, int orderType) throws SqlException {
        final int constType = constant.getDataType();
        final long value = switch (ColumnType.tagOf(constType)) {
            case ColumnType.BYTE -> constant.getByteValue();
            case ColumnType.SHORT -> constant.getShortValue();
            case ColumnType.INT -> constant.getIntValue();
            case ColumnType.LONG -> constant.getLongValue();
            default -> throw SqlException.$(exprPos, "integer offset expected for RANGE frame [orderType=")
                    .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
        };
        if (value < 0) {
            throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
        }
        return value;
    }

    private static long readNonNegativeTemporalLiteral(ConstantExpression constant, int exprPos, int orderType) throws SqlException {
        final int constType = constant.getDataType();
        final long value;
        try {
            value = switch (ColumnType.tagOf(constType)) {
                case ColumnType.BYTE -> constant.getByteValue();
                case ColumnType.SHORT -> constant.getShortValue();
                case ColumnType.INT -> constant.getIntValue();
                case ColumnType.LONG -> constant.getLongValue();
                case ColumnType.CHAR -> {
                    final long digit = constant.getCharValue() - '0';
                    if (digit < 0 || digit > 9) {
                        throw SqlException.$(exprPos, "integer offset expected for RANGE frame [orderType=")
                                .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
                    }
                    yield digit;
                }
                case ColumnType.STRING, ColumnType.VARCHAR -> constant.getLong();
                default -> throw SqlException.$(exprPos, "integer offset expected for RANGE frame [orderType=")
                        .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
            };
        } catch (UnsupportedOperationException | ImplicitCastException e) {
            throw SqlException.$(exprPos, "integer offset expected for RANGE frame [orderType=")
                    .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
        }
        if (value == Numbers.LONG_NULL) {
            throw SqlException.$(exprPos, "integer offset expected for RANGE frame [orderType=")
                    .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
        }
        if (value < 0) {
            throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
        }
        return value;
    }

    private static double readNonNegativeDoubleOffset(ConstantExpression constant, int exprPos, int orderType) throws SqlException {
        final int constType = constant.getDataType();
        final double value = switch (ColumnType.tagOf(constType)) {
            case ColumnType.BYTE -> constant.getByteValue();
            case ColumnType.SHORT -> constant.getShortValue();
            case ColumnType.INT -> constant.getIntValue();
            case ColumnType.LONG -> constant.getLongValue();
            case ColumnType.FLOAT -> constant.getFloatValue();
            case ColumnType.DOUBLE -> constant.getDoubleValue();
            default -> throw SqlException.$(exprPos, "numeric offset expected for RANGE frame [orderType=")
                    .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
        };
        if (value < 0.0) {
            throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
        }
        return value;
    }

    private static long readNonNegativeTemporalOffset(
            ConstantExpression constant,
            int exprPos,
            char timeUnit,
            byte boundKind,
            boolean isLower,
            int orderType
    ) throws SqlException {
        final long val = timeUnit != 0
                ? readNonNegativeTemporalLiteral(constant, exprPos, orderType)
                : readNonNegativeIntegralOffset(constant, exprPos, orderType);
        if (timeUnit == 0) {
            return val;
        }
        final int orderTag = ColumnType.tagOf(orderType);
        if (orderTag == ColumnType.DATE) {
            if (timeUnit == WindowExpression.TIME_UNIT_MICROSECOND || timeUnit == WindowExpression.TIME_UNIT_NANOSECOND) {
                throw SqlException.$(exprPos, "sub-millisecond time unit is not supported for DATE RANGE frame [unit=")
                        .put(WindowExpression.timeUnitName(timeUnit)).put(']');
            }
            final long multiplier = switch (timeUnit) {
                case WindowExpression.TIME_UNIT_MILLISECOND -> 1L;
                case WindowExpression.TIME_UNIT_SECOND -> Dates.SECOND_MILLIS;
                case WindowExpression.TIME_UNIT_MINUTE -> Dates.MINUTE_MILLIS;
                case WindowExpression.TIME_UNIT_HOUR -> Dates.HOUR_MILLIS;
                case WindowExpression.TIME_UNIT_DAY -> Dates.DAY_MILLIS;
                default -> throw SqlException.$(exprPos, "unsupported time unit for DATE RANGE frame [unit=")
                        .put(WindowExpression.timeUnitName(timeUnit)).put(']');
            };
            final long maxVal = Long.MAX_VALUE / multiplier;
            if (val > maxVal) {
                throw SqlException.$(exprPos, "RANGE frame ").put(isLower ? "start" : "end")
                        .put(" is out of range for DATE [width=").put(val)
                        .put(' ').put(WindowExpression.timeUnitName(timeUnit))
                        .put(", max=").put(maxVal).put(' ').put(WindowExpression.timeUnitName(timeUnit)).put(']');
            }
            return val * multiplier;
        }
        // TIMESTAMP_MICRO or TIMESTAMP_NANO
        if (orderType == ColumnType.TIMESTAMP_MICRO && timeUnit == WindowExpression.TIME_UNIT_NANOSECOND) {
            final boolean isInclusiveInward = (isLower && boundKind == WindowSpec.BOUND_PRECEDING)
                    || (!isLower && boundKind == WindowSpec.BOUND_FOLLOWING);
            if (isInclusiveInward) {
                return val / 1_000L;
            }
            return val == 0 ? 0 : (val - 1) / 1_000L + 1;
        }
        final boolean isNano = ColumnType.isTimestampNano(orderType);
        final long multiplier = switch (timeUnit) {
            case WindowExpression.TIME_UNIT_NANOSECOND -> 1L;
            case WindowExpression.TIME_UNIT_MICROSECOND -> isNano ? Nanos.MICRO_NANOS : 1L;
            case WindowExpression.TIME_UNIT_MILLISECOND -> isNano ? Nanos.MILLI_NANOS : Micros.MILLI_MICROS;
            case WindowExpression.TIME_UNIT_SECOND -> isNano ? Nanos.SECOND_NANOS : Micros.SECOND_MICROS;
            case WindowExpression.TIME_UNIT_MINUTE -> isNano ? Nanos.MINUTE_NANOS : Micros.MINUTE_MICROS;
            case WindowExpression.TIME_UNIT_HOUR -> isNano ? Nanos.HOUR_NANOS : Micros.HOUR_MICROS;
            case WindowExpression.TIME_UNIT_DAY -> isNano ? Nanos.DAY_NANOS : Micros.DAY_MICROS;
            default -> throw SqlException.$(exprPos, "unsupported time unit for RANGE frame [unit=")
                    .put(WindowExpression.timeUnitName(timeUnit)).put(']');
        };
        final long maxVal = Long.MAX_VALUE / multiplier;
        if (val > maxVal) {
            throw SqlException.$(exprPos, "RANGE frame ").put(isLower ? "start" : "end")
                    .put(" is out of range for ").put(ColumnType.nameOf(orderType))
                    .put(" [width=").put(val).put(' ').put(WindowExpression.timeUnitName(timeUnit))
                    .put(", max=").put(maxVal).put(' ').put(WindowExpression.timeUnitName(timeUnit)).put(']');
        }
        return val * multiplier;
    }

    private void readNonNegativeDecimalOffset(
            ConstantExpression constant,
            int exprPos,
            byte boundKind,
            boolean isLower,
            int orderType,
            long[] outLimbs
    ) throws SqlException {
        final int constType = constant.getDataType();
        final int constTag = ColumnType.tagOf(constType);
        switch (constTag) {
            case ColumnType.BYTE -> {
                final byte v = constant.getByteValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, 0);
            }
            case ColumnType.SHORT -> {
                final short v = constant.getShortValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, 0);
            }
            case ColumnType.INT -> {
                final int v = constant.getIntValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, 0);
            }
            case ColumnType.LONG -> {
                final long v = constant.getLongValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, 0);
            }
            case ColumnType.DECIMAL8 -> {
                final byte v = (byte) constant.getLongValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, ColumnType.getDecimalScale(constType));
            }
            case ColumnType.DECIMAL16 -> {
                final short v = (short) constant.getLongValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, ColumnType.getDecimalScale(constType));
            }
            case ColumnType.DECIMAL32 -> {
                final int v = (int) constant.getLongValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, ColumnType.getDecimalScale(constType));
            }
            case ColumnType.DECIMAL64 -> {
                final long v = constant.getLongValue();
                if (v < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.ofLong(v, ColumnType.getDecimalScale(constType));
            }
            case ColumnType.DECIMAL128 -> {
                final long hi = constant.getDecimalLh();
                final long lo = constant.getLongValue();
                if (hi < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.of(0L, 0L, hi, lo, ColumnType.getDecimalScale(constType));
            }
            case ColumnType.DECIMAL256 -> {
                final long hh = constant.getDecimalHh();
                if (hh < 0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                rangeDecimal.of(hh, constant.getDecimalHl(), constant.getDecimalLh(), constant.getLongValue(), ColumnType.getDecimalScale(constType));
            }
            case ColumnType.DOUBLE -> {
                final double d = constant.getDoubleValue();
                if (d < 0.0) {
                    throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
                }
                final CharSequence literal = constant.getLiteralText();
                if (literal == null) {
                    throw SqlException.$(exprPos, "decimal or integer offset expected for RANGE frame [orderType=")
                            .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
                }
                parseDoubleLiteralToDecimalLimbs(literal, exprPos, boundKind, isLower, orderType, outLimbs);
                return;
            }
            default -> throw SqlException.$(exprPos, "decimal or integer offset expected for RANGE frame [orderType=")
                    .put(ColumnType.nameOf(orderType)).put(", offsetType=").put(ColumnType.nameOf(constType)).put(']');
        }

        final int colScale = ColumnType.getDecimalScale(orderType);
        final int offScale = rangeDecimal.getScale();
        long l0 = rangeDecimal.getLl();
        long l1 = rangeDecimal.getLh();
        long l2 = rangeDecimal.getHl();
        long l3 = rangeDecimal.getHh();
        boolean isOverflowed = false;

        if ((l0 | l1 | l2 | l3) != 0) {
            if (offScale > colScale) {
                final boolean isInclusiveInward = (isLower && boundKind == WindowSpec.BOUND_PRECEDING)
                        || (!isLower && boundKind == WindowSpec.BOUND_FOLLOWING);
                rangeDecimal.round(colScale, isInclusiveInward ? RoundingMode.FLOOR : RoundingMode.CEILING);
                l0 = rangeDecimal.getLl();
                l1 = rangeDecimal.getLh();
                l2 = rangeDecimal.getHl();
                l3 = rangeDecimal.getHh();
            } else if (offScale < colScale) {
                for (int step = 0, steps = colScale - offScale; step < steps; step++) {
                    if ((l3 >>> 61) != 0) {
                        isOverflowed = true;
                        break;
                    }
                    final long a0 = l0 << 3;
                    final long a1 = (l1 << 3) | (l0 >>> 61);
                    final long a2 = (l2 << 3) | (l1 >>> 61);
                    final long a3 = (l3 << 3) | (l2 >>> 61);
                    final long b0 = l0 << 1;
                    final long b1 = (l1 << 1) | (l0 >>> 63);
                    final long b2 = (l2 << 1) | (l1 >>> 63);
                    final long b3 = (l3 << 1) | (l2 >>> 63);
                    final long s0 = a0 + b0;
                    final long c0 = Long.compareUnsigned(s0, a0) < 0 ? 1L : 0L;
                    final long t1 = a1 + b1;
                    final long c1a = Long.compareUnsigned(t1, a1) < 0 ? 1L : 0L;
                    final long s1 = t1 + c0;
                    final long c1 = c1a + (Long.compareUnsigned(s1, t1) < 0 ? 1L : 0L);
                    final long t2 = a2 + b2;
                    final long c2a = Long.compareUnsigned(t2, a2) < 0 ? 1L : 0L;
                    final long s2 = t2 + c1;
                    final long c2 = c2a + (Long.compareUnsigned(s2, t2) < 0 ? 1L : 0L);
                    final long t3 = a3 + b3;
                    final long c3a = Long.compareUnsigned(t3, a3) < 0 ? 1L : 0L;
                    final long s3 = t3 + c2;
                    final long c3 = c3a + (Long.compareUnsigned(s3, t3) < 0 ? 1L : 0L);
                    if (c3 != 0) {
                        isOverflowed = true;
                        break;
                    }
                    l0 = s0;
                    l1 = s1;
                    l2 = s2;
                    l3 = s3;
                }
            }
        }

        clampDecimalLimbs(orderType, l0, l1, l2, l3, isOverflowed, outLimbs);
    }

    private static void clampDecimalLimbs(
            int orderType,
            long l0,
            long l1,
            long l2,
            long l3,
            boolean isOverflowed,
            long[] outLimbs
    ) {
        switch (ColumnType.tagOf(orderType)) {
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 -> {
                if (isOverflowed || l3 != 0 || l2 != 0 || l1 != 0 || l0 < 0) {
                    l0 = Long.MAX_VALUE;
                    l1 = 0;
                    l2 = 0;
                    l3 = 0;
                }
            }
            case ColumnType.DECIMAL128 -> {
                if (isOverflowed || l3 != 0 || l2 != 0) {
                    l0 = -1L;
                    l1 = -1L;
                    l2 = 0;
                    l3 = 0;
                }
            }
            case ColumnType.DECIMAL256 -> {
                if (isOverflowed) {
                    l0 = -1L;
                    l1 = -1L;
                    l2 = -1L;
                    l3 = -1L;
                }
            }
            default -> throw new AssertionError("unexpected DECIMAL order type: " + ColumnType.nameOf(orderType));
        }
        outLimbs[0] = l0;
        outLimbs[1] = l1;
        outLimbs[2] = l2;
        outLimbs[3] = l3;
    }

    /**
     * Parses a numeric DOUBLE literal (supporting underscore separators and arbitrary scientific exponents,
     * including subnormals such as 1e-325 and huge values such as 1e80) directly into a 256-bit unsigned
     * magnitude scaled to {@code orderType}'s decimal scale with exact directional FLOOR / CEILING rounding.
     */
    private void parseDoubleLiteralToDecimalLimbs(
            CharSequence literal,
            int exprPos,
            byte boundKind,
            boolean isLower,
            int orderType,
            long[] outLimbs
    ) throws SqlException {
        decimalLiteralSink.clear();
        for (int i = 0, n = literal.length(); i < n; i++) {
            final char c = literal.charAt(i);
            if (c != '_' && c != ' ') {
                decimalLiteralSink.put(c);
            }
        }
        int lo = 0;
        int hi = decimalLiteralSink.length();
        if (hi > 0) {
            final char last = (char) (decimalLiteralSink.charAt(hi - 1) | 32);
            if (last == 'd' || last == 'f' || last == 'm') {
                hi--;
            }
        }
        if (lo >= hi) {
            throw SqlException.$(exprPos, "invalid decimal offset for RANGE frame: ").put(literal);
        }

        boolean isNegative = false;
        final char first = decimalLiteralSink.charAt(lo);
        if (first == '-') {
            isNegative = true;
            lo++;
        } else if (first == '+') {
            lo++;
        }

        int mantissaEnd = hi;
        long exponent = 0;
        for (int i = lo; i < hi; i++) {
            final char c = decimalLiteralSink.charAt(i);
            if (c == 'e' || c == 'E') {
                mantissaEnd = i;
                int expPos = i + 1;
                if (expPos >= hi) {
                    throw SqlException.$(exprPos, "invalid decimal offset for RANGE frame: ").put(literal);
                }
                boolean isExpNeg = false;
                final char expSign = decimalLiteralSink.charAt(expPos);
                if (expSign == '-') {
                    isExpNeg = true;
                    expPos++;
                } else if (expSign == '+') {
                    expPos++;
                }
                if (expPos >= hi) {
                    throw SqlException.$(exprPos, "invalid decimal offset for RANGE frame: ").put(literal);
                }
                long mag = 0;
                for (int j = expPos; j < hi; j++) {
                    final char dc = decimalLiteralSink.charAt(j);
                    if (dc < '0' || dc > '9') {
                        throw SqlException.$(exprPos, "invalid decimal offset for RANGE frame: ").put(literal);
                    }
                    if (mag < 1_000_000L) {
                        mag = mag * 10 + (dc - '0');
                    }
                }
                exponent = isExpNeg ? -mag : mag;
                break;
            }
        }

        int dotPos = -1;
        int digitCount = 0;
        int firstNonZeroDigit = -1;
        int lastNonZeroDigit = -1;
        int intDigits = 0;
        for (int i = lo; i < mantissaEnd; i++) {
            final char c = decimalLiteralSink.charAt(i);
            if (c == '.') {
                if (dotPos >= 0) {
                    throw SqlException.$(exprPos, "invalid decimal offset for RANGE frame: ").put(literal);
                }
                dotPos = i;
            } else if (c >= '0' && c <= '9') {
                if (dotPos < 0) {
                    intDigits++;
                }
                if (c != '0') {
                    if (firstNonZeroDigit < 0) {
                        firstNonZeroDigit = digitCount;
                    }
                    lastNonZeroDigit = digitCount;
                }
                digitCount++;
            } else {
                throw SqlException.$(exprPos, "invalid decimal offset for RANGE frame: ").put(literal);
            }
        }
        if (digitCount == 0) {
            throw SqlException.$(exprPos, "invalid decimal offset for RANGE frame: ").put(literal);
        }

        // Exact mathematical zero (0, 0.0, -0.0, 0e-500, etc.)
        if (firstNonZeroDigit < 0) {
            outLimbs[0] = 0;
            outLimbs[1] = 0;
            outLimbs[2] = 0;
            outLimbs[3] = 0;
            return;
        }
        if (isNegative) {
            throw SqlException.$(exprPos, "non-negative RANGE frame offset expected");
        }

        final int colScale = ColumnType.getDecimalScale(orderType);
        final boolean isInclusiveInward = (isLower && boundKind == WindowSpec.BOUND_PRECEDING)
                || (!isLower && boundKind == WindowSpec.BOUND_FOLLOWING);
        // Power of 10 of digit k (0-indexed across mantissa digits) is (intDigits - 1 - k) + exponent.
        final long topPow10 = (intDigits - 1L - firstNonZeroDigit) + exponent;
        final long botPow10 = (intDigits - 1L - lastNonZeroDigit) + exponent;

        if (topPow10 < -colScale) {
            // Strictly in (0, 10^-colScale): FLOOR -> 0, CEILING -> 1 ulp.
            outLimbs[0] = isInclusiveInward ? 0L : 1L;
            outLimbs[1] = 0L;
            outLimbs[2] = 0L;
            outLimbs[3] = 0L;
            return;
        }
        if (topPow10 > 77L - colScale) {
            // Scaled magnitude >= 10^78 > U256::MAX: saturate cleanly to column width max.
            clampDecimalLimbs(orderType, 0, 0, 0, 0, true, outLimbs);
            return;
        }

        // Accumulate integer-scaled 256-bit unsigned magnitude for all places >= -colScale.
        long l0 = 0;
        long l1 = 0;
        long l2 = 0;
        long l3 = 0;
        boolean isOverflowed = false;
        int curDigitIndex = 0;
        int curCharIdx = lo;
        while (curDigitIndex < firstNonZeroDigit) {
            if (decimalLiteralSink.charAt(curCharIdx) != '.') {
                curDigitIndex++;
            }
            curCharIdx++;
        }

        for (long place = topPow10; place >= -colScale; place--) {
            int digit = 0;
            while (curCharIdx < mantissaEnd && decimalLiteralSink.charAt(curCharIdx) == '.') {
                curCharIdx++;
            }
            if (curCharIdx < mantissaEnd) {
                digit = decimalLiteralSink.charAt(curCharIdx) - '0';
                curCharIdx++;
            }
            if ((l3 >>> 61) != 0) {
                isOverflowed = true;
                break;
            }
            final long a0 = l0 << 3;
            final long a1 = (l1 << 3) | (l0 >>> 61);
            final long a2 = (l2 << 3) | (l1 >>> 61);
            final long a3 = (l3 << 3) | (l2 >>> 61);
            final long b0 = l0 << 1;
            final long b1 = (l1 << 1) | (l0 >>> 63);
            final long b2 = (l2 << 1) | (l1 >>> 63);
            final long b3 = (l3 << 1) | (l2 >>> 63);
            final long m0 = a0 + b0;
            final long c0a = Long.compareUnsigned(m0, a0) < 0 ? 1L : 0L;
            final long s0 = m0 + digit;
            final long c0 = c0a + (Long.compareUnsigned(s0, m0) < 0 ? 1L : 0L);
            final long t1 = a1 + b1;
            final long c1a = Long.compareUnsigned(t1, a1) < 0 ? 1L : 0L;
            final long s1 = t1 + c0;
            final long c1 = c1a + (Long.compareUnsigned(s1, t1) < 0 ? 1L : 0L);
            final long t2 = a2 + b2;
            final long c2a = Long.compareUnsigned(t2, a2) < 0 ? 1L : 0L;
            final long s2 = t2 + c1;
            final long c2 = c2a + (Long.compareUnsigned(s2, t2) < 0 ? 1L : 0L);
            final long t3 = a3 + b3;
            final long c3a = Long.compareUnsigned(t3, a3) < 0 ? 1L : 0L;
            final long s3 = t3 + c2;
            final long c3 = c3a + (Long.compareUnsigned(s3, t3) < 0 ? 1L : 0L);
            if (c3 != 0) {
                isOverflowed = true;
                break;
            }
            l0 = s0;
            l1 = s1;
            l2 = s2;
            l3 = s3;
        }

        // Apply CEILING bump when non-zero digits exist below -colScale.
        if (!isOverflowed && !isInclusiveInward && botPow10 < -colScale) {
            final long n0 = l0 + 1L;
            final long c0 = n0 == 0 ? 1L : 0L;
            final long n1 = l1 + c0;
            final long c1 = c0 != 0 && n1 == 0 ? 1L : 0L;
            final long n2 = l2 + c1;
            final long c2 = c1 != 0 && n2 == 0 ? 1L : 0L;
            final long n3 = l3 + c2;
            if (c2 != 0 && n3 == 0) {
                isOverflowed = true;
            } else {
                l0 = n0;
                l1 = n1;
                l2 = n2;
                l3 = n3;
            }
        }
        clampDecimalLimbs(orderType, l0, l1, l2, l3, isOverflowed, outLimbs);
    }

    /**
     * The window a window call evaluates: its named and inherited windows resolved, its specification
     * validated and its frame normalised.
     */
    WindowExpression resolveWindowSyntax(WindowExpression syntax, QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        if (windowInheritancePositions.size() > 0) {
            windowInheritancePositions.clear();
        }
        final WindowExpression resolved = resolveWindow(syntax, model);
        if (!supportsBatchExtendedFrames(executionContext)) {
            final IntList orderDirs = resolved.getOrderByDirection();
            final IntList nullsPositions = resolved.getOrderByNullsPos();
            for (int k = 0, n = orderDirs.size(); k < n; k++) {
                if (OrderDirection.hasNullOrder(orderDirs.getQuick(k))) {
                    final int pos = k < nullsPositions.size() && nullsPositions.getQuick(k) > 0
                            ? nullsPositions.getQuick(k)
                            : resolved.getOrderBy().getQuick(k).position;
                    throw SqlException.$(pos, "'rows', 'range', 'groups', 'cumulative' or ')' expected");
                }
            }
        }
        if (resolved.getFramingMode() == WindowExpression.FRAMING_GROUPS && resolved.getOrderBy().size() == 0) {
            throw SqlException.$(resolved.getFrameModePos(), "GROUPS mode requires an ORDER BY clause");
        }
        if (resolved.getFramingMode() == WindowExpression.FRAMING_RANGE && resolved.getOrderBy().size() != 1 && resolved.hasOffset()) {
            throw SqlException.$(resolved.getFrameModePos(), "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column");
        }
        validateWindowSpec(resolved.getPartitionBy(), "window function is not allowed in PARTITION BY clause");
        validateWindowSpec(resolved.getOrderBy(), "window function is not allowed in ORDER BY clause of window specification");
        normalizeWindowFrame(resolved, executionContext);
        return resolved;
    }

    /**
     * Rejects an expression that is not itself an aggregate call but holds an aggregate over a window function.
     */
    void validateAggregateOverWindow(ExpressionNode expression) throws SqlException {
        if (!ctx.isAggregate(expression)) {
            final int position = findAggregateOverWindowPosition(expression);
            if (position >= 0) {
                throw SqlException.$(position, "Aggregate over window function cannot be combined with other terms. Use a sub-query.");
            }
        }
    }

    void validateNamedWindows(QueryModel model) throws SqlException {
        final ObjList<CharSequence> names = model.getNamedWindows().keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            windowInheritancePositions.clear();
            resolveWindow(model.getNamedWindows().get(names.getQuick(i)), model);
        }
    }

    /**
     * Rejects, at the CREATE of a live view, a named window of the block that no window call reads, see
     * {@link LiveViewWindowRules#validateUnreadWindow}, once every anchored one answered to the rules on its definition,
     * see {@link LiveViewWindowRules#validateUnreadAnchor}. Its ORDER BY binds over the input of the window and reads
     * the SELECT aliases, as the ORDER BY of a window a call reads does, see {@link #unreadWindowOrderColumnId}; its
     * PARTITION BY and ANCHOR do not bind, since nothing reads them.
     *
     * @param hasWindowCalls whether the block has window calls, which {@link #bindWindows} bound
     */
    void validateUnreadLiveViewWindows(
            QueryModel model,
            QueryModel source,
            OutputSchema input,
            boolean hasWindowCalls,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final LowerCaseCharSequenceObjHashMap<WindowExpression> windows = model.getNamedWindows();
        final ObjList<CharSequence> names = windows.keys();
        final int secondAnchorPosition = LiveViewWindowRules.secondAnchorPosition(windows);
        unreadWindowSpecs.clear();
        unreadWindowSyntaxes.clear();
        for (int i = 0, n = names.size(); i < n; i++) {
            final CharSequence name = names.getQuick(i);
            if (hasWindowCalls && isWindowRead(name)) {
                unreadWindowSpecs.add(null);
                unreadWindowSyntaxes.add(null);
                continue;
            }
            final WindowExpression syntax = resolveWindowSyntax(windows.get(name), model, executionContext);
            final WindowSpec spec = newSpec(syntax, executionContext);
            if (windows.get(name).getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE) {
                LiveViewWindowRules.validateUnreadAnchor(syntax, spec, secondAnchorPosition);
            }
            unreadWindowSpecs.add(spec);
            unreadWindowSyntaxes.add(syntax);
        }
        final OutputSchema scope = ctx.windowBindingScope(input);
        clearSelectAliasIndexes();
        try {
            for (int i = 0, n = names.size(); i < n; i++) {
                final WindowSpec spec = unreadWindowSpecs.getQuick(i);
                if (spec == null) {
                    continue;
                }
                final WindowExpression syntax = unreadWindowSyntaxes.getQuick(i);
                for (int k = 0, m = syntax.getOrderBy().size(); k < m; k++) {
                    final ExpressionNode order = syntax.getOrderBy().getQuick(k);
                    final int id = order.type == ExpressionNode.LITERAL
                            ? unreadWindowOrderColumnId(order, model, source, scope, executionContext)
                            : -1;
                    spec.addOrderBy(id, SqlBinder.sortDirection(syntax.getOrderByDirection().getQuick(k)),
                            id < 0 ? order.token : input.getColumnName(input.getColumnIndexById(id)), order.position);
                }
                LiveViewWindowRules.validateUnreadWindow(names.getQuick(i), syntax, spec, model.getModelPosition(), input);
            }
        } finally {
            clearSelectAliasIndexes();
        }
    }

    /**
     * Rejects window functions an aggregating block cannot evaluate.
     */
    void validateWindowAggregation(QueryModel model, QueryModel source) throws SqlException {
        int windowPosition = -1;
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final int position = validateWindowAggregation(ctx.selectAst(model, i));
            if (windowPosition < 0) {
                windowPosition = position;
            }
        }
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final int position = validateWindowAggregation(source.getOrderBy().getQuick(i));
            if (windowPosition < 0) {
                windowPosition = position;
            }
        }
        if (windowPosition >= 0) {
            throw windowInAggregation(windowPosition);
        }
    }

    void validateWindowClauses(QueryModel model) throws SqlException {
        validateWindowClause(model.getWhereClause(), "WHERE");
        validateWindowClause(model.getJoinCriteria(), "JOIN ON");
        validateWindowClause(model.getHavingClause(), "HAVING");
    }

    void validateWindowOrder(QueryModel model, QueryModel source) throws SqlException {
        for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
            final ExpressionNode expression = source.getOrderBy().getQuick(i);
            if (expression.type != ExpressionNode.FUNCTION
                    || expression.windowExpression == null && !ctx.functionFactoryCache.isPureWindowFunction(expression.token)) {
                continue;
            }
            boolean isSelected = false;
            for (int k = 0, count = model.getColumns().size(); k < count; k++) {
                if (ExpressionNode.compareNodesExact(expression, ctx.selectAst(model, k))) {
                    isSelected = true;
                    break;
                }
            }
            if (!isSelected) {
                if (ctx.functionFactoryCache.isGroupBy(expression.token)) {
                    throw windowInAggregation(expression.position);
                }
                throw SqlException.emptyWindowContext(expression.position);
            }
        }
    }

    /**
     * Whether a search for the position of a window call, a call with an OVER clause, also matches a call of a
     * function only windows compute, and whether it skips the arguments of aggregate calls.
     */
    private enum WindowSearch {
        UNAGGREGATED_WINDOW_CALLS(false, true),
        UNAGGREGATED_WINDOW_FUNCTIONS(true, true),
        WINDOW_CALLS(false, false),
        WINDOW_FUNCTIONS(true, false);

        private final boolean isAggregateSkipped;
        private final boolean isPureWindowFunctionMatched;

        WindowSearch(boolean isPureWindowFunctionMatched, boolean isAggregateSkipped) {
            this.isPureWindowFunctionMatched = isPureWindowFunctionMatched;
            this.isAggregateSkipped = isAggregateSkipped;
        }
    }

    /**
     * Where an expression whose SELECT aliases {@link #rewriteWindowAliases} rewrites sits.
     */
    private enum AliasContext {
        /**
         * A SELECT or ORDER BY expression, outside the arguments of a window call.
         */
        SELECT_ITEM,
        /**
         * An argument of a window call, which reads the input of the window.
         */
        WINDOW_ARGUMENT,
        /**
         * A PARTITION BY, ORDER BY or ANCHOR item of a window, which no window function computes.
         */
        WINDOW_SPEC_ITEM
    }
}
