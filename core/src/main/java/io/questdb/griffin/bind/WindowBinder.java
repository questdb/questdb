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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.bind.BindContext.*;

final class WindowBinder implements Mutable {
    private static final int MAX_WINDOW_NESTING_DEPTH = 8;

    private final BindContext ctx;
    private final NonDeterministicCalls nonDeterministicCalls = new NonDeterministicCalls();
    private final StringSink signatureExpressionSink = new StringSink();
    private final StringSink signatureSink = new StringSink();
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
        nonDeterministicCalls.clear();
        signatureExpressionSink.clear();
        signatureSink.clear();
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
        ExpressionNode orderViolation = null;
        for (int k = 0, count = syntax.getOrderBy().size(); k < count; k++) {
            final ExpressionNode order = replaceWindowReferences(syntax.getOrderBy().getQuick(k));
            if (order.type != ExpressionNode.LITERAL) {
                if (orderViolation == null) {
                    orderViolation = order;
                }
                spec.addOrderBy(-1, SqlBinder.sortDirection(syntax.getOrderByDirection().getQuick(k)), order.token, order.position);
                continue;
            }
            final BoundExpression bound = ctx.functionBinder.bind(order, windowInputScope(), sourceAlias(source), executionContext);
            // Only an outer column of a LATERAL body is not an input column of the window.
            final int id = bound instanceof ColumnExpression column ? column.getColumnId()
                    : appendWindowInputExpression(bound, "__window_order", order.position);
            final OutputSchema input = window.input.getOutput();
            spec.addOrderBy(id, SqlBinder.sortDirection(syntax.getOrderByDirection().getQuick(k)),
                    input.getColumnName(input.getColumnIndexById(id)), order.position);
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
    private void deriveWindowOutputs(LogicalPlan bottom, WindowPlan window, int timestampId) {
        if (window.getChild() != bottom) {
            deriveWindowOutputs(bottom, (WindowPlan) window.getChild(), timestampId);
        }
        window.deriveOutput(ctx.tmpScope);
        window.getOutput().setTimestampColumnId(timestampId);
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
                    return hasAggregateOrGrouping(ctx.selectAst(model, i), model, i);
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
        try {
            final int colCount = model.getColumns().size();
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
                }
                if (!result.isNonDefaultFrame()) {
                    result.setFramingMode(base.getFramingMode());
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
                && spec.getOrderByColumnIds().getQuick(0) == input.getTimestampColumnId();
        final int direction = isTimestampOrdered
                ? spec.getOrderByDirections().getQuick(0) == SortDirection.ASCENDING ? RecordCursorFactory.SCAN_DIRECTION_FORWARD : RecordCursorFactory.SCAN_DIRECTION_BACKWARD
                : RecordCursorFactory.SCAN_DIRECTION_OTHER;
        final int timestampIndex = input.getTimestampIndex();
        FunctionInstantiator.configureWindowContext(executionContext, spec, null, null, keyTypes, direction, timestampIndex,
                timestampIndex < 0 ? ColumnType.UNDEFINED : input.getColumnType(timestampIndex));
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
        final WindowSpec spec = ctx.planNodes.windowSpecs.next().ofFrame(
                syntax.getResolvedWindowName(),
                syntax.getFramingMode(),
                syntax.getRowsLo(),
                syntax.getRowsLoKind(),
                syntax.getRowsLoKindPos(),
                syntax.getRowsLoExprPos(),
                syntax.getRowsLoExprTimeUnit(),
                syntax.getRowsHi(),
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
     * The window a window call evaluates: its named and inherited windows resolved, its specification
     * validated and its frame normalised.
     */
    WindowExpression resolveWindowSyntax(WindowExpression syntax, QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        if (windowInheritancePositions.size() > 0) {
            windowInheritancePositions.clear();
        }
        final WindowExpression resolved = resolveWindow(syntax, model);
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
