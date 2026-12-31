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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;

import static io.questdb.griffin.bind.BindContext.getColumnIndexQuiet;
import static io.questdb.griffin.bind.BindContext.sourceAlias;

/**
 * Binds an UPDATE: the target table scan, the FROM join and the WHERE filter through the shared
 * {@link SqlBinder} steps, then the SET assignments as a {@link ProjectPlan} whose columns carry the
 * target column names and types.
 */
final class UpdateBinder implements Mutable {
    private final SqlBinder binder;
    private final BindContext ctx;
    private final OrderBinder orderBinder;
    private final UpdateTarget target;
    private final WindowBinder windowBinder;
    private ScanPlan targetScan;

    UpdateBinder(BindContext ctx, SqlBinder binder, WindowBinder windowBinder, OrderBinder orderBinder, UpdateTarget target) {
        this.ctx = ctx;
        this.binder = binder;
        this.windowBinder = windowBinder;
        this.orderBinder = orderBinder;
        this.target = target;
    }

    @Override
    public void clear() {
        target.clear();
        targetScan = null;
    }

    private static boolean isAssignable(int type, int targetType) {
        return type == targetType
                || type == ColumnType.IPv4 && (targetType == ColumnType.STRING || targetType == ColumnType.VARCHAR)
                || targetType == ColumnType.IPv4 && (type == ColumnType.STRING || type == ColumnType.VARCHAR)
                || ColumnType.isTimestamp(targetType) && ColumnType.isConvertibleFrom(type, targetType)
                || ColumnType.isSymbolOrString(targetType) && ColumnType.isConvertibleFrom(type, ColumnType.STRING)
                || targetType == ColumnType.VARCHAR && ColumnType.isConvertibleFrom(type, ColumnType.VARCHAR);
    }

    private static boolean isStaticSymbol(BoundExpression expression, int convertedType, OutputSchema input) {
        if (!ColumnType.isSymbol(convertedType) || !ColumnType.isSymbol(expression.getDataType())) {
            return false;
        }
        if (expression instanceof ColumnExpression column) {
            final int index = input.getColumnIndexById(column.getColumnId());
            return index >= 0 && input.isSymbolTableStatic(index);
        }
        if (expression instanceof OuterColumnExpression outer) {
            return outer.isSymbolTableStatic();
        }
        return expression instanceof FunctionExpression call && call.isSymbolTableStatic();
    }

    private SqlException aggregateException(QueryModel model) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode value = ctx.selectAst(model, i);
            if (value.type == ExpressionNode.FUNCTION && ctx.functionFactoryCache.isGroupBy(value.token)) {
                return SqlException.$(value.position, "Unsupported function in SET clause");
            }
        }
        return SqlException.$(model.getModelPosition(), "Unsupported SQL complexity for the UPDATE statement");
    }

    /**
     * Binds one SET assignment as a select column named after the target column; a plain source column of another
     * type binds again as a value, for the conversion.
     */
    private void bindAssignment(QueryModel model, int columnIndex, ProjectPlan project, OutputSchema output, QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        final QueryColumn column = model.getColumns().getQuick(columnIndex);
        final ExpressionNode ast = ctx.selectAst(model, columnIndex);
        final CharSequence name = ctx.selectName(model, columnIndex);
        final OutputSchema targetOutput = targetScan.getOutput();
        final int targetIndex = getColumnIndexQuiet(targetOutput, name);
        final int targetType = targetIndex < 0 ? ColumnType.UNDEFINED : targetOutput.getColumnType(targetIndex);
        final int index = binder.bindSelectColumn(project, output, output, source, column, name, ctx.selectAlias(model, columnIndex), ast, -1, -1, null, null,
                targetIndex < 0 ? name : targetOutput.getColumnName(targetIndex), targetType, executionContext);
        if (index >= 0 && targetIndex >= 0 && targetType != output.getColumnType(index)) {
            project.getExpressions().setQuick(project.getExpressions().size() - 1,
                    ctx.functionBinder.bind(ast, output, sourceAlias(source), executionContext));
        }
    }

    private void prepareAssignments(QueryModel model, ProjectPlan project, SqlExecutionContext executionContext) throws SqlException {
        final IntList targetTypes = project.getUpdateTargetTypes();
        final OutputSchema output = project.getOutput();
        final OutputSchema targetOutput = targetScan.getOutput();
        final ObjList<QueryColumn> targets = model.getColumns();
        final ObjList<CharSequence> targetNames = target.getColumnNames();
        targetNames.clear();
        boolean hasConversions = false;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final CharSequence target = output.getColumnName(i);
            final int targetPosition = i < targets.size() ? targets.getQuick(i).getAliasPosition() : 0;
            final int targetIndex = getColumnIndexQuiet(targetOutput, target);
            if (targetIndex < 0) {
                throw SqlException.invalidColumn(targetPosition, target);
            }
            if (targetIndex == targetOutput.getTimestampIndex()) {
                throw SqlException.$(targetPosition, "Designated timestamp column cannot be updated");
            }
            targetNames.add(targetOutput.getColumnName(targetIndex));
            final int targetType = targetOutput.getColumnType(targetIndex);
            targetTypes.add(targetType);
            final BoundExpression expression = project.getExpressions().getQuick(i);
            if (targetType >= 0 && expression.getDataType() != targetType) {
                final OutputSchema input = project.getChild().getOutput();
                final int convertedType = ctx.functionInstantiator.resolveUpdateAssignmentType(expression, targetType, executionContext);
                output.setColumnType(i, LogicalPlans.updateColumnType(convertedType, targetType));
                output.setSymbolTableStatic(i, isStaticSymbol(expression, convertedType, input));
                hasConversions = true;
            }
        }
        if (!hasConversions) {
            targetTypes.clear();
            return;
        }
        for (int i = 0, n = targetTypes.size(); i < n; i++) {
            final int type = output.getColumnType(i);
            final int targetType = targetTypes.getQuick(i);
            if (!isAssignable(type, targetType)) {
                throw SqlException.inconvertibleTypes(targets.getQuick(i).getAst().position, type, "", targetType, output.getColumnName(i));
            }
        }
    }

    private SqlException windowException(QueryModel model) {
        final ObjList<QueryColumn> columns = model.getColumns();
        boolean isGrouped = false;
        for (int i = 0, n = columns.size(); i < n && !isGrouped; i++) {
            final ExpressionNode expression = columns.getQuick(i).getAst();
            isGrouped = ctx.hasAggregate(expression)
                    || expression.windowExpression != null && ctx.functionFactoryCache.isGroupBy(expression.token);
        }
        if (isGrouped) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                final ExpressionNode expression = columns.getQuick(i).getAst();
                final int position = windowBinder.findUnaggregatedWindowPosition(expression);
                if (position >= 0) {
                    return WindowBinder.windowInAggregation(position);
                }
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode expression = columns.getQuick(i).getAst();
            if (expression.windowExpression != null) {
                return SqlException.emptyWindowContext(expression.position);
            }
        }
        return aggregateException(model);
    }

    /**
     * Binds the select model of an UPDATE, whose nested model is the target table with the FROM join and
     * WHERE clause, into the projection of the assigned values.
     */
    LogicalPlan bind(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final QueryModel source = model.getNestedModel();
        binder.validateBlockWindows(model, source);
        final ExpressionNode where = binder.copyWhereClause(source);
        final LogicalPlan sourcePlan = binder.bindBlockSource(model, source, where, executionContext);
        final OutputSchema output = sourcePlan.getOutput();
        scope.resetAliases();
        scope.projectionAliasIndexes.clear();
        final LogicalPlan input = binder.bindWhere(where, null, sourcePlan, null, source, executionContext);
        windowBinder.validateWindowOrder(model, source);
        if (windowBinder.hasWindows(model, source)) {
            throw windowException(model);
        }
        if (!windowBinder.isAggregationFree(model, source)) {
            windowBinder.validateWindowAggregation(model, source);
        }
        if (ctx.hasAggregation(model, source)) {
            throw aggregateException(model);
        }
        final ProjectPlan project = ctx.planNodes.projects.next().of(input, model.getModelPosition());
        scope.sourceProjectionIndexes.setAll(output.getColumnCount(), -1);
        binder.clearCursorColumns();
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            bindAssignment(model, i, project, output, source, executionContext);
        }
        prepareAssignments(model, project, executionContext);
        return orderBinder.designateTimestamp(project);
    }

    /**
     * Binds the UPDATE target table, opened for write, and records its identity and columns. Each source of write
     * metadata lists only the live columns, in the order of the table's reader: the reader metadata for a non-WAL table
     * and for the compilation WAL apply runs, and the pooled sequencer metadata for the client-side compilation of a
     * WAL table, whose scan reads no rows. The scan's table indexes are therefore the positions its frame factories
     * read and authorize.
     */
    ScanPlan bindTarget(QueryModel source, ExpressionNode tableName, TableToken token, SqlExecutionContext executionContext) throws SqlException {
        if (token.isView()) {
            throw SqlException.cannotModify(tableName.position, token);
        }
        try (TableRecordMetadata metadata = executionContext.getMetadataForWrite(token)) {
            final boolean isSequenced = !executionContext.isWalApplication() && executionContext.getCairoEngine().isWalTable(metadata.getTableToken());
            target.of(tableName.token, tableName.position, metadata.getTableToken(), metadata.getTableId(), metadata.getMetadataVersion(), isSequenced);
            final ScanPlan scan = binder.bindScan(source, tableName, metadata.getTableToken(), metadata.getMetadataVersion(), executionContext);
            binder.bindScanColumns(scan, metadata);
            if (!isSequenced) {
                ctx.planTables.acquire(metadata.getTableToken(), metadata.getMetadataVersion(), tableName.position, executionContext)
                        .markReadByPlan();
            }
            targetScan = scan;
            return scan;
        } catch (CairoException e) {
            if (e.isOutOfMemory()
                    || e.isTableDoesNotExist()
                    || e.isTableDropped()
                    || e.isInterruption()
                    || e.isCancellation()
                    || e.isAuthorizationError()) {
                throw e;
            }
            throw SqlException.position(tableName.position).put(e);
        }
    }

    /**
     * True while the binder binds an UPDATE the WAL sequences, see {@link UpdateTarget#isSequenced()}.
     */
    boolean isSequenced() {
        return target.isSequenced();
    }
}
