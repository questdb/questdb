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

package io.questdb.griffin;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ProjectableRecordCursorFactory;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.bind.FunctionBinder;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.catalogue.AllTablesFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowDateStyleCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowDefaultTransactionReadOnlyCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowMaxIdentifierLengthCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowParametersCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowSearchPathCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowServerVersionCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowServerVersionNumCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowStandardConformingStringsCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowTimeZoneFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowTransactionIsolationLevelCursorFactory;
import io.questdb.griffin.engine.join.RecordAsAFieldRecordCursorFactory;
import io.questdb.griffin.engine.table.ShowColumnsRecordCursorFactory;
import io.questdb.griffin.engine.table.ShowPartitionsRecordCursorFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Prepares the sources of the rows of table functions and SHOW statements, and hands each to code generation. This
 * owns the instantiated cursor function of each bound source until code generation takes it or clears the statement.
 */
public final class TableFunctionSources implements Closeable, Mutable {
    private final ObjList<FunctionExpression> calls = new ObjList<>();
    private final OutputSchema emptySchema = new OutputSchema();
    private final ObjList<ExpressionNode> expressions = new ObjList<>();
    private final FunctionInstantiator instantiator;
    private final PlanNodePools planNodes;
    private final ObjList<FunctionSourcePlan> prepared = new ObjList<>();
    private final FunctionResolver resolver;
    private final ResourceScope resources = new ResourceScope();
    // the copies of the calls of a restored plan's sources, which the compiler parses
    private final ObjectPool<ExpressionNode> restoredNodes = new ObjectPool<>(ExpressionNode.FACTORY, 16);
    private final ObjList<QueryModel> showModels = new ObjList<>();
    private final IntList slots = new IntList();
    private final ObjList<SqlExecutionContext.TableFunctionView> views = new ObjList<>();
    private SqlParserCallback callback;
    private Path path;

    public TableFunctionSources(
            FunctionResolver resolver,
            FunctionInstantiator instantiator,
            PlanNodePools planNodes
    ) {
        this.resolver = resolver;
        this.instantiator = instantiator;
        this.planNodes = planNodes;
    }

    public FunctionSourcePlan bind(ExpressionNode expression, FunctionBinder binder, SqlExecutionContext executionContext) throws SqlException {
        final int slot = resources.reserve();
        final FunctionSourcePlan plan = reserveSource(expression.position, slot, executionContext);
        final int index = prepared.size() - 1;
        final RecordCursorFactory factory = bindCall(plan, index, slot, expression, null, binder, executionContext);
        try {
            describe(plan, factory, executionContext);
            plan.setProjectable(factory instanceof ProjectableRecordCursorFactory);
            return plan;
        } catch (Throwable th) {
            closeSlot(slot, th);
            throw th;
        }
    }

    /**
     * Binds a SELECT-list cursor call as one RECORD column that carries each row of the call. The call resolves names
     * over {@code selectInput}, the columns of the input of the SELECT, see {@link FunctionBinder#bindTableFunction}.
     */
    public FunctionSourcePlan bindRecord(
            ExpressionNode expression,
            CharSequence name,
            OutputSchema selectInput,
            FunctionBinder binder,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int slot = resources.reserve();
        final FunctionSourcePlan plan = reserveSource(expression.position, slot, executionContext);
        final int index = prepared.size() - 1;
        final RecordCursorFactory factory = bindCall(plan, index, slot, expression, selectInput, binder, executionContext);
        try {
            final RecordMetadata metadata = CursorBatchSource.metadataOf(factory, executionContext);
            describeSource(plan, factory);
            final OutputSchema record = plan.getRecordSchema();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                record.addColumnFrom(metadata, i, i);
            }
            plan.getOutput().add(planNodes.nextColumnId(), name, ColumnType.RECORD, record, true);
            plan.getSourceColumnIndexes().add(0);
            plan.setRecordName(name);
            return plan;
        } catch (Throwable th) {
            closeSlot(slot, th);
            throw th;
        }
    }

    public FunctionSourcePlan bindShow(QueryModel model, SqlExecutionContext executionContext, SqlParserCallback callback) throws SqlException {
        final int slot = resources.reserve();
        final FunctionSourcePlan plan = reserveSource(model.getModelPosition(), slot, executionContext);
        showModels.extendAndSet(prepared.size() - 1, model);
        this.callback = callback;
        final CharSequence statement = objectDisclosingStatement(model.getShowKind());
        if (statement != null) {
            // the callback adds what its own factory for the statement requires
            final int requirements = SqlExecutionRequirements.DISCLOSES_OBJECTS | callback.getShowExecutionRequirements(model);
            resolver.addStatementRequirements(model.getModelPosition(), statement, requirements, executionContext);
            if ((requirements & SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT) != 0) {
                plan.setAdministrativeFact(RequirementFact.administrative(statement,
                        resolver.getRequirementPosition(model.getModelPosition()), true));
            }
        }
        // the slot owns the function from here on, and closePrepared() or clear() frees it on any failure
        resources.own(slot, new CursorFunction(createShowFactory(model, executionContext, callback, path())));
        resolver.markCursorFunctionInstantiated();
        try {
            describe(plan, resources.function(slot).getRecordCursorFactory(), executionContext);
            return plan;
        } catch (Throwable th) {
            closeSlot(slot, th);
            throw th;
        }
    }

    @Nullable Templates capture(ObjList<QueryModel> models, ObjList<QueryModel> capturedModels) {
        return prepared.size() > 0 ? new Templates(this, models, capturedModels) : null;
    }

    void restore(@Nullable Templates templates, SqlParserCallback parserCallback) {
        assert prepared.size() == 0;
        if (templates == null) {
            return;
        }
        prepared.addAll(templates.plans);
        calls.addAll(templates.calls);
        for (int i = 0, n = templates.expressions.size(); i < n; i++) {
            expressions.add(ExpressionNode.deepClone(restoredNodes, templates.expressions.getQuick(i)));
        }
        showModels.addAll(templates.shows);
        views.addAll(templates.views);
        callback = parserCallback;
        for (int i = 0, n = prepared.size(); i < n; i++) {
            slots.add(resources.reserve());
        }
    }

    static final class Templates {
        final ObjList<ExpressionNode> expressions = new ObjList<>();
        private final ObjList<FunctionExpression> calls;
        private final ObjList<FunctionSourcePlan> plans;
        private final ObjList<QueryModel> shows = new ObjList<>();
        private final ObjList<SqlExecutionContext.TableFunctionView> views;

        Templates(TableFunctionSources sources, ObjList<QueryModel> models, ObjList<QueryModel> capturedModels) {
            plans = new ObjList<>(sources.prepared);
            calls = new ObjList<>(sources.calls);
            views = new ObjList<>(sources.views);
            final ObjectPool<ExpressionNode> nodes = new ObjectPool<>(ExpressionNode.FACTORY, 4);
            for (int i = 0, n = plans.size(); i < n; i++) {
                final ExpressionNode expression = ExpressionNode.deepClone(nodes, sources.expressions.getQuick(i));
                ownExpression(expression, models, capturedModels);
                expressions.add(expression);
                final QueryModel show = i < sources.showModels.size() ? sources.showModels.getQuick(i) : null;
                if (show != null) {
                    final QueryModel copy = QueryModel.FACTORY.newInstance();
                    copy.setShowKind(show.getShowKind());
                    copy.setShowCreateDatabaseInclude(show.getShowCreateDatabaseInclude());
                    final ExpressionNode table = ExpressionNode.deepClone(nodes, show.getTableNameExpr());
                    ownExpression(table, models, capturedModels);
                    copy.setTableNameExpr(table);
                    shows.extendAndSet(i, copy);
                }
            }
        }

        private static void ownExpression(ExpressionNode node, ObjList<QueryModel> models, ObjList<QueryModel> capturedModels) {
            if (node != null) {
                node.token = Chars.toString(node.token);
                if (node.queryModel != null) {
                    final int index = models.indexOf(node.queryModel);
                    if (index < 0) {
                        throw new IllegalStateException("unprepared subquery in table function");
                    }
                    node.queryModel = capturedModels.getQuick(index);
                }
                ownExpression(node.lhs, models, capturedModels);
                ownExpression(node.rhs, models, capturedModels);
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    ownExpression(node.args.getQuick(i), models, capturedModels);
                }
            }
        }
    }

    @Override
    public void clear() {
        prepared.clear();
        calls.clear();
        expressions.clear();
        restoredNodes.clear();
        views.clear();
        showModels.clear();
        callback = null;
        slots.clear();
        resources.clear();
    }

    @Override
    public void close() {
        final Throwable failure = Misc.clearBestEffort(null, this);
        final Path ownedPath = path;
        path = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, ownedPath));
    }

    public Throwable closePrepared(Throwable primary) {
        return resources.closeOwned(primary);
    }

    /**
     * Copies a prepared source without its output, which the caller fills. Code generation builds the copy from the
     * same bound call or SHOW statement as the source.
     */
    public FunctionSourcePlan copy(FunctionSourcePlan plan) {
        final int index = prepared.indexOf(plan);
        if (index < 0) {
            throw new IllegalStateException("table-function source was not prepared");
        }
        final FunctionSourcePlan copy = planNodes.functionSources.next().of(plan.getPosition());
        copy.getRecordSchema().copyFrom(plan.getRecordSchema());
        copy.getSourceColumnIndexes().addAll(plan.getSourceColumnIndexes());
        copy.setExternalDataSource(plan.hasExternalDataSource());
        copy.setDeterministic(plan.isDeterministic());
        copy.setStableAcrossRewinds(plan.isStableAcrossRewinds());
        copy.setProjectable(plan.isProjectable());
        copy.copyPhysicalProperties(plan);
        copy.setRecordName(plan.getRecordName());
        copy.setBindingAlias(plan.getBindingAlias());
        copy.setQbName(plan.getQbName());
        copy.setNonDeterministicFact(plan.getNonDeterministicFact());
        copy.setAdministrativeFact(plan.getAdministrativeFact());
        prepared.add(copy);
        calls.add(calls.getQuick(index));
        expressions.add(expressions.getQuick(index));
        views.add(views.getQuick(index));
        final QueryModel show = showModel(index);
        if (show != null) {
            showModels.extendAndSet(prepared.size() - 1, show);
        }
        slots.add(-1);
        return copy;
    }

    void visitSources(Consumer<RecordCursorFactory> visitor) {
        for (int i = 0; i < slots.size(); i++) {
            final Function function = resources.function(slots.getQuick(i));
            if (function != null) {
                visitor.accept(function.getRecordCursorFactory());
            }
        }
    }

    /**
     * The call a source was prepared from, as written, or null for the source of a statement such as SHOW.
     */
    public @Nullable ExpressionNode getExpression(FunctionSourcePlan plan) {
        final int index = prepared.indexOf(plan);
        assert index >= 0 : "table-function source was not prepared";
        return expressions.getQuick(index);
    }

    /**
     * Returns the bound cursor-function call of {@code plan}, or null for a SHOW statement or unknown source.
     */
    public @Nullable FunctionExpression getCall(FunctionSourcePlan plan) {
        final int index = prepared.indexOf(plan);
        return index < 0 ? null : calls.getQuick(index);
    }

    /**
     * Whether the two sources read the same rows: they stem from the same call, of stable arguments, that reads one
     * state of its data each time it runs, and for the same view or none. A file may change between two reads of a
     * statement, which one read of it cannot see.
     */
    public boolean isSameSource(FunctionSourcePlan plan, FunctionSourcePlan other) {
        final int index = prepared.indexOf(plan);
        final int otherIndex = prepared.indexOf(other);
        final FunctionExpression call = calls.getQuick(index);
        final FunctionExpression otherCall = calls.getQuick(otherIndex);
        return call != null && otherCall != null && LogicalPlans.isSameCall(call, otherCall) && !call.isVolatile()
                && (plan.isDeterministic() || plan.hasExternalDataSource() && plan.isStableAcrossRewinds())
                && Objects.equals(views.getQuick(index), views.getQuick(otherIndex));
    }

    public boolean isShow(FunctionSourcePlan plan) {
        final int index = prepared.indexOf(plan);
        return index >= 0 && showModel(index) != null;
    }

    public RecordCursorFactory takeFactory(FunctionSourcePlan plan, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory factory = takeSourceFactory(plan, executionContext);
        if (plan.getRecordName() == null) {
            return factory;
        }
        try {
            return new RecordAsAFieldRecordCursorFactory(factory, plan.getRecordName());
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
    }

    private static void describeSource(FunctionSourcePlan plan, RecordCursorFactory factory) {
        plan.setExternalDataSource(factory.usesExternalDataSource());
        plan.setDeterministic(!factory.isNonDeterministic());
        plan.setStableAcrossRewinds(factory.isStableAcrossRewinds());
        plan.setEmpty(factory.isEmpty());
        plan.setRandomAccess(factory.recordCursorSupportsRandomAccess());
        plan.setPageFrameSupported(factory.supportsPageFrameCursor());
        plan.setScanOrder(PhysicalProperties.ScanDirection.of(factory.getScanDirection()), factory.getOrderedColumnIndex());
    }

    private static TableToken existingShowTable(QueryModel model, SqlExecutionContext executionContext, Path path) throws SqlException {
        final TableToken tableToken = executionContext.getTableTokenIfExists(model.getTableNameExpr().token);
        if (executionContext.getTableStatus(path, tableToken) != TableUtils.TABLE_EXISTS
                || !executionContext.isTableFunctionVisibleAtCompile(tableToken, executionContext.getTableFunctionView())) {
            throw SqlException.tableDoesNotExist(model.getTableNameExpr().position, model.getTableNameExpr().token);
        }
        return tableToken;
    }

    private static boolean hasBoundColumnType(OutputSchema output, int column, RecordMetadata metadata, int sourceColumn) {
        final int type = output.getColumnType(column);
        if (type != metadata.getColumnType(sourceColumn)) {
            return false;
        }
        if (ColumnType.tagOf(type) == ColumnType.RECORD) {
            final OutputSchema fields = output.getMetadata(column);
            final RecordMetadata actual = metadata.getMetadata(sourceColumn);
            if (fields == null || actual == null) {
                return fields == null && actual == null;
            }
            if (fields.getColumnCount() != actual.getColumnCount()) {
                return false;
            }
            for (int i = 0, n = fields.getColumnCount(); i < n; i++) {
                if (!Chars.equalsIgnoreCase(fields.getColumnName(i), actual.getColumnName(i)) || !hasBoundColumnType(fields, i, actual, i)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether a factory created again from the call of a bound source still returns the columns binding read: a call
     * that reads external data, such as a file, can return other columns by the time the plan is generated.
     */
    private static boolean hasBoundColumnTypes(FunctionSourcePlan plan, RecordMetadata metadata) {
        if (plan.getRecordName() != null) {
            final OutputSchema record = plan.getRecordSchema();
            if (record.getColumnCount() != metadata.getColumnCount()) {
                return false;
            }
            for (int i = 0, n = record.getColumnCount(); i < n; i++) {
                if (!hasBoundColumnType(record, i, metadata, i)) {
                    return false;
                }
            }
            return true;
        }
        final IntList sourceIndexes = plan.getSourceColumnIndexes();
        final OutputSchema output = plan.getOutput();
        for (int i = 0, n = sourceIndexes.size(); i < n; i++) {
            final int sourceIndex = sourceIndexes.getQuick(i);
            if (sourceIndex >= metadata.getColumnCount() || !hasBoundColumnType(output, i, metadata, sourceIndex)) {
                return false;
            }
        }
        return true;
    }

    // The SHOW statements that list objects or read their metadata, like the functions that declare
    // SqlExecutionRequirements.DISCLOSES_OBJECTS do. Returns null for one that lists no objects.
    private static @Nullable String objectDisclosingStatement(int showKind) {
        return switch (showKind) {
            case QueryModel.SHOW_TABLES -> "SHOW TABLES";
            case QueryModel.SHOW_COLUMNS -> "SHOW COLUMNS";
            case QueryModel.SHOW_PARTITIONS -> "SHOW PARTITIONS";
            case QueryModel.SHOW_CREATE_TABLE -> "SHOW CREATE TABLE";
            case QueryModel.SHOW_CREATE_VIEW -> "SHOW CREATE VIEW";
            case QueryModel.SHOW_CREATE_MAT_VIEW -> "SHOW CREATE MATERIALIZED VIEW";
            case QueryModel.SHOW_CREATE_LIVE_VIEW -> "SHOW CREATE LIVE VIEW";
            case QueryModel.SHOW_CREATE_DATABASE -> "SHOW CREATE DATABASE";
            default -> null;
        };
    }

    /**
     * Binds and instantiates the cursor call of the source, stores ownership in {@code slot}, and records on the source
     * the first call or SHOW statement binding admitted that needs the Enterprise security context of the caller, and
     * the first non-deterministic function it created for a context that refuses them: in the call, its arguments, a
     * sub-query among them, which binds through the same resolver, and a table function or SHOW statement in that
     * sub-query.
     */
    private RecordCursorFactory bindCall(
            FunctionSourcePlan plan,
            int index,
            int slot,
            ExpressionNode expression,
            @Nullable OutputSchema selectInput,
            FunctionBinder binder,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final SqlExecutionRequirements requirements = resolver.getExecutionRequirements();
        final int deferredCount = requirements.getDeferredCount();
        final int capture = resolver.beginRequirementCapture();
        final Function function;
        try {
            final BoundExpression call = binder.bindTableFunction(expression, selectInput, executionContext);
            if (!(call instanceof FunctionExpression cursorCall) || !ColumnType.isCursor(call.getDataType())) {
                throw SqlException.$(expression.position, "function must return CURSOR");
            }
            calls.setQuick(index, cursorCall);
            expressions.setQuick(index, expression);
            function = instantiator.instantiate(cursorCall, emptySchema, executionContext);
            resources.own(slot, function);
            requirements.markSources(deferredCount);
            final RecordCursorFactory factory = function.getRecordCursorFactory();
            RequirementFact nonDeterministicFact = resolver.getCapturedNonDeterministicFact(capture);
            if (nonDeterministicFact == null
                    && !executionContext.allowNonDeterministicFunctions()
                    && factory.usesExternalDataSource()) {
                nonDeterministicFact = RequirementFact.nonDeterministic(cursorCall.getName(), cursorCall.getPosition());
            }
            plan.setNonDeterministicFact(nonDeterministicFact);
            plan.setAdministrativeFact(resolver.getCapturedAdministrativeFact(capture));
            return factory;
        } finally {
            resolver.endRequirementCapture(capture);
        }
    }

    private void closeSlot(int slot, Throwable primary) {
        if (slot >= 0 && resources.isOwned(slot)) {
            Misc.free(resources.detach(slot), primary);
        }
    }

    private RecordCursorFactory createCallFactory(FunctionSourcePlan plan, FunctionExpression call, SqlExecutionContext executionContext)
            throws SqlException {
        final Function function = instantiator.instantiate(call, emptySchema, executionContext);
        try {
            if (!hasBoundColumnTypes(plan, function.getRecordCursorFactory().getMetadata())) {
                throw TableReferenceOutOfDateException.of(call.getOverload().getName());
            }
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
        return function.getRecordCursorFactory();
    }

    private void describe(FunctionSourcePlan plan, RecordCursorFactory factory, SqlExecutionContext executionContext) {
        final RecordMetadata metadata = CursorBatchSource.metadataOf(factory, executionContext);
        final OutputSchema output = plan.getOutput();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.tagOf(metadata.getColumnType(i)) == ColumnType.RECORD && metadata.getMetadata(i) == null) {
                throw new IllegalStateException("table function returned a RECORD column");
            }
            output.addColumnFrom(metadata, i, planNodes.nextColumnId());
            plan.getSourceColumnIndexes().add(i);
        }
        output.setTimestampIndex(metadata.getTimestampIndex());
        describeSource(plan, factory);
    }

    private Path path() {
        if (path == null) {
            path = new Path(255, MemoryTag.NATIVE_SQL_COMPILER);
        }
        return path;
    }

    /**
     * Reserves a prepared source, with the slot that owns the factory of a SHOW statement, or -1 for a cursor call,
     * which the binding of the call records.
     */
    private FunctionSourcePlan reserveSource(int position, int slot, SqlExecutionContext executionContext) {
        final FunctionSourcePlan plan = planNodes.functionSources.next().of(position);
        prepared.add(plan);
        calls.add(null);
        expressions.add(null);
        views.add(executionContext.getTableFunctionView());
        slots.add(slot);
        return plan;
    }

    private @Nullable QueryModel showModel(int index) {
        return index < showModels.size() ? showModels.getQuick(index) : null;
    }

    /**
     * The factory of the source {@code plan}, which code generation borrows as it plans the source, to read the columns
     * the source delivers, whether it serves page frames and how EXPLAIN shows it. The source keeps the factory, the one
     * binding created or, once a build took that, a new one from the source's call, until the next build of the source
     * takes it, see {@link #takeSourceFactory}, or the statement's preparations close: the plan's first execution
     * builds over the factory the call was typed with instead of creating another.
     */
    public RecordCursorFactory peekSourceFactory(FunctionSourcePlan plan, SqlExecutionContext executionContext) throws SqlException {
        final int index = prepared.indexOf(plan);
        if (index < 0) {
            throw new IllegalStateException("table-function source was not prepared");
        }
        final int slot = slots.getQuick(index);
        if (slot >= 0 && resources.isOwned(slot)) {
            return resources.function(slot).getRecordCursorFactory();
        }
        final int kept = resources.reserve();
        final RecordCursorFactory factory = takeSourceFactory(plan, executionContext);
        // the slot owns the factory from here on, and closePrepared() or clear() frees it on any failure
        resources.own(kept, new CursorFunction(factory));
        slots.setQuick(index, kept);
        return factory;
    }

    public RecordCursorFactory takeSourceFactory(FunctionSourcePlan plan, SqlExecutionContext executionContext) throws SqlException {
        final int index = prepared.indexOf(plan);
        if (index < 0) {
            throw new IllegalStateException("table-function source was not prepared");
        }
        if (executionContext.isViewMetadataSubquery()) {
            // Binding admitted the source in a sub-query nested in a view's PIVOT IN subquery, which runs only the
            // sources its generated plan takes, as master's SqlOptimiser.checkDeferredViewMetadataRequirements()
            // rejects only those (cd8749a10a); see FunctionBinder.bindSubquery(). Reject it before its cursor opens.
            SqlExecutionRequirements.checkViewMetadataSubquery(plan.getAdministrativeFact());
        }
        final int slot = slots.getQuick(index);
        if (slot >= 0 && resources.isOwned(slot)) {
            final Function function = (Function) resources.detach(slot);
            return function.getRecordCursorFactory();
        }
        final SqlExecutionContext.TableFunctionView previousView = executionContext.getTableFunctionView();
        executionContext.setTableFunctionView(views.getQuick(index));
        try {
            final QueryModel show = showModel(index);
            return show != null ? createShowFactory(show, executionContext, callback, path())
                    : createCallFactory(plan, calls.getQuick(index), executionContext);
        } finally {
            executionContext.setTableFunctionView(previousView);
        }
    }

    static RecordCursorFactory createShowFactory(
            QueryModel model,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            Path path
    ) throws SqlException {
        return switch (model.getShowKind()) {
            case QueryModel.SHOW_TABLES ->
                    new AllTablesFunctionFactory.AllTablesCursorFactory(executionContext.getCairoEngine().getConfiguration());
            case QueryModel.SHOW_COLUMNS -> new ShowColumnsRecordCursorFactory(
                    existingShowTable(model, executionContext, path), model.getTableNameExpr().position, executionContext.getTableFunctionView());
            case QueryModel.SHOW_PARTITIONS -> {
                final TableToken tableToken = existingShowTable(model, executionContext, path);
                final int timestampType;
                try (TableMetadata metadata = executionContext.getCairoEngine().getTableMetadata(tableToken)) {
                    timestampType = metadata.getTimestampType();
                }
                yield new ShowPartitionsRecordCursorFactory(tableToken, timestampType, model.getTableNameExpr().position,
                        executionContext.getTableFunctionView());
            }
            case QueryModel.SHOW_TRANSACTION, QueryModel.SHOW_TRANSACTION_ISOLATION_LEVEL ->
                    new ShowTransactionIsolationLevelCursorFactory();
            case QueryModel.SHOW_DEFAULT_TRANSACTION_READ_ONLY -> new ShowDefaultTransactionReadOnlyCursorFactory();
            case QueryModel.SHOW_MAX_IDENTIFIER_LENGTH -> new ShowMaxIdentifierLengthCursorFactory();
            case QueryModel.SHOW_STANDARD_CONFORMING_STRINGS -> new ShowStandardConformingStringsCursorFactory();
            case QueryModel.SHOW_SEARCH_PATH -> new ShowSearchPathCursorFactory();
            case QueryModel.SHOW_DATE_STYLE -> new ShowDateStyleCursorFactory();
            case QueryModel.SHOW_TIME_ZONE -> new ShowTimeZoneFactory();
            case QueryModel.SHOW_PARAMETERS -> new ShowParametersCursorFactory();
            case QueryModel.SHOW_SERVER_VERSION -> new ShowServerVersionCursorFactory();
            case QueryModel.SHOW_SERVER_VERSION_NUM -> new ShowServerVersionNumCursorFactory();
            case QueryModel.SHOW_CREATE_DATABASE ->
                    sqlParserCallback.generateShowCreateDatabaseFactory(model, executionContext, path);
            case QueryModel.SHOW_CREATE_TABLE ->
                    sqlParserCallback.generateShowCreateTableFactory(model, executionContext, path);
            case QueryModel.SHOW_CREATE_LIVE_VIEW ->
                    sqlParserCallback.generateShowCreateLiveViewFactory(model, executionContext, path);
            case QueryModel.SHOW_CREATE_MAT_VIEW ->
                    sqlParserCallback.generateShowCreateMatViewFactory(model, executionContext, path);
            case QueryModel.SHOW_CREATE_VIEW ->
                    sqlParserCallback.generateShowCreateViewFactory(model, executionContext, path);
            default -> sqlParserCallback.generateShowSqlFactory(model);
        };
    }
}
