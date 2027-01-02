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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.plan.PhysicalPlan;
import io.questdb.griffin.batch.plan.BatchPlanGenerator;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.plan.SubqueryPlan;
import io.questdb.griffin.bind.BindScopeStack;
import io.questdb.griffin.bind.ExpiryPolicyBinder;
import io.questdb.griffin.bind.JoinGraphBuilder;
import io.questdb.griffin.bind.SqlBinder;
import io.questdb.griffin.bind.UpdateTarget;
import io.questdb.griffin.codegen.LiveViewDefinitionCompiler;
import io.questdb.griffin.codegen.SqlCodeGenerator;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.optimiser.LiveViewPlanShape;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.griffin.optimiser.SqlOptimiser;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanReadIds;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.Consumer;

/**
 * The logical-plan planner of one compiler: it binds the queries of the statements the compiler hands it into a
 * logical plan, optimises and authorizes the plan, and generates its factories. It owns the binder, the optimiser and
 * the code generator, the pools and preparations they share, and the plan of the statement, until the compiler clears
 * it. It shares the parse structures of the compiler: the expression pool, the character store and the temporaries.
 */
final class QueryPlanner implements StatementExpressionBinder, SubqueryCompiler, Mutable, QuietCloseable {
    private static final ObjList<String> EMPTY_NOTES = new ObjList<>(0);
    // Name and position of each bare name that binding read as a call to a zero-argument function, such as `version`,
    // in the last statement the planner bound while it recorded them, see setBareNoArgCallRecording().
    private final ObjList<String> bareNoArgCallNames = new ObjList<>();
    private final IntList bareNoArgCallPositions = new IntList();
    private final ObjList<BatchPlanGenerator> batchGenerators = new ObjList<>();
    private final SqlBinder binder;
    private final CharacterStore characterStore;
    private final SqlCodeGenerator codeGenerator;
    private final ObjList<Subquery> compiledSubqueries = new ObjList<>();
    private final ObjList<QueryModel> compiledSubqueryModels = new ObjList<>();
    private final CairoConfiguration configuration;
    private final OutputSchema emptySchema = new OutputSchema();
    private final ObjList<String> explainNotes = new ObjList<>();
    private final BoundExpressionRewriter expressionRewriter;
    private final OutputSchema expressionScope = new OutputSchema();
    private final FunctionInstantiator functionInstantiator;
    private final Mutable functionInstantiatorReset;
    private final FunctionResolver functionResolver;
    private final TableFunctionSources functionSources;
    private final PlannerHost host;
    private final JoinGraphBuilder joinGraphBuilder;
    private final PlanHints planHints = new PlanHints();
    private final LiveViewDefinitionCompiler liveViewDefinitions;
    private final LiveViewPlanShape liveViewPlanShape = new LiveViewPlanShape();
    private final NonDeterministicCalls nonDeterministicCalls = new NonDeterministicCalls();
    private final SqlOptimiser optimiser;
    private final SqlParserCallback parserCallback;
    private final PlanNodePools planNodePools;
    private final PlanReadIds planReadIds = new PlanReadIds();
    private final PlanTables planTables = new PlanTables();
    private final IntList boundOutputColumnPositions = new IntList();
    private final BindScopeStack scopes = new BindScopeStack();
    private final ObjectPool<ExpressionNode> sqlNodePool;
    private final SqlParser sqlParser;
    private final StatementBooleanStep statementExpressionNull = this::isNullBoundStatementExpression;
    private final StatementIntStep statementExpressionType = this::boundStatementExpressionType;
    private final StatementFunctionStep statementFunction = this::instantiateStatementExpression;
    private final ObjList<Subquery> subqueries = new ObjList<>();
    // the ids of the outer columns a sub-query reads, see isCorrelated()
    private final IntList subqueryOuterIds;
    private final CompilerTemporaries temporaries;
    private final PostOrderTreeTraversalAlgo traversalAlgo;
    private final UpdateTarget updateTarget;
    private final ViewDefinitionReads viewDefinitionReads = new ViewDefinitionReads();
    private int batchSubqueryDepth;
    // True while the planner plans the SELECT that CREATE TABLE AS SELECT copies into the table it creates, whose
    // columns take the names of the SELECT's columns, see validateSelectColumnNames().
    private boolean isCreateTableSelectCompile;
    // The plan generated now feeds a table writer: the select of INSERT ... SELECT or CREATE TABLE AS SELECT.
    private boolean isTableWriterResult;
    private LogicalPlan root;
    // The table whose update row ids the statement compile(CharSequence, SqlExecutionContext, TableToken) prepares keeps.
    private @Nullable TableToken rowIdTable;
    // The sub-queries generateSubquery() generated since the last clear(), see getSubqueryGenerationCount().
    private long subqueryGenerationCount;
    // The dependency map of the view whose SELECT the statement records, which optimise() fills, or null when the
    // statement records no view definition. Set through setViewDefinitionDependencies(), which keeps the binder's flag
    // in step with it.
    private @Nullable LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> viewDefinitionDependencies;

    /**
     * A planner over the parse structures of a compiler, which outlives it: the planner allocates from the expression
     * pool and the character store the parser fills, and shares the compiler's temporaries, function parser, bytecode
     * assembler and column filter.
     */
    QueryPlanner(
            CairoEngine engine,
            CairoConfiguration configuration,
            PlannerHost host,
            SqlParserCallback parserCallback,
            SqlParser sqlParser,
            FunctionParser functionParser,
            ObjectPool<ExpressionNode> sqlNodePool,
            CharacterStore characterStore,
            PostOrderTreeTraversalAlgo traversalAlgo,
            CompilerTemporaries temporaries,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter
    ) {
        this.configuration = configuration;
        this.host = host;
        this.parserCallback = parserCallback;
        this.sqlParser = sqlParser;
        this.sqlNodePool = sqlNodePool;
        this.characterStore = characterStore;
        this.traversalAlgo = traversalAlgo;
        this.temporaries = temporaries;
        this.subqueryOuterIds = temporaries.newIntList();
        this.functionResolver = functionParser.getFunctionResolver();
        try {
            this.planNodePools = new PlanNodePools(configuration);
            this.updateTarget = new UpdateTarget(temporaries.names);
            this.expressionRewriter = newExpressionRewriter(functionParser);
            this.functionInstantiator = newFunctionInstantiator(functionParser);
            this.functionInstantiatorReset = functionInstantiator::reset;
            this.functionSources = new TableFunctionSources(functionResolver, functionInstantiator, planNodePools);
            this.functionInstantiator.setBatchSupport(engine, functionSources, this::prepareBatchSubquery);
            this.joinGraphBuilder = new JoinGraphBuilder(configuration, planNodePools, temporaries);
            this.codeGenerator = new SqlCodeGenerator(configuration, characterStore, asm, entityColumnFilter, emptySchema, planTables,
                    expressionRewriter, functionInstantiator, functionSources, temporaries);
            this.liveViewDefinitions = codeGenerator.newLiveViewDefinitionCompiler();
            this.binder = newBinder(functionParser, scopes, expressionRewriter, functionInstantiator);
            this.optimiser = new SqlOptimiser(configuration, characterStore, functionParser.getFunctionFactoryCache(), planNodePools,
                    temporaries, planReadIds, expressionRewriter, binder.getCallBinder(), functionSources, planTables, planHints);
            binder.setOuterJoinReduction(optimiser.getOuterJoinReduction());
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @Override
    public Function bindStatementExpression(ExpressionNode expression, RecordMetadata metadata, int preferredType, SqlExecutionContext executionContext)
            throws SqlException {
        return expression == null ? null : bindStatementExpression(expression, metadata, preferredType, statementFunction, executionContext);
    }

    @Override
    public int bindStatementExpressionType(ExpressionNode expression, RecordMetadata metadata, SqlExecutionContext executionContext)
            throws SqlException {
        return expression == null ? ColumnType.UNDEFINED
                : bindStatementInt(expression, metadata, ColumnType.UNDEFINED, statementExpressionType, executionContext);
    }

    @Override
    public Subquery bindSubquery(QueryModel model, int position, @Nullable OutputSchema correlationScope, SqlExecutionContext executionContext)
            throws SqlException {
        final int depth = scopes.depth();
        final int subqueryDepth = depth + 1;
        boolean isWindowContextPushed = false;
        final LogicalPlan subqueryRoot;
        try {
            scopes.enter(subqueryDepth);
            scopes.clearCurrent();
            if (correlationScope != null) {
                scopes.addCorrelationScopes(depth, correlationScope);
            }
            isWindowContextPushed = pushSubqueryWindowContext(executionContext);
            assert binder.getParserCallback() != null : "sub-query binds outside a statement that set the parser callback";
            subqueryRoot = binder.bind(model, binder.getParserCallback(), executionContext);
        } finally {
            scopes.enter(depth);
            popSubqueryWindowContext(executionContext, isWindowContextPushed);
        }
        nonDeterministicCalls.rejectExternalSource(subqueryRoot, position, executionContext);
        if (correlationScope != null && isCorrelated(subqueryRoot, subqueryDepth)) {
            return planNodePools.subqueries.next().ofCorrelated(subqueryRoot, subqueryDepth, model);
        }
        final Subquery subquery = planNodePools.subqueries.next().of(subqueryRoot, subqueryDepth,
                LogicalPlans.isResultStable(
                        subqueryRoot,
                        executionContext.isParallelGroupByEnabled() && executionContext.getSharedQueryWorkerCount() > 0,
                        null
                ), model);
        subqueries.add(subquery);
        return subquery;
    }

    /**
     * Clears the statement: its plan, its preparations and the state of the binder, the optimiser and the code
     * generator. The compiler clears the planner before it recycles the query models the planner read.
     */
    @Override
    public void clear() {
        subqueryGenerationCount = 0;
        Throwable failure = clearPlan(null, true);
        expressionScope.clearAndTrim();
        nonDeterministicCalls.clear();
        failure = Misc.clearBestEffort(failure, scopes);
        failure = clearBinding(failure);
        failure = Misc.clearBestEffort(failure, optimiser);
        failure = Misc.clearBestEffort(failure, planNodePools);
        failure = Misc.clearBestEffort(failure, codeGenerator);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Frees what the planner owns. It tolerates a planner whose constructor failed part way.
     */
    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, codeGenerator);
        failure = clearPlan(failure, true);
        failure = Misc.freeBestEffort(failure, functionSources);
        failure = clearBinding(failure);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Subquery compileSubquery(QueryModel model, int position, SqlExecutionContext executionContext) throws SqlException {
        return compileSubquery(model, position, false, executionContext);
    }

    @Override
    public RecordCursorFactory compileSubqueryFactory(QueryModel model, int position, SqlExecutionContext executionContext) throws SqlException {
        return host.generateSelectOneShot(model, compileSubquery(model, position, true, executionContext), executionContext);
    }

    @Override
    public void detachSubquery(Subquery subquery) {
        for (int i = subqueries.size() - 1; i >= 0; i--) {
            if (subqueries.getQuick(i) == subquery) {
                subqueries.remove(i);
                return;
            }
        }
    }

    @Override
    public RecordCursorFactory generateSubquery(Subquery subquery, SqlExecutionContext executionContext) throws SqlException {
        subqueryGenerationCount++;
        final int depth = scopes.depth();
        executionContext.pushTimestampRequiredFlag(false);
        boolean isWindowContextPushed = false;
        try {
            scopes.enter(subquery.getDepth());
            isWindowContextPushed = pushSubqueryWindowContext(executionContext);
            final LogicalPlan plan = subquery.getRoot();
            final RecordCursorFactory factory = executionContext.getQueryEngine() == QueryEngine.BATCH
                    ? generateBatchSubquery(subquery, executionContext)
                    : codeGenerator.generate(plan, executionContext);
            try {
                assert plan.getOutput().hasColumnTypesOf(factory.getMetadata()) : "generated sub-query metadata differs from its plan";
                assert executionContext.allowNonDeterministicFunctions() || !factory.usesExternalDataSource()
                        : "external sub-query passed the binding guard";
            } catch (Throwable th) {
                Misc.free(factory, th);
                throw th;
            }
            return factory;
        } finally {
            popSubqueryWindowContext(executionContext, isWindowContextPushed);
            scopes.enter(depth);
            executionContext.popTimestampRequiredFlag();
        }
    }

    @Override
    public boolean isNullStatementExpression(ExpressionNode expression, RecordMetadata metadata, SqlExecutionContext executionContext)
            throws SqlException {
        return bindStatementBoolean(expression, metadata, ColumnType.UNDEFINED, statementExpressionNull, executionContext);
    }

    /**
     * Binds the KEEP filter of the row-expiry policy of a view in a fresh scope, see
     * {@link ExpiryPolicyBinder#bindKeepFilter}. Nothing generates the bound filter, so the functions its binding
     * prepared close before this returns.
     */
    void bindExpiryKeepFilter(RecordMetadata viewMetadata, CharSequence viewName, int position, SqlExecutionContext executionContext)
            throws SqlException {
        clearExpressions();
        scopes.clearCurrent();
        Throwable failure = null;
        try {
            binder.getExpiryPolicyBinder().bindKeepFilter(viewMetadata, viewName, position, parserCallback, executionContext);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable primary = failure;
            failure = closePrepared(failure);
            failure = clearExpressionsBestEffort(failure);
            scopes.clearCurrent();
            if (primary == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * Binds the model into {@link #root}, the bound plan the caller optimises.
     */
    void bindQuery(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        bindQuery(model, executionContext, null);
    }

    void bindQuery(QueryModel model, SqlExecutionContext executionContext, @Nullable String queryEngineIgnoreReason) throws SqlException {
        assert model.getColumns().size() > 0 || model.getNestedModel() == null;
        CairoException.rethrowCleanupFailure(clearPlan(null, false));
        scopes.reset();
        resetExpressionStages();
        binder.reset();
        binder.keepRowIds(rowIdTable);
        optimiser.reset();
        planNodePools.reset();
        final QueryModel outermost = outermostSelect(model);
        planHints.setParallelHint(outermost.getHints().get(SqlHints.PARALLEL_HINT));
        final CharSequence queryEngineHint = outermost.getHints().get(SqlHints.QUERY_ENGINE_HINT);
        final String effectiveIgnoreReason = queryEngineIgnoreReason != null
                ? queryEngineIgnoreReason
                : queryEngineIgnoreReason(executionContext);
        if (effectiveIgnoreReason != null) {
            planHints.ignoreQueryEngine(queryEngineHint, effectiveIgnoreReason);
        } else {
            planHints.setQueryEngineHint(queryEngineHint);
        }
        planHints.setReadModeHint(outermost.getHints().get(SqlHints.READ_MODE_HINT));
        try {
            root = binder.bind(model, parserCallback, executionContext);
            binder.validateKeys(0);
            binder.markWildcardReads(root);
        } catch (SqlException e) {
            nonDeterministicCalls.rejectCreated(functionResolver, executionContext);
            throw e;
        }
    }

    void clearCodeGenerator() {
        codeGenerator.reset();
    }

    Throwable closePrepared(Throwable primary) {
        planTables.reset();
        return functionSources.closePrepared(primary);
    }

    /**
     * Closes the statement's preparations and resets the code generator's frames, which refer to the factories the
     * caller owns, without ending the statement's retention use.
     */
    Throwable releaseStatement(Throwable primary) {
        return closePrepared(codeGenerator.resetBestEffort(primary));
    }

    void collectTableDependencies(ObjList<TableToken> tables, Consumer<RecordCursorFactory> visitSource) {
        try {
            planTables.collectTableTokens(tables);
            functionSources.visitSources(visitSource);
        } catch (Throwable th) {
            closePrepared(th);
            throw th;
        }
        CairoException.rethrowCleanupFailure(closePrepared(null));
    }

    /**
     * Binds, optimises and authorizes the query into the statement's plan, which {@link #generatePlan} generates and
     * which stays readable until the compiler clears it.
     */
    void compileQuery(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        compileQuery(model, executionContext, null);
    }

    void compileQuery(QueryModel model, SqlExecutionContext executionContext, @Nullable String queryEngineIgnoreReason) throws SqlException {
        bindQuery(model, executionContext, queryEngineIgnoreReason);
        optimise(executionContext);
    }

    void freePlanningResources(Throwable failure) {
        final Throwable cleanup = closePrepared(failure);
        assert cleanup == failure;
    }

    RecordCursorFactory generateExplain(ExecutionModel model, @Nullable RecordCursorFactory factory, int format, boolean isAnalyze) {
        final ObjList<String> notes;
        try {
            explainNotes.clear();
            planHints.addNotes(explainNotes);
            notes = explainNotes.size() == 0 ? EMPTY_NOTES : new ObjList<>(explainNotes);
            explainNotes.clear();
        } catch (Throwable th) {
            explainNotes.clear();
            Misc.free(factory, th);
            throw th;
        }
        return codeGenerator.generateExplain(model, factory, format, isAnalyze, notes);
    }

    /**
     * Generates the plan {@link #compileQuery} prepared; every consumer of a sub-query generates its own copy of it.
     * Closes every preparation generation did not adopt.
     */
    RecordCursorFactory generatePlan(int selectPosition, SqlExecutionContext executionContext) throws SqlException {
        return generatePlan(root, selectPosition, executionContext);
    }

    RecordCursorFactory generatePlan(LogicalPlan root, int selectPosition, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory factory;
        try {
            planTables.refresh(executionContext);
            optimiser.planAccessPaths(root, codeGenerator.getGenerationDepth(), executionContext.isTimestampRequired(), executionContext);
            liveViewPlanShape.reject(root, planTables, selectPosition, executionContext);
            if (executionContext.getQueryEngine() == QueryEngine.BATCH) {
                host.beforeGeneration(root, executionContext);
                final BatchPlanGenerator generator = batchGenerator(0);
                if (executionContext.isLiveViewCompile()) {
                    factory = liveViewDefinitions.bind(root, executionContext, generator);
                } else {
                    // the refresh of a materialized view writes the rows of the view's query to the view's table
                    final boolean isWriterResult = isTableWriterResult || executionContext.isMatViewRefresh();
                    final BytecodeAssembler.DefinedClasses classes = new BytecodeAssembler.DefinedClasses();
                    final boolean isPageFrameRead = executionContext.isPageFrameRead();
                    final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) generateBatchPlan(generator, root, isWriterResult, isPageFrameRead,
                            classes, executionContext);
                    try {
                        batch.setPreparedPlan(new PreparedBatchPlan(planTables.detach(), functionSources, compiledSubqueryModels, compiledSubqueries,
                                root, executionContext.getBindVariableService(), classes));
                        planNodePools.detachPlan();
                        factory = batch;
                    } catch (Throwable th) {
                        Misc.free(batch, th);
                        throw th;
                    }
                }
            } else {
                planHints.ignoreReadModeForLegacy();
                factory = codeGenerator.generate(root, executionContext);
            }
        } catch (Throwable th) {
            final Throwable failure = closePrepared(th);
            assert failure == th;
            throw th;
        }
        final Throwable cleanup = closePrepared(null);
        if (cleanup != null) {
            Misc.free(factory, cleanup);
        }
        CairoException.rethrowCleanupFailure(cleanup);
        return factory;
    }

    ObjList<String> getBareNoArgCallNames() {
        return bareNoArgCallNames;
    }

    IntList getBareNoArgCallPositions() {
        return bareNoArgCallPositions;
    }

    @TestOnly
    String getBindPoolCapacities() {
        return binder.getPoolCapacities();
    }

    @TestOnly
    int getBindScopeCapacity() {
        return scopes.getScopeCapacity();
    }

    @TestOnly
    int getBindScopeCount() {
        return scopes.scopeCount();
    }

    ExpiryPolicyBinder getExpiryPolicyBinder() {
        return binder.getExpiryPolicyBinder();
    }

    @TestOnly
    int getFunctionBinderFrameCount() {
        return binder.getFunctionBinderFrameCount();
    }

    @TestOnly
    int getGenerationDepth() {
        return codeGenerator.getGenerationDepth();
    }

    @TestOnly
    int getGenerationFrameCount() {
        return codeGenerator.getGenerationFrameCount();
    }

    @TestOnly
    boolean hasGenerationFramesInUse() {
        return codeGenerator.hasFramesInUse();
    }

    @TestOnly
    int getGenerationFrameColumnRefCountCapacity() {
        return codeGenerator.getMaxFrameColumnRefCountCapacity();
    }

    @TestOnly
    int getGenerationFrameProjectionPlanCapacity() {
        return codeGenerator.getMaxFrameProjectionPlanCapacity();
    }

    @TestOnly
    int getGenerationFrameProjectionRefCountCapacity() {
        return codeGenerator.getMaxFrameProjectionRefCountCapacity();
    }

    @TestOnly
    int getGenerationFrameSchemaCapacity() {
        return codeGenerator.getMaxFrameSchemaCapacity();
    }

    @TestOnly
    int getGenerationFrameSlotColumnCapacity() {
        return codeGenerator.getMaxFrameSlotColumnCapacity();
    }

    @TestOnly
    int getGenerationFrameSlotColumnCount() {
        return codeGenerator.getMaxFrameSlotColumnCount();
    }

    @TestOnly
    int getJoinEqualityCapacity() {
        return planNodePools.joinEqualities.getCapacity();
    }

    /**
     * Returns the largest room, in values, that an int list of a pooled join graph keeps.
     */
    @TestOnly
    int getJoinGraphCapacity() {
        int capacity = 0;
        for (int i = 0, n = planNodePools.joinGraphs.getCapacity(); i < n; i++) {
            capacity = Math.max(capacity, planNodePools.joinGraphs.peekQuick(i).getCapacity());
        }
        return capacity;
    }

    /**
     * Returns the largest room, in columns, that the output schema of a pooled join or join input keeps.
     */
    @TestOnly
    int getJoinSchemaCapacity() {
        int capacity = 0;
        for (int i = 0, n = planNodePools.joins.getCapacity(); i < n; i++) {
            capacity = Math.max(capacity, planNodePools.joins.peekQuick(i).getOutput().getCapacity());
        }
        for (int i = 0, n = planNodePools.joinInputs.getCapacity(); i < n; i++) {
            capacity = Math.max(capacity, planNodePools.joinInputs.peekQuick(i).getOutput().getCapacity());
        }
        return capacity;
    }

    /**
     * The position in the SQL text of each output column of the statement's plan, see
     * {@link SqlBinder#getOutputColumnPositions}. Returns the positions captured before optimisation so
     * passes such as batch projection merge do not replace outer select-list positions with inner CTE positions.
     */
    IntList getOutputColumnPositions() {
        return boundOutputColumnPositions.size() == root.getOutput().getColumnCount()
                ? boundOutputColumnPositions
                : binder.getOutputColumnPositions(root);
    }

    @TestOnly
    int getBoundFunctionCount() {
        return planNodePools.functions.getPos();
    }

    @TestOnly
    int getNullRowEvaluatorCapacity() {
        return optimiser.getNullRowEvaluatorCapacity();
    }

    @TestOnly
    long getOptimiserPassClearCount() {
        return optimiser.getPassClearCount();
    }

    @TestOnly
    int getPlanColumnPoolCapacity() {
        return planNodePools.columns.getCapacity();
    }

    @TestOnly
    int getPlanFunctionPoolCapacity() {
        return planNodePools.functions.getCapacity();
    }

    @TestOnly
    int getPlanTableColumnCapacity() {
        return planTables.getMaxTableColumnCapacity();
    }

    @TestOnly
    int getPlanTableCapacity() {
        return planTables.getTableCapacity();
    }

    @TestOnly
    PlanHints getPlanHintsForTesting() {
        return planHints;
    }

    RuntimeFilterCatalog getRuntimeFilterCatalog() {
        return optimiser.getRuntimeFilterCatalog();
    }

    @TestOnly
    PlanTables getPlanTablesForTesting() {
        return planTables;
    }

    @TestOnly
    int getReferencedColumnsCapacity() {
        return binder.getReferencedColumnsCapacity();
    }

    @TestOnly
    int getSelectOverrideCapacity() {
        return binder.getSelectOverrideCapacity();
    }

    @TestOnly
    int getSelectOverridePoolSize() {
        return binder.getSelectOverridePoolSize();
    }

    FunctionInstantiator getFunctionInstantiator() {
        return functionInstantiator;
    }

    /**
     * The plan of the statement, which stays readable until the planner clears it, or null before
     * {@link #bindQuery} binds one.
     */
    LogicalPlan getRoot() {
        return root;
    }

    @TestOnly
    int getSubqueryPoolCapacity() {
        return planNodePools.subqueries.getCapacity();
    }

    /**
     * The table an UPDATE statement binds as its target, see {@link UpdateTarget}.
     */
    UpdateTarget getUpdateTarget() {
        return updateTarget;
    }

    /**
     * Returns how many nodes of optimised plans the walks that check and record the columns a view reads have visited
     * over the life of this planner, see {@link ViewDefinitionReads}.
     */
    @TestOnly
    long getViewDependencyVisitCount() {
        return viewDefinitionReads.getVisitCount();
    }

    /**
     * The sub-queries the planner generated for the statement it compiled last, each generation counted.
     */
    @TestOnly
    long getSubqueryGenerationCount() {
        return subqueryGenerationCount;
    }

    @TestOnly
    long getTransitiveJoinStepCount() {
        return optimiser.getTransitiveJoinStepCount();
    }

    @TestOnly
    long getWindowCallComparisonCount() {
        return optimiser.getWindowCallComparisonCount();
    }

    void keepRowIds(@Nullable TableToken rowIdTable) {
        this.rowIdTable = rowIdTable;
    }

    BatchExecution newBatchExecution(PreparedBatchPlan plan, PhysicalPlan physicalPlan, SqlExecutionContext context, @Nullable PlanAnalysis analysis)
            throws SqlException {
        assert compiledSubqueries.size() == 0 && compiledSubqueryModels.size() == 0;
        final QueryEngine previous = context.getQueryEngine();
        BatchExecution execution = null;
        Throwable failure = null;
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            planTables.useBoundTables(plan.tables);
            functionSources.restore(plan.sources, parserCallback);
            compiledSubqueries.addAll(plan.subqueries);
            compiledSubqueryModels.addAll(plan.subqueryModels);
            execution = batchGenerator(0).instantiateExecution(context, plan.classes, physicalPlan, analysis);
            return execution;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable primary = failure;
            planTables.useBoundTables(null);
            compiledSubqueries.clear();
            compiledSubqueryModels.clear();
            failure = Misc.clearBestEffort(failure, functionSources);
            context.setQueryEngine(previous);
            if (primary == null && failure != null) {
                Misc.free(execution, failure);
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * A stand-alone binder over its own expression stages that shares this planner's statement structures; the
     * planner must outlive it.
     */
    @TestOnly
    SqlBinder newStandaloneBinder(FunctionParser parser) {
        return newBinder(parser, new BindScopeStack(), newExpressionRewriter(parser), newFunctionInstantiator(parser));
    }

    /**
     * Optimises and authorizes every sub-query bound so far, in the order their binding finished, then the
     * statement's bound plan: every query of the statement is authorized before any of its factories is generated.
     * A statement that records a view or a live view, see {@link #isDefinitionCompile}, checks, after
     * {@link SqlCompilerImpl#authorizeColumnAccess}, which an edition may override, that the principal may read what
     * each scan of each of its query levels reads, as the open of the scan's cursor would, and collects the
     * dependencies of a view from the statement's own level, see {@link ViewDefinitionReads}: these statements open
     * no cursor of their SELECT, whose open does work in proportion to the data. The statement checks the reads of
     * each sub-query binding compiles as binding compiles it, see
     * {@link #compileSubquery(QueryModel, int, boolean, SqlExecutionContext)}, a PIVOT IN sub-query included, whose
     * cursor binding opens: the open checks only what the optimised plan of the sub-query still reads. Last, a
     * statement that stores the columns of its SELECT under their names checks the names, see
     * {@link #validateSelectColumnNames}.
     */
    void optimise(SqlExecutionContext executionContext) throws SqlException {
        optimiseSubqueries(0, executionContext);
        boundOutputColumnPositions.clear();
        boundOutputColumnPositions.addAll(binder.getOutputColumnPositions(root));
        root = optimiser.optimise(root, executionContext.isTimestampRequired(), executionContext);
        host.authorizeColumnAccess(executionContext, root);
        if (viewDefinitionDependencies != null) {
            viewDefinitionReads.authorizeAndCollect(executionContext, root, planTables, functionSources,
                    binder.getNamedObjects(), binder.getEveryColumnReadTables(), binder.getEveryColumnReadSubqueries(),
                    viewDefinitionDependencies);
        } else if (isDefinitionCompile(executionContext)) {
            viewDefinitionReads.authorize(executionContext, root, planTables);
        }
        nonDeterministicCalls.reject(root, executionContext);
        if (viewDefinitionDependencies != null || isCreateTableSelectCompile || executionContext.isLiveViewCreateCompile()) {
            validateSelectColumnNames(isCreateTableSelectCompile || executionContext.isLiveViewCreateCompile());
        }
    }

    /**
     * Starts or stops recording, in {@link #bareNoArgCallNames} and {@link #bareNoArgCallPositions}, each bare name
     * that binding reads as a call to a zero-argument function. Every statement the planner binds empties both lists
     * first.
     */
    void setBareNoArgCallRecording(boolean isRecording) {
        binder.setBareNoArgCallSink(isRecording ? bareNoArgCallNames : null, isRecording ? bareNoArgCallPositions : null);
    }

    void setCreateTableSelectCompile(boolean isCreateTableSelectCompile) {
        this.isCreateTableSelectCompile = isCreateTableSelectCompile;
    }

    @TestOnly
    void setEnableJitNullChecks(boolean value) {
        codeGenerator.setEnableJitNullChecks(value);
    }

    @TestOnly
    void setFullFatJoins(boolean value) {
        optimiser.setFullFatJoins(value);
    }

    /**
     * Makes binding reject a bare name of the statement's own select list that names no column but a zero-argument
     * function, with the parentheses the call needs in the error, until the caller resets it, see
     * {@link SqlBinder#setRejectingBareNoArgCalls}.
     */
    void setRejectingBareNoArgCalls(boolean isRejectingBareNoArgCalls) {
        binder.setRejectingBareNoArgCalls(isRejectingBareNoArgCalls);
    }

    void setTableWriterResult(boolean isTableWriterResult) {
        this.isTableWriterResult = isTableWriterResult;
    }

    /**
     * Marks the statements the planner plans, until the caller passes null, as the SELECT of the view definition whose
     * dependency map {@code dependencies} is, which optimise() fills; null ends the view definition compile. Sets the
     * binder's flag with it, see {@link SqlBinder#setViewDefinitionCompile}.
     */
    void setViewDefinitionDependencies(@Nullable LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies) {
        final boolean isViewDefinition = dependencies != null;
        binder.setViewDefinitionCompile(isViewDefinition);
        expressionRewriter.setPreservingViewSubqueries(isViewDefinition);
        viewDefinitionDependencies = dependencies;
    }

    /**
     * The first SELECT the statement writes: the parser reads one in parentheses as a sub-query of a SELECT of its own.
     */
    static QueryModel outermostSelect(QueryModel model) {
        while ((model.isArtificialStar() || model.isComputedSetOrderWrapper())
                && model.getNestedModel() != null && model.getNestedModel().getJoinModels().size() == 1) {
            final QueryModel select = model.getNestedModel().getNestedModel();
            if (select == null || select.isCteModel() || select.getOriginatingViewNameExpr() != null) {
                break;
            }
            model = select;
        }
        return model;
    }

    private static void popSubqueryWindowContext(SqlExecutionContext executionContext, boolean isWindowContextPushed) {
        if (isWindowContextPushed) {
            executionContext.popWindowContext();
        }
    }

    private static boolean pushSubqueryWindowContext(SqlExecutionContext executionContext) {
        if (executionContext.getWindowContext().isEmpty()) {
            return false;
        }
        executionContext.pushWindowContext();
        return true;
    }

    private static @Nullable String queryEngineIgnoreReason(SqlExecutionContext executionContext) {
        if (executionContext.isLiveViewCompile()) {
            return PlanHints.QUERY_ENGINE_LIVE_VIEW;
        }
        if (executionContext.isMatViewCompile() || executionContext.isMatViewRefresh()) {
            return PlanHints.QUERY_ENGINE_MAT_VIEW;
        }
        if (executionContext.isViewCompile()) {
            return PlanHints.QUERY_ENGINE_VIEW;
        }
        return null;
    }

    /**
     * The batch generator of sub-query depth {@code depth}: a sub-query generates while its parent generates, so each
     * depth has a generator of its own.
     */
    private BatchPlanGenerator batchGenerator(int depth) {
        while (batchGenerators.size() <= depth) {
            batchGenerators.add(new BatchPlanGenerator(
                    configuration,
                    functionInstantiator,
                    functionSources,
                    expressionRewriter,
                    planTables,
                    optimiser.getRuntimeFilterCatalog(),
                    planHints
            ));
        }
        return batchGenerators.getQuick(depth);
    }

    /**
     * Generates the batch plan of the statement, whose consumer reads the page frames of its scan with
     * {@code isPageFrameRead}, see {@link SqlExecutionContext#isPageFrameRead()}; the plans of its sub-queries are
     * read as rows unless their own consumers ask for frames.
     */
    private RecordCursorFactory generateBatchPlan(BatchPlanGenerator generator, LogicalPlan root, boolean isWriterResult, boolean isPageFrameRead,
                                                  BytecodeAssembler.DefinedClasses classes, SqlExecutionContext executionContext) throws SqlException {
        executionContext.setPageFrameRead(false);
        try {
            return generator.generate(root, executionContext, isWriterResult, isPageFrameRead, planHints.getWorkerLimit(), classes);
        } finally {
            executionContext.setPageFrameRead(isPageFrameRead);
        }
    }

    /**
     * Generates the batch plan of a sub-query, whose consumer reads the page frames of its scan where the consumer
     * asked for them as it generates the sub-query, see {@link SqlExecutionContext#isPageFrameRead()}; the plans of the
     * sub-query's own sub-queries are read as rows unless their consumers ask for frames.
     */
    private RecordCursorFactory generateBatchSubquery(Subquery subquery, SqlExecutionContext executionContext) throws SqlException {
        final BatchPlanGenerator parent = batchGenerator(batchSubqueryDepth);
        final boolean isPageFrameRead = executionContext.isPageFrameRead();
        executionContext.setPageFrameRead(false);
        try {
            return batchGenerator(++batchSubqueryDepth).generate(subquery, executionContext, parent, isPageFrameRead);
        } finally {
            batchSubqueryDepth--;
            executionContext.setPageFrameRead(isPageFrameRead);
        }
    }

    /**
     * The batch plan of a sub-query, which the plan that reads it prepares before it describes its consumers, see
     * {@link BatchPlanGenerator#prepareSubquery}, generated in the sub-query's scope as {@link #generateSubquery}
     * generates it; its consumer reads the page frames of its scan where the consumer asked for them.
     */
    private SubqueryPlan prepareBatchSubquery(Subquery subquery, SqlExecutionContext executionContext) throws SqlException {
        assert executionContext.getQueryEngine() == QueryEngine.BATCH;
        subqueryGenerationCount++;
        final int depth = scopes.depth();
        executionContext.pushTimestampRequiredFlag(false);
        boolean isWindowContextPushed = false;
        try {
            scopes.enter(subquery.getDepth());
            isWindowContextPushed = pushSubqueryWindowContext(executionContext);
            final BatchPlanGenerator parent = batchGenerator(batchSubqueryDepth);
            final boolean isPageFrameRead = executionContext.isPageFrameRead();
            executionContext.setPageFrameRead(false);
            final SubqueryPlan plan;
            try {
                plan = batchGenerator(++batchSubqueryDepth).prepareSubquery(subquery, executionContext, parent, isPageFrameRead);
            } finally {
                batchSubqueryDepth--;
                executionContext.setPageFrameRead(isPageFrameRead);
            }
            assert subquery.getRoot().getOutput().hasColumnTypesOf(plan.getMetadata()) : "generated sub-query metadata differs from its plan";
            assert executionContext.allowNonDeterministicFunctions() || !plan.hasExternalDataSource()
                    : "external sub-query passed the binding guard";
            return plan;
        } finally {
            popSubqueryWindowContext(executionContext, isWindowContextPushed);
            scopes.enter(depth);
            executionContext.popTimestampRequiredFlag();
        }
    }

    /**
     * Binds a stand-alone expression of a statement over a schema built from {@code metadata} and returns the
     * primitive boolean {@code step} computes without boxing. What the binding prepared closes before this returns.
     */
    private boolean bindStatementBoolean(
            ExpressionNode expression,
            RecordMetadata metadata,
            int preferredType,
            StatementBooleanStep step,
            SqlExecutionContext executionContext
    ) throws SqlException {
        initStatementExpressionScope(metadata);
        Throwable failure = null;
        try {
            return step.apply(expression, metadata, preferredType, executionContext);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable primary = failure;
            failure = clearStatementExpression(failure);
            if (primary == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * Binds a stand-alone expression of a statement over a schema built from {@code metadata} and returns what
     * {@code step} makes of it. What the binding prepared and the result did not adopt closes before this returns;
     * a failure also frees the result.
     */
    private Function bindStatementExpression(
            ExpressionNode expression,
            RecordMetadata metadata,
            int preferredType,
            StatementFunctionStep step,
            SqlExecutionContext executionContext
    ) throws SqlException {
        initStatementExpressionScope(metadata);
        Function result = null;
        Throwable failure = null;
        try {
            result = step.apply(expression, metadata, preferredType, executionContext);
            return result;
        } catch (Throwable th) {
            failure = th;
            Misc.free(result, th);
            throw th;
        } finally {
            final Throwable primary = failure;
            failure = clearStatementExpression(failure);
            if (primary == null && failure != null) {
                Misc.free(result, failure);
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * Binds a stand-alone expression of a statement over a schema built from {@code metadata} and returns the
     * primitive int {@code step} computes without boxing. What the binding prepared closes before this returns.
     */
    private int bindStatementInt(
            ExpressionNode expression,
            RecordMetadata metadata,
            int preferredType,
            StatementIntStep step,
            SqlExecutionContext executionContext
    ) throws SqlException {
        initStatementExpressionScope(metadata);
        Throwable failure = null;
        try {
            return step.apply(expression, metadata, preferredType, executionContext);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable primary = failure;
            failure = clearStatementExpression(failure);
            if (primary == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * The type of a stand-alone expression of a statement, whose root binds as the overload it selects, see
     * {@link #bindStatementExpressionType}.
     */
    private int boundStatementExpressionType(
            ExpressionNode expression,
            RecordMetadata metadata,
            int preferredType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BoundExpression bound = binder.bindExpressionClassifyingRoot(expression, expressionScope, executionContext);
        if (bound instanceof FunctionExpression call && call.isAggregate()) {
            throw SqlException.$(bound.getPosition(), "aggregate functions are not supported");
        }
        return bound.getDataType();
    }

    private Throwable clearBinding(Throwable failure) {
        if (binder != null) {
            failure = Misc.clearBestEffort(failure, functionInstantiator);
            expressionRewriter.clear();
        }
        return Misc.clearBestEffort(failure, binder);
    }

    private void resetExpressionStages() {
        try {
            functionInstantiator.reset();
        } finally {
            binder.resetExpressions();
            expressionRewriter.clear();
        }
    }

    /**
     * Recycles the bound expressions and the sub-queries they read while the plan nodes stay: a
     * standalone expression keeps only the function it instantiated.
     */
    private void clearExpressions() {
        planTables.reset();
        subqueries.clear();
        resetExpressionStages();
        planNodePools.resetExpressions();
    }

    private Throwable clearExpressionsBestEffort(Throwable failure) {
        planTables.reset();
        subqueries.clear();
        failure = Misc.clearBestEffort(failure, functionInstantiatorReset);
        try {
            binder.resetExpressions();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = Misc.clearBestEffort(failure, expressionRewriter);
        try {
            planNodePools.resetExpressions();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    private Throwable clearStatementExpression(Throwable failure) {
        failure = Misc.clearBestEffort(failure, functionSources);
        compiledSubqueryModels.clear();
        compiledSubqueries.clear();
        failure = clearExpressionsBestEffort(failure);
        expressionScope.clearAndTrim();
        return failure;
    }

    private Throwable clearPlan(Throwable failure, boolean isEndOfStatement) {
        bareNoArgCallNames.clear();
        bareNoArgCallPositions.clear();
        boundOutputColumnPositions.clear();
        planHints.clear();
        root = null;
        subqueries.clear();
        compiledSubqueryModels.clear();
        compiledSubqueries.clear();
        if (isEndOfStatement) {
            planTables.clear();
        } else {
            planTables.reset();
        }
        return Misc.clearBestEffort(failure, functionSources);
    }

    /**
     * Binds a sub-query, optimises it after the sub-queries it contains and plans its access paths, once per statement.
     * A sub-query whose rows binding consumes binds in consumed mode, see {@link SqlBinder#enterConsumedSubquery}. A
     * statement that records a view or a live view checks the reads of each of them, see {@link #optimise}.
     *
     * @param isConsumed whether binding opens the cursor of the sub-query and consumes its rows, as it does for a PIVOT
     *                   IN sub-query
     */
    private Subquery compileSubquery(QueryModel model, int position, boolean isConsumed, SqlExecutionContext executionContext)
            throws SqlException {
        final int compiled = compiledSubqueryModels.indexOf(model);
        if (compiled >= 0) {
            return compiledSubqueries.getQuick(compiled);
        }
        final int first = subqueries.size();
        final int keyMark = binder.keyMark();
        final Subquery subquery;
        if (isConsumed) {
            binder.enterConsumedSubquery();
        }
        try {
            subquery = bindSubquery(model, position, null, executionContext);
        } finally {
            if (isConsumed) {
                binder.exitConsumedSubquery();
            }
        }
        binder.validateKeys(keyMark);
        optimiseSubqueries(first, executionContext);
        subqueries.setPos(first);
        nonDeterministicCalls.reject(subquery.getRoot(), executionContext);
        optimiser.planAccessPaths(subquery.getRoot(), codeGenerator.getGenerationDepth(), false, executionContext);
        compiledSubqueryModels.add(model);
        compiledSubqueries.add(subquery);
        return subquery;
    }

    private void initStatementExpressionScope(RecordMetadata metadata) {
        assert root == null;
        expressionScope.clear();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            expressionScope.addColumnFrom(metadata, i, i);
        }
    }

    /**
     * The function a stand-alone expression of a statement instantiates, see
     * {@link #bindStatementExpression(ExpressionNode, RecordMetadata, int, SqlExecutionContext)}. The parser rejects a
     * sub-query in an expression outside a query, see {@link ExpressionTreeBuilder}, so binding plans no sub-query and
     * records no key.
     */
    private Function instantiateStatementExpression(ExpressionNode expression, RecordMetadata metadata, int preferredType,
                                                    SqlExecutionContext executionContext) throws SqlException {
        final int keyMark = binder.keyMark();
        final BoundExpression bound = binder.bindExpression(expression, expressionScope, preferredType, executionContext);
        assert subqueries.size() == 0 : "statement expression bound a sub-query";
        assert binder.keyMark() == keyMark : "statement expression bound a key";
        return functionInstantiator.instantiate(bound, expressionScope, metadata, executionContext);
    }

    /**
     * Whether the root of the sub-query bound at {@code depth} reads a column of a scope it could correlate with, see
     * {@link BindScopeStack#addCorrelationScopes}.
     */
    private boolean isCorrelated(LogicalPlan root, int depth) {
        final int base = subqueryOuterIds.size();
        try {
            planReadIds.collectSubtreeOuterIds(root, subqueryOuterIds);
            return scopes.hasCorrelationColumn(depth, subqueryOuterIds, base);
        } finally {
            subqueryOuterIds.setPos(base);
        }
    }

    /**
     * Whether the planner plans the SELECT of a view or a live view that the statement records: CREATE VIEW, ALTER
     * VIEW and CREATE OR REPLACE VIEW, see {@link #setViewDefinitionDependencies}, and CREATE LIVE VIEW, see
     * {@link SqlExecutionContext#isLiveViewCreateCompile()}.
     */
    private boolean isDefinitionCompile(SqlExecutionContext executionContext) {
        return viewDefinitionDependencies != null || executionContext.isLiveViewCreateCompile();
    }

    /**
     * Whether a stand-alone expression of a statement binds to a constant NULL, see {@link #isNullStatementExpression}.
     */
    private boolean isNullBoundStatementExpression(
            ExpressionNode expression,
            RecordMetadata metadata,
            int preferredType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return binder.bindExpression(expression, expressionScope, preferredType, executionContext) instanceof ConstantExpression constant
                && constant.isNull();
    }

    private SqlBinder newBinder(FunctionParser functionParser, BindScopeStack scopes, BoundExpressionRewriter rewriter, FunctionInstantiator instantiator) {
        return new SqlBinder(configuration, functionParser, this, this, new ExpiryPolicyParser(sqlParser), scopes,
                sqlNodePool, characterStore, planNodePools, planTables, functionSources, rewriter, instantiator, joinGraphBuilder,
                updateTarget, emptySchema, traversalAlgo, planReadIds, planHints, temporaries);
    }

    private BoundExpressionRewriter newExpressionRewriter(FunctionParser parser) {
        return new BoundExpressionRewriter(configuration, parser.getFunctionFactoryCache(), planNodePools, temporaries.arguments, temporaries.positions);
    }

    private FunctionInstantiator newFunctionInstantiator(FunctionParser parser) {
        return new FunctionInstantiator(this, parser.getFunctionResolver(), planNodePools.minRetainedExpressions);
    }

    /**
     * Optimises the sub-queries from {@code first} on and, where the statement records a view or a live view, checks
     * the reads of each, see {@link #optimise}.
     */
    private void optimiseSubqueries(int first, SqlExecutionContext executionContext) throws SqlException {
        for (int i = first, n = subqueries.size(); i < n; i++) {
            final Subquery subquery = subqueries.getQuick(i);
            optimiseSubquery(subquery, executionContext);
            if (isDefinitionCompile(executionContext)) {
                viewDefinitionReads.authorize(executionContext, subquery.getRoot(), planTables);
            }
        }
    }

    private void optimiseSubquery(Subquery subquery, SqlExecutionContext executionContext) throws SqlException {
        subquery.setRoot(optimiser.optimise(subquery.getRoot(), false, executionContext));
        assert subquery.getRoot().getOutput().hasColumnTypesOf(subquery.getBoundOutput())
                : "optimised sub-query output differs from its bound output";
        host.authorizeColumnAccess(executionContext, subquery.getRoot());
    }

    /**
     * Rejects an output column of the optimised plan of the SELECT whose name a table column cannot take, at the
     * position of the column in the SELECT: CREATE TABLE AS SELECT and CREATE LIVE VIEW name the columns of their
     * physical tables after them, and a logical view records them as its own. Table-backed statements
     * ({@code isTableBacked}) enforce {@link CairoConfiguration#getMaxFileNameLength()}; logical views store no
     * column files and allow {@link TableUtils#MAX_SELECT_COLUMN_NAME_LENGTH}.
     */
    private void validateSelectColumnNames(boolean isTableBacked) throws SqlException {
        final OutputSchema output = root.getOutput();
        final IntList positions = getOutputColumnPositions();
        final int maxLength = isTableBacked
                ? configuration.getMaxFileNameLength()
                : TableUtils.MAX_SELECT_COLUMN_NAME_LENGTH;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final CharSequence columnName = output.getColumnName(i);
            if (!TableUtils.isValidColumnName(columnName, maxLength)) {
                throw SqlException.position(positions.getQuick(i))
                        .put("invalid column name [name=")
                        .put(columnName)
                        .put(", position=")
                        .put(i)
                        .put(']');
            }
        }
    }

    @FunctionalInterface
    private interface StatementBooleanStep {
        boolean apply(
                ExpressionNode expression,
                RecordMetadata metadata,
                int preferredType,
                SqlExecutionContext executionContext
        ) throws SqlException;
    }

    @FunctionalInterface
    private interface StatementFunctionStep {
        Function apply(
                ExpressionNode expression,
                RecordMetadata metadata,
                int preferredType,
                SqlExecutionContext executionContext
        ) throws SqlException;
    }

    @FunctionalInterface
    private interface StatementIntStep {
        int apply(
                ExpressionNode expression,
                RecordMetadata metadata,
                int preferredType,
                SqlExecutionContext executionContext
        ) throws SqlException;
    }
}
