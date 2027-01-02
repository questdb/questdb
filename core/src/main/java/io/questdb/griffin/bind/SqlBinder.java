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
import io.questdb.cairo.MetadataCache;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.view.ViewRead;
import io.questdb.griffin.CallBinder;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.ExpiryPolicyParser;
import io.questdb.griffin.ExpressionParser;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.HintArguments;
import io.questdb.griffin.PostOrderTreeTraversalAlgo;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlParserCallback;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.StatementExpressionBinder;
import io.questdb.griffin.SubqueryCompiler;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.OrderDirection;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.model.WithClauseModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanReadIds;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.griffin.bind.BindContext.*;
import static io.questdb.griffin.bind.OrderBinder.*;
import static io.questdb.griffin.bind.TemporalJoinBinder.*;

public final class SqlBinder implements Mutable {
    final BindContext ctx;
    private final AggregateBinder aggregateBinder;
    private final CairoConfiguration configuration;
    private final ExpiryPolicyBinder expiryPolicyBinder;
    private final ExpiryReadBinder expiryReadBinder;
    private final FunctionParser functionParser;
    private final ObjectPool<LowerCaseCharSequenceObjHashMap<CharSequence>> hintScopes;
    private final JoinBinder joinBinder;
    private final LateralBinder lateralBinder;
    private final int maxModelDepth;
    private final OrderBinder orderBinder;
    private final LowerCaseCharSequenceIntHashMap parsedAliasSequences = new LowerCaseCharSequenceIntHashMap();
    private final PivotBinder pivotBinder;
    private final ReferencedColumns referencedColumns = new ReferencedColumns();
    private final SampleByBinder sampleByBinder;
    private final ObjList<ExpressionNode> filterAndLeaves = new ObjList<>();
    private final IntList filterAndPositions = new IntList();
    private final ObjList<ExpressionNode> filterAndStack = new ObjList<>();
    private final IntList filterAndTags = new IntList();
    private final ObjList<ExpressionNode> selectScalarNodes = new ObjList<>();
    private final IntList selectScalarLogicalParents = new IntList();
    private final ObjList<QueryModel> liftedGroupingModels = new ObjList<>();
    private final TemporalJoinBinder temporalJoinBinder;
    private final IntHashSet tmpIds = new IntHashSet();
    private final IntList tmpOutputColumns;
    private final UpdateBinder updateBinder;
    private final WildcardReads wildcardReads = new WildcardReads();
    private final WindowBinder windowBinder;
    private int consumedSubqueryDepth;
    private int modelDepth;
    private SqlParserCallback parserCallback;
    private LogicalPlan predicateSource;
    // The table whose scans keep their update row ids, see keepRowIds().
    private TableToken rowIdTable;

    /**
     * The planner's binder, which binds every query of its statements with the scope of the query's nesting depth.
     */
    public SqlBinder(
            CairoConfiguration configuration,
            FunctionParser functionParser,
            SubqueryCompiler subqueryCompiler,
            StatementExpressionBinder statementExpressionBinder,
            ExpiryPolicyParser expiryPolicyParser,
            BindScopeStack scopes,
            ObjectPool<ExpressionNode> sqlNodePool,
            CharacterStore characterStore,
            PlanNodePools planNodePools,
            PlanTables planTables,
            TableFunctionSources functionSources,
            BoundExpressionRewriter expressionRewriter,
            FunctionInstantiator functionInstantiator,
            JoinGraphBuilder joinGraphBuilder,
            UpdateTarget updateTarget,
            OutputSchema emptySchema,
            PostOrderTreeTraversalAlgo traversalAlgo,
            PlanReadIds planReadIds,
            PlanHints planHints,
            CompilerTemporaries temporaries
    ) {
        this.configuration = configuration;
        this.functionParser = functionParser;
        this.maxModelDepth = configuration.getSqlWindowMaxRecursion() + 1;
        this.hintScopes = new ObjectPool<>(LowerCaseCharSequenceObjHashMap::new, 4, configuration.getSqlModelPoolCapacity());
        this.tmpOutputColumns = temporaries.newIntList();
        this.ctx = new BindContext(subqueryCompiler, functionParser, scopes, sqlNodePool, characterStore, emptySchema, planNodePools, planTables,
                functionSources, expressionRewriter, functionInstantiator, traversalAlgo, planReadIds, planHints, temporaries);
        this.expiryReadBinder = new ExpiryReadBinder(ctx, this, expiryPolicyParser);
        this.expiryPolicyBinder = new ExpiryPolicyBinder(ctx, this, expiryReadBinder, expiryPolicyParser, statementExpressionBinder);
        this.windowBinder = new WindowBinder(ctx, temporaries);
        this.lateralBinder = new LateralBinder(ctx, this, configuration.getSqlModelPoolCapacity());
        this.joinBinder = new JoinBinder(ctx, this, configuration, lateralBinder, joinGraphBuilder, temporaries);
        this.sampleByBinder = new SampleByBinder(ctx, this, configuration, windowBinder);
        this.orderBinder = new OrderBinder(ctx, sampleByBinder);
        this.aggregateBinder = new AggregateBinder(ctx, this, orderBinder, sampleByBinder);
        this.temporalJoinBinder = new TemporalJoinBinder(ctx, this, orderBinder, aggregateBinder, joinBinder, windowBinder);
        this.pivotBinder = new PivotBinder(ctx, this, configuration, windowBinder, temporalJoinBinder, aggregateBinder, joinBinder, subqueryCompiler);
        this.updateBinder = new UpdateBinder(ctx, this, windowBinder, orderBinder, updateTarget);
    }

    /**
     * The position, in the query text, of the expression that spells output column {@code index} of the plan. A column
     * that no select list spells, such as a column of a SHOW statement, takes the position of its plan node, or the
     * query's start when the node has none.
     */
    public static int getOutputColumnPosition(LogicalPlan output, int index) {
        while (output instanceof LimitPlan || output instanceof SortPlan || output instanceof SetOperationPlan || output instanceof DistinctPlan) {
            output = output.inputAt(0);
        }
        return switch (output) {
            case GroupingPlan grouping -> groupedColumnPosition(grouping, index);
            case ProjectPlan project -> projectedColumnPosition(project, index);
            default -> Math.max(output.getPosition(), 0);
        };
    }

    /**
     * Binds the model in the current scope, which the caller cleared, into an unoptimised plan. The model nests its
     * levels below its own top level, see {@link #enterModel}, also where it is a sub-query of an expression of the
     * statement, so sub-queries of expressions nest in one another without the model depth limit.
     */
    public LogicalPlan bind(QueryModel model, SqlParserCallback parserCallback, SqlExecutionContext executionContext) throws SqlException {
        this.parserCallback = parserCallback;
        ctx.scope().hintAliasRoot = model;
        final int outerModelDepth = modelDepth;
        modelDepth = 0;
        try {
            final LogicalPlan plan = model.isUpdate() ? updateBinder.bind(model, executionContext) : bindQuery(model, executionContext);
            referencedColumns.mark(plan, ctx.functionBinder);
            return plan;
        } finally {
            modelDepth = outerModelDepth;
        }
    }

    /**
     * Binds a stand-alone expression of a statement over the scope, which no alias qualifies.
     */
    public BoundExpression bindExpression(ExpressionNode expression, OutputSchema scope, int preferredType, SqlExecutionContext executionContext)
            throws SqlException {
        return ctx.functionBinder.bind(expression, scope, null, preferredType, executionContext);
    }

    /**
     * Binds a stand-alone expression of a statement over the scope, as {@link #bindExpression} does, except that its
     * root binds as the overload it selects even when that is an aggregate, so the caller classifies the root from the
     * bound call ({@link FunctionExpression#isAggregate()}) rather than from its name.
     */
    public BoundExpression bindExpressionClassifyingRoot(ExpressionNode expression, OutputSchema scope, SqlExecutionContext executionContext)
            throws SqlException {
        return ctx.functionBinder.bindClassifyingRoot(expression, scope, null, executionContext);
    }

    /**
     * Finds the tables the bound SELECT of a view definition reads every column of, whatever columns they have, see
     * {@link WildcardReads}, for {@link #getEveryColumnReadTables}. Reads the bound plan, before any pass prunes its
     * columns. Does nothing for any other statement.
     */
    public void markWildcardReads(LogicalPlan root) {
        if (ctx.isViewDefinitionCompile) {
            wildcardReads.mark(root, ctx.wildcardColumnIds, ctx.functionSources);
        }
    }

    /**
     * Returns the scans through which the bound SELECT of a view definition reads every column of their tables, which
     * {@link #markWildcardReads} found, see {@link WildcardReads}.
     */
    public ObjList<ScanPlan> getEveryColumnReadTables() {
        return wildcardReads.getEveryColumnReadScans();
    }

    /**
     * At the same index as {@link #getEveryColumnReadTables()}: the expression sub-query that owns the scan, or null
     * for a scan of the statement's own plan tree, see {@link WildcardReads#getEveryColumnReadSubqueries()}.
     */
    public ObjList<Subquery> getEveryColumnReadSubqueries() {
        return wildcardReads.getEveryColumnReadSubqueries();
    }

    /**
     * Returns the objects the SELECT of a view definition names besides the tables it binds, each as the statement
     * writes it: the views it expands, the objects its table-name functions and SHOW statements name, and a name in a
     * FROM clause that a function rather than a table answers. A view records each as a dependency with no columns.
     */
    public ObjList<String> getNamedObjects() {
        return ctx.namedObjects;
    }

    @TestOnly
    public BindScopeStack getScopesForTesting() {
        return ctx.scopes();
    }

    /**
     * Marks the statements the binder binds, until the caller resets it, as the SELECT of a view definition, which
     * CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW record with the dependencies of its plan: the binder records
     * the objects the statement names and the columns its wildcards expand to only for such a statement, see
     * {@link #getNamedObjects} and {@link #getEveryColumnReadTables}.
     * {@link #clear()} leaves it as it is.
     */
    public void setViewDefinitionCompile(boolean isViewDefinitionCompile) {
        ctx.isViewDefinitionCompile = isViewDefinitionCompile;
    }

    public void setBareNoArgCallSink(@Nullable ObjList<String> names, @Nullable IntList positions) {
        ctx.bareNoArgCallNames = names;
        ctx.bareNoArgCallPositions = positions;
    }

    /**
     * Sets the decision that reduces the outer inputs of each join the binder binds before it builds the join's
     * graph, see {@link OuterJoinReduction}; null reduces none. {@link #clear()} leaves it as it is.
     */
    public void setOuterJoinReduction(@Nullable OuterJoinReduction outerJoinReduction) {
        joinBinder.setOuterJoinReduction(outerJoinReduction);
    }

    /**
     * Makes the statements the binder binds, until the caller resets it, reject a bare name of their own select list
     * that names no column but a zero-argument function, as the SQL of a materialized view must call such a function
     * with parentheses, see {@link BindContext#promoteNoArgFunctions}. {@link #clear()} leaves it as it is.
     */
    public void setRejectingBareNoArgCalls(boolean isRejectingBareNoArgCalls) {
        ctx.isRejectingBareNoArgCalls = isRejectingBareNoArgCalls;
    }

    /**
     * Ends the statement: resets the binder state and ends the statement's retention window.
     */
    @Override
    public void clear() {
        ctx.clear();
        resetScratch(true);
        ctx.trimSelectOverrides();
        referencedColumns.clear();
        filterAndLeaves.clear();
        filterAndPositions.clear();
        filterAndStack.clear();
        filterAndTags.clear();
        selectScalarNodes.clear();
        selectScalarLogicalParents.clear();
        liftedGroupingModels.clear();
    }

    @TestOnly
    public int getFunctionBinderFrameCount() {
        return ctx.functionBinder.getFrameCount();
    }

    /**
     * Returns the number of objects each pool of the binder holds, by pool name.
     */
    @TestOnly
    public String getPoolCapacities() {
        return "hintScopes=" + hintScopes.getCapacity()
                + ", joinChildren=" + joinBinder.getChildrenPoolCapacity()
                + ", lateralScopes=" + lateralBinder.getScopePoolCapacity()
                + ", pivotForColumns=" + pivotBinder.getForColumnsPoolCapacity()
                + ", pivotWindowJoinAggregates=" + pivotBinder.getWindowJoinAggregatePoolCapacity()
                + ", syntheticNodes=" + ctx.syntheticNodes.getCapacity()
                + ", windowJoinConjuncts=" + temporalJoinBinder.getWindowJoinConjunctPoolCapacity()
                + ", windowSyntax=" + ctx.windowSyntax.getCapacity();
    }

    @TestOnly
    public int getReferencedColumnsCapacity() {
        return referencedColumns.getCapacity();
    }

    @TestOnly
    public int getSelectOverrideCapacity() {
        return ctx.getSelectOverrideCapacity();
    }

    @TestOnly
    public int getSelectOverridePoolSize() {
        return ctx.getSelectOverridePoolSize();
    }

    /**
     * Resets binder state without ending the statement's retention window.
     */
    public void reset() {
        ctx.reset();
        resetScratch(false);
        referencedColumns.reset();
    }

    /**
     * Resets function-binder temporaries without ending the statement's retention window.
     */
    public void resetExpressions() {
        ctx.resetExpressions();
    }

    private void resetScratch(boolean isEndOfStatement) {
        expiryReadBinder.clear();
        expiryPolicyBinder.clear();
        orderBinder.clear();
        aggregateBinder.clear();
        windowBinder.clear();
        if (isEndOfStatement) {
            pivotBinder.clear();
            joinBinder.clear();
            temporalJoinBinder.clear();
            lateralBinder.clear();
            hintScopes.clear();
        } else {
            pivotBinder.reset();
            joinBinder.reset();
            temporalJoinBinder.reset();
            lateralBinder.reset();
            hintScopes.rewind(0);
        }
        updateBinder.clear();
        wildcardReads.clear();
        parsedAliasSequences.clear();
        tmpIds.clear();
        consumedSubqueryDepth = 0;
        modelDepth = 0;
        predicateSource = null;
        parserCallback = null;
        rowIdTable = null;
    }

    /**
     * Enters a sub-query whose rows binding consumes, such as a PIVOT IN sub-query, which the client runs while it
     * binds the statement, so its scans read their rows even in an UPDATE the WAL sequences, see {@link #bindScan}.
     * Every other scan of such an UPDATE, a scan in the sub-query argument of a table function included, binds as a
     * stub: the WAL apply runs the statement again and reads the rows then.
     */
    public void enterConsumedSubquery() {
        consumedSubqueryDepth++;
    }

    public void exitConsumedSubquery() {
        consumedSubqueryDepth--;
    }

    /**
     * The binder of calls over bound expressions, for the stages after binding.
     */
    public CallBinder getCallBinder() {
        return ctx.functionBinder;
    }

    public IntList getOutputColumnPositions(LogicalPlan root) {
        // Borrowed compiler list; callers must consume it before its next use.
        tmpOutputColumns.clear();
        for (int i = 0, n = root.getOutput().getColumnCount(); i < n; i++) {
            tmpOutputColumns.add(getOutputColumnPosition(root, i));
        }
        return tmpOutputColumns;
    }

    /**
     * The binder of scalar EXPIRE ROWS policies, which DDL and the cleanup job validate and classify a policy with.
     */
    public ExpiryPolicyBinder getExpiryPolicyBinder() {
        return expiryPolicyBinder;
    }

    public SqlParserCallback getParserCallback() {
        return parserCallback;
    }

    /**
     * Makes the scans of {@code rowIdTable} that the next {@link #bind} binds keep their update row ids, for a consumer
     * that reads them; null keeps none beyond those an UPDATE needs.
     */
    public void keepRowIds(@Nullable TableToken rowIdTable) {
        this.rowIdTable = rowIdTable;
    }

    /**
     * The mark of the keys bound so far, from which {@link #validateKeys} checks the keys of a query bound after it.
     */
    public int keyMark() {
        return ctx.keyMark();
    }

    /**
     * Rejects the first key bound since {@code mark}, see {@link #keyMark}, of a type a map key cannot hold. The caller
     * runs it once the query those keys belong to has bound, so the binding error of any expression of the query
     * comes first.
     */
    public void validateKeys(int mark) throws SqlException {
        ctx.validateKeys(mark);
    }

    /**
     * Makes a computed column's alias resolvable by later columns; a plain column alias names its input column.
     */
    private static void exposeProjectionReference(OutputSchema scope, ProjectPlan project, CharSequence alias, OutputSchema source) {
        if (scope == null || getColumnIndexQuiet(source, alias) >= 0 || getColumnIndexQuiet(scope, alias) >= 0) {
            return;
        }
        // an alias spelled as a qualified name of an input column, such as "t.v", leaves the name to that column
        if (FunctionBinder.findQualifiedColumn(GenericLexer.unquote(alias), scope, null) >= 0) {
            return;
        }
        final int index = project.getExpressions().size() - 1;
        final BoundExpression expression = project.getExpressions().getQuick(index);
        final int columnId = expression instanceof ColumnExpression column ? column.getColumnId() : project.getOutput().getColumnId(index);
        scope.add(columnId, GenericLexer.unquote(alias), expression.getDataType(), true);
    }

    private boolean hasComputedColumn(QueryModel model) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (ctx.selectAst(model, i).type != ExpressionNode.LITERAL) {
                return true;
            }
        }
        return false;
    }

    private boolean isParsedLiteralName(QueryModel model, int index) {
        return model.getColumns().getQuick(index).isAliasSynthesized()
                && ctx.selectAst(model, index).type == ExpressionNode.LITERAL;
    }

    // the position of the expression that outputs column index of the grouping: its keys, then its aggregates
    private static int groupedColumnPosition(GroupingPlan grouping, int index) {
        final int keyCount = grouping.getGroupingExpressions().size();
        return index < keyCount
                ? grouping.getGroupingExpressions().getQuick(index).getPosition()
                : grouping.getAggregates().getQuick(index - keyCount).getPosition();
    }

    private static boolean isProjectionReference(ExpressionNode expression, OutputSchema source, OutputSchema scope) {
        return FunctionBinder.qualifierEnd(expression, scope) < 0 && getColumnIndexQuiet(source, expression.token) < 0
                && getColumnIndexQuiet(scope, expression.token) >= 0;
    }

    /**
     * Whether the block joins the sub-query predicates of its WHERE as SEMI and ANTI steps, see
     * {@link JoinedSubqueries}: only the batch engine runs such steps, LATEST ON filters its input by the
     * conjuncts of WHERE before it picks the latest rows, and live view compilation keeps predicates in WHERE
     * so the refresh plan stays a plain windowed scan of the base table.
     */
    private static boolean isSubqueryPredicateJoined(QueryModel source, SqlExecutionContext executionContext) {
        return executionContext.getQueryEngine() == QueryEngine.BATCH
                && !executionContext.isLiveViewCompile()
                && source.getLatestBy().size() == 0;
    }

    /**
     * Whether the block joins the correlated sub-queries that its WHERE reads as values as dependent steps, see
     * {@link JoinedSubqueries#collectValues}: LATEST ON filters its input by the conjuncts of WHERE before it picks the
     * latest rows, and SUBSAMPLE its source, which a step after that input cannot.
     */
    private static boolean isValueSubqueryJoined(QueryModel source) {
        return source.getLatestBy().size() == 0 && source.getSubsample() == null;
    }

    // An object the principal may not see resolves exactly like a missing one. A model expanded from a view reads
    // the tables the view's definition names through the view, whose own visibility SqlParser checked when it
    // expanded the view; any other table, e.g. one a caller substitutes into the view, is read as the caller.
    private boolean isVisible(QueryModel source, TableToken token, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode view = effectiveViewExpr(source);
        return executionContext.getSecurityContext().isTableVisible(token)
                || view != null && TableUtils.getTableFunctionView(view, executionContext).isDependency(token, executionContext.getCairoEngine());
    }

    private @Nullable ExpressionNode effectiveViewExpr(QueryModel source) {
        return ctx.activeViewExpr != null ? ctx.activeViewExpr : source.getViewNameExpr();
    }

    private static boolean isWithinCall(ExpressionNode node) {
        return node.type != ExpressionNode.LITERAL && SqlKeywords.isWithinKeyword(node.token);
    }

    /**
     * The position of a projection column: that of its expression, or, for a sum the projection selects whole and
     * computes from the sum and count of its column, see {@link LogicalPlans#normalisableSumOperation}, that of the
     * sum's operation, which roots the computed value.
     */
    private static int projectedColumnPosition(ProjectPlan project, int index) {
        final BoundExpression expression = project.getExpressions().get(index);
        final GroupingPlan grouping = expression instanceof ColumnExpression column && !column.isCast() ? LogicalPlans.sumNormalisingGrouping(project) : null;
        if (grouping != null) {
            final int aggregateIndex = grouping.getOutput().getColumnIndexById(((ColumnExpression) expression).getColumnId())
                    - grouping.getGroupingExpressions().size();
            final FunctionExpression operation = aggregateIndex < 0 ? null
                    : LogicalPlans.normalisableSumOperation(grouping, grouping.getAggregates().getQuick(aggregateIndex));
            if (operation != null) {
                return operation.getPosition();
            }
        }
        return expression.getPosition();
    }

    private static SetOperationKind setOperationKind(int modelOperation) {
        return switch (modelOperation) {
            case QueryModel.SET_OPERATION_UNION -> SetOperationKind.UNION;
            case QueryModel.SET_OPERATION_UNION_ALL -> SetOperationKind.UNION_ALL;
            case QueryModel.SET_OPERATION_EXCEPT -> SetOperationKind.EXCEPT;
            case QueryModel.SET_OPERATION_EXCEPT_ALL -> SetOperationKind.EXCEPT_ALL;
            case QueryModel.SET_OPERATION_INTERSECT -> SetOperationKind.INTERSECT;
            case QueryModel.SET_OPERATION_INTERSECT_ALL -> SetOperationKind.INTERSECT_ALL;
            default -> throw new IllegalArgumentException("set operation: " + modelOperation);
        };
    }

    private static void validateLatestByColumn(int columnType, int position, CharSequence name) throws SqlException {
        switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.CHAR, ColumnType.SHORT, ColumnType.INT,
                 ColumnType.IPv4,
                 ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.LONG256, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE, ColumnType.SYMBOL,
                 ColumnType.UUID, ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.LONG128 -> {
            }
            default -> throw SqlException.position(position).put(name).put(" (").put(ColumnType.nameOf(columnType))
                    .put("): invalid type, only [BOOLEAN, BYTE, SHORT, INT, LONG, DATE, TIMESTAMP, FLOAT, DOUBLE, LONG128, LONG256, CHAR, STRING, VARCHAR, SYMBOL, UUID, GEOHASH, IPv4] are supported in LATEST ON");
        }
    }

    private static void validateStandaloneConjunct(ExpressionNode expression, BoundExpression predicate) throws SqlException {
        final int type = predicate.getDataType();
        if (type != ColumnType.BOOLEAN && type != ColumnType.NULL) {
            throw SqlException.$(expression.position, "boolean expression expected");
        }
    }

    private int addCursorNode(ExpressionNode node, CharSequence name) {
        final BindScope.CursorScope cursor = ctx.scope().cursor();
        int index = -1;
        for (int i = 0, n = cursor.sources.size(); i < n && index < 0; i++) {
            if (ExpressionNode.compareNodesExact(cursor.sources.getQuick(i), node)) {
                index = i;
            }
        }
        if (index < 0) {
            index = cursor.sources.size();
            cursor.sources.add(node);
            cursor.names.add(name != null ? name : parsedColumnName(node.token));
        }
        cursor.nodes.add(node);
        cursor.sourceIndexes.add(index);
        return index;
    }

    /**
     * Joins each distinct SELECT-list cursor call once and maps every
     * occurrence of the call to the RECORD column that carries the joined row.
     */
    private LogicalPlan bindCursorColumns(LogicalPlan input, CharSequence inputAlias, int position, SqlExecutionContext executionContext) throws SqlException {
        final BindScope.CursorScope cursor = ctx.scope().cursor();
        final JoinPlan join;
        if (input instanceof JoinPlan inputJoin) {
            join = inputJoin;
        } else {
            join = ctx.planNodes.joins.next().of(position);
            join.addInput(ctx.planNodes.joinInputs.next().of(input, JoinKind.CROSS, inputAlias, position));
            join.getOutput().addColumnsFrom(input.getOutput(), inputAlias);
            join.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, 1));
        }
        // a call resolves names over the columns of the input, and not over the RECORD columns of the calls before it
        cursor.callInput.copyFrom(join.getOutput());
        for (int i = 0, n = cursor.sources.size(); i < n; i++) {
            final CharSequence name = uniqueCursorName(cursor.names.getQuick(i), join.getOutput());
            cursor.names.setQuick(i, name);
            ctx.addTableNameFunctionObject(cursor.sources.getQuick(i));
            final FunctionSourcePlan record = ctx.functionSources.bindRecord(
                    cursor.sources.getQuick(i),
                    name,
                    cursor.callInput,
                    ctx.functionBinder,
                    executionContext
            );
            final CharacterStoreEntry entry = ctx.characterStore.newEntry();
            entry.put(QueryModel.SUB_QUERY_ALIAS_PREFIX).put(i + 1);
            final CharSequence alias = entry.toImmutable();
            final JoinInput step = ctx.planNodes.joinInputs.next().of(record, JoinKind.CROSS, alias, position);
            join.getInputs().add(step);
            if (join.getGraph() == null) {
                join.getOrderedInputs().add(step);
            }
            join.getOutput().addColumnsFrom(record.getOutput(), alias);
        }
        for (int i = 0, n = cursor.nodes.size(); i < n; i++) {
            final int columnIndex = getColumnIndexQuiet(join.getOutput(), cursor.names.getQuick(cursor.sourceIndexes.getQuick(i)));
            cursor.columns.add(ctx.planNodes.columns.next().of(join.getOutput().getColumnId(columnIndex), ColumnType.RECORD, cursor.nodes.getQuick(i).position));
        }
        return join;
    }

    /**
     * Binds a filter conjunct over {@code output}, the output of {@code source}; a null source stands for a schema whose
     * columns all come from one source, see {@link #hasSinglePredicateSource(ExpressionNode, OutputSchema, LogicalPlan, CharSequence)}.
     */
    private BoundExpression bindFilterConjunct(ExpressionNode expression, OutputSchema output, @Nullable LogicalPlan source,
                                               CharSequence alias, boolean isAndArgument, SqlExecutionContext executionContext) throws SqlException {
        if (!ctx.functionBinder.isIntrinsicConjunction(expression)) {
            return bindSingleFilterConjunct(expression, output, source, alias, isAndArgument, executionContext);
        }
        final int walkMark = filterAndStack.size();
        final int leafMark = filterAndLeaves.size();
        final int posMark = filterAndPositions.size();
        try {
            filterAndStack.add(expression);
            filterAndTags.add(0);
            while (filterAndStack.size() > walkMark) {
                final int top = filterAndStack.size() - 1;
                final ExpressionNode cur = filterAndStack.getQuick(top);
                final int tag = filterAndTags.getQuick(top);
                filterAndStack.setQuick(top, null);
                filterAndStack.setPos(top);
                filterAndTags.setPos(top);
                if (tag != 0) {
                    filterAndPositions.add(cur.position);
                } else if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    filterAndStack.add(cur.rhs);
                    filterAndTags.add(0);
                    filterAndStack.add(cur);
                    filterAndTags.add(1);
                    filterAndStack.add(cur.lhs);
                    filterAndTags.add(0);
                } else {
                    filterAndLeaves.add(cur);
                }
            }
            BoundExpression acc = bindSingleFilterConjunct(filterAndLeaves.getQuick(leafMark), output, source, alias, true, executionContext);
            for (int i = 1, n = filterAndLeaves.size() - leafMark; i < n; i++) {
                final BoundExpression rhs = bindSingleFilterConjunct(filterAndLeaves.getQuick(leafMark + i), output, source, alias, true, executionContext);
                acc = ctx.combineConjunction(acc, rhs, filterAndPositions.getQuick(posMark + i - 1));
            }
            return acc;
        } finally {
            for (int i = filterAndStack.size() - 1; i >= walkMark; i--) {
                filterAndStack.setQuick(i, null);
            }
            filterAndStack.setPos(walkMark);
            filterAndTags.setPos(walkMark);
            for (int i = filterAndLeaves.size() - 1; i >= leafMark; i--) {
                filterAndLeaves.setQuick(i, null);
            }
            filterAndLeaves.setPos(leafMark);
            filterAndPositions.setPos(posMark);
        }
    }

    private BoundExpression bindSingleFilterConjunct(ExpressionNode expression, OutputSchema output, @Nullable LogicalPlan source,
                                                     CharSequence alias, boolean isAndArgument, SqlExecutionContext executionContext) throws SqlException {
        final IntHashSet nativeTimestampIds = ctx.scope().joinNativeTimestampIds;
        nativeTimestampIds.clear();
        if (hasSinglePredicateSource(expression, output, source, alias)) {
            ctx.copyTimestampScope(output);
        }
        final BoundExpression bound = ctx.functionBinder.bindPredicate(expression, output, alias,
                nativeTimestampIds, isAndArgument ? ColumnType.BOOLEAN : ColumnType.UNDEFINED, executionContext);
        if (!isAndArgument) {
            return bound;
        }
        final BoundExpression predicate = ctx.functionBinder.toBooleanSubquery(bound);
        if (!hasColumnReference(expression)) {
            validateStandaloneConjunct(expression, predicate);
        } else if (predicate.getDataType() != ColumnType.BOOLEAN && predicate.getDataType() != ColumnType.NULL) {
            throw BindContext.nonBooleanConjunct(predicate.getDataType(), predicate.getPosition(), true);
        }
        return predicate;
    }

    private int latestColumnId(OutputSchema output, QueryModel source) {
        final int index = source.getTimestamp() == null ? -1 : getColumnIndexQuiet(output, source.getTimestamp().token);
        return index < 0 ? output.getTimestampColumnId() : output.getColumnId(index);
    }

    private FunctionSourcePlan bindFunctionSource(ExpressionNode expression, SqlExecutionContext executionContext) throws SqlException {
        ctx.addTableNameFunctionObject(expression);
        return ctx.functionSources.bind(expression, ctx.functionBinder, executionContext);
    }

    /**
     * Binds long_sequence(1), the one row that an UNNEST expands when it leads a join, as SqlParser spells it for an
     * UNNEST that leads FROM.
     */
    LogicalPlan bindOneRowSource(int position, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode call = ctx.bindingExpressions.next().of(ExpressionNode.FUNCTION, "long_sequence", 0, position);
        call.paramCount = 1;
        call.rhs = ctx.bindingExpressions.next().of(ExpressionNode.CONSTANT, "1", 0, position);
        return bindFunctionSource(call, executionContext);
    }

    LogicalPlan bindQuery(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        enterModel(model);
        final BindScope scope = ctx.scope();
        final LowerCaseCharSequenceObjHashMap<CharSequence> previousHints = scope.currentHints;
        final LowerCaseCharSequenceObjHashMap<WithClauseModel> previousWithClauses = scope.currentWithClauses;
        final ExpressionNode originatingView = model.getOriginatingViewNameExpr();
        final ExpressionNode previousActiveView = ctx.activeViewExpr;
        final SqlExecutionContext.TableFunctionView previousView = executionContext.getTableFunctionView();
        final BindScope.OuterScope outer = scope.outerOrNull();
        int hiddenOuterMark = -1;
        int previousRequirementPosition = -1;
        boolean hasRequirementPosition = false;
        boolean hasExpandedView = false;
        try {
            if (originatingView != null) {
                // SqlParser.compileViewQuery() stamps the name of every view it expands with the definition it expanded
                assert originatingView.tableFunctionView != null;
                if (outer != null) {
                    hiddenOuterMark = outer.hideAll();
                }
                scope.currentWithClauses = model.getWithClauses();
                previousRequirementPosition = functionParser.getFunctionResolver()
                        .enterExecutionRequirementPosition(originatingView.position);
                hasRequirementPosition = true;
                ctx.addNamedObject(GenericLexer.unquote(originatingView.token));
                ctx.expandedViews.add(originatingView.tableFunctionView);
                hasExpandedView = true;
            } else {
                if (outer != null && model.isCteModel() && model.getCteId() > 0) {
                    hiddenOuterMark = outer.hideCorrelationScopesForCte(model.getCteName(), model.getCteId());
                }
                if (model.getWithClauses().size() > 0) {
                    scope.currentWithClauses = model.getWithClauses();
                }
            }
            scope.currentHints = mergeHints(model, scope.currentHints);
            if (ctx.activeViewExpr == null && model.getViewNameExpr() != null) {
                ctx.activeViewExpr = model.getViewNameExpr();
            }
            if (ctx.activeViewExpr != null) {
                executionContext.setTableFunctionView(TableUtils.getTableFunctionView(ctx.activeViewExpr, executionContext));
            }
            final LogicalPlan bound = bindQueryWithHints(model, executionContext);
            final boolean isHintMaterialized = model.isCteModel() && isMaterializeHintForCte(previousHints, model.getCteName());
            if (isHintMaterialized) {
                final CharSequence unquotedCte = GenericLexer.unquote(model.getCteName());
                ctx.planHints.matchByArgument(SqlHints.MATERIALIZE_HINT, unquotedCte, bound);
                if (executionContext.getQueryEngine() != QueryEngine.BATCH) {
                    ctx.planHints.ignore(SqlHints.MATERIALIZE_HINT, bound, PlanHints.BATCH_ONLY);
                }
            }
            if (executionContext.getQueryEngine() == QueryEngine.BATCH) {
                if (model.isNotMaterialized()) {
                    markNotMaterializedRoot(bound);
                } else if (model.isMaterialized()
                        || isBareMaterializeHint(model)
                        || isHintMaterialized) {
                    bound.markMaterialized();
                    if (model.isCteModel() && model.getCteId() > 0) {
                        bound.setMaterializedCteId(model.getCteId());
                    }
                }
            }
            return bound;
        } finally {
            modelDepth--;
            if (hiddenOuterMark >= 0) {
                outer.restoreHidden(hiddenOuterMark);
            }
            scope.currentHints = previousHints;
            scope.currentWithClauses = previousWithClauses;
            ctx.activeViewExpr = previousActiveView;
            executionContext.setTableFunctionView(previousView);
            if (hasExpandedView) {
                ctx.expandedViews.setPos(ctx.expandedViews.size() - 1);
            }
            if (hasRequirementPosition) {
                functionParser.getFunctionResolver().restoreExecutionRequirementPosition(previousRequirementPosition);
            }
        }
    }

    private LogicalPlan bindQueryBlock(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        enterModel(model);
        final BindScope scope = ctx.scope();
        final LowerCaseCharSequenceObjHashMap<CharSequence> previousHints = scope.currentHints;
        final LowerCaseCharSequenceObjHashMap<WithClauseModel> previousWithClauses = scope.currentWithClauses;
        final CharSequence previousQbName = scope.currentQbName;
        try {
            if (model.getWithClauses().size() > 0) {
                scope.currentWithClauses = model.getWithClauses();
            }
            scope.currentHints = mergeHints(model, scope.currentHints);
            if (model.getNestedModel() != null) {
                scope.currentHints = mergeHints(model.getNestedModel(), scope.currentHints);
            }
            CharSequence rawQb = model.getHints().get(SqlHints.QB_NAME_HINT);
            if (rawQb == null && model.getNestedModel() != null) {
                rawQb = model.getNestedModel().getHints().get(SqlHints.QB_NAME_HINT);
            }
            scope.currentQbName = rawQb != null && !rawQb.isEmpty() ? parseBlockName(rawQb) : null;
            return bindQueryBlockWithHints(model, executionContext);
        } finally {
            modelDepth--;
            scope.currentHints = previousHints;
            scope.currentWithClauses = previousWithClauses;
            scope.currentQbName = previousQbName;
        }
    }

    private LogicalPlan bindQueryBlockWithHints(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final BindScope bindScope = ctx.scope();
        if (model.isPivot()) {
            return pivotBinder.bindPivot(model, executionContext);
        }
        final boolean isOrderBound = !ctx.isSetOperationBranch;
        final QueryModel source = model.getNestedModel();
        if (source == null) {
            throw new IllegalStateException("query block has no source");
        }
        final ExpressionNode subsample = source.getSubsample();
        if (subsample != null && SampleByBinder.SubsampleMethod.of(subsample.token) == SampleByBinder.SubsampleMethod.SDT) {
            if (bindScope.isInsideJoin || source.getJoinModels().size() > 1) {
                throw SqlException.$(subsample.position, "SUBSAMPLE sdt is not supported inside a join");
            }
            if (subsample.paramCount != 2) {
                throw SqlException.$(subsample.position, "sdt() requires exactly 2 arguments: column and compdev");
            }
            if (model.isDistinct() || ctx.hasAggregation(model, source)) {
                throw SqlException.$(subsample.position, "SUBSAMPLE sdt is not supported in an aggregation context");
            }
        }
        validateBlockWindows(model, source);
        validateHaving(model, source);
        ExpressionNode where = copyWhereClause(source);
        if (joinIndex(source, QueryModel.JOIN_WINDOW) > 0) {
            return temporalJoinBinder.bindWindowJoinQuery(model, source, where, executionContext);
        }
        final boolean isHorizonJoin = joinIndex(source, QueryModel.JOIN_HORIZON) > 0;
        final int outerColumnBase = bindScope.outerColumnCount();
        final int valueSubqueryMark = ctx.functionBinder.valueSubqueryMark();
        LogicalPlan sourcePlan;
        if (isHorizonJoin) {
            sourcePlan = temporalJoinBinder.bindHorizonJoin(model, source, where, null, executionContext);
            where = null;
            ctx.promoteNoArgFunctions(model, sourcePlan.getOutput(), null, executionContext);
        } else {
            final int joinedMark = joinBinder.joinedSubqueryMark();
            if (isSubqueryPredicateJoined(source, executionContext)) {
                where = joinBinder.extractSubqueryPredicates(where, isValueSubqueryJoined(source));
            }
            if (isValueSubqueryJoined(source)) {
                joinBinder.collectValueSubqueries(where);
            }
            sourcePlan = bindBlockSource(model, source, where, joinedMark, executionContext);
        }
        nameWholeQuotedColumns(model, sourcePlan.getOutput());
        if (source.getSampleBy() != null && !source.hasGroupingSets()) {
            ctx.retainImplicitTimestamp(sourcePlan);
        }
        if (source.getSampleBy() != null && source.hasGroupingSets()) {
            sampleByBinder.validateGroupingSets(source);
        }
        // Grouping sets repeat the rows of each bucket, which only a grouping over the bucket computes.
        final GroupingPlan sampleBy = source.getSampleBy() == null ? null
                : source.hasGroupingSets() ? ctx.planNodes.aggregates.next() : ctx.planNodes.sampleByPlans.next();
        final BoundExpression sampleByBucket = sampleBy == null ? null
                : sampleByBinder.bindSampleBy(model, source, sourcePlan, sampleBy, executionContext);
        bindScope.resetAliases();
        bindScope.projectionAliasIndexes.clear();

        final LatestByPlan latest = bindSourceLatestBy(sourcePlan, source);
        LogicalPlan input = bindWhere(where, null, sourcePlan, latest, source, executionContext);
        // WHERE has read the sub-queries its block bound before it, see FunctionBinder.addValueSubquery()
        ctx.functionBinder.truncateValueSubqueries(valueSubqueryMark);

        if (source.getSampleBy() != null) {
            input = sampleByBinder.bindSampleByRange(source, input, executionContext);
        }

        if (latest != null) {
            latest.replaceInput(0, input);
            input = latest;
        }

        aggregateBinder.validateGroupByKeys(model, source);
        if (isHorizonJoin) {
            aggregateBinder.validateHorizonGroupBy(model, source, sourcePlan.getOutput());
        }
        if (model.isDistinct() && isOrderBound) {
            aggregateBinder.validateDistinctOrder(model, source, sourcePlan.getOutput());
        }
        windowBinder.validateWindowOrder(model, source);
        final boolean hasWindows = windowBinder.hasWindows(model, source);
        final boolean isWindowOverAggregate = hasWindows
                && !isHorizonJoin
                && source.getSampleBy() == null
                && !executionContext.isLiveViewDefinitionCompile()
                && hasBlockGrouping(model, source)
                && windowBinder.findAggregateOverWindowPosition(model, source) < 0
                && windowBinder.hasAggregateInsideWindow(model, source);
        final boolean groupsDistinct = model.isDistinct() && !hasWindows && aggregateBinder.isDistinctRewritten(model, source);
        if (!isWindowOverAggregate && (!windowBinder.isAggregationFree(model, source) || groupsDistinct)) {
            windowBinder.validateWindowAggregation(model, source);
        }
        if (!hasWindows && model.getNamedWindows().size() > 0 && windowBinder.isLiveViewDefinitionQuery(executionContext)) {
            windowBinder.validateUnreadLiveViewWindows(model, source, input.getOutput(), false, executionContext);
        }
        GroupingPlan windowAggregate = null;
        if (isWindowOverAggregate) {
            final ObjList<ExpressionNode> windowOrderOverrides = bindScope.aggregate().orderExpressions;
            input = aggregateBinder.bindWindowOverAggregateBase(model, source, input, windowBinder, windowOrderOverrides, executionContext);
            LogicalPlan base = input;
            while (!(base instanceof GroupingPlan) && base instanceof UnaryPlan unary) {
                base = unary.getChild();
            }
            windowAggregate = (GroupingPlan) base;
            sourcePlan = input;
            input = windowBinder.bindWindows(model, source, input, windowOrderOverrides, executionContext);
            sourcePlan = input;
            bindScope.resetAliases();
        } else if (hasWindows) {
            input = windowBinder.bindWindows(model, source, input, executionContext);
            if (sampleByBucket != null && windowBinder.isAggregationFree(model, source)) {
                throw SqlException.$(source.getSampleBy().position, "at least one aggregation function must be present in 'select' or 'having' clause");
            }
            sourcePlan = input;
            bindScope.resetAliases();
        }

        if (!isWindowOverAggregate && !model.isDistinct() && model.getColumns().size() == 1
                && !model.getColumns().getQuick(0).isWindowExpression()
                && source.getSampleBy() == null
                && !hasBlockGrouping(model, source)
                && groupingBlock(model, source).getHavingClause() == null
                && bindScope.outerColumnCount() == outerColumnBase
                && isRowCountColumn(model, 0, executionContext)
                && orderBinder.isRowCountOrder(model, 0, source, executionContext)) {
            final LogicalPlan counted = orderBinder.bindRowCount(model, source, input, executionContext);
            return source.getSubsample() == null ? counted : sampleByBinder.bindSubsample(counted, sourcePlan, source, executionContext);
        }

        clearCursorColumns();
        final BindScope.WindowScope window = hasWindows ? bindScope.window() : null;
        if (!isWindowOverAggregate && (ctx.hasAggregation(model, source)
                || groupsDistinct && !windowBinder.hasProjectionReferences(model, sourcePlan.getOutput()))) {
            if (!hasWindows && !isHorizonJoin && collectCursorColumns(model)) {
                input = bindCursorColumns(input, sourceAlias(source), model.getModelPosition(), executionContext);
            }
            final LogicalPlan aggregated = aggregateBinder.bindAggregation(model, source, input,
                    window != null ? window.selectExpressions : null, window != null ? window.orderExpressions : source.getOrderBy(),
                    sampleByBucket, sampleBy, executionContext);
            bindScope.clearTimestampSubqueries();
            return source.getSubsample() == null ? aggregated : bindSubsampleOutput(model, source, sourcePlan, aggregated, executionContext);
        }

        if (isHorizonJoin) {
            aggregateBinder.validateHorizonProjectionOrder(model, source, sourcePlan.getOutput());
        }
        if (subsample != null && !hasWindows && source.getSampleBy() == null && !sampleByBinder.hasSubsampleTimestampProjection(model, source, sourcePlan)) {
            final SampleByBinder.SubsampleMethod method = sampleByBinder.validateSubsampleCall(subsample);
            if (method == SampleByBinder.SubsampleMethod.EXTREMA || method == SampleByBinder.SubsampleMethod.LTTB) {
                sampleByBinder.validateSubsampleSelectValue(subsample.args.getQuick(0), model);
            }
            throw sampleByBinder.subsampleTimestampMissing(source, sourcePlan);
        }
        final HorizonJoinPlan horizon = isHorizonJoin ? (HorizonJoinPlan) sourcePlan : null;
        if (horizon != null) {
            horizon.setConsumer(HorizonJoinPlan.Consumer.PROJECTION);
        }
        if (!hasWindows && collectCursorColumns(model)) {
            input = bindCursorColumns(input, sourceAlias(source), model.getModelPosition(), executionContext);
            sourcePlan = input;
        }
        final int selectScalarMark = ctx.functionBinder.valueSubqueryMark();
        if (!isHorizonJoin && source.getSubsample() == null) {
            final LogicalPlan withScalars = bindSelectScalarSubqueries(
                    model,
                    input,
                    window != null ? window.selectExpressions : null,
                    sourceAlias(source),
                    windowAggregate,
                    sourceAlias(source),
                    false,
                    executionContext
            );
            if (withScalars != input) {
                input = withScalars;
                sourcePlan = input;
            }
        }
        try {
            final ProjectPlan project = ctx.planNodes.projects.next().of(input, model.getModelPosition());
            if (model.isArtificialStar()) {
                project.markImplied();
            }
            bindScope.preferredTimestampColumnId = -1;
            bindScope.sourceProjectionIndexes.setAll(sourcePlan.getOutput().getColumnCount(), -1);
            final OutputSchema referenceScope = hasWindows ? windowReferenceScope(model, sourcePlan.getOutput(), sourceAlias(source))
                    : windowBinder.hasProjectionReferences(model, sourcePlan.getOutput()) ? projectionReferenceScope(sourcePlan.getOutput(), sourceAlias(source)) : null;
            // Qualified sources can hold distinct columns of one name. A virtual projection names a
            // plain column after its translating alias, which an earlier function argument may take.
            final BindScope.TranslatingAliases translating = !hasWindows && referenceScope == null
                    && sourcePlan.getOutput().hasColumnQualifiers() && hasComputedColumn(model) ? bindScope.translatingAliases() : null;
            if (translating != null) {
                translating.clear();
            }
            if (!hasWindows) {
                validateTimestampOffset(model, sourcePlan, sourceAlias(source), ctx.functionFactoryCache);
            }
            final OutputSchema output = sourcePlan.getOutput();
            final OutputSchema bindingScope = hasWindows ? ctx.windowBindingScope(output) : output;
            final boolean hasComputedProjection = hasComputedColumn(model);
            final BindScope.CursorScope cursorScope = bindScope.cursorOrNull();
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                final QueryColumn column = model.getColumns().getQuick(i);
                final ExpressionNode expression = window != null ? window.selectExpressions.getQuick(i) : ctx.selectAst(model, i);
                if (expression.isWildcard()) {
                    boolean hasMatch = false;
                    for (int k = 0, count = output.getColumnCount(); k < count; k++) {
                        final int index = horizon != null ? TemporalJoinBinder.horizonWildcardIndex(horizon, k) : k;
                        if (isWildcardColumn(expression, output, index, sourceAlias(source))) {
                            ctx.addWildcardProjection(project, output, index, expression.position);
                            if (isHorizonJoin && index == output.getTimestampIndex()) {
                                bindScope.preferredTimestampColumnId = project.getOutput().getColumnId(project.getExpressions().size() - 1);
                            }
                            hasMatch = true;
                        }
                    }
                    if (!hasMatch && Chars.indexOfLastUnquoted(expression.token, '.') >= 0) {
                        throw SqlException.$(expression.position, "invalid table alias");
                    }
                    continue;
                }
                if (!hasWindows && bindScope.hasOuterScopes()) {
                    validateOuterNames(expression, model, i, output, sourceAlias(source));
                }
                final int cursorSource = cursorScope != null && i < cursorScope.projectionSources.size()
                        ? cursorScope.projectionSources.getQuick(i) : -1;
                final int aliasIndex = window != null && window.aliasIds.getQuick(i) >= 0
                        ? output.getColumnIndexById(window.aliasIds.getQuick(i)) : -1;
                final int index = bindSelectColumn(project, output, bindingScope, source, column, ctx.selectName(model, i), ctx.selectAlias(model, i),
                        expression, aliasIndex, cursorSource, referenceScope, translating, null, ColumnType.UNDEFINED, executionContext);
                final int last = project.getExpressions().size() - 1;
                if (isHorizonJoin && index >= 0 && index == output.getTimestampIndex()
                        && (bindScope.preferredTimestampColumnId < 0 || TemporalJoinBinder.isExactHorizonColumn(expression, output, index))) {
                    bindScope.preferredTimestampColumnId = project.getOutput().getColumnId(last);
                }
                if (!isHorizonJoin && hasComputedProjection && index >= 0 && index == output.getTimestampIndex()
                        && !QualifiedNames.unqualifiedEquals(expression, output, output.getColumnName(index))) {
                    // Ordinary computed SELECTs preserve designation only under the source spelling.
                    // Horizon streams resolve timestamp identity independently of its spelling.
                    bindScope.addNonTimestampReferenceId(project.getOutput().getColumnId(last));
                }
                // a window query computes the column below its windows and projects it here by reference
                if (ColumnType.isCursor(project.getExpressions().getQuick(last).getDataType())) {
                    throw SqlException.$(column.getAst().position, "cursor function cannot be used as a column [column=").put(project.getOutput().getColumnName(last)).put(']');
                }
            }

            final IntList windowOrderColumnIds = isWindowOverAggregate ? bindScope.aggregate().orderColumnIds : null;
            final ObjList<ExpressionNode> windowOrderExpressions = window != null ? window.orderExpressions : null;
            final LogicalPlan result;
            if (source.getSubsample() != null) {
                orderBinder.designateTimestamp(project);
                if (model.isDistinct()) {
                    final LogicalPlan distinct = aggregateBinder.bindDistinct(model, source, sourcePlan, project, windowOrderExpressions, windowOrderColumnIds, executionContext);
                    result = bindSubsampleOutput(model, source, sourcePlan, distinct, executionContext);
                } else {
                    final LogicalPlan sampled = isOrderBound && source.getOrderBy().size() > 0
                            ? orderBinder.bindOutputOrder(model, sourcePlan, project, source, sourceAlias(source),
                            windowOrderExpressions, windowOrderColumnIds, executionContext)
                            : sampleByBinder.bindSubsample(project, sourcePlan, source, executionContext);
                    result = orderBinder.bindLimit(sampled, model, isOrderBound, executionContext);
                }
            } else if (model.isDistinct()) {
                result = orderBinder.bindLimit(aggregateBinder.bindDistinct(model, source, sourcePlan, project, windowOrderExpressions, windowOrderColumnIds, executionContext), model, isOrderBound, executionContext);
            } else {
                final boolean isOutputOrdered = isWindowOverAggregate && source.getOrderBy().size() > 0
                        || hasComputedOrder(project, source)
                        || source.getOrderBy().size() > 0 && (!LogicalPlans.isColumnReferenceProjection(project) || sourcePlan instanceof JoinPlan
                        || sourcePlan instanceof SetOperationPlan && isSelectedOrder(project, source, sourcePlan.getOutput(), sourceAlias(source)))
                        || source.getOrderBy().size() > 0 && LogicalPlans.hasRepeatedColumn(project, tmpIds) && hasProjectedOrder(project, source);
                result = orderBinder.finishProjection(model, sourcePlan, project, source, sourceAlias(source),
                        windowOrderExpressions, windowOrderColumnIds, isOrderBound, isOutputOrdered, true, executionContext);
            }
            if (windowAggregate != null && windowAggregate.hasGroupingSets()) {
                aggregateBinder.rejectCorrelatedGroupingSets(result, model, source, groupingBlock(model, source).getGroupBy());
            }
            return result;
        } finally {
            ctx.functionBinder.truncateValueSubqueries(selectScalarMark);
        }
    }

    private static boolean isNativeBooleanLogicalParent(@Nullable ExpressionNode parent) {
        if (parent == null || parent.type != ExpressionNode.OPERATION) {
            return false;
        }
        if (parent.paramCount == 1 && SqlKeywords.isNotKeyword(parent.token)) {
            return true;
        }
        return parent.paramCount == 2
                && (SqlKeywords.isAndKeyword(parent.token) || SqlKeywords.isOrKeyword(parent.token));
    }

    private static boolean isNativeBooleanCursorOperand(boolean isLogicalParent, OutputSchema queryOutput, int valueIndex) {
        return isLogicalParent
                && queryOutput.getColumnCount() == 1
                && valueIndex == 0
                && ColumnType.tagOf(queryOutput.getColumnType(0)) == ColumnType.BOOLEAN;
    }

    private void collectSelectScalarSubqueries(
            @Nullable ExpressionNode node,
            @Nullable ExpressionNode parent,
            boolean isAggregateContext,
            int base
    ) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.QUERY) {
            final boolean isLogicalParent = isNativeBooleanLogicalParent(parent);
            for (int i = base, n = selectScalarNodes.size(); i < n; i++) {
                if (selectScalarNodes.getQuick(i).queryModel == node.queryModel) {
                    if (!isLogicalParent) {
                        selectScalarLogicalParents.setQuick(i, 0);
                    }
                    return;
                }
            }
            selectScalarNodes.add(node);
            selectScalarLogicalParents.add(isLogicalParent ? 1 : 0);
            return;
        }
        if (isAggregateContext && ctx.isAggregate(node)) {
            return;
        }
        if (SqlKeywords.isCastKeyword(node.token) || Chars.equals(node.token, "::")) {
            return;
        }
        if (node.type == ExpressionNode.FUNCTION
                && (SqlKeywords.isExistsKeyword(node.token) || Chars.equalsIgnoreCase(node.token, "wait_wal_table"))) {
            return;
        }
        final boolean isIn = (node.type == ExpressionNode.FUNCTION || node.type == ExpressionNode.SET_OPERATION)
                && SqlKeywords.isInKeyword(node.token);
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            final ExpressionNode operand = node.operandAt(i);
            if (!(isIn && n == 2 && i == 1) || operand == null || operand.type != ExpressionNode.QUERY) {
                collectSelectScalarSubqueries(operand, node, isAggregateContext, base);
            }
        }
    }

    LogicalPlan bindImplicitGroupingScalarSubqueries(
            QueryModel model,
            LogicalPlan input,
            ObjList<ExpressionNode> selectExpressions,
            @Nullable CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (executionContext.getQueryEngine() != QueryEngine.BATCH) {
            return input;
        }
        final boolean isSkipUncorrelatedLift = executionContext.isMatViewCompile()
                || executionContext.isLiveViewCompile()
                || (ctx.scope().hasEnclosingScopes() && isKeylessAggregate(input));
        final OutputSchema inputOutput = input.getOutput();
        final OutputSchema correlationScope = inputOutput.hasColumnQualifiers()
                ? inputOutput
                : lateralBinder.correlationScope(inputOutput, inputAlias);
        JoinPlan join = null;
        int liftedIndex = 0;
        final int base = selectScalarNodes.size();
        final int liftedBase = liftedGroupingModels.size();
        try {
            for (int e = 0, en = selectExpressions.size(); e < en; e++) {
                final ExpressionNode expression = selectExpressions.getQuick(e);
                if (expression == null
                        || ctx.hasAggregate(expression)
                        || !AggregateBinder.hasQuery(expression)
                        || !AggregateBinder.hasColumnOutsideQueries(expression)) {
                    continue;
                }
                collectSelectScalarSubqueries(expression, null, true, base);
                if (selectScalarNodes.size() == base) {
                    continue;
                }
                try {
                    for (int i = base, n = selectScalarNodes.size(); i < n; i++) {
                        final ExpressionNode queryNode = selectScalarNodes.getQuick(i);
                        boolean isAlreadyLifted = false;
                        for (int l = liftedBase, ln = liftedGroupingModels.size(); l < ln; l++) {
                            if (liftedGroupingModels.getQuick(l) == queryNode.queryModel) {
                                isAlreadyLifted = true;
                                break;
                            }
                        }
                        if (isAlreadyLifted) {
                            continue;
                        }
                        final Subquery sub = ctx.functionBinder.bindValueSubquery(queryNode, correlationScope, executionContext);
                        final LogicalPlan query = sub.getRoot();
                        final OutputSchema queryOutput = query.getOutput();
                        final int valueIndex = JoinBinder.visibleColumnIndex(queryOutput);
                        if (sub.isCorrelated()) {
                            if (valueIndex < 0) {
                                throw SqlException.$(queryNode.position, "select must provide exactly one column");
                            }
                            if (!LogicalPlans.isAtMostOneRow(query)) {
                                throw SqlException.$(queryNode.position, "correlated scalar sub-query must return at most one row: aggregate without GROUP BY or LIMIT 1");
                            }
                            if (joinBinder.hasCorrelatedWindow(query)) {
                                throw SqlException.$(queryNode.position, "window functions are not supported in a correlated scalar sub-query");
                            }
                        } else {
                            if (isSkipUncorrelatedLift
                                    || valueIndex < 0
                                    || !JoinBinder.isAtMostOneRowSubquery(query, queryNode.queryModel)
                                    || isNativeBooleanCursorOperand(selectScalarLogicalParents.getQuick(i) != 0, queryOutput, valueIndex)) {
                                // Keep the already-bound uncorrelated subquery attached so bindSubquery()
                                // reuses it instead of re-binding and opening duplicate table-function factories.
                                ctx.functionBinder.addValueSubquery(queryNode.queryModel, sub, -1);
                                continue;
                            }
                            ctx.functionBinder.detachValueSubquery(sub);
                        }
                        liftedGroupingModels.add(queryNode.queryModel);
                        if (join == null) {
                            final int pos = model.getModelPosition();
                            join = ctx.planNodes.joins.next().of(pos);
                            final CharSequence preserveAlias = inputOutput.hasColumnQualifiers() ? null : inputAlias;
                            join.addInput(ctx.planNodes.joinInputs.next().of(input, JoinKind.CROSS, preserveAlias, pos));
                            join.getOutput().addColumnsFrom(inputOutput, preserveAlias);
                            join.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, 1));
                        }
                        final CharacterStoreEntry aliasEntry = ctx.characterStore.newEntry();
                        aliasEntry.put(QueryModel.SUB_QUERY_ALIAS_PREFIX).put("g").put(liftedIndex++);
                        final CharSequence alias = aliasEntry.toImmutable();
                        final JoinKind kind = !sub.isCorrelated() && JoinBinder.isGuaranteedSingleRow(query)
                                ? JoinKind.CROSS : JoinKind.LEFT_OUTER;
                        final JoinInput step = ctx.planNodes.joinInputs.next().of(query, kind, alias, queryNode.position);
                        step.setSubquery(true);
                        step.setExpressionSubquery(sub);
                        if (sub.isCorrelated()) {
                            step.setDependent(true);
                        }
                        join.addInput(step);
                        final OutputSchema joinOutput = join.getOutput();
                        for (int k = 0, m = queryOutput.getColumnCount(); k < m; k++) {
                            joinOutput.addColumnAs(queryOutput, k, queryOutput.getColumnId(k), queryOutput.getColumnName(k), false, alias);
                        }
                        ctx.functionBinder.addValueSubquery(queryNode.queryModel, sub, queryOutput.getColumnId(valueIndex));
                    }
                } finally {
                    for (int i = selectScalarNodes.size() - 1; i >= base; i--) {
                        selectScalarNodes.setQuick(i, null);
                    }
                    selectScalarNodes.setPos(base);
                    selectScalarLogicalParents.setPos(base);
                }
            }
            return join != null ? join : input;
        } finally {
            for (int l = liftedGroupingModels.size() - 1; l >= liftedBase; l--) {
                liftedGroupingModels.setQuick(l, null);
            }
            liftedGroupingModels.setPos(liftedBase);
            for (int i = selectScalarNodes.size() - 1; i >= base; i--) {
                selectScalarNodes.setQuick(i, null);
            }
            selectScalarNodes.setPos(base);
            selectScalarLogicalParents.setPos(base);
        }
    }

    LogicalPlan bindSelectScalarSubqueries(
            QueryModel model,
            LogicalPlan input,
            @Nullable ObjList<ExpressionNode> selectExpressions,
            @Nullable CharSequence inputAlias,
            @Nullable GroupingPlan grouping,
            @Nullable CharSequence correlationAlias,
            boolean isAggregateContext,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (executionContext.getQueryEngine() != QueryEngine.BATCH) {
            return input;
        }
        final boolean isSkipUncorrelatedLift = executionContext.isMatViewCompile()
                || executionContext.isLiveViewCompile()
                || (ctx.scope().hasEnclosingScopes() && isKeylessAggregate(input));
        final int base = selectScalarNodes.size();
        try {
            if (selectExpressions != null) {
                for (int i = 0, n = selectExpressions.size(); i < n; i++) {
                    collectSelectScalarSubqueries(selectExpressions.getQuick(i), null, isAggregateContext, base);
                }
            } else {
                for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                    collectSelectScalarSubqueries(ctx.selectAst(model, i), null, isAggregateContext, base);
                }
            }
            if (selectScalarNodes.size() == base) {
                return input;
            }
            final OutputSchema inputOutput = input.getOutput();
            final OutputSchema correlationScope = grouping != null
                    ? lateralBinder.groupingCorrelationScope(grouping, correlationAlias)
                    : inputOutput.hasColumnQualifiers()
                      ? inputOutput
                      : lateralBinder.correlationScope(inputOutput, inputAlias);
            JoinPlan join = null;
            for (int i = base, n = selectScalarNodes.size(); i < n; i++) {
                final ExpressionNode queryNode = selectScalarNodes.getQuick(i);
                final Subquery subquery = ctx.functionBinder.bindValueSubquery(queryNode, correlationScope, executionContext);
                final LogicalPlan query = subquery.getRoot();
                final OutputSchema queryOutput = query.getOutput();
                final int valueIndex = JoinBinder.visibleColumnIndex(queryOutput);
                if (valueIndex < 0) {
                    if (subquery.isCorrelated()) {
                        throw SqlException.$(queryNode.position, "select must provide exactly one column");
                    }
                    ctx.functionBinder.addValueSubquery(queryNode.queryModel, subquery, -1);
                    continue;
                }
                if (!LogicalPlans.isAtMostOneRow(query)) {
                    if (subquery.isCorrelated()) {
                        throw SqlException.$(queryNode.position, "correlated scalar sub-query must return at most one row: aggregate without GROUP BY or LIMIT 1");
                    }
                    ctx.functionBinder.addValueSubquery(queryNode.queryModel, subquery, -1);
                    continue;
                }
                if (subquery.isCorrelated() && joinBinder.hasCorrelatedWindow(query)) {
                    throw SqlException.$(queryNode.position, "window functions are not supported in a correlated scalar sub-query");
                }
                if (!subquery.isCorrelated()) {
                    if (isSkipUncorrelatedLift
                            || isNativeBooleanCursorOperand(selectScalarLogicalParents.getQuick(i) != 0, queryOutput, valueIndex)) {
                        ctx.functionBinder.addValueSubquery(queryNode.queryModel, subquery, -1);
                        continue;
                    }
                    ctx.functionBinder.detachValueSubquery(subquery);
                }
                if (join == null) {
                    final int pos = model.getModelPosition();
                    join = ctx.planNodes.joins.next().of(pos);
                    final CharSequence preserveAlias = inputOutput.hasColumnQualifiers() ? null : inputAlias;
                    join.addInput(ctx.planNodes.joinInputs.next().of(input, JoinKind.CROSS, preserveAlias, pos));
                    join.getOutput().addColumnsFrom(inputOutput, preserveAlias);
                    join.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, 1));
                }
                final CharacterStoreEntry aliasEntry = ctx.characterStore.newEntry();
                aliasEntry.put(QueryModel.SUB_QUERY_ALIAS_PREFIX).put("s").put(i - base);
                final CharSequence alias = aliasEntry.toImmutable();
                final JoinKind kind = !subquery.isCorrelated() && JoinBinder.isGuaranteedSingleRow(query)
                        ? JoinKind.CROSS : JoinKind.LEFT_OUTER;
                final JoinInput step = ctx.planNodes.joinInputs.next().of(query, kind, alias, queryNode.position);
                step.setSubquery(true);
                step.setExpressionSubquery(subquery);
                if (subquery.isCorrelated()) {
                    step.setDependent(true);
                }
                join.addInput(step);
                final OutputSchema joinOutput = join.getOutput();
                for (int k = 0, m = queryOutput.getColumnCount(); k < m; k++) {
                    joinOutput.addColumnAs(queryOutput, k, queryOutput.getColumnId(k), queryOutput.getColumnName(k), false, alias);
                }
                ctx.functionBinder.addValueSubquery(queryNode.queryModel, subquery, queryOutput.getColumnId(valueIndex));
            }
            return join != null ? join : input;
        } finally {
            for (int i = selectScalarNodes.size() - 1; i >= base; i--) {
                selectScalarNodes.setQuick(i, null);
            }
            selectScalarNodes.setPos(base);
            selectScalarLogicalParents.setPos(base);
        }
    }

    private static boolean isKeylessAggregate(LogicalPlan plan) {
        LogicalPlan cur = plan;
        while (cur instanceof FilterPlan || cur instanceof ProjectPlan || cur instanceof SortPlan || cur instanceof FillPlan) {
            cur = cur.inputAt(0);
        }
        return cur instanceof AggregatePlan aggregate
                && aggregate.isSingleGroup()
                && aggregate.getBucketKeyIndex() < 0;
    }

    private LogicalPlan bindQueryWithHints(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        if (model.getUnionModel() == null) {
            final LogicalPlan show = bindShow(model, executionContext);
            if (show != null) {
                return show;
            }
        }
        final boolean wasSetOperationBranch = ctx.isSetOperationBranch;
        ctx.isSetOperationBranch = false;
        try {
            return bindSetOperation(model, executionContext);
        } finally {
            ctx.isSetOperationBranch = wasSetOperationBranch;
        }
    }

    /**
     * Adds the table column at {@code columnIndex} to the output of the scan, see {@link #bindTableColumn}, and to the
     * indexed columns of the scan when {@code isIndexed}.
     */
    private void bindScanColumn(ScanPlan scan, int columnIndex, CharSequence name, int type, boolean isSymbolTableStatic, boolean isIndexed,
                                boolean isTimestamp) {
        final OutputSchema output = scan.getOutput();
        bindTableColumn(output, name, type, isSymbolTableStatic, isTimestamp);
        scan.getSourceColumnIndexes().add(columnIndex);
        if (isIndexed) {
            scan.getIndexedColumnIds().add(output.getColumnId(output.getColumnCount() - 1));
        }
        if (isTimestamp) {
            scan.setNativeTimestamp(output.getTimestampColumnId(), type, columnIndex);
        }
    }

    private LogicalPlan bindSetOperation(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        if (model.getUnionModel() == null) {
            return bindQueryBlock(model, executionContext);
        }
        final LogicalPlan show = bindShow(model, executionContext);
        final CharSequence setOpRfHint = scope.currentHints != null ? scope.currentHints.get(SqlHints.RUNTIME_FILTER_HINT) : null;
        LogicalPlan result = show != null ? show : bindSetOperationBranch(model, 0, executionContext);
        scope.currentHints = withoutPlanHints(scope.currentHints, model.getHints());
        QueryModel branch = model;
        for (int branchIndex = 1; branch.getUnionModel() != null; branchIndex++) {
            final QueryModel next = branch.getUnionModel();
            final LogicalPlan nextShow = bindShow(next, executionContext);
            LogicalPlan right = nextShow != null ? nextShow : bindSetOperationBranch(next, branchIndex, executionContext);
            final boolean isContinuingUnion = next.getUnionModel() != null
                    && (next.getSetOperationType() == QueryModel.SET_OPERATION_UNION
                    || next.getSetOperationType() == QueryModel.SET_OPERATION_UNION_ALL);
            final SetOperationPlan operation = ctx.planNodes.setOperations.next().of(
                    result, right, setOperationKind(branch.getSetOperationType()), branch.getModelPosition(), next.getModelPosition(), !isContinuingUnion
            );
            operation.setRuntimeFilterHint(setOpRfHint);
            SetOperationBinder.resolveTypes(ctx, operation, tmpOutputColumns);
            for (int i = 0, n = tmpOutputColumns.size(); i < n; i++) {
                operation.getOutput().add(ctx.planNodes.nextColumnId(), result.getOutput().getColumnName(i), tmpOutputColumns.getQuick(i), result.getOutput().isVisible(i));
                operation.getOutput().setSymbolTableStatic(i, SetOperationBinder.isSymbolTableStatic(operation, i));
                if ((scope.intrinsicTimestampColumnIds.contains(result.getOutput().getColumnId(i))
                        || scope.intrinsicTimestampColumnIds.contains(right.getOutput().getColumnId(i)))
                        && LogicalPlans.canPushSetTimestamp(operation, i)) {
                    scope.intrinsicTimestampColumnIds.add(operation.getOutput().getColumnId(i));
                }
            }
            operation.getOutput().setTimestampIndex(operation.derivedTimestampIndex());
            result = operation;
            branch = next;
        }
        // The parser places trailing ORDER BY/LIMIT on the last branch. They
        // constrain the whole set; bind them without moving or rebuilding AST nodes.
        final QueryModel ordering = branch.getNestedModel();
        if (ordering != null && ordering.getOrderBy().size() > 0) {
            scope.resetAliases();
            scope.projectionAliasIndexes.clear();
            scope.sourceProjectionIndexes.setAll(result.getOutput().getColumnCount(), -1);
            final ProjectPlan projection = ctx.planNodes.projects.next().of(result, model.getModelPosition());
            for (int i = 0, n = result.getOutput().getColumnCount(); i < n; i++) {
                ctx.addProjection(projection, result.getOutput(), i, result.getOutput().getColumnName(i), getOutputColumnPosition(result, i), true);
            }
            result = orderBinder.bindProjectionOrder(null, result, projection, ordering, null, null,
                    true, hasComputedOrder(projection, ordering), true, executionContext);
        }
        return orderBinder.bindLimit(result, branch, executionContext);
    }

    /**
     * Binds the branch at the index of its set operation chain, which nests one model level below the branch before
     * it.
     */
    private LogicalPlan bindSetOperationBranch(QueryModel model, int branchIndex, SqlExecutionContext executionContext) throws SqlException {
        ctx.isSetOperationBranch = true;
        modelDepth += branchIndex;
        try {
            return bindQueryBlock(model, executionContext);
        } finally {
            modelDepth -= branchIndex;
            ctx.isSetOperationBranch = false;
        }
    }

    private LogicalPlan bindShow(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        if (model.getShowKind() == -1) {
            return null;
        }
        final ExpressionNode object = model.getTableNameExpr();
        if (object != null && object.type == ExpressionNode.LITERAL) {
            ctx.addNamedObject(GenericLexer.unquote(object.token));
        }
        return ctx.functionSources.bindShow(model, executionContext, parserCallback);
    }

    private LogicalPlan bindSourceWithHints(QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        if (source.isPivot()) {
            return bindColumnAliases(pivotBinder.bindPivot(source, executionContext), source);
        }
        if (source.getNestedModel() != null) {
            temporalJoinBinder.validateTimestampOffsetUnit(source, ctx.functionFactoryCache);
            return bindTimestamp(bindQuery(source.getNestedModel(), executionContext), source);
        } else if (source.getTableNameExpr() != null && source.getTableNameExpr().type == ExpressionNode.FUNCTION) {
            final FunctionSourcePlan functionSource = bindFunctionSource(source.getTableNameExpr(), executionContext);
            functionSource.setBindingAlias(sourceAlias(source));
            functionSource.setQbName(ctx.scope().currentQbName);
            return bindTimestamp(functionSource, source);
        } else {
            final ExpressionNode tableName = source.getTableNameExpr();
            if (tableName == null || tableName.type != ExpressionNode.LITERAL) {
                throw new IllegalStateException("source has no table name");
            }
            final CharSequence quoted = GenericLexer.unquote(tableName.token);
            final boolean isRowIdSuppressed = Chars.startsWith(quoted, QueryModel.NO_ROWID_MARKER);
            final CharSequence name = isRowIdSuppressed ? quoted.subSequence(QueryModel.NO_ROWID_MARKER.length(), quoted.length()) : quoted;
            if (name.isEmpty()) {
                throw SqlException.$(tableName.position, "come on, where is the table name?");
            }
            final TableToken token = executionContext.getTableTokenIfExists(name);
            if (token == null || !isVisible(source, token, executionContext)) {
                // As in table enumeration, a missing table name can denote a
                // zero-argument catalogue function. Keep the parser AST unchanged.
                final ExpressionNode call = ctx.bindingExpressions.next().of(ExpressionNode.FUNCTION, name,
                        tableName.precedence, tableName.position);
                // the name stays a dependency of a view: a table that takes it later replaces the function
                ctx.addNamedObject(name);
                final FunctionSourcePlan functionSource;
                try {
                    functionSource = bindFunctionSource(call, executionContext);
                } catch (SqlException e) {
                    if (e.isFunctionNotAllowed()) {
                        throw e;
                    }
                    throw SqlException.tableDoesNotExist(tableName.position, name);
                }
                functionSource.setBindingAlias(sourceAlias(source));
                functionSource.setQbName(ctx.scope().currentQbName);
                return bindTimestamp(functionSource, source);
            }
            if (source.isUpdate()) {
                final ScanPlan scan = updateBinder.bindTarget(source, tableName, token, executionContext);
                scan.setRandomAccess(!isRowIdSuppressed);
                return bindTimestamp(scan, source);
            }
            assert !token.isView();
            final MetadataCache.ExpiryPolicyInfo expiryPolicy = expiryReadBinder.policyOf(token, tableName.position, executionContext);
            final PlanTable table = ctx.planTables.acquire(token, tableName.position, executionContext);
            if (ctx.valueSubqueryDepth == 0) {
                table.markReadByPlan();
            }
            final String expiryPredicate = expiryPolicy == null ? null : expiryReadBinder.predicateAt(expiryPolicy, table.getMetadataVersion());
            if (expiryPredicate != null && ExpiryReadBinder.isQueryPolicy(expiryPredicate)) {
                return bindTimestamp(expiryReadBinder.bindQueryRead(table.getTableToken(), expiryPolicy, effectiveViewExpr(source), tableName.position, executionContext), source);
            }
            final ScanPlan scan = bindScan(source, tableName, table.getTableToken(), table.getMetadataVersion(), executionContext);
            bindScanColumns(scan, table);
            // the marker names the table a policy reads, and that read keeps its row ids
            scan.setRandomAccess(!isRowIdSuppressed || expiryPredicate != null);
            if (expiryPredicate != null) {
                return bindTimestamp(expiryReadBinder.bindScanRead(scan, expiryPolicy, tableName.position, executionContext), source);
            }
            return bindTimestamp(scan, source);
        }
    }

    private LogicalPlan bindSubsampleOutput(
            QueryModel model, QueryModel source, LogicalPlan sourcePlan, LogicalPlan input, SqlExecutionContext executionContext
    ) throws SqlException {
        final boolean isOrderBound = !ctx.isSetOperationBranch;
        final LogicalPlan result;
        if (isOrderBound && source.getOrderBy().size() > 0) {
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                final ExpressionNode order = source.getOrderBy().getQuick(i);
                if (order.type == ExpressionNode.LITERAL && FunctionBinder.findColumn(order, input.getOutput(), sourceAlias(source)) == -1) {
                    if (FunctionBinder.hasUnknownQualifier(order, input.getOutput(), sourceAlias(source))) {
                        throw FunctionBinder.invalidQualifier(order.position);
                    }
                    throw orderNotSelected(order);
                }
            }
            final ProjectPlan projection = ctx.identityProjection(input, model.getModelPosition());
            projection.setPosition(source.getSubsamplePosition());
            result = sampleByBinder.bindSubsample(orderBinder.bindSubsampleInputOrder(model, input, projection, source, sourceAlias(source), executionContext),
                    sourcePlan, source, executionContext);
        } else {
            result = sampleByBinder.bindSubsample(input, sourcePlan, source, executionContext);
        }
        return orderBinder.bindLimit(result, model, isOrderBound, executionContext);
    }

    /**
     * Adds a column of a table to {@code output}, as a read of the table lists it: a new column id, the symbol table
     * capability of the column and, for the designated timestamp, the designation and the native timestamp provenance
     * a filter of the read parses timestamp literals at.
     */
    private void bindTableColumn(OutputSchema output, CharSequence name, int type, boolean isSymbolTableStatic, boolean isTimestamp) {
        output.add(ctx.planNodes.nextColumnId(), name, type, true);
        output.setSymbolTableStatic(output.getColumnCount() - 1, isSymbolTableStatic);
        if (isTimestamp) {
            output.setTimestampIndex(output.getColumnCount() - 1);
            ctx.scope().intrinsicTimestampColumnIds.add(output.getTimestampColumnId());
        }
    }

    /**
     * Renames the first visible columns of the source {@code input} binds to the names of the column alias list of
     * {@code source}, as FROM (...) alias (c1, c2) spells it: a projection of the visible columns under fresh ids,
     * which keeps the designated timestamp. Returns {@code input} when the source has no such list.
     */
    private LogicalPlan bindColumnAliases(LogicalPlan input, QueryModel source) throws SqlException {
        final ObjList<ExpressionNode> aliases = source.getSourceColumnAliases();
        final int aliasCount = aliases.size();
        if (aliasCount == 0) {
            return input;
        }
        final OutputSchema output = input.getOutput();
        int visibleCount = 0;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (output.isVisible(i)) {
                visibleCount++;
            }
        }
        if (aliasCount > visibleCount) {
            throw SqlException.$(aliases.getQuick(visibleCount).position, source.getAlias().token)
                    .put(" has ").put(visibleCount).put(" columns available but ").put(aliasCount).put(" columns specified");
        }
        final int position = aliases.getQuick(0).position;
        final ProjectPlan renamed = ctx.planNodes.projects.next().of(input, position);
        final OutputSchema renamedOutput = renamed.getOutput();
        for (int i = 0, n = output.getColumnCount(), visible = 0; i < n; i++) {
            if (!output.isVisible(i)) {
                continue;
            }
            final ExpressionNode alias = visible < aliasCount ? aliases.getQuick(visible) : null;
            final CharSequence name = alias != null ? alias.token : output.getColumnName(i);
            final int earlier = getColumnIndexQuiet(renamedOutput, name);
            // an alias repeats an earlier name, or a column that keeps its name repeats an alias
            if (earlier > -1 && (alias != null || earlier < aliasCount)) {
                throw SqlException.duplicateColumn(alias != null ? alias.position : aliases.getQuick(earlier).position, name);
            }
            renamed.getExpressions().add(ctx.planNodes.columns.next().of(output.getColumnId(i), output.getColumnType(i), position));
            renamedOutput.addColumnAs(output, i, ctx.planNodes.nextColumnId(), name, true);
            final int last = renamedOutput.getColumnCount() - 1;
            ctx.inheritTimestampBinding(output.getColumnId(i), renamedOutput.getColumnId(last));
            if (i == output.getTimestampIndex()) {
                renamedOutput.setTimestampIndex(last);
            }
            visible++;
        }
        return renamed;
    }

    private LogicalPlan bindTimestamp(LogicalPlan input, QueryModel source) throws SqlException {
        input = bindColumnAliases(input, source);
        final ExpressionNode timestamp = source.getTimestamp();
        if (timestamp == null) {
            return input;
        }
        input = orderBinder.projectBeforeDeclaredOrder(input);
        final OutputSchema output = input.getOutput();
        final int index = getColumnIndexQuiet(output, timestamp.token);
        if (index < 0) {
            throw SqlException.invalidColumn(timestamp.position, timestamp.token);
        }
        if (!ColumnType.isTimestamp(output.getColumnType(index))) {
            throw SqlException.$(timestamp.position, "not a TIMESTAMP");
        }
        if (input instanceof ScanPlan) {
            // SQL can designate another timestamp. Partition intervals still use
            // the table's native timestamp, retained separately on the scan.
            output.setTimestampIndex(index);
            return input;
        }
        // LATEST ON names the column it reads and keeps the order of its input; only a SAMPLE BY of the block buckets on
        // it, and only a column the input does not designate needs declaring for that.
        if (source.getLatestBy().size() > 0 && !source.isExplicitTimestamp()
                && (source.getSampleBy() == null || output.getTimestampIndex() == index)) {
            return input;
        }
        return ctx.declareTimestamp(input, index, timestamp.position);
    }

    private boolean collectCursorColumns(QueryModel model) {
        final BindScope scope = ctx.scope();
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = ctx.selectAst(model, i);
            if (ctx.isCursorCall(ast)) {
                final BindScope.CursorScope cursor = scope.cursor();
                if (cursor.projectionSources.size() == 0) {
                    cursor.projectionSources.setAll(columns.size(), -1);
                }
                final int count = cursor.sources.size();
                if (addCursorNode(ast, ctx.selectName(model, i)) == count) {
                    cursor.projectionSources.setQuick(i, count);
                }
            } else {
                collectCursorNodes(ast);
            }
        }
        return scope.hasCursorNodes();
    }

    private void collectCursorNodes(ExpressionNode node) {
        if (node == null || node.type == ExpressionNode.QUERY || ctx.isAggregate(node)) {
            return;
        }
        if (ctx.isCursorCall(node)) {
            addCursorNode(node, null);
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            collectCursorNodes(node.operandAt(i));
        }
    }

    private boolean collectPredicateSource(ExpressionNode expression, OutputSchema output, @Nullable LogicalPlan source, CharSequence alias)
            throws SqlException {
        if (expression == null) {
            return true;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            if (ctx.functionBinder.isOuterColumn(expression, output, alias)) {
                return true;
            }
            // Resolves the name over a schema of one source too, so an unknown name fails here as it does over a plan.
            final int id = output.getColumnId(ctx.bindColumnIndex(expression, output, alias));
            if (source == null) {
                return true;
            }
            final LogicalPlan origin = LogicalPlans.columnSource(source, id);
            if (predicateSource == null) {
                predicateSource = origin;
            }
            return predicateSource == origin;
        }
        if (!collectPredicateSource(expression.rhs, output, source, alias) || !collectPredicateSource(expression.lhs, output, source, alias)) {
            return false;
        }
        for (int i = 0, n = expression.args.size(); i < n; i++) {
            if (!collectPredicateSource(expression.args.getQuick(i), output, source, alias)) {
                return false;
            }
        }
        return true;
    }

    private void declarePlanHints(LowerCaseCharSequenceObjHashMap<CharSequence> own, @Nullable LowerCaseCharSequenceObjHashMap<CharSequence> inherited) {
        final PlanHints planHints = ctx.planHints;
        declareTablesHint(SqlHints.LEADING_HINT, own, inherited);
        declareTablesHint(SqlHints.PLACE_GROUP_BY_HINT, own, inherited);
        final int window = own.keyIndex(SqlHints.USE_WINDOW_HINT);
        if (window < 0) {
            final CharSequence hint = own.valueAt(window);
            final CharSequence override = inherited != null ? inherited.get(SqlHints.USE_WINDOW_HINT) : null;
            if (hint == null || hint.isEmpty()) {
                planHints.declare(SqlHints.USE_WINDOW_HINT, hint, hint, override, "it names no sub-query");
            } else {
                final HintArguments names = ctx.hintArguments.of(hint);
                while (names.next() != HintArguments.Token.END) {
                    planHints.declare(SqlHints.USE_WINDOW_HINT, hint, names.getName(), override, "no join reads a sub-query of that name");
                }
            }
        }
        final int runtimeFilter = own.keyIndex(SqlHints.RUNTIME_FILTER_HINT);
        if (runtimeFilter < 0) {
            final CharSequence hint = own.valueAt(runtimeFilter);
            final CharSequence override = inherited != null ? inherited.get(SqlHints.RUNTIME_FILTER_HINT) : null;
            if (hint == null || hint.isEmpty()) {
                planHints.declare(SqlHints.RUNTIME_FILTER_HINT, hint, hint, override, PlanHints.RF_NO_ELIGIBLE_JOIN);
            } else {
                final HintArguments args = ctx.hintArguments.of(hint);
                HintArguments.Token token;
                while ((token = args.next()) != HintArguments.Token.END) {
                    if (token == HintArguments.Token.OPEN) {
                        final int itemLo = args.getPosition() - 1;
                        final HintArguments.Token first = args.next();
                        final HintArguments.Token second = args.next();
                        final HintArguments.Token close = args.next();
                        assert first == HintArguments.Token.NAME && second == HintArguments.Token.NAME && close == HintArguments.Token.CLOSE;
                        planHints.declare(SqlHints.RUNTIME_FILTER_HINT, hint, hint.subSequence(itemLo, args.getPosition()), override,
                                PlanHints.RF_UNMATCHED_TARGET);
                    } else {
                        assert token == HintArguments.Token.NAME;
                        planHints.declare(SqlHints.RUNTIME_FILTER_HINT, hint, args.getName(), override, PlanHints.RF_UNMATCHED_TARGET);
                    }
                }
            }
        }
        final int parallel = own.keyIndex(SqlHints.PARALLEL_HINT);
        if (parallel < 0) {
            planHints.declareParallel(own.valueAt(parallel));
        }
        final int queryEngine = own.keyIndex(SqlHints.QUERY_ENGINE_HINT);
        if (queryEngine < 0) {
            planHints.declareQueryEngine(own.valueAt(queryEngine));
        }
        final int readMode = own.keyIndex(SqlHints.READ_MODE_HINT);
        if (readMode < 0) {
            planHints.declareReadMode(own.valueAt(readMode));
        }
        final int materialize = own.keyIndex(SqlHints.MATERIALIZE_HINT);
        if (materialize < 0) {
            final CharSequence hint = own.valueAt(materialize);
            if (hint != null && !hint.isEmpty()) {
                final HintArguments names = ctx.hintArguments.of(hint);
                while (names.next() != HintArguments.Token.END) {
                    if (!names.hasBlock()) {
                        planHints.declare(SqlHints.MATERIALIZE_HINT, hint, names.getName(), null, "no CTE of that name");
                    }
                }
            }
        }
    }

    /**
     * Declares the hint {@code name}, if the SELECT has it, whose arguments are the names of the inputs of one join.
     */
    private void declareTablesHint(
            String name,
            LowerCaseCharSequenceObjHashMap<CharSequence> own,
            @Nullable LowerCaseCharSequenceObjHashMap<CharSequence> inherited
    ) {
        final int index = own.keyIndex(name);
        if (index < 0) {
            final CharSequence hint = own.valueAt(index);
            ctx.planHints.declare(name, hint, hint, inherited != null ? inherited.get(name) : null, "no join has a different input for each name");
        }
    }

    /**
     * Enters {@code model}, a sub-query or query block one level below the current model, rejecting a level past
     * {@link #maxModelDepth} at the model.
     */
    private void enterModel(QueryModel model) throws SqlException {
        if (modelDepth >= maxModelDepth) {
            throw SqlException.$(model.getModelPosition(), "SQL model is too complex to evaluate");
        }
        modelDepth++;
    }

    private boolean isCursorNameTaken(CharSequence name) {
        final BindScope.CursorScope cursor = ctx.scope().cursor();
        for (int i = 0, n = cursor.names.size(); i < n; i++) {
            if (cursor.names.getQuick(i) != name && Chars.equalsIgnoreCase(cursor.names.getQuick(i), name)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the select column counts the rows of its block, see {@link BindContext#isRowCount}.
     */
    private boolean isRowCountColumn(QueryModel model, int index, SqlExecutionContext executionContext) throws SqlException {
        return ctx.isRowCount(ctx.selectAst(model, index), executionContext);
    }

    private static boolean isBareMaterializeHint(QueryModel model) {
        final int idx = model.getHints().keyIndex(SqlHints.MATERIALIZE_HINT);
        if (idx >= 0) {
            return false;
        }
        final CharSequence params = model.getHints().valueAt(idx);
        return params == null || params.isEmpty();
    }

    private static void markNotMaterializedRoot(LogicalPlan bound) {
        LogicalPlan cur = bound;
        while (cur != null && !cur.isMaterialized()) {
            cur.markNotMaterialized();
            if (cur instanceof UnaryPlan unary) {
                cur = unary.getChild();
            } else {
                break;
            }
        }
    }

    private boolean isMaterializeHintForCte(
            @Nullable LowerCaseCharSequenceObjHashMap<CharSequence> hints,
            @Nullable CharSequence cteName
    ) {
        if (hints == null || cteName == null) {
            return false;
        }
        final int idx = hints.keyIndex(SqlHints.MATERIALIZE_HINT);
        if (idx >= 0) {
            return false;
        }
        final CharSequence params = hints.valueAt(idx);
        if (params == null || params.isEmpty()) {
            return false;
        }
        final CharSequence unquoted = GenericLexer.unquote(cteName);
        final HintArguments args = ctx.hintArguments.of(params);
        for (HintArguments.Token tok = args.next(); tok != HintArguments.Token.END; tok = args.next()) {
            if (tok == HintArguments.Token.NAME && !args.hasBlock() && args.isTable(unquoted)) {
                return true;
            }
        }
        return false;
    }

    private LowerCaseCharSequenceObjHashMap<CharSequence> mergeHints(
            QueryModel model,
            LowerCaseCharSequenceObjHashMap<CharSequence> inherited
    ) {
        if (model.isCteModel()) {
            inherited = null;
        }
        final ObjList<CharSequence> ignored = model.getIgnoredHints();
        for (int i = 0, n = ignored.size(); i < n; i++) {
            ctx.planHints.addNote(ignored.getQuick(i));
        }
        final LowerCaseCharSequenceObjHashMap<CharSequence> own = model.getHints();
        if (own.size() == 0) {
            return inherited;
        }
        declarePlanHints(own, inherited);
        final LowerCaseCharSequenceObjHashMap<CharSequence> merged = hintScopes.next();
        merged.putAll(own);
        if (inherited != null) {
            // A containing SELECT overrides the same hint in a nested SELECT,
            // except named materialize(cte) hints which accumulate across scopes.
            final CharSequence ownMat = own.get(SqlHints.MATERIALIZE_HINT);
            final CharSequence inhMat = inherited.get(SqlHints.MATERIALIZE_HINT);
            merged.putAll(inherited);
            if (ownMat != null && !ownMat.isEmpty() && inhMat != null && !inhMat.isEmpty()) {
                final CharacterStoreEntry entry = ctx.characterStore.newEntry();
                entry.put(ownMat).put(' ').put(inhMat);
                merged.put(SqlHints.MATERIALIZE_HINT, entry.toImmutable());
            }
        }
        return merged;
    }

    private CharSequence parseBlockName(CharSequence rawQb) {
        final HintArguments blockName = ctx.hintArguments.of(rawQb);
        blockName.next();
        final CharacterStoreEntry entry = ctx.characterStore.newEntry();
        entry.put(blockName.getTableSource(), blockName.getTableLo(), blockName.getTableHi());
        return entry.toImmutable();
    }

    private OutputSchema projectionReferenceScope(OutputSchema source, CharSequence sourceAlias) {
        final OutputSchema referenceScope = ctx.scope().referenceScope();
        referenceScope.copyFrom(source);
        if (!source.hasColumnQualifiers() && sourceAlias != null) {
            for (int i = 0, n = source.getColumnCount(); i < n; i++) {
                referenceScope.setColumnName(i, source.getColumnName(i), sourceAlias);
            }
        }
        return referenceScope;
    }

    /**
     * Names the literal columns from {@code from} on that SqlParser named again, in order, by the rules of
     * SqlParser#generateColumnAlias, against the names the other columns of the block hold now, so they end up named
     * as SqlParser names them where the columns before them have the names they hold now.
     */
    private void renameParsedLiterals(QueryModel model, BindContext.SelectOverrides overrides, int from) {
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = from, n = columns.size(); i < n; i++) {
            if (isParsedLiteralName(model, i)) {
                final CharSequence oldAlias = overrides.aliases.getQuick(i);
                if (oldAlias != null) {
                    overrides.aliasSet.remove(oldAlias);
                }
            }
        }
        parsedAliasSequences.clear();
        for (int i = from, n = columns.size(); i < n; i++) {
            if (isParsedLiteralName(model, i)) {
                final CharSequence token = ctx.selectAst(model, i).token;
                final CharSequence alias = configuration.isColumnAliasExpressionEnabled()
                        ? SqlUtil.createExprColumnAlias(ctx.characterStore, token, overrides.aliasSet, parsedAliasSequences,
                        configuration.getColumnAliasGeneratedMaxSize(), false)
                        : SqlUtil.createColumnAlias(ctx.characterStore, GenericLexer.unquote(token),
                        Chars.indexOfLastUnquoted(token, '.'), overrides.aliasSet, parsedAliasSequences, false);
                overrides.aliases.setQuick(i, alias);
                overrides.aliasSet.add(alias);
            }
        }
    }

    private int scanHints(QueryModel source, SqlExecutionContext executionContext) {
        // A live view's refresh filters the rows each commit adds as it reads them off page frames, which no index
        // read yields.
        int hints = executionContext.isLiveViewCompile() ? ScanPlan.HINT_NO_INDEX : 0;
        final BindScope scope = ctx.scope();
        if (scope.currentHints == null) {
            return hints;
        }
        if (scope.currentHints.keyIndex(SqlHints.NO_INDEX_HINT) < 0) {
            hints |= ScanPlan.HINT_NO_INDEX | ScanPlan.HINT_NO_COVERING;
        }
        if (scope.currentHints.keyIndex(SqlHints.NO_COVERING_HINT) < 0) {
            hints |= ScanPlan.HINT_NO_COVERING;
        }
        if (scope.currentHints.keyIndex(SqlHints.FORCE_USE_COVERING_HINT) < 0) {
            hints |= ScanPlan.HINT_FORCE_USE_COVERING;
        }
        if (scope.currentHints.keyIndex(SqlHints.NO_SYMBOL_PATTERN_INDEX_HINT) < 0) {
            hints |= ScanPlan.HINT_NO_SYMBOL_PATTERN_INDEX;
        }
        if (Chars.containsWordIgnoreCase(scope.currentHints.get(SqlHints.ENABLE_PRE_TOUCH_HINT), source.getName(), SqlHints.HINTS_PARAMS_DELIMITER)) {
            hints |= ScanPlan.HINT_PRE_TOUCH;
        }
        return hints;
    }

    private CharSequence uniqueCursorName(CharSequence name, OutputSchema output) {
        CharSequence candidate = name;
        for (int sequence = 1; getColumnIndexQuiet(output, candidate) >= 0 || isCursorNameTaken(candidate); sequence++) {
            final CharacterStoreEntry entry = ctx.characterStore.newEntry();
            entry.put(name).put(sequence);
            candidate = entry.toImmutable();
        }
        return candidate;
    }

    /**
     * Rejects a HAVING clause of a block that does not aggregate: it states no GROUP BY or SAMPLE BY, and no selected,
     * HAVING or ORDER BY expression holds an aggregate. Rejects one of a SAMPLE BY that fills its gaps as well: a
     * filter of the groups could run before the fill, which fills the gaps it leaves, or after it, and a sub-query
     * states which one the query means.
     */
    private void validateHaving(QueryModel model, QueryModel source) throws SqlException {
        final QueryModel groupingBlock = groupingBlock(model, source);
        if (groupingBlock.getHavingClause() == null) {
            return;
        }
        if (source.getSampleBy() == null) {
            if (!ctx.hasAggregation(model, source)) {
                throw SqlException.$(groupingBlock.getHavingPosition(), "HAVING requires GROUP BY, SAMPLE BY or an aggregate function");
            }
        } else if (SampleByBinder.hasFill(source)) {
            throw SqlException.$(groupingBlock.getHavingPosition(), "HAVING is not supported with SAMPLE BY FILL, use a sub-query");
        }
    }

    /**
     * Rejects a name in the expression of select column {@code columnIndex} that reads a column of an enclosing
     * LATERAL scope while a later select column aliases another value under it: the column reads only earlier aliases,
     * where a projection over windows reads the later column.
     */
    private void validateOuterNames(ExpressionNode node, QueryModel model, int columnIndex, OutputSchema source,
                                    CharSequence sourceAlias) throws SqlException {
        if (node == null || node.type == ExpressionNode.QUERY) {
            return;
        }
        if (node.type != ExpressionNode.LITERAL) {
            for (int i = 0, n = node.operandCount(); i < n; i++) {
                validateOuterNames(node.operandAt(i), model, columnIndex, source, sourceAlias);
            }
            return;
        }
        final int outerId = FunctionBinder.qualifierEnd(node, source) < 0 ? ctx.functionBinder.outerColumnId(node, source, sourceAlias) : -1;
        if (outerId < 0) {
            return;
        }
        final CharSequence name = GenericLexer.unquote(node.token);
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            if (i != columnIndex && Chars.equalsIgnoreCase(ctx.selectName(model, i), name)) {
                if (i > columnIndex && ctx.functionBinder.outerColumnId(ctx.selectAst(model, i), source, sourceAlias) != outerId) {
                    throw SqlException.invalidColumn(node.position, node.token);
                }
                return;
            }
        }
    }

    private void validateWithin(ExpressionNode node, OutputSchema input, CharSequence alias,
                                SqlExecutionContext executionContext) throws SqlException {
        if (node == null || node.type == ExpressionNode.QUERY) {
            return;
        }
        if (isWithinCall(node)) {
            validateWithinCall(node, input, alias, executionContext);
            return;
        }
        if (node.type == ExpressionNode.OPERATION
                && (SqlKeywords.isAndKeyword(node.token) || SqlKeywords.isOrKeyword(node.token))) {
            final boolean isRightWithin = node.rhs != null && isWithinCall(node.rhs);
            if (isRightWithin) {
                validateWithinCall(node.rhs, input, alias, executionContext);
            }
            validateWithin(node.lhs, input, alias, executionContext);
            if (!isRightWithin) {
                validateWithin(node.rhs, input, alias, executionContext);
            }
        }
    }

    private void validateWithinArgument(ExpressionNode argument, OutputSchema input, CharSequence alias, int columnType,
                                        SqlExecutionContext executionContext) throws SqlException {
        final int position = argument.position;
        if (SqlKeywords.isNullKeyword(argument.token)) {
            throw SqlException.$(position, "GeoHash value expected");
        }
        final int type;
        final long hash;
        if (argument.type == ExpressionNode.FUNCTION || argument.type == ExpressionNode.BIND_VARIABLE
                || argument.type == ExpressionNode.OPERATION) {
            final BoundExpression bound = ctx.functionBinder.bind(argument, input, alias, executionContext);
            if (!(bound instanceof ConstantExpression constant) || !ColumnType.isGeoHash(constant.getDataType())) {
                throw SqlException.$(position, "GeoHash const function expected");
            }
            type = constant.getDataType();
            hash = constant.getLongValue();
        } else {
            final CharSequence token = argument.token;
            final int len = token.length();
            final boolean isBitsPrefix = len > 2 && token.charAt(0) == '#' && token.charAt(1) == '#';
            if (argument.type != ExpressionNode.CONSTANT || !isBitsPrefix && (len < 2 || token.charAt(0) != '#')) {
                throw SqlException.$(position, "GeoHash literal expected");
            }
            try {
                if (isBitsPrefix) {
                    final int bits = len - 2;
                    if (bits > ColumnType.GEOLONG_MAX_BITS) {
                        throw SqlException.$(position, "GeoHash bits literal expected");
                    }
                    type = ColumnType.getGeoHashTypeWithBits(bits);
                    hash = GeoHashes.fromBitStringNl(token, 2);
                } else {
                    final int suffix = ExpressionParser.extractGeoHashSuffix(position, token);
                    final int bits = Numbers.decodeHighShort(suffix);
                    type = ColumnType.getGeoHashTypeWithBits(bits);
                    hash = GeoHashes.fromStringTruncatingNl(token, 1, len - Numbers.decodeLowShort(suffix), bits);
                }
            } catch (NumericException e) {
                throw SqlException.$(position, "GeoHash literal expected");
            }
        }
        if (!GeoHashes.isNormalizableGeoPrefix(hash, type, columnType)) {
            throw SqlException.$(position, "GeoHash prefix precision mismatch");
        }
    }

    private void validateWithinCall(ExpressionNode node, OutputSchema input, CharSequence alias,
                                    SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        if (scope.hasWithin) {
            throw SqlException.$(node.position, "Multiple 'within' expressions not supported");
        }
        if (node.paramCount < 2) {
            throw SqlException.$(node.position, "Too few arguments for 'within'");
        }
        final ExpressionNode column = node.paramCount < 3 ? node.lhs : node.args.getLast();
        if (column.type != ExpressionNode.LITERAL) {
            throw SqlException.unexpectedToken(column.position, column.token);
        }
        final int columnType = input.getColumnType(FunctionBinder.resolveColumn(column, input, alias));
        if (!ColumnType.isGeoHash(columnType)) {
            throw SqlException.$(node.position, "GeoHash column type expected");
        }
        scope.hasWithin = true;
        if (node.paramCount == 2) {
            validateWithinArgument(node.rhs, input, alias, columnType, executionContext);
        } else {
            for (int i = node.paramCount - 2; i > -1; i--) {
                validateWithinArgument(node.args.getQuick(i), input, alias, columnType, executionContext);
            }
        }
    }

    private OutputSchema windowReferenceScope(QueryModel model, OutputSchema source, CharSequence sourceAlias) {
        return windowBinder.hasWindowProjectionReferences(model, source) ? projectionReferenceScope(ctx.windowBindingScope(source), sourceAlias) : null;
    }

    /**
     * The hints around the branches of a set operation after the first one, whose {@code own} hints apply to every
     * branch but for its plan hints, which name its own tables.
     */
    private LowerCaseCharSequenceObjHashMap<CharSequence> withoutPlanHints(
            @Nullable LowerCaseCharSequenceObjHashMap<CharSequence> hints,
            LowerCaseCharSequenceObjHashMap<CharSequence> own
    ) {
        LowerCaseCharSequenceObjHashMap<CharSequence> remaining = hints;
        for (int i = 0, n = own.getKeyCount(); i < n; i++) {
            final CharSequence hint = own.getKey(i);
            // a hint of a SELECT around the set operation replaces that of the first branch
            if (hint != null && SqlHints.isPlanHint(hint) && hints.get(hint) == own.get(hint)) {
                if (remaining == hints) {
                    remaining = hintScopes.next();
                    remaining.putAll(hints);
                }
                remaining.remove(hint);
            }
        }
        return remaining;
    }

    static boolean isReferenced(ProjectPlan project, int columnId) {
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (LogicalPlans.readsColumn(project.getExpressions().getQuick(i), columnId)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The direction of a key in the model's {@code modelDirection}, which may also carry a written NULL placement, see
     * {@link OrderDirection}.
     */
    static SortDirection sortDirection(int modelDirection) {
        return OrderDirection.isDescending(modelDirection) ? SortDirection.DESCENDING : SortDirection.ASCENDING;
    }

    /**
     * Binds the block's source: its joins, or its single source; promotes the select-list names that call a
     * no-argument function.
     */
    LogicalPlan bindBlockSource(QueryModel model, QueryModel source, ExpressionNode where, SqlExecutionContext executionContext) throws SqlException {
        return bindBlockSource(model, source, where, joinBinder.joinedSubqueryMark(), executionContext);
    }

    /**
     * Binds the block's source as {@link #bindBlockSource(QueryModel, QueryModel, ExpressionNode, SqlExecutionContext)}
     * does, and joins to it the sub-queries of its WHERE from {@code joinedMark} on: the predicates
     * {@link JoinBinder#extractSubqueryPredicates} detached, and the correlated value sub-queries
     * {@link JoinBinder#collectValueSubqueries} collected. A single source then binds as the first input of a join: it
     * binds first when WHERE holds no predicate the block surely joins, so that the set filter candidates of WHERE
     * resolve over it, see {@link JoinBinder#resolveSetFilters}, and the value sub-queries bind over it; it joins them
     * when a candidate does not filter as a set, or a value sub-query is correlated.
     */
    LogicalPlan bindBlockSource(QueryModel model, QueryModel source, ExpressionNode where, int joinedMark,
                                SqlExecutionContext executionContext) throws SqlException {
        boolean hasJoins = source.getJoinModels().size() > 1 || joinBinder.hasSubqueryPredicates(joinedMark);
        final BindScope scope = ctx.scope();
        final QueryModel previousWindowScope = scope.namedWindowScope;
        scope.namedWindowScope = model;
        LogicalPlan sourcePlan;
        try {
            if (hasJoins) {
                sourcePlan = joinBinder.bindJoins(source, where, joinedMark, executionContext);
            } else {
                try {
                    sourcePlan = bindSource(source, executionContext);
                    if (joinBinder.hasPendingSetFilters(joinedMark)) {
                        joinBinder.resolveSetFilters(sourcePlan, sourceAlias(source), joinedMark, executionContext);
                    }
                    if (joinBinder.hasSubqueryPredicates(joinedMark) || joinBinder.hasValueSubqueries(joinedMark)
                            && joinBinder.bindValueSubqueries(sourcePlan, sourceAlias(source), joinedMark, executionContext)) {
                        sourcePlan = joinBinder.bindJoinsOver(source, where, sourcePlan, joinedMark, executionContext);
                        hasJoins = true;
                    }
                } finally {
                    joinBinder.truncateJoinedSubqueries(joinedMark);
                }
            }
        } finally {
            scope.namedWindowScope = previousWindowScope;
        }
        ctx.promoteNoArgFunctions(model, sourcePlan.getOutput(), hasJoins ? null : sourceAlias(source), executionContext);
        return sourcePlan;
    }

    LatestByPlan bindLatestBy(LogicalPlan input, QueryModel source) throws SqlException {
        final OutputSchema output = input.getOutput();
        final int timestampId = latestColumnId(output, source);
        if (input instanceof ScanPlan scan) {
            if (timestampId != scan.getNativeTimestampColumnId()) {
                throw SqlException.$(source.getTimestamp().position, "latest by over a table requires designated TIMESTAMP");
            }
        } else if (timestampId < 0) {
            throw SqlException.$(source.getModelPosition(), "latest by query does not provide dedicated TIMESTAMP column");
        }
        final LatestByPlan latest = ctx.planNodes.latestByPlans.next().of(input, timestampId, source.getModelPosition());
        latest.setTimestampOrderInherited(source.getNestedModel() != null || LogicalPlans.scanThroughFilter(input) == null);
        for (int i = 0, n = source.getLatestBy().size(); i < n; i++) {
            final ExpressionNode key = source.getLatestBy().getQuick(i);
            final int outerId = ctx.functionBinder.outerColumnId(key, output, sourceAlias(source));
            if (outerId > -1) {
                ctx.functionBinder.recordFoldedReference(outerId, key.position);
                continue;
            }
            final int index = ctx.bindColumnIndex(key, output, source);
            validateLatestByColumn(output.getColumnType(index), key.position, key.token);
            latest.getKeyColumnIds().add(output.getColumnId(index));
        }
        latest.deriveOutput();
        return latest;
    }

    /**
     * Binds LATEST ON over the input, filtered by the conjuncts that run before it: those of {@code where} after the
     * bound {@code conjuncts} the caller adds to them, see {@link #bindWhere}.
     */
    LatestByPlan bindLatestBy(LogicalPlan input, ExpressionNode where, @Nullable BoundExpression conjuncts, QueryModel source,
                              SqlExecutionContext executionContext) throws SqlException {
        final LatestByPlan latest = bindLatestBy(input, source);
        latest.replaceInput(0, bindWhere(where, conjuncts, input, latest, source, executionContext));
        return latest;
    }

    BoundExpression bindPredicate(
            ExpressionNode expression, LogicalPlan input, QueryModel source, SqlExecutionContext executionContext
    ) throws SqlException {
        return bindPredicate(expression, input, sourceAlias(source), executionContext);
    }

    BoundExpression bindPredicate(
            ExpressionNode expression, LogicalPlan input, CharSequence alias, SqlExecutionContext executionContext
    ) throws SqlException {
        return bindPredicate(expression, input.getOutput(), input, alias, executionContext);
    }

    /**
     * Binds a predicate over {@code metadata}, the output of {@code source}, as a filter of that source. A null source
     * stands for a schema whose columns all come from one source, such as the columns of a table that DDL binds a
     * filter over before any plan reads the table.
     */
    BoundExpression bindPredicate(
            ExpressionNode expression, OutputSchema metadata, @Nullable LogicalPlan source, CharSequence alias, SqlExecutionContext executionContext
    ) throws SqlException {
        if (expression.type == ExpressionNode.CONSTANT) {
            if (SqlKeywords.isTrueKeyword(expression.token)) {
                return ctx.planNodes.constants.next().ofBoolean(true, expression.position);
            }
            if (SqlKeywords.isFalseKeyword(expression.token)) {
                return ctx.planNodes.constants.next().ofBoolean(false, expression.position);
            }
        }
        if (expression.type != ExpressionNode.LITERAL
                || ctx.functionBinder.isOuterColumn(expression, metadata, alias)) {
            final BoundExpression bound = ctx.functionBinder.toBooleanSubquery(
                    bindFilterConjunct(expression, metadata, source, alias, false, executionContext));
            if (bound.getDataType() != ColumnType.BOOLEAN) {
                throw BindContext.nonBooleanConjunct(bound.getDataType(), expression.position, false);
            }
            return bound;
        }
        final int index = ctx.bindColumnIndex(expression, metadata, alias);
        if (metadata.getColumnType(index) != ColumnType.BOOLEAN) {
            throw BindContext.nonBooleanConjunct(metadata.getColumnType(index), expression.position, false);
        }
        return ctx.planNodes.columns.next().of(metadata.getColumnId(index), ColumnType.BOOLEAN, expression.position);
    }

    /**
     * Binds a predicate over the output of {@code input} as a filter of it, as {@link #bindPredicate} does, except that
     * each of its conjuncts binds as an argument of AND, even a lone one: other bound conjuncts join the predicate.
     */
    BoundExpression bindPredicateConjuncts(ExpressionNode expression, LogicalPlan input, QueryModel source, SqlExecutionContext executionContext)
            throws SqlException {
        return bindFilterConjunct(expression, input.getOutput(), input, sourceAlias(source), true, executionContext);
    }

    /**
     * Binds the scan of a table without columns; {@link #bindScanColumn} adds each column of the table to it.
     */
    ScanPlan bindScan(QueryModel source, ExpressionNode tableName, TableToken token, long metadataVersion, SqlExecutionContext executionContext) {
        final ScanPlan scan = ctx.planNodes.scans.next().of(token, metadataVersion, tableName.position, source.isUpdate());
        if (updateBinder.isSequenced() && consumedSubqueryDepth == 0) {
            scan.markSequencedUpdate();
        }
        if (token.equals(rowIdTable)) {
            scan.markRowIdKept();
        }
        scan.setHints(scanHints(source, executionContext));
        scan.setBindingAlias(sourceAlias(source));
        scan.setQbName(ctx.scope().currentQbName);
        final ExpressionNode view = effectiveViewExpr(source);
        if (view != null) {
            // SqlParser.compileViewQuery() stamps the name of every view it expands with the definition it expanded
            final SqlExecutionContext.TableFunctionView expanded = view.tableFunctionView;
            assert expanded != null;
            scan.setViewRead(new ViewRead(
                    Chars.toString(view.token),
                    view.position,
                    expanded.definition(),
                    expanded.isReadOverridden(),
                    expanded.isReadOverridden() ? overriddenReadLenders(expanded) : null
            ));
        }
        return scan;
    }

    /**
     * The views, below the view {@code view} stamps, whose bodies the binder is binding and whose columns a read that
     * sets an OVERRIDABLE variable takes, see {@link ViewRead#getLenders()}: down to the first view whose body itself
     * reads a value the statement sets, that view included, and none below the scan's own view when its body reads one.
     */
    private ObjList<String> overriddenReadLenders(SqlExecutionContext.TableFunctionView view) {
        final ObjList<String> lenders = new ObjList<>();
        final ObjList<SqlExecutionContext.TableFunctionView> expandedViews = ctx.expandedViews;
        boolean isBelowView = false;
        for (int i = 0, n = expandedViews.size(); i < n; i++) {
            final SqlExecutionContext.TableFunctionView expandedView = expandedViews.getQuick(i);
            if (isBelowView) {
                lenders.add(expandedView.definition().getViewToken().getTableName());
            } else if (expandedView != view) {
                // a copy of a model, such as that of a CTE a view reads, copies the name of the view, which keeps the
                // view
                continue;
            }
            if (expandedView.isOwnReadOverridden()) {
                break;
            }
            isBelowView = true;
        }
        return lenders;
    }

    /**
     * Adds the columns of {@code table} to the output of {@code scan}, as a read of the table lists them, see
     * {@link #bindTableColumn}, with the indexes they carry.
     */
    void bindScanColumns(ScanPlan scan, PlanTable table) {
        scan.setNativeTimestampUpperBound(table.getTimestampUpperBound());
        scan.getStorageOrder().copyFrom(table.getStorageOrder());
        for (int i = 0, n = table.getColumnCount(); i < n; i++) {
            bindScanColumn(scan, i, table.getColumnName(i), table.getColumnType(i), table.isSymbolTableStatic(i), table.isIndexed(i),
                    i == table.getTimestampIndex());
        }
    }

    /**
     * Adds the columns of {@code metadata}, the metadata of a table, to the output of {@code scan}, see
     * {@link #bindScanColumns(ScanPlan, PlanTable)}.
     */
    void bindScanColumns(ScanPlan scan, RecordMetadata metadata) {
        scan.getStorageOrder().ofDesignatedTimestamp(metadata.getTimestampIndex());
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            bindScanColumn(scan, i, metadata.getColumnName(i), metadata.getColumnType(i), metadata.isSymbolTableStatic(i),
                    metadata.isColumnIndexed(i), i == metadata.getTimestampIndex());
        }
    }

    /**
     * Binds one select-list column into the projection: a computed value, or a plain column of the source,
     * resolved in {@code bindingScope}, or {@code referenceScope} when the block exposes earlier aliases to it.
     * {@code requestedName} names the column when the statement fixes its name (the UPDATE target), else a computed
     * value takes the name of the cursor column it joins, {@code cursorSource}, or its alias, and a plain column its
     * alias or its source column's name. A value assigned by an UPDATE binds to {@code updateTargetType},
     * {@link ColumnType#UNDEFINED} elsewhere. Returns the source index of a plain column, else -1.
     */
    int bindSelectColumn(
            ProjectPlan project, OutputSchema output, OutputSchema bindingScope, QueryModel source, QueryColumn column,
            CharSequence columnName, CharSequence columnAlias, ExpressionNode expression, int aliasIndex, int cursorSource,
            OutputSchema referenceScope, BindScope.TranslatingAliases translating, CharSequence requestedName, int updateTargetType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope bindScope = ctx.scope();
        final CharSequence alias = sourceAlias(source);
        final int foundIndex = aliasIndex >= 0 ? aliasIndex
                : expression.type == ExpressionNode.LITERAL ? FunctionBinder.findColumn(expression, bindingScope, alias) : -1;
        if (expression.type != ExpressionNode.LITERAL || foundIndex == -1 && ctx.functionBinder.isOuterScopeColumn(expression)) {
            final BindScope.CursorScope cursor = bindScope.cursorOrNull();
            final CharSequence name = requestedName != null ? requestedName
                    : cursorSource < 0 ? columnName : cursor.names.getQuick(cursorSource);
            if (getColumnIndexQuiet(project.getOutput(), name) >= 0) {
                throw SqlException.duplicateColumn(column.getAliasPosition() > 0 ? column.getAliasPosition() : expression.position, name);
            }
            final OutputSchema scope = referenceScope != null ? referenceScope : bindingScope;
            final BoundExpression bound = updateTargetType != ColumnType.UNDEFINED
                    ? ctx.functionBinder.bindUpdateAssignment(expression, scope, alias, updateTargetType, executionContext)
                    : cursor != null && cursor.nodes.size() > 0
                      ? ctx.functionBinder.bindValue(expression, scope, alias, cursor.nodes, cursor.columns, executionContext)
                      : ctx.functionBinder.bindValue(expression, scope, alias, executionContext);
            ctx.addProjection(project, bound, null, name, true);
            bindScope.projectionAliasIndexes.add(project.getExpressions().size() - 1);
            exposeProjectionReference(referenceScope, project, columnName, output);
            if (translating != null) {
                translating.addArguments(bound, output, ctx.characterStore);
            }
            return -1;
        }
        if (referenceScope != null && aliasIndex < 0 && isProjectionReference(expression, output, referenceScope)) {
            final int index = getColumnIndexQuiet(referenceScope, expression.token);
            ctx.addProjection(project, ctx.planNodes.columns.next().of(referenceScope.getColumnId(index), referenceScope.getColumnType(index), expression.position),
                    null, columnAlias != null ? columnAlias : expression.token, true);
            bindScope.projectionAliasIndexes.add(project.getExpressions().size() - 1);
            exposeProjectionReference(referenceScope, project, columnName, output);
            return -1;
        }
        final int index = aliasIndex >= 0 ? aliasIndex : FunctionBinder.checkColumn(expression, foundIndex, bindingScope, alias);
        CharSequence name = requestedName != null ? requestedName : columnAlias != null ? columnAlias : output.getColumnName(index);
        final int dot = FunctionBinder.qualifierEnd(expression, bindingScope);
        final boolean isSourceAliasReusable = dot < 0 || Chars.equalsIgnoreCase(name, expression.token, dot + 1, expression.token.length());
        if (translating != null) {
            name = column.isAliasSynthesized()
                    ? translating.add(output.getColumnId(index), name, ctx.characterStore) : translating.addExplicit(name);
        }
        final boolean isTranslatingCopy = !isSourceAliasReusable && source.getJoinModels().size() == 1
                && bindScope.sourceProjectionIndexes.getQuick(index) < 0 && isReferenced(project, output.getColumnId(index));
        ctx.addProjection(project, output, index, name, expression.position, isSourceAliasReusable);
        if (isTranslatingCopy) {
            bindScope.addTranslatingCopyId(project.getOutput().getColumnId(project.getOutput().getColumnCount() - 1));
        }
        exposeProjectionReference(referenceScope, project, columnName, output);
        return index;
    }

    LogicalPlan bindSource(QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final LowerCaseCharSequenceObjHashMap<CharSequence> previousHints = scope.currentHints;
        scope.currentHints = mergeHints(source, scope.currentHints);
        try {
            return bindSourceWithHints(source, executionContext);
        } finally {
            scope.currentHints = previousHints;
        }
    }

    /**
     * Binds LATEST ON over the block's single source; returns null when the block has no LATEST ON or its joins bind
     * it over their leading input.
     */
    LatestByPlan bindSourceLatestBy(LogicalPlan sourcePlan, QueryModel source) throws SqlException {
        return source.getLatestBy().size() == 0 || isLatestOverLeadingInput(source) ? null : bindLatestBy(sourcePlan, source);
    }

    /**
     * Adds the columns of {@code metadata} to {@code output}, as a read of a table of those columns lists them, see
     * {@link #bindTableColumn}.
     */
    void bindTableColumns(OutputSchema output, RecordMetadata metadata) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            bindTableColumn(output, metadata.getColumnName(i), metadata.getColumnType(i), metadata.isSymbolTableStatic(i),
                    i == metadata.getTimestampIndex());
        }
    }

    /**
     * Filters a single source by its WHERE clause after {@code conjuncts}, the bound conjuncts the caller adds to it,
     * see {@link WhereConjuncts}; a joined source's WHERE belongs to the join.
     */
    LogicalPlan bindWhere(ExpressionNode where, @Nullable BoundExpression conjuncts, LogicalPlan sourcePlan, LatestByPlan latest,
                          QueryModel source, SqlExecutionContext executionContext) throws SqlException {
        if (where == null && conjuncts == null || sourcePlan instanceof JoinPlan) {
            assert conjuncts == null : "the conjuncts added to the WHERE clause of a join bind into the join";
            return sourcePlan;
        }
        BoundExpression predicate = null;
        if (where != null) {
            if (latest != null && sourcePlan instanceof ScanPlan && configuration.useWithinLatestByOptimisation()) {
                ctx.scope().hasWithin = false;
                validateWithin(where, sourcePlan.getOutput(), sourceAlias(source), executionContext);
            }
            predicate = bindPredicate(where, sourcePlan, source, executionContext);
            if (predicate instanceof ConstantExpression constant && constant.getLongValue() != 0
                    && constant.getAdministrativeFact() == null && !constant.hasFoldedSubqueries()) {
                predicate = null;
            }
        }
        predicate = ctx.combineConjunction(conjuncts, predicate, where == null ? 0 : where.position);
        return predicate == null ? sourcePlan : ctx.planNodes.filters.next().of(sourcePlan, predicate, predicate.getPosition());
    }

    /**
     * Binds the conjuncts the caller adds to a WHERE clause over {@code output}, whose source {@code alias} names, as
     * one conjunction in their order; null without any.
     */
    BoundExpression bindWhereConjuncts(@Nullable WhereConjuncts conjuncts, OutputSchema output, CharSequence alias,
                                       SqlExecutionContext executionContext) throws SqlException {
        BoundExpression conjunction = null;
        for (int i = 0, n = conjuncts == null ? 0 : conjuncts.getConjunctCount(); i < n; i++) {
            final BoundExpression conjunct = conjuncts.bindConjunct(i, output, alias, executionContext);
            conjunction = ctx.combineConjunction(conjunction, conjunct, conjunct.getPosition());
        }
        return conjunction;
    }

    void clearCursorColumns() {
        ctx.scope().clearCursor();
    }

    ExpressionNode copyWhereClause(QueryModel source) {
        return source.getWhereClause() == null ? null
                : SqlUtil.optimiseBooleanNot(ExpressionNode.deepClone(ctx.bindingExpressions, source.getWhereClause()), ctx.bindingExpressions);
    }

    boolean hasSinglePredicateSource(ExpressionNode expression, LogicalPlan input, CharSequence alias) throws SqlException {
        return hasSinglePredicateSource(expression, input.getOutput(), input, alias);
    }

    /**
     * Whether every column the expression names comes from one source of {@code output}, the output of {@code source};
     * true over a null source, a schema of one source, once every name resolves.
     */
    boolean hasSinglePredicateSource(ExpressionNode expression, OutputSchema output, @Nullable LogicalPlan source, CharSequence alias)
            throws SqlException {
        assert predicateSource == null;
        try {
            return collectPredicateSource(expression, output, source, alias);
        } finally {
            predicateSource = null;
        }
    }

    /**
     * Sets the callback that the parses of a binding outside {@link #bind} report to, such as the keep-filter DDL binds.
     */
    void setParserCallback(SqlParserCallback parserCallback) {
        this.parserCallback = parserCallback;
    }

    /**
     * Whether the block's LATEST ON applies to its leading input, which owns the LATEST ON timestamp, before the
     * block's joins.
     */
    boolean isLatestOverLeadingInput(QueryModel source) {
        return source.getLatestBy().size() > 0 && source.getJoinModels().size() > 1;
    }

    /**
     * Names a SELECT column the statement spells as one quoted name with dots after the whole name, where the name
     * binds whole to a column of {@code input}, see {@link FunctionBinder#qualifierEnd}. SqlParser, which knows no
     * columns, names it after its last dot, as it names a qualified column, which the column stays when no column has
     * the whole name. A column keeps the parser's name where another column of the block has the whole name. The
     * literal columns after it that SqlParser named take their names again, see {@link #renameParsedLiterals}.
     */
    void nameWholeQuotedColumns(QueryModel model, OutputSchema input) {
        final ObjList<QueryColumn> columns = model.getColumns();
        BindContext.SelectOverrides overrides = null;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = ctx.selectAst(model, i);
            if (isParsedLiteralName(model, i) && ast.isQuoted
                    && Chars.indexOfLastUnquoted(ast.token, '.') >= 0 && FunctionBinder.qualifierEnd(ast, input) < 0
                    && ctx.selectAliases(model).excludes(ast.token)) {
                if (overrides == null) {
                    overrides = ctx.selectOverrides(model);
                    overrides.ensureAliases(model);
                }
                final CharSequence oldAlias = overrides.aliases.getQuick(i);
                if (oldAlias != null) {
                    overrides.aliasSet.remove(oldAlias);
                }
                overrides.aliases.setQuick(i, ast.token);
                overrides.aliasSet.add(ast.token);
                renameParsedLiterals(model, overrides, i + 1);
            }
        }
    }

    void validateBlockWindows(QueryModel model, QueryModel source) throws SqlException {
        windowBinder.validateWindowClauses(model);
        windowBinder.validateWindowClauses(source);
        for (int i = 1, n = source.getJoinModels().size(); i < n; i++) {
            windowBinder.validateWindowClauses(source.getJoinModels().getQuick(i));
        }
        windowBinder.validateNamedWindows(model);
        windowBinder.validateNamedWindows(source);
    }
}
