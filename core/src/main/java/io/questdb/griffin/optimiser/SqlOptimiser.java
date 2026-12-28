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

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.griffin.CallBinder;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.bind.OuterJoinReduction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanReadIds;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Runs the semantics-preserving plan rewrites, each an {@link OptimiserPass}, in a fixed order that advances the plan
 * through the stages of {@link PlanStage}: {@link JoinOrdering} turns a {@link PlanStage#BOUND} plan into a
 * {@link PlanStage#JOINS_ORDERED} one, {@link Decorrelation} into a {@link PlanStage#DECORRELATED} one, the passes after
 * it keep it decorrelated until {@link OrderPlanning} leaves it {@link PlanStage#REWRITTEN}, and
 * {@link #planAccessPaths} makes it {@link PlanStage#PHYSICAL}. Under {@link ParanoiaState#PLAN_PARANOIA_MODE} the
 * optimiser checks that the plan is at the stage each step requires, records the stage each step produces on every
 * node of the plan and verifies the plan at it. The optimiser owns the temporary lists the passes hold across expression rewrites and call bindings and the {@link OptimiserContext} of the
 * query level being rewritten, borrows the leaf members of the compiler's {@link CompilerTemporaries}, which the binder
 * and the generators use in windows no optimisation can run in, and hands them, with the statement binder's plan-node
 * pools, to each pass through its constructor.
 */
public final class SqlOptimiser implements Mutable {
    // The most plan nodes the optimiser may copy for one statement, see OptimiserContext.recordCopiedNode(). A domain
    // of a LATERAL join and a source read inlining copy plans, and nested LATERAL joins can multiply those copies.
    public static final int MAX_COPIED_PLAN_NODES = 20_000;
    private static final String ACCESS_PATH_PLANNING = "access path planning";
    private static final String BINDING = "SqlBinder.bind";
    private final AccessPathPlanning accessPathPlanning;
    private final IntHashSet columnIds;
    private final OptimiserContext context;
    private final FilterPushdown filterPushdown;
    private final NullRowEvaluator nullRowEvaluator;
    private final WrittenOrderReduction outerJoinReduction;
    private final OperatorPlanning operatorPlanning;
    private final ObjList<OptimiserPass> passes = new ObjList<>(16);
    private final RuntimeFilterCatalog runtimeFilterCatalog = new RuntimeFilterCatalog();
    private final RuntimeFilterPlanning runtimeFilterPlanning;
    private final ColumnExpression tmpColumn = new ColumnExpression();
    private final IntIntHashMap tmpColumnMap = new IntIntHashMap();
    private final ObjList<BoundExpression> tmpConjuncts = new ObjList<>();
    private final ObjList<BoundExpression> tmpExpressions;
    private final IntList tmpOrder;
    private final IntList tmpPairs;
    private final IntList tmpPending;
    private final ObjList<LogicalPlan> tmpPlanPath = new ObjList<>();
    private final ObjList<LogicalPlan> tmpPlans = new ObjList<>();
    private final ProjectPlan tmpProjection = new ProjectPlan();
    private final IntHashSet tmpProjectionIds = new IntHashSet();
    private final OutputSchema tmpSchema;
    private final ObjList<JoinInput> tmpSteps = new ObjList<>();
    private final WindowCallMerge windowCallMerge;
    private long passClearCount;
    private PlanStage reachedStage;
    private final PlanVisitor stageMarks = plan -> {
        plan.setStage(reachedStage);
        return TreeWalk.CONTINUE;
    };
    private @Nullable PlanVerifier verifier;

    /**
     * Allocates plan nodes from the given pools, whose owner empties them once the optimised plan and
     * every nested sub-query plan it optimised are no longer used. Expression rewrites allocate from
     * {@code rewriter}, which shares the pools of the binder behind {@code callBinder}, the binder that produces the plans;
     * the passes read the access facts of the scanned tables from {@code planTables}, which code generation shares.
     */
    public SqlOptimiser(
            CairoConfiguration configuration,
            CharacterStore characterStore,
            FunctionFactoryCache functionFactoryCache,
            PlanNodePools planNodes,
            CompilerTemporaries temporaries,
            PlanReadIds planReadIds,
            BoundExpressionRewriter rewriter,
            CallBinder callBinder,
            TableFunctionSources functionSources,
            PlanTables planTables,
            PlanHints planHints
    ) {
        this.columnIds = temporaries.ids;
        final IntList tmpIndexes = temporaries.indexes;
        final IntList tmpValues = temporaries.values;
        final IntList tmpKeys = temporaries.masterKeys;
        final IntList tmpSlaveKeys = temporaries.slaveKeys;
        this.tmpExpressions = temporaries.expressions;
        this.tmpOrder = temporaries.newIntList();
        this.tmpPairs = temporaries.newIntList();
        this.tmpPending = temporaries.newIntList();
        this.tmpSchema = temporaries.scope;
        final IntIntHashMap substitution = temporaries.idMap;
        final UniqueColumnNames takenNames = temporaries.uniqueNames;
        context = new OptimiserContext(rewriter, callBinder, functionSources, planNodes, planTables, planHints, characterStore);
        nullRowEvaluator = new NullRowEvaluator(context);
        final ObjectPool<ConstantExpression> constants = planNodes.constants;
        final ObjectPool<FilterPlan> filters = planNodes.filters;
        final ObjectPool<LimitPlan> limits = planNodes.limits;
        final ObjectPool<ProjectPlan> projects = planNodes.projects;
        final ObjectPool<SortPlan> sorts = planNodes.sorts;
        final ColumnReads columnReads = new ColumnReads();
        final LogicalPlanCopier copier = new LogicalPlanCopier(context, planNodes, new IntIntHashMap());
        passes.add(new SampleByLowering(context, planNodes, characterStore, takenNames));
        final KeyColumns keyColumns = new KeyColumns(context, nullRowEvaluator, characterStore, takenNames);
        // The order of a join follows its keys.
        passes.add(new JoinKeyProjection(context, planNodes, keyColumns));
        final JoinOrdering joinOrdering = new JoinOrdering(context, columnReads, filters, new JoinOrderSolver(context, planNodes, columnIds, tmpIndexes, tmpValues, tmpSlaveKeys, tmpKeys,
                tmpOrder, tmpPending, temporaries.readyInputs, temporaries.joinChildren, temporaries.joinChildrenPool, temporaries.joinTypes,
                temporaries.joinDependencies, temporaries.longs), tmpConjuncts);
        passes.add(joinOrdering);
        final AggregateInputOrder aggregateInputOrder = new AggregateInputOrder();
        filterPushdown = new FilterPushdown(context, aggregateInputOrder, nullRowEvaluator, tmpExpressions, filters, tmpColumnMap,
                tmpSlaveKeys, tmpValues, tmpPairs, tmpConjuncts);
        outerJoinReduction = new WrittenOrderReduction(context, joinOrdering, filterPushdown);
        final ProjectionMerge projectionMerge = new ProjectionMerge(context, tmpProjectionIds);
        passes.add(new LateralBodySimplification(filterPushdown, projectionMerge));
        final JoinRegrouping joinRegrouping = new JoinRegrouping(context, planNodes.joins, planNodes.joinInputs, filters);
        // Decorrelation keys a sub-query on the columns that equal one of the row outside.
        passes.add(new CorrelationKeyProjection(context, planNodes, joinRegrouping, keyColumns));
        passes.add(new Decorrelation(context, planNodes, copier, characterStore, tmpConjuncts, tmpIndexes, tmpValues,
                tmpKeys, tmpSlaveKeys, tmpOrder, tmpPending, tmpPairs, tmpPlans, tmpSchema, tmpSteps, substitution, tmpColumnMap, takenNames, planReadIds));
        passes.add(new SumNormalisation(context, characterStore, takenNames, tmpKeys, columnIds, substitution, tmpSlaveKeys, tmpIndexes, tmpValues));
        passes.add(new AggregateRewrite(context, projectionMerge, tmpProjection, tmpColumn, tmpKeys));
        passes.add(filterPushdown);
        passes.add(new NullExtendedFilterCopy(context, filterPushdown, nullRowEvaluator, filters));
        // The passes that follow the hints of a join move the conditions that pushdown left on its steps.
        // A window reads the join of the tables that a sub-query shares with the query before shaping nests any of them.
        passes.add(new WindowRewrite(context, planNodes, joinRegrouping, characterStore, takenNames));
        passes.add(new JoinShaping(context, joinRegrouping));
        // Shaping joins the tables that a place_group_by hint names into one input.
        passes.add(new PartialAggregation(context, planNodes, nullRowEvaluator, characterStore, takenNames));
        // Lowering builds joins, whose inputs the passes after it reduce and place.
        passes.add(new SetOperationLowering(context, planNodes));
        // Reduction reads the inputs placement filtered, before inlining copies the reads it can build again.
        passes.add(new SemiJoinReduction(context, planNodes));
        // Inlining copies a source after placement moved its filters into it.
        passes.add(new SourceReadInlining(context, planNodes, copier, columnReads, filterPushdown));
        // Placement reads which inputs filters reach, and the source reads that inlining leaves.
        passes.add(new SemiJoinPlacement(context));
        // Nesting comes before pruning, which fills the read sets of the join steps that nesting builds.
        passes.add(new JoinNesting(context, planNodes.joins, planNodes.joinInputs, filters));
        // The steps before the one that gets a key nest, in the order that every pass before this one gave them.
        passes.add(new StepKeyProjection(context, joinRegrouping, keyColumns));
        // Window calls merge before pruning drops the columns a merge leaves unread.
        windowCallMerge = new WindowCallMerge(context, tmpPlans, tmpPlanPath, tmpIndexes, substitution, tmpOrder, tmpPairs, tmpColumnMap);
        passes.add(windowCallMerge);
        passes.add(new WindowTopN(context, planNodes));
        // Sharing takes over a sub-query that a single expression reads.
        passes.add(new SubqueryMerge(context));
        // Sharing meets the plans of the statement with every column that its sub-queries, optimised already, may read.
        passes.add(new SubplanSharing(context, planNodes));
        // A projection of the arguments of an aggregate comes before pruning, which drops the columns it alone reads.
        passes.add(new SymbolArgumentProjection(context, characterStore, takenNames));
        passes.add(new WindowJoinDecomposition(configuration, context, planNodes, characterStore, takenNames));
        // Rewrite single-column count_distinct into two-stage GROUP BY before ColumnPruning pushes unread outputs down.
        passes.add(new DistinctAggregateRewrite(context, planNodes, filterPushdown, characterStore, takenNames));
        passes.add(new ColumnPruning(context, aggregateInputOrder, projectionMerge, columnReads, tmpExpressions, projects, tmpIndexes, tmpValues,
                columnIds, tmpPlans, tmpPlanPath, tmpSchema));
        passes.add(projectionMerge);
        passes.add(new ValueListMerge(context));
        // The endpoint LIMIT reads the input that the merge leaves, a table read through at most a filter.
        passes.add(new EndpointLimit(context, constants, limits));
        passes.add(new NegativeLimitReversal(context, aggregateInputOrder, constants, limits, sorts, tmpIndexes, tmpPlans));
        passes.add(new GuardedReadSplit(configuration, context, planNodes, copier));
        passes.add(new CommonSubexpressionElimination(context, projects, characterStore, takenNames));
        // Order planning pushes the order that these sorts ask for down to the scans.
        passes.add(new TimeOrder(context));
        passes.add(new OrderPlanning(context, configuration, functionFactoryCache, columnIds));
        operatorPlanning = new OperatorPlanning(configuration, context, planNodes);
        accessPathPlanning = new AccessPathPlanning(configuration, context, operatorPlanning, tmpConjuncts, tmpExpressions, tmpKeys, tmpValues);
        runtimeFilterPlanning = new RuntimeFilterPlanning(context, runtimeFilterCatalog);
    }

    /**
     * Ends the statement: forgets its facts, see {@link #reset()}, and trims the room the passes keep to what the
     * recent statements needed, see {@link NullRowEvaluator#clear()}. The compiler calls it when it clears.
     */
    @Override
    public void clear() {
        reset();
        nullRowEvaluator.clear();
    }

    @TestOnly
    public int getNullRowEvaluatorCapacity() {
        return nullRowEvaluator.getCapacity();
    }

    /**
     * The decision binding asks for which outer inputs of a join the filters after them reduce, see
     * {@link OuterJoinReduction}.
     */
    public OuterJoinReduction getOuterJoinReduction() {
        return outerJoinReduction;
    }

    /**
     * Returns the runtime filter catalog planned by {@link RuntimeFilterPlanning} during {@link #planAccessPaths}.
     */
    public RuntimeFilterCatalog getRuntimeFilterCatalog() {
        return runtimeFilterCatalog;
    }

    /**
     * How often the passes gave up their state, over the life of the optimiser.
     */
    @TestOnly
    public long getPassClearCount() {
        return passClearCount;
    }

    @TestOnly
    public long getTransitiveJoinStepCount() {
        return filterPushdown.getTransitiveJoinStepCount();
    }

    @TestOnly
    public long getWindowCallComparisonCount() {
        return windowCallMerge.getCallComparisonCount();
    }

    /**
     * Rewrites a bound plan. Plan nodes the optimiser allocates stay valid until the pool owner empties
     * them, so one instance serves a statement and all of its nested sub-query plans. New columns take ids
     * from the statement's sequence, which no column of any level uses. The passes read the execution context
     * through the {@link OptimiserContext} this method starts the query level of. {@code isTimestampRequired}: the
     * statement consuming the plan requires its designated timestamp.
     */
    public LogicalPlan optimise(LogicalPlan root, boolean isTimestampRequired, SqlExecutionContext executionContext) throws SqlException {
        if (context.hasRun()) {
            clearPasses();
        }
        context.of(executionContext, isTimestampRequired);
        final PlanVerifier activeVerifier = verifier();
        if (activeVerifier != null) {
            activeVerifier.setBatchEngine(executionContext.getQueryEngine() == QueryEngine.BATCH);
            reachStage(activeVerifier, root, PlanStage.BOUND, BINDING);
        }
        LogicalPlan plan = root;
        for (int i = 0, n = passes.size(); i < n; i++) {
            plan = apply(activeVerifier, passes.getQuick(i), plan);
        }
        return plan;
    }

    /**
     * Decides how every scan of an optimised plan, and of each sub-query plan it reads, reads its table, see
     * {@link AccessPathPlanning}, and how the generator implements the order-sensitive operators over them, see
     * {@link OperatorPlanning#planOperators}, which turns the {@link PlanStage#REWRITTEN} plans into
     * {@link PlanStage#PHYSICAL} ones; a plan is planned once. Runs just before the plan generates, at generation depth
     * {@code depth}, under the execution context generation runs under. {@code isTimestampRequired}: the statement consuming the plan
     * requires its designated timestamp. Raises the static error generation raises for a scan before it reads the
     * scan's access path, and rejects a plan the generator cannot build.
     */
    public void planAccessPaths(LogicalPlan root, int depth, boolean isTimestampRequired, SqlExecutionContext executionContext) throws SqlException {
        context.of(executionContext, isTimestampRequired);
        final PlanVerifier activeVerifier = verifier();
        if (activeVerifier != null) {
            activeVerifier.setBatchEngine(executionContext.getQueryEngine() == QueryEngine.BATCH);
            activeVerifier.requireStage(root, PlanStage.REWRITTEN, ACCESS_PATH_PLANNING);
        }
        accessPathPlanning.plan(root, depth, isTimestampRequired);
        if (activeVerifier != null) {
            final boolean hasSharedSources = context.hasSharedSources();
            reachStage(activeVerifier, root, PlanStage.PHYSICAL, ACCESS_PATH_PLANNING);
            activeVerifier.verifySharedSources(root, hasSharedSources);
            final ObjList<Subquery> subqueries = accessPathPlanning.getSubqueries();
            for (int i = 0, n = subqueries.size(); i < n; i++) {
                final LogicalPlan subqueryRoot = subqueries.getQuick(i).getRoot();
                reachStage(activeVerifier, subqueryRoot, PlanStage.PHYSICAL, ACCESS_PATH_PLANNING);
                activeVerifier.verifySharedSources(subqueryRoot, hasSharedSources);
            }
        }
        runtimeFilterPlanning.plan(root, accessPathPlanning.getSubqueries());
    }

    /**
     * Starts a statement: forgets the facts of the previous one, see {@link OptimiserContext#clear()}, along with the
     * state of the passes, without ending the statement's retention window, see {@link #clear()}. The compiler calls it
     * before it binds the statement, when it empties the plan-node pools.
     */
    public void reset() {
        if (context.hasRun()) {
            clearPasses();
            accessPathPlanning.clear();
            operatorPlanning.clear();
            runtimeFilterPlanning.clear();
            runtimeFilterCatalog.clear();
            context.clear();
        }
        reachedStage = null;
        if (verifier != null) {
            verifier.clear();
        }
    }

    /**
     * Makes every join keep copies of its slave rows instead of reading them back by row id.
     */
    public void setFullFatJoins(boolean isFullFatJoins) {
        context.setFullFatJoins(isFullFatJoins);
    }

    /**
     * Runs the pass over the plan; under paranoia, checks that the plan is at the stage the pass requires, records the
     * facts the pass compares its result with, checks the plan the pass returns by the pass's own checks, then records
     * the stage the pass produces and verifies the plan at it.
     */
    private LogicalPlan apply(@Nullable PlanVerifier activeVerifier, OptimiserPass pass, LogicalPlan plan) throws SqlException {
        if (activeVerifier == null) {
            final LogicalPlan rewritten = pass.apply(plan);
            LogicalPlans.deriveTimestamps(rewritten);
            return rewritten;
        }
        activeVerifier.requireStage(plan, pass.getRequiredStage(), pass.getName());
        pass.record(plan, activeVerifier);
        final LogicalPlan rewritten = pass.apply(plan);
        LogicalPlans.deriveTimestamps(rewritten);
        pass.verify(rewritten, activeVerifier);
        reachStage(activeVerifier, rewritten, pass.getProducedStage(), pass.getName());
        return rewritten;
    }

    private void clearPasses() {
        passClearCount++;
        tmpColumn.clear();
        tmpColumnMap.clear();
        tmpConjuncts.clear();
        tmpOrder.clear();
        tmpPairs.clear();
        tmpPending.clear();
        tmpPlanPath.clear();
        tmpPlans.clear();
        tmpProjection.clear();
        tmpProjectionIds.clear();
        tmpSteps.clear();
        Misc.clearObjList(passes);
    }

    /**
     * Records {@code stage} on every node of the plan {@code step} produced, see {@link LogicalPlan#getStage}, and
     * verifies the invariants of the stage on the plan.
     */
    private void reachStage(PlanVerifier activeVerifier, LogicalPlan plan, PlanStage stage, String step) {
        reachedStage = stage;
        plan.walkTopDown(stageMarks);
        activeVerifier.verify(plan, stage, step);
    }

    private @Nullable PlanVerifier verifier() {
        if (!ParanoiaState.PLAN_PARANOIA_MODE) {
            return null;
        }
        if (verifier == null) {
            verifier = new PlanVerifier(tmpPlans, tmpSchema, columnIds, tmpSteps, tmpExpressions, tmpPairs);
        }
        return verifier;
    }
}
