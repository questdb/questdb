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

package io.questdb.griffin.plan.logical;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.TestOnly;

/**
 * The pools the binder, at every nesting depth, and the optimiser draw plan nodes, sub-queries and bound expressions from. A
 * node lives until the compiler rebuilds the statement's plan, so the nodes of a sub-query stay valid while the query
 * that contains it consumes them. Between
 * statements a pool keeps what its recent uses took, see {@link io.questdb.std.RetainedCapacity}, and never trims
 * below the configured expression pool capacity for bound expressions or the configured model pool capacity for plan
 * nodes. The pools also number the columns the nodes define: an id is unique across the statement, whichever query
 * level or pass allocates it, so a plan can refer to any column of the statement and a subtree can move between levels
 * without renumbering. Under {@link ParanoiaState#PLAN_PARANOIA_MODE}, clearing the pools checks that every plan node
 * and part they keep holds the facts of a new one, see {@link PlanFactSource#visitFacts}.
 */
public final class PlanNodePools implements Mutable {
    public final ObjectPool<AggregatePlan> aggregates;
    public final ObjectPool<ColumnExpression> columns;
    public final ObjectPool<ConstantExpression> constants;
    public final ObjectPool<CursorExpression> cursors;
    public final ObjectPool<DistinctPlan> distincts;
    public final ObjectPool<DomainReadPlan> domainReads;
    public final ObjectPool<FillPlan> fills;
    public final ObjectPool<FilterPlan> filters;
    public final ObjectPool<FunctionSourcePlan> functionSources;
    public final ObjectPool<FunctionExpression> functions;
    public final ObjectPool<IntList> groupingSets;
    public final ObjectPool<GuardedReadPlan> guardedReads;
    public final ObjectPool<HashJoinAggregation> hashJoinAggregations;
    public final ObjectPool<HorizonJoinPlan> horizonJoinPlans;
    public final ObjectPool<HorizonJoinSlave> horizonJoinSlaves;
    public final ObjectPool<JoinDependency> joinDependencies;
    public final ObjectPool<JoinEquality> joinEqualities;
    public final ObjectPool<JoinGraph> joinGraphs;
    public final ObjectPool<JoinInput> joinInputs;
    public final ObjectPool<JoinPlan> joins;
    public final ObjectPool<LatestByPlan> latestByPlans;
    public final ObjectPool<LimitPlan> limits;
    public final int minRetainedExpressions;
    public final ObjectPool<OuterColumnExpression> outerColumns;
    public final ObjectPool<BindVariableExpression> parameters;
    public final ObjectPool<ProjectPlan> projects;
    public final ObjectPool<SampleByPlan> sampleByPlans;
    public final ObjectPool<ScanPlan> scans;
    public final ObjectPool<SetOperationPlan> setOperations;
    public final ObjectPool<SortPlan> sorts;
    public final ObjectPool<SourceReadPlan> sourceReads;
    public final ObjectPool<Subquery> subqueries;
    public final ObjectPool<TypeExpression> types;
    public final ObjectPool<UnnestSpec> unnestSpecs;
    public final ObjectPool<WindowJoinPlan> windowJoinPlans;
    public final ObjectPool<WindowJoinStep> windowJoinSteps;
    public final ObjectPool<WindowPlan> windowPlans;
    public final ObjectPool<WindowSpec> windowSpecs;
    private int checkedObjectCount;
    private PlanFactRecorder clearedFacts;
    private int columnPoolPeak;
    private int constantPoolPeak;
    private int cursorPoolPeak;
    // the pools verifyCleared() checks, the facts of a new object of each, and the most objects each handed out at once
    private IntList factPoolPeaks;
    private ObjList<ObjectPool<? extends PlanFactSource>> factPools;
    private int functionPoolPeak;
    private int groupingSetPoolPeak;
    private int hashJoinAggregationPoolPeak;
    private int joinDependencyPoolPeak;
    private int joinEqualityPoolPeak;
    private int joinGraphPoolPeak;
    private ObjList<PlanFactRecorder> newFacts;
    private int nextColumnId;
    private int outerColumnPoolPeak;
    private int parameterPoolPeak;
    private int subqueryPoolPeak;
    private int typePoolPeak;

    public PlanNodePools(CairoConfiguration configuration) {
        final int expressionCapacity = configuration.getSqlExpressionPoolCapacity();
        final int planCapacity = configuration.getSqlModelPoolCapacity();
        this.minRetainedExpressions = expressionCapacity;
        final int minRetainedJoinNodes = minRetainedJoinNodes(configuration);
        this.aggregates = new ObjectPool<>(AggregatePlan.FACTORY, 4, planCapacity);
        this.columns = new ObjectPool<>(ColumnExpression.FACTORY, 16, expressionCapacity);
        this.constants = new ObjectPool<>(ConstantExpression.FACTORY, 4, expressionCapacity);
        this.cursors = new ObjectPool<>(CursorExpression.FACTORY, 4, expressionCapacity);
        this.distincts = new ObjectPool<>(DistinctPlan.FACTORY, 4, planCapacity);
        this.domainReads = new ObjectPool<>(DomainReadPlan.FACTORY, 2, planCapacity);
        this.fills = new ObjectPool<>(FillPlan.FACTORY, 4, planCapacity);
        this.filters = new ObjectPool<>(FilterPlan.FACTORY, 4, planCapacity);
        this.functionSources = new ObjectPool<>(FunctionSourcePlan.FACTORY, 4, planCapacity);
        this.functions = new ObjectPool<>(FunctionExpression.FACTORY, 16, expressionCapacity);
        this.groupingSets = new ObjectPool<>(IntList::new, 8, planCapacity);
        this.guardedReads = new ObjectPool<>(GuardedReadPlan.FACTORY, 2, planCapacity);
        this.hashJoinAggregations = new ObjectPool<>(HashJoinAggregation.FACTORY, 2, planCapacity);
        this.horizonJoinPlans = new ObjectPool<>(HorizonJoinPlan.FACTORY, 2, planCapacity);
        this.horizonJoinSlaves = new ObjectPool<>(HorizonJoinSlave.FACTORY, 2, planCapacity);
        this.joinDependencies = new ObjectPool<>(JoinDependency.FACTORY, 8, minRetainedJoinNodes);
        this.joinEqualities = new ObjectPool<>(JoinEquality.FACTORY, 8, minRetainedJoinNodes);
        this.joinGraphs = new ObjectPool<>(JoinGraph.FACTORY, 2, planCapacity);
        this.joinInputs = new ObjectPool<>(JoinInput.FACTORY, 4, planCapacity);
        this.joins = new ObjectPool<>(JoinPlan.FACTORY, 2, planCapacity);
        this.latestByPlans = new ObjectPool<>(LatestByPlan.FACTORY, 4, planCapacity);
        this.limits = new ObjectPool<>(LimitPlan.FACTORY, 4, planCapacity);
        this.outerColumns = new ObjectPool<>(OuterColumnExpression.FACTORY, 4, expressionCapacity);
        this.parameters = new ObjectPool<>(BindVariableExpression.FACTORY, 8, expressionCapacity);
        this.projects = new ObjectPool<>(ProjectPlan.FACTORY, 4, planCapacity);
        this.sampleByPlans = new ObjectPool<>(SampleByPlan.FACTORY, 4, planCapacity);
        this.scans = new ObjectPool<>(ScanPlan.FACTORY, 4, planCapacity);
        this.setOperations = new ObjectPool<>(SetOperationPlan.FACTORY, 4, planCapacity);
        this.sorts = new ObjectPool<>(SortPlan.FACTORY, 4, planCapacity);
        this.sourceReads = new ObjectPool<>(SourceReadPlan.FACTORY, 2, planCapacity);
        this.subqueries = new ObjectPool<>(Subquery.FACTORY, 4, planCapacity);
        this.types = new ObjectPool<>(TypeExpression.FACTORY, 8, expressionCapacity);
        this.unnestSpecs = new ObjectPool<>(UnnestSpec.FACTORY, 4, planCapacity);
        this.windowJoinPlans = new ObjectPool<>(WindowJoinPlan.FACTORY, 2, planCapacity);
        this.windowJoinSteps = new ObjectPool<>(WindowJoinStep.FACTORY, 2, planCapacity);
        this.windowPlans = new ObjectPool<>(WindowPlan.FACTORY, 4, planCapacity);
        this.windowSpecs = new ObjectPool<>(WindowSpec.FACTORY, 4, planCapacity);
        if (ParanoiaState.PLAN_PARANOIA_MODE) {
            ensureFactPools();
        }
    }

    /**
     * Returns the fewest objects a join-node pool of the planner trims to when it clears.
     */
    public static int minRetainedJoinNodes(CairoConfiguration configuration) {
        return configuration.getSqlJoinContextPoolCapacity();
    }

    @Override
    public void clear() {
        clear(true);
    }

    /**
     * Recycles the bound expressions and the sub-queries they read while the plan nodes stay: a standalone expression
     * keeps only the function it instantiated.
     */
    public void clearExpressions() {
        clearExpressions(true);
    }

    @TestOnly
    public int getMaxExpressionInAllFoldedColumnsCapacity() {
        int max = 0;
        max = maxInAllFoldedColumnsCapacity(columns, max);
        max = maxInAllFoldedColumnsCapacity(constants, max);
        max = maxInAllFoldedColumnsCapacity(cursors, max);
        max = maxInAllFoldedColumnsCapacity(functions, max);
        max = maxInAllFoldedColumnsCapacity(outerColumns, max);
        max = maxInAllFoldedColumnsCapacity(parameters, max);
        max = maxInAllFoldedColumnsCapacity(types, max);
        return max;
    }

    @TestOnly
    public int getRetainedInAllFoldedColumnSetCount() {
        int count = 0;
        count += retainedInAllFoldedColumnSetCount(columns);
        count += retainedInAllFoldedColumnSetCount(constants);
        count += retainedInAllFoldedColumnSetCount(cursors);
        count += retainedInAllFoldedColumnSetCount(functions);
        count += retainedInAllFoldedColumnSetCount(outerColumns);
        count += retainedInAllFoldedColumnSetCount(parameters);
        count += retainedInAllFoldedColumnSetCount(types);
        return count;
    }

    @TestOnly
    public int getTotalExpressionInAllFoldedColumnsCapacity() {
        int total = 0;
        total += totalInAllFoldedColumnsCapacity(columns);
        total += totalInAllFoldedColumnsCapacity(constants);
        total += totalInAllFoldedColumnsCapacity(cursors);
        total += totalInAllFoldedColumnsCapacity(functions);
        total += totalInAllFoldedColumnsCapacity(outerColumns);
        total += totalInAllFoldedColumnsCapacity(parameters);
        total += totalInAllFoldedColumnsCapacity(types);
        return total;
    }

    /**
     * Recycles all plan nodes and expressions without ending the statement's retention window.
     */
    public void reset() {
        clear(false);
    }

    /**
     * Recycles bound expressions and sub-queries without ending the statement's retention window.
     */
    public void resetExpressions() {
        clearExpressions(false);
    }

    private static int maxInAllFoldedColumnsCapacity(ObjectPool<? extends BoundExpression> pool, int currentMax) {
        int max = currentMax;
        for (int i = 0, n = pool.getCapacity(); i < n; i++) {
            max = Math.max(max, pool.peekQuick(i).getRetainedInAllFoldedColumnsCapacity());
        }
        return max;
    }

    private static void releasePool(ObjectPool<?> pool, boolean isEndOfStatement) {
        if (isEndOfStatement) {
            pool.clear();
        } else {
            pool.rewind(0);
        }
    }

    private static int retainedInAllFoldedColumnSetCount(ObjectPool<? extends BoundExpression> pool) {
        int count = 0;
        for (int i = 0, n = pool.getCapacity(); i < n; i++) {
            if (pool.peekQuick(i).hasRetainedInAllFoldedColumnSet()) {
                count++;
            }
        }
        return count;
    }

    private static int totalInAllFoldedColumnsCapacity(ObjectPool<? extends BoundExpression> pool) {
        int total = 0;
        for (int i = 0, n = pool.getCapacity(); i < n; i++) {
            total += pool.peekQuick(i).getRetainedInAllFoldedColumnsCapacity();
        }
        return total;
    }

    private void clear(boolean isEndOfStatement) {
        final boolean isParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        if (isParanoia) {
            ensureFactPools();
            for (int i = 0, n = factPools.size(); i < n; i++) {
                factPoolPeaks.setQuick(i, Math.max(factPoolPeaks.getQuick(i), factPools.getQuick(i).getPeakPos()));
            }
            groupingSetPoolPeak = Math.max(groupingSetPoolPeak, groupingSets.getPeakPos());
            hashJoinAggregationPoolPeak = Math.max(hashJoinAggregationPoolPeak, hashJoinAggregations.getPeakPos());
            joinDependencyPoolPeak = Math.max(joinDependencyPoolPeak, joinDependencies.getPeakPos());
            joinEqualityPoolPeak = Math.max(joinEqualityPoolPeak, joinEqualities.getPeakPos());
            joinGraphPoolPeak = Math.max(joinGraphPoolPeak, joinGraphs.getPeakPos());
        } else {
            checkedObjectCount = 0;
        }
        clearExpressions(isEndOfStatement);
        releasePool(aggregates, isEndOfStatement);
        releasePool(distincts, isEndOfStatement);
        releasePool(domainReads, isEndOfStatement);
        releasePool(fills, isEndOfStatement);
        releasePool(filters, isEndOfStatement);
        releasePool(functionSources, isEndOfStatement);
        releasePool(groupingSets, isEndOfStatement);
        releasePool(guardedReads, isEndOfStatement);
        releasePool(hashJoinAggregations, isEndOfStatement);
        releasePool(horizonJoinPlans, isEndOfStatement);
        releasePool(horizonJoinSlaves, isEndOfStatement);
        releasePool(joinDependencies, isEndOfStatement);
        releasePool(joinEqualities, isEndOfStatement);
        releasePool(joinGraphs, isEndOfStatement);
        releasePool(joinInputs, isEndOfStatement);
        releasePool(joins, isEndOfStatement);
        releasePool(latestByPlans, isEndOfStatement);
        releasePool(limits, isEndOfStatement);
        releasePool(projects, isEndOfStatement);
        releasePool(sampleByPlans, isEndOfStatement);
        releasePool(scans, isEndOfStatement);
        releasePool(setOperations, isEndOfStatement);
        releasePool(sorts, isEndOfStatement);
        releasePool(sourceReads, isEndOfStatement);
        releasePool(unnestSpecs, isEndOfStatement);
        releasePool(windowJoinPlans, isEndOfStatement);
        releasePool(windowJoinSteps, isEndOfStatement);
        releasePool(windowPlans, isEndOfStatement);
        releasePool(windowSpecs, isEndOfStatement);
        nextColumnId = 0;
        if (isParanoia) {
            verifyCleared();
        }
    }

    private void clearExpressions(boolean isEndOfStatement) {
        final boolean isParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        if (isParanoia) {
            columnPoolPeak = Math.max(columnPoolPeak, columns.getPeakPos());
            constantPoolPeak = Math.max(constantPoolPeak, constants.getPeakPos());
            cursorPoolPeak = Math.max(cursorPoolPeak, cursors.getPeakPos());
            functionPoolPeak = Math.max(functionPoolPeak, functions.getPeakPos());
            outerColumnPoolPeak = Math.max(outerColumnPoolPeak, outerColumns.getPeakPos());
            parameterPoolPeak = Math.max(parameterPoolPeak, parameters.getPeakPos());
            subqueryPoolPeak = Math.max(subqueryPoolPeak, subqueries.getPeakPos());
            typePoolPeak = Math.max(typePoolPeak, types.getPeakPos());
        }
        releasePool(columns, isEndOfStatement);
        releasePool(constants, isEndOfStatement);
        releasePool(cursors, isEndOfStatement);
        releasePool(functions, isEndOfStatement);
        releasePool(outerColumns, isEndOfStatement);
        releasePool(parameters, isEndOfStatement);
        releasePool(subqueries, isEndOfStatement);
        releasePool(types, isEndOfStatement);
        if (isParanoia) {
            verifyClearedExpressions();
        }
    }

    private void ensureFactPools() {
        if (factPools != null) {
            return;
        }
        clearedFacts = new PlanFactRecorder();
        factPools = new ObjList<>();
        factPoolPeaks = new IntList();
        newFacts = new ObjList<>();
        addFactPool(aggregates, AggregatePlan.FACTORY);
        addFactPool(distincts, DistinctPlan.FACTORY);
        addFactPool(domainReads, DomainReadPlan.FACTORY);
        addFactPool(fills, FillPlan.FACTORY);
        addFactPool(filters, FilterPlan.FACTORY);
        addFactPool(functionSources, FunctionSourcePlan.FACTORY);
        addFactPool(guardedReads, GuardedReadPlan.FACTORY);
        addFactPool(horizonJoinPlans, HorizonJoinPlan.FACTORY);
        addFactPool(horizonJoinSlaves, HorizonJoinSlave.FACTORY);
        addFactPool(joinInputs, JoinInput.FACTORY);
        addFactPool(joins, JoinPlan.FACTORY);
        addFactPool(latestByPlans, LatestByPlan.FACTORY);
        addFactPool(limits, LimitPlan.FACTORY);
        addFactPool(projects, ProjectPlan.FACTORY);
        addFactPool(sampleByPlans, SampleByPlan.FACTORY);
        addFactPool(scans, ScanPlan.FACTORY);
        addFactPool(setOperations, SetOperationPlan.FACTORY);
        addFactPool(sorts, SortPlan.FACTORY);
        addFactPool(sourceReads, SourceReadPlan.FACTORY);
        addFactPool(unnestSpecs, UnnestSpec.FACTORY);
        addFactPool(windowJoinPlans, WindowJoinPlan.FACTORY);
        addFactPool(windowJoinSteps, WindowJoinStep.FACTORY);
        addFactPool(windowPlans, WindowPlan.FACTORY);
        addFactPool(windowSpecs, WindowSpec.FACTORY);
    }

    /**
     * Returns how many plan nodes and parts the last {@link #clear()} checked under
     * {@link ParanoiaState#PLAN_PARANOIA_MODE}.
     */
    @TestOnly
    public int getCheckedObjectCount() {
        return checkedObjectCount;
    }

    /**
     * Allocates a column id no other column of the statement has.
     */
    public int nextColumnId() {
        return nextColumnId++;
    }

    private <T extends PlanFactSource> void addFactPool(ObjectPool<T> pool, ObjectFactory<T> factory) {
        final PlanFactRecorder facts = new PlanFactRecorder();
        facts.record(factory.newInstance());
        factPools.add(pool);
        factPoolPeaks.add(0);
        newFacts.add(facts);
    }

    private static void assertCleared(boolean isCleared, String name) {
        if (!isCleared) {
            throw new AssertionError(PlanFacts.CLEARED_FACT + ": " + name);
        }
    }

    private static void assertClearedBoundExpression(BoundExpression expr, String typeName) {
        if (expr.getDataType() != ColumnType.UNDEFINED) {
            throw new AssertionError(PlanFacts.CLEARED_FACT + ": " + typeName + ".dataType");
        }
        if (expr.getFunctionFlags() != 0) {
            throw new AssertionError(PlanFacts.CLEARED_FACT + ": " + typeName + ".functionFlags");
        }
        if (expr.getPosition() != -1) {
            throw new AssertionError(PlanFacts.CLEARED_FACT + ": " + typeName + ".position");
        }
        if (expr.hasFoldedSubqueries()) {
            throw new AssertionError(PlanFacts.CLEARED_FACT + ": " + typeName + ".foldedSubqueries");
        }
        if (expr.hasInAllFoldedColumns()) {
            throw new AssertionError(PlanFacts.CLEARED_FACT + ": " + typeName + ".inAllFoldedColumns");
        }
    }

    /**
     * Fails when an object a pool keeps, which clearing the pool cleared, holds a fact a new object does not. A pool
     * keeps the objects past the most it handed out at once as it created them, cleared, out of every user's reach.
     */
    private void verifyCleared() {
        checkedObjectCount = 0;
        for (int i = 0, n = factPools.size(); i < n; i++) {
            final ObjectPool<? extends PlanFactSource> pool = factPools.getQuick(i);
            final PlanFactRecorder facts = newFacts.getQuick(i);
            for (int j = 0, m = Math.min(factPoolPeaks.getQuick(i), pool.getCapacity()); j < m; j++) {
                final PlanFactSource object = pool.peekQuick(j);
                checkedObjectCount++;
                clearedFacts.record(object);
                final String fact = clearedFacts.firstDifference(facts);
                if (fact != null) {
                    throw new AssertionError(PlanFacts.CLEARED_FACT + ": " + object.getClass().getSimpleName() + '.' + fact);
                }
            }
        }
        for (int j = 0, m = Math.min(groupingSetPoolPeak, groupingSets.getCapacity()); j < m; j++) {
            assertCleared(groupingSets.peekQuick(j).size() == 0, "IntList.groupingSet");
        }
        for (int j = 0, m = Math.min(hashJoinAggregationPoolPeak, hashJoinAggregations.getCapacity()); j < m; j++) {
            final HashJoinAggregation agg = hashJoinAggregations.peekQuick(j);
            assertCleared(agg.getKeys().size() == 0
                    && agg.getRequiredBuildColumns().size() == 0
                    && agg.getAggregate() == null
                    && agg.getAlternate() == null
                    && agg.getBuildAlias() == null
                    && agg.getBuildInput() == null
                    && agg.getBuildOnFilter() == null
                    && agg.getBuildOutput() == null
                    && agg.getBuildRead() == null
                    && agg.getBuildSide() == null
                    && agg.getGate() == null
                    && !agg.isKeyCapacityPresized()
                    && agg.getJoinType() == null
                    && agg.getPostJoinFilter() == null
                    && agg.getProbeAlias() == null
                    && agg.getProbeInput() == null
                    && agg.getProbeOutput() == null
                    && agg.getProbeRead() == null, "HashJoinAggregation");
        }
        for (int j = 0, m = Math.min(joinDependencyPoolPeak, joinDependencies.getCapacity()); j < m; j++) {
            final JoinDependency dep = joinDependencies.peekQuick(j);
            assertCleared(dep.getKeys().size() == 0
                    && dep.getParents().size() == 0
                    && dep.getSlave() == -1, "JoinDependency");
        }
        for (int j = 0, m = Math.min(joinEqualityPoolPeak, joinEqualities.getCapacity()); j < m; j++) {
            final JoinEquality eq = joinEqualities.peekQuick(j);
            assertCleared(eq.getOwners().size() == 0
                    && eq.getLeftColumnId() == -1
                    && eq.getRightColumnId() == -1
                    && eq.getLeftName() == null
                    && eq.getRightName() == null
                    && eq.getLeftPosition() == -1
                    && eq.getRightPosition() == -1
                    && eq.getLeftSource() == -1
                    && eq.getRightSource() == -1
                    && !eq.isImplied()
                    && eq.getReplacedKey() == null, "JoinEquality");
        }
        for (int j = 0, m = Math.min(joinGraphPoolPeak, joinGraphs.getCapacity()); j < m; j++) {
            final JoinGraph graph = joinGraphs.peekQuick(j);
            assertCleared(graph.getConstantFilters().size() == 0
                    && graph.getDependencies().size() == 0
                    && graph.getLateInputs().size() == 0
                    && graph.getLateralDependencies().size() == 0
                    && graph.getOrderingConstraints().size() == 0
                    && graph.getResiduals().size() == 0, "JoinGraph");
        }
        clearedFacts.clear();
    }

    private void verifyClearedExpressions() {
        for (int j = 0, m = Math.min(columnPoolPeak, columns.getCapacity()); j < m; j++) {
            final ColumnExpression expr = columns.peekQuick(j);
            assertClearedBoundExpression(expr, "ColumnExpression");
            assertCleared(expr.getColumnId() == -1 && !expr.isCast() && expr.isDirectReference(), "ColumnExpression");
        }
        for (int j = 0, m = Math.min(constantPoolPeak, constants.getCapacity()); j < m; j++) {
            final ConstantExpression expr = constants.peekQuick(j);
            assertClearedBoundExpression(expr, "ConstantExpression");
            assertCleared(expr.isCleared(), "ConstantExpression");
        }
        for (int j = 0, m = Math.min(cursorPoolPeak, cursors.getCapacity()); j < m; j++) {
            final CursorExpression expr = cursors.peekQuick(j);
            assertClearedBoundExpression(expr, "CursorExpression");
            assertCleared(expr.getSubquery() == null, "CursorExpression");
        }
        for (int j = 0, m = Math.min(functionPoolPeak, functions.getCapacity()); j < m; j++) {
            final FunctionExpression expr = functions.peekQuick(j);
            assertClearedBoundExpression(expr, "FunctionExpression");
            assertCleared(expr.getArgumentCount() == 0
                    && expr.getArgumentPositions().size() == 0
                    && expr.getOverload() == null
                    && expr.getAdministrativeFact() == null
                    && !expr.isConversion()
                    && !expr.isPolicyPredicate()
                    && !expr.isSetOperation()
                    && !expr.isProjectedOffset()
                    && expr.getOrderArgumentIndex() == -1
                    && !expr.isOrderIdentity()
                    && expr.getTimestampArgumentIndex() == -1, "FunctionExpression");
        }
        for (int j = 0, m = Math.min(outerColumnPoolPeak, outerColumns.getCapacity()); j < m; j++) {
            final OuterColumnExpression expr = outerColumns.peekQuick(j);
            assertClearedBoundExpression(expr, "OuterColumnExpression");
            assertCleared(expr.getColumnId() == -1 && !expr.isSymbolTableStatic(), "OuterColumnExpression");
        }
        for (int j = 0, m = Math.min(parameterPoolPeak, parameters.getCapacity()); j < m; j++) {
            final BindVariableExpression expr = parameters.peekQuick(j);
            assertClearedBoundExpression(expr, "BindVariableExpression");
            assertCleared(expr.isDirectReference() && !expr.isPredefined() && expr.getName() == null, "BindVariableExpression");
        }
        for (int j = 0, m = Math.min(subqueryPoolPeak, subqueries.getCapacity()); j < m; j++) {
            final Subquery sq = subqueries.peekQuick(j);
            assertCleared(sq.getDepth() == 0
                    && !sq.isStable()
                    && sq.getRoot() == null
                    && sq.getBoundOutput().getColumnCount() == 0
                    && sq.getBoundOutput().getTimestampIndex() == -1, "Subquery");
        }
        for (int j = 0, m = Math.min(typePoolPeak, types.getCapacity()); j < m; j++) {
            assertClearedBoundExpression(types.peekQuick(j), "TypeExpression");
        }
    }
}
