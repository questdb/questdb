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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.HintArguments;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.CompositeGroup;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.Condition;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.ConsumerTarget;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.Placement;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.RuntimeFilterPlan;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Zero-mutation optimiser pass that plans hint-driven hash join runtime dynamic filters into
 * {@link RuntimeFilterCatalog}. Runs after {@link AccessPathPlanning} and {@link OperatorPlanning} have settled
 * every scan access path, join algorithm, build side, and null-key match rule, and before batch plan generation.
 * <p>
 * OFF by default: returns immediately with zero work when {@link SqlHints#RUNTIME_FILTER_HINT} is not declared.
 * On {@code QueryEngine.LEGACY}, marks all non-overridden {@code runtime_filter} declarations with
 * {@link PlanHints#BATCH_ONLY} and returns without modifying anything.
 */
final class RuntimeFilterPlanning implements Mutable {
    private static final int STATUS_BLOCKED_BY_BARRIER = 2;
    private static final int STATUS_MATCHED = 3;
    private static final int STATUS_NONE = 0;
    private static final int STATUS_WRONG_BUILD_SIDE = 1;

    private final ObjList<JoinInput> ancestorJoinInputs = new ObjList<>();
    private final ObjList<HintEntry> applicableEntries = new ObjList<>();
    private final BarrierExpressionFinder barrierFinder = new BarrierExpressionFinder();
    private final ObjList<JoinInput> blockedJoinInputs = new ObjList<>();
    private final ObjList<JoinInput> buildStepStack = new ObjList<>();
    private final ObjectPool<CandidateTarget> candidatePool = new ObjectPool<>(CandidateTarget::new, 8);
    private final ObjList<CandidateTarget> candidates = new ObjList<>();
    private final RuntimeFilterCatalog catalog;
    private final ObjList<IntList> classColumnsPool = new ObjList<>();
    private final OptimiserContext context;
    private final ObjList<JoinInput> cycleQueue = new ObjList<>();
    private final ObjHashSet<JoinInput> cycleVisited = new ObjHashSet<>();
    private final ObjList<EqualColumns> equalColumnsPool = new ObjList<>();
    private final HintArguments hintArguments = new HintArguments();
    private final ObjList<HintEntry> hintEntries = new ObjList<>();
    private final ObjectPool<HintEntry> hintEntryPool = new ObjectPool<>(HintEntry::new, 4);
    private final ObjList<JoinPlan> hintedJoins = new ObjList<>();
    private final ObjHashSet<JoinPlan> hintedJoinSet = new ObjHashSet<>();
    private final ObjList<CandidateTarget> keptCandidates = new ObjList<>();
    private final ObjIntHashMap<LogicalPlan> observedCache = new ObjIntHashMap<>();
    private final ObjList<CharSequence> parsedDeclarations = new ObjList<>();
    private final ObjObjHashMap<LogicalPlan, LogicalPlan> planParent = new ObjObjHashMap<>();
    private final ObjHashSet<LogicalPlan> producerBuildRoots = new ObjHashSet<>();
    private final ObjList<JoinInput> producerEnclosingBuilds = new ObjList<>();
    private final ObjHashSet<LogicalPlan> sharedProducers = new ObjHashSet<>();
    private final ObjList<RuntimeFilterPlan> stepFilters = new ObjList<>();
    private final ObjList<JoinInput> stepEnclosingBuilds = new ObjList<>();
    private final ObjectPool<ObjList<JoinInput>> stepListPool = new ObjectPool<>(ObjList::new, 8);
    private final ObjObjHashMap<LogicalPlan, ObjList<JoinInput>> planBuildOwners = new ObjObjHashMap<>();
    private final ObjObjHashMap<JoinInput, ObjList<JoinInput>> stepWaitEdges = new ObjObjHashMap<>();
    private final ObjList<LogicalPlan> stoppedBarriers = new ObjList<>();
    private final ObjIntHashMap<LogicalPlan> subtreeBarrierCache = new ObjIntHashMap<>();
    private final ObjHashSet<LogicalPlan> subtreeVisited = new ObjHashSet<>();
    private final ObjList<HintEntry> activeJoinEntries = new ObjList<>();
    private final IntList pairedKeyIds = new IntList();
    private final IntList tmpStepCandidatesPos = new IntList();
    private final IntList tmpStepCandidatesCol = new IntList();
    private final IntList tmpStepCandidatesType = new IntList();
    private final IntList tmpStepIsSlaveBuild = new IntList();
    private final ObjList<JoinInput> tmpMasterBuildSteps = new ObjList<>();
    private final IntList tmpMasterBuildPositions = new IntList();
    private final ObjList<LogicalPlan> tmpCompositePlans = new ObjList<>();
    private final ObjList<Placement> tmpCompositePlacements = new ObjList<>();
    private final IntList tmpCompositeColIds = new IntList();
    private final ObjList<RuntimeFilterPlan> tmpCompositeFilters = new ObjList<>();
    private final ObjList<ConsumerTarget> tmpCompositeTargets = new ObjList<>();

    private Condition currentCondition;
    private JoinPlan currentProducerJoin;
    private JoinInput currentProducerStep;
    private boolean isDirty;

    RuntimeFilterPlanning(OptimiserContext context, RuntimeFilterCatalog catalog) {
        this.context = context;
        this.catalog = catalog;
    }

    @Override
    public void clear() {
        if (!isDirty) {
            return;
        }
        ancestorJoinInputs.clear();
        applicableEntries.clear();
        activeJoinEntries.clear();
        blockedJoinInputs.clear();
        buildStepStack.clear();
        candidates.clear();
        candidatePool.clear();
        for (int i = 0, n = classColumnsPool.size(); i < n; i++) {
            classColumnsPool.getQuick(i).clear();
        }
        cycleQueue.clear();
        cycleVisited.clear();
        for (int i = 0, n = equalColumnsPool.size(); i < n; i++) {
            equalColumnsPool.getQuick(i).clear();
        }
        hintEntries.clear();
        hintEntryPool.clear();
        hintedJoins.clear();
        hintedJoinSet.clear();
        keptCandidates.clear();
        observedCache.clear();
        parsedDeclarations.clear();
        planBuildOwners.clear();
        planParent.clear();
        producerBuildRoots.clear();
        producerEnclosingBuilds.clear();
        sharedProducers.clear();
        stepEnclosingBuilds.clear();
        stepFilters.clear();
        stepWaitEdges.clear();
        stepListPool.clear();
        stoppedBarriers.clear();
        subtreeBarrierCache.clear();
        subtreeVisited.clear();
        pairedKeyIds.clear();
        tmpStepCandidatesPos.clear();
        tmpStepCandidatesCol.clear();
        tmpStepCandidatesType.clear();
        tmpStepIsSlaveBuild.clear();
        tmpMasterBuildSteps.clear();
        tmpMasterBuildPositions.clear();
        tmpCompositePlans.clear();
        tmpCompositePlacements.clear();
        tmpCompositeColIds.clear();
        tmpCompositeFilters.clear();
        tmpCompositeTargets.clear();
        currentCondition = null;
        currentProducerJoin = null;
        currentProducerStep = null;
        isDirty = false;
    }

    /**
     * Plans runtime filters for {@code root} and any {@code subqueries} planned by {@link AccessPathPlanning}.
     * Accumulates across subquery and main-query access-path planning calls within a single statement;
     * {@link SqlOptimiser#reset()} clears {@link RuntimeFilterCatalog} at the start of every new statement.
     */
    void plan(LogicalPlan root, ObjList<Subquery> subqueries) throws SqlException {
        final PlanHints planHints = context.getPlanHints();
        if (!planHints.isDeclared(SqlHints.RUNTIME_FILTER_HINT)) {
            return;
        }
        if (!context.isBatch()) {
            planHints.ignoreDeclared(SqlHints.RUNTIME_FILTER_HINT, PlanHints.BATCH_ONLY);
            return;
        }
        try {
            clear();
            isDirty = true;
            collectPlanFacts(root, null);
            for (int i = 0, n = subqueries.size(); i < n; i++) {
                collectPlanFacts(subqueries.getQuick(i).getRoot(), null);
            }
            for (int i = 0, n = hintedJoins.size(); i < n; i++) {
                parseDeclarationIfNew(hintedJoins.getQuick(i).getRuntimeFilterHint());
            }
            for (int i = 0, n = hintedJoins.size(); i < n; i++) {
                planJoin(hintedJoins.getQuick(i));
            }
            reportHintStatuses(planHints);
        } finally {
            clear();
        }
    }

    private static boolean areFilterTypesCompatible(int typeA, int typeB) {
        if (typeA == typeB) {
            return true;
        }
        if (ColumnType.isSymbolOrStringOrVarchar(typeA) && ColumnType.isSymbolOrStringOrVarchar(typeB)) {
            return true;
        }
        return ColumnType.isTimestamp(typeA) && ColumnType.isTimestamp(typeB);
    }

    private static int findDefiningStep(ObjList<JoinInput> ordered, int lastPos, int columnId) {
        for (int i = 0; i <= lastPos; i++) {
            if (ordered.getQuick(i).getSourceOutput().getColumnIndexById(columnId) >= 0) {
                return i;
            }
        }
        return -1;
    }

    private static boolean hasBarrierFilter(JoinInput step) {
        if (isBarrierExpression(step.getOnResidual())
                || isBarrierExpression(step.getPostJoinFilter())
                || isBarrierExpression(step.getKeyFilter())) {
            return true;
        }
        if (step.getAlgorithm() != null
                && (isBarrierExpression(step.getMatchFilter())
                || isBarrierExpression(step.getSlaveFilter())
                || isBarrierExpression(step.getJoinedRowFilter())
                || isBarrierExpression(step.getKeyCheck()))) {
            return true;
        }
        final UnnestSpec unnest = step.getUnnest();
        if (unnest != null) {
            final ObjList<BoundExpression> exprs = unnest.getExpressions();
            for (int i = 0, n = exprs.size(); i < n; i++) {
                if (isBarrierExpression(exprs.getQuick(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasBarrierFilterInSteps(ObjList<JoinInput> ordered, int fromPos, int toPos) {
        for (int i = fromPos; i <= toPos; i++) {
            if (hasBarrierFilter(ordered.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasFallibleAggregates(ObjList<FunctionExpression> aggregates) {
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (BatchAggregateCompiler.canFinishFail(aggregates.getQuick(i), null)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasFallibleWindow(WindowPlan window) {
        final ObjList<WindowSpec> specs = window.getSpecs();
        for (int i = 0, n = specs.size(); i < n; i++) {
            if (specs.getQuick(i).isSubsampleKeepFlag()) {
                return true;
            }
        }
        final ObjList<FunctionExpression> functions = window.getFunctions();
        for (int i = 0, n = functions.size(); i < n; i++) {
            final FunctionExpression call = functions.getQuick(i);
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            if (family == null) {
                if (BatchAggregateCompiler.canFinishFail(call, null)) {
                    return true;
                }
            } else {
                final boolean isFallible = switch (family) {
                    case SUM, AVG ->
                            call.getArgumentCount() > 0 && ColumnType.isDecimal(call.argumentAt(0).getDataType());
                    case PERCENTILE_CONT, PERCENTILE_DISC, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC,
                         CADENCE, LTTB, M4, MINMAX, SDT, UNIFORM -> true;
                    default -> false;
                };
                if (isFallible) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasFallibleWindowJoin(WindowJoinPlan windowJoin) {
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            if (hasFallibleAggregates(steps.getQuick(i).getAggregates())) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasFallibleSetOpCast(SetOperationPlan setOp) {
        if (!setOp.isCastRequired()) {
            return false;
        }
        final OutputSchema leftOut = setOp.getLeft().getOutput();
        final OutputSchema rightOut = setOp.getRight().getOutput();
        final IntList castTypes = setOp.getCastTypes();
        for (int i = 0, n = castTypes.size(); i < n; i++) {
            final int castType = castTypes.getQuick(i);
            if (isFallibleSetOpCast(leftOut.getColumnType(i), castType)
                    || isFallibleSetOpCast(rightOut.getColumnType(i), castType)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBarrierExpression(@Nullable BoundExpression expr) {
        return expr != null && (Fallibility.mayFailOnColumnValue(expr) || !SqlExecutionRequirements.isComputedAhead(expr));
    }

    private static boolean isFallibleSetOpCast(int fromType, int toType) {
        if (fromType == toType || ColumnType.isNull(fromType)) {
            return false;
        }
        return NullValue.ofCast(NullValue.UNKNOWN, NullValue.NOT_NULL, fromType, toType) == NullValue.MAY_FAIL
                || (Fallibility.isCoarseTime(fromType) && ColumnType.isTimestampNano(toType))
                || ColumnType.isArray(fromType)
                || ColumnType.isArray(toType);
    }

    private static boolean isLatestIndexScan(ScanPlan scan) {
        return switch (scan.getAccessPath()) {
            case LATEST_BY_ALL_INDEXED -> true;
            case LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_SUBQUERY ->
                    scan.getIndexRead() != ScanPlan.IndexRead.NONE;
            default -> false;
        };
    }

    private static boolean isIndexScan(ScanPlan scan) {
        return switch (scan.getAccessPath()) {
            case SYMBOL_INDEX, EXCLUDED_SYMBOL_INDEX, SYMBOL_PATTERN, SYMBOL_SUBQUERY, SORTED_SYMBOL_INDEX,
                 LATEST_BY_ALL_INDEXED -> true;
            case LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_SUBQUERY ->
                    scan.getIndexRead() != ScanPlan.IndexRead.NONE;
            default -> false;
        };
    }

    private static boolean isKeyedRelationalHashStep(JoinInput step) {
        if (!step.getJoinType().isRelational() || !step.isKeyed() || step.getKeys().size() == 0) {
            return false;
        }
        final JoinInput.Algorithm algo = step.getAlgorithm();
        return algo == JoinInput.Algorithm.HASH || algo == JoinInput.Algorithm.LIGHT_HASH;
    }

    private static boolean isLosslessSignedIntWidening(int fromType, int toType) {
        return switch (fromType) {
            case ColumnType.BYTE -> toType == ColumnType.SHORT || toType == ColumnType.INT || toType == ColumnType.LONG;
            case ColumnType.SHORT -> toType == ColumnType.INT || toType == ColumnType.LONG;
            case ColumnType.INT -> toType == ColumnType.LONG;
            default -> false;
        };
    }

    private static boolean isMasterBuildEligible(JoinInput step) {
        if (LogicalPlans.isSlaveEmptied(step)) {
            return false;
        }
        return switch (step.getJoinType()) {
            case INNER, SEMI, LEFT_OUTER -> true;
            case ANTI -> !isBarrierExpression(JoinStepRules.stepFilter(step));
            default -> false;
        };
    }

    private static boolean isPageFrameScan(ScanPlan scan) {
        return switch (scan.getAccessPath()) {
            case PAGE_FRAMES, LATEST_BY_ALL, LATEST_BY_SYMBOLS, LATEST_BY_STATIC_SYMBOL -> true;
            case LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_SUBQUERY ->
                    scan.getIndexRead() == ScanPlan.IndexRead.NONE;
            default -> false;
        };
    }

    private static boolean isParquetRowGroupPrunableType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG128,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> true;
            default -> false;
        };
    }

    private static boolean isPartitionColumnInEverySpec(WindowPlan window, int colId) {
        final int outIdx = window.getOutput().getColumnIndexById(colId);
        if (outIdx < 0) {
            return false;
        }
        final int outType = window.getOutput().getColumnType(outIdx);
        final ObjList<WindowSpec> specs = window.getSpecs();
        if (specs.size() == 0) {
            return false;
        }
        for (int i = 0, n = specs.size(); i < n; i++) {
            final WindowSpec spec = specs.getQuick(i);
            if (spec.isSubsampleKeepFlag()) {
                return false;
            }
            final ObjList<BoundExpression> partBy = spec.getPartitionBy();
            boolean isFound = false;
            for (int k = 0, m = partBy.size(); k < m; k++) {
                if (partBy.getQuick(k) instanceof ColumnExpression col
                        && col.getColumnId() == colId
                        && col.getDataType() == outType) {
                    isFound = true;
                    break;
                }
            }
            if (!isFound) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSlaveBuildEligible(JoinInput step) {
        if (LogicalPlans.isMasterEmptied(step)) {
            return false;
        }
        return switch (step.getJoinType()) {
            case INNER, SEMI, RIGHT_OUTER -> true;
            default -> false;
        };
    }

    private static boolean isSupportedKeyType(int buildType, int probeType) {
        if (!isSupportedSingleKeyType(buildType) || !isSupportedSingleKeyType(probeType)) {
            return false;
        }
        if (buildType == probeType) {
            return true;
        }
        if (ColumnType.isSymbolOrStringOrVarchar(buildType) && ColumnType.isSymbolOrStringOrVarchar(probeType)) {
            return true;
        }
        return ColumnType.isTimestamp(buildType) && ColumnType.isTimestamp(probeType);
    }

    private static boolean isSupportedSingleKeyType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG128, ColumnType.LONG256,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> true;
            default -> false;
        };
    }

    private static boolean matchesName(@Nullable CharSequence alias, @Nullable CharSequence qbName, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        if (alias == null || !Chars.equalsIgnoreCase(alias, targetTable)) {
            return false;
        }
        if (targetBlock == null) {
            return true;
        }
        return qbName != null && Chars.equalsIgnoreCase(qbName, targetBlock);
    }

    private static boolean matchesLeafNode(LogicalPlan node, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        if (node instanceof ScanPlan scan) {
            return matchesName(scan.getBindingAlias(), scan.getQbName(), targetTable, targetBlock);
        }
        if (node instanceof FunctionSourcePlan fn) {
            return matchesName(fn.getBindingAlias(), fn.getQbName(), targetTable, targetBlock);
        }
        return false;
    }

    private static long signedIntMax(int type) {
        return switch (type) {
            case ColumnType.BYTE -> Byte.MAX_VALUE;
            case ColumnType.SHORT -> Short.MAX_VALUE;
            case ColumnType.INT -> Integer.MAX_VALUE;
            case ColumnType.LONG -> Long.MAX_VALUE;
            default -> throw new IllegalArgumentException("not a signed int type: " + ColumnType.nameOf(type));
        };
    }

    private static long signedIntMin(int type) {
        return switch (type) {
            case ColumnType.BYTE -> Byte.MIN_VALUE;
            case ColumnType.SHORT -> Short.MIN_VALUE;
            case ColumnType.INT -> Integer.MIN_VALUE + 1;
            case ColumnType.LONG -> Long.MIN_VALUE + 1;
            default -> throw new IllegalArgumentException("not a signed int type: " + ColumnType.nameOf(type));
        };
    }

    private void addBarrierCandidate(
            LogicalPlan barrierPlan,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound
    ) {
        stoppedBarriers.add(barrierPlan);
        addCandidate(barrierPlan, colId, colType, Placement.ABOVE_OPERATOR, false, false, false, isWidenedCast, minBound, maxBound);
    }

    private void addCandidate(
            LogicalPlan targetPlan,
            int targetColId,
            int targetColType,
            Placement placement,
            boolean canPrunePartitions,
            boolean canPruneRowGroups,
            boolean canLateFilter,
            boolean isWidenedCast,
            long minBound,
            long maxBound
    ) {
        if (!canPushWithoutCycle(targetPlan)) {
            return;
        }
        for (int i = 0, n = candidates.size(); i < n; i++) {
            final CandidateTarget existing = candidates.getQuick(i);
            if (existing.targetPlan == targetPlan && existing.targetColumnId == targetColId && existing.placement == placement) {
                return;
            }
        }
        final CandidateTarget c = candidatePool.next();
        c.of(
                targetPlan,
                targetColId,
                targetColType,
                placement,
                canPrunePartitions,
                canPruneRowGroups,
                canLateFilter,
                isWidenedCast,
                minBound,
                maxBound,
                ancestorJoinInputs
        );
        candidates.add(c);
    }

    private void addBuildOwner(LogicalPlan plan, JoinInput buildStep) {
        ObjList<JoinInput> list = planBuildOwners.get(plan);
        if (list == null) {
            list = stepListPool.next();
            planBuildOwners.put(plan, list);
        }
        if (list.indexOf(buildStep) < 0) {
            list.add(buildStep);
        }
    }

    private void buildCompositeGroups(JoinPlan producerJoin, JoinInput producerStep, Condition condition) {
        if (stepFilters.size() < 2) {
            return;
        }
        tmpCompositePlans.clear();
        tmpCompositePlacements.clear();
        // Collect distinct (targetPlan, placement) pairs across all filters of this (step, condition).
        for (int f = 0, fn = stepFilters.size(); f < fn; f++) {
            final RuntimeFilterPlan rf = stepFilters.getQuick(f);
            for (int t = 0, tn = rf.getTargetCount(); t < tn; t++) {
                final ConsumerTarget target = rf.getTarget(t);
                final LogicalPlan tp = target.getTargetPlan();
                final Placement pl = target.getPlacement();
                boolean isSeen = false;
                for (int i = 0, m = tmpCompositePlans.size(); i < m; i++) {
                    if (tmpCompositePlans.getQuick(i) == tp && tmpCompositePlacements.getQuick(i) == pl) {
                        isSeen = true;
                        break;
                    }
                }
                if (!isSeen) {
                    tmpCompositePlans.add(tp);
                    tmpCompositePlacements.add(pl);
                }
            }
        }
        for (int p = 0, pn = tmpCompositePlans.size(); p < pn; p++) {
            final LogicalPlan tp = tmpCompositePlans.getQuick(p);
            final Placement pl = tmpCompositePlacements.getQuick(p);
            tmpCompositeColIds.clear();
            tmpCompositeFilters.clear();
            tmpCompositeTargets.clear();
            for (int f = 0, fn = stepFilters.size(); f < fn; f++) {
                final RuntimeFilterPlan rf = stepFilters.getQuick(f);
                for (int t = 0, tn = rf.getTargetCount(); t < tn; t++) {
                    final ConsumerTarget target = rf.getTarget(t);
                    if (target.getTargetPlan() == tp && target.getPlacement() == pl
                            && !tmpCompositeColIds.contains(target.getTargetColumnId())) {
                        tmpCompositeColIds.add(target.getTargetColumnId());
                        tmpCompositeFilters.add(rf);
                        tmpCompositeTargets.add(target);
                        break;
                    }
                }
            }
            if (tmpCompositeFilters.size() >= 2) {
                final CompositeGroup group = catalog.addCompositeGroup(producerJoin, producerStep, condition, tp, pl);
                for (int i = 0, m = tmpCompositeFilters.size(); i < m; i++) {
                    group.addMember(tmpCompositeFilters.getQuick(i), tmpCompositeTargets.getQuick(i));
                }
            }
        }
    }

    /**
     * Checks that attaching a consumer on {@code targetPlan} produced by {@link #currentProducerStep} introduces
     * neither a structural ancestor/descendant cycle nor a build-step wait cycle.
     */
    private boolean canPushWithoutCycle(LogicalPlan targetPlan) {
        // 1. targetPlan must not lie inside the producer's build subtree.
        for (LogicalPlan cur = targetPlan; cur != null; cur = planParent.get(cur)) {
            if (producerBuildRoots.contains(cur)) {
                return false;
            }
        }
        // 2. targetPlan must not be an ancestor of the producer join.
        for (LogicalPlan cur = currentProducerJoin; cur != null; cur = planParent.get(cur)) {
            if (cur == targetPlan) {
                return false;
            }
        }
        // 3. No enclosing build step of targetPlan may already be waited on by currentProducerStep or any
        //    build step enclosing currentProducerJoin (ignoring build steps that enclose both).
        stepEnclosingBuilds.clear();
        collectEnclosingBuildSteps(targetPlan, stepEnclosingBuilds);
        producerEnclosingBuilds.clear();
        collectEnclosingBuildSteps(currentProducerJoin, producerEnclosingBuilds);
        if (producerEnclosingBuilds.indexOf(currentProducerStep) < 0) {
            producerEnclosingBuilds.add(currentProducerStep);
        }
        for (int i = 0, n = stepEnclosingBuilds.size(); i < n; i++) {
            final JoinInput enclosing = stepEnclosingBuilds.getQuick(i);
            if (enclosing == currentProducerStep) {
                if (currentCondition == Condition.ALWAYS) {
                    return false;
                }
                continue;
            }
            if (producerEnclosingBuilds.indexOf(enclosing) >= 0) {
                // Same outer build encloses both producer and target: internal dependency within that build.
                continue;
            }
            for (int j = 0, m = producerEnclosingBuilds.size(); j < m; j++) {
                final JoinInput producerOwner = producerEnclosingBuilds.getQuick(j);
                if (stepEnclosingBuilds.indexOf(producerOwner) >= 0) {
                    continue;
                }
                if (waitsFor(producerOwner, enclosing)) {
                    return false;
                }
            }
        }
        return true;
    }

    private IntList classColumnsAt(int depth) {
        while (classColumnsPool.size() <= depth) {
            classColumnsPool.add(new IntList());
        }
        final IntList list = classColumnsPool.getQuick(depth);
        list.clear();
        return list;
    }

    private void collectEnclosingBuildSteps(LogicalPlan targetPlan, ObjList<JoinInput> out) {
        final ObjList<JoinInput> owners = planBuildOwners.get(targetPlan);
        if (owners != null) {
            for (int i = 0, n = owners.size(); i < n; i++) {
                final JoinInput step = owners.getQuick(i);
                if (out.indexOf(step) < 0) {
                    out.add(step);
                }
            }
        }
    }

    private void collectPlanFacts(LogicalPlan plan, @Nullable LogicalPlan parent) {
        if (parent != null && planParent.get(plan) == null) {
            planParent.put(plan, parent);
        }
        for (int i = 0, n = buildStepStack.size(); i < n; i++) {
            addBuildOwner(plan, buildStepStack.getQuick(i));
        }
        switch (plan) {
            case SharedReadPlan read -> sharedProducers.add(read.getTarget());
            case SourceReadPlan read -> {
                if (read.getSource().getInput() != null) {
                    sharedProducers.add(read.getSource().getInput());
                }
            }
            case DomainReadPlan read -> sharedProducers.add(read.getProducer());
            case AggregatePlan agg -> {
                if (agg.getReaderCount() > 0 || agg.getSharedConsumerCount() > 0) {
                    sharedProducers.add(agg);
                }
            }
            case JoinPlan join -> {
                if (join.getRuntimeFilterHint() != null && hintedJoinSet.add(join) && catalog.markJoinPlanned(join)) {
                    hintedJoins.add(join);
                }
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                final int stepCount = ordered.size();
                final int baseStack = buildStepStack.size();
                final int slaveMark = tmpStepIsSlaveBuild.size();
                final int masterMark = tmpMasterBuildSteps.size();
                final int masterPosMark = tmpMasterBuildPositions.size();
                // Precompute each step's BuildSide once in O(n) before descending into step inputs.
                for (int i = 0; i < stepCount; i++) {
                    final JoinInput step = ordered.getQuick(i);
                    if (i >= 1 && isKeyedRelationalHashStep(step)) {
                        final BuildSide bs = JoinStepRules.buildSide(ordered, i, observedCache);
                        tmpStepIsSlaveBuild.add(bs == BuildSide.SLAVE || bs == BuildSide.SMALLER ? 1 : 0);
                        if (bs == BuildSide.MASTER || bs == BuildSide.SMALLER) {
                            tmpMasterBuildSteps.add(step);
                            tmpMasterBuildPositions.add(i);
                        }
                    } else {
                        tmpStepIsSlaveBuild.add(0);
                    }
                }
                final int masterEnd = tmpMasterBuildSteps.size();
                int nextMasterIdx = masterMark;
                try {
                    for (int i = 0; i < stepCount; i++) {
                        final JoinInput step = ordered.getQuick(i);
                        while (nextMasterIdx < masterEnd && tmpMasterBuildPositions.getQuick(nextMasterIdx) <= i) {
                            nextMasterIdx++;
                        }
                        final LogicalPlan child = step.getInput();
                        if (child == null) {
                            continue;
                        }
                        final int stepMark = buildStepStack.size();
                        if (tmpStepIsSlaveBuild.getQuick(slaveMark + i) != 0) {
                            buildStepStack.add(step);
                        }
                        // Any later step j > i that builds MASTER includes input i in its build subtree.
                        for (int k = nextMasterIdx; k < masterEnd; k++) {
                            buildStepStack.add(tmpMasterBuildSteps.getQuick(k));
                        }
                        collectPlanFacts(child, join);
                        buildStepStack.setPos(stepMark);
                    }
                } finally {
                    tmpStepIsSlaveBuild.setPos(slaveMark);
                    tmpMasterBuildSteps.setPos(masterMark);
                    tmpMasterBuildPositions.setPos(masterPosMark);
                }
                assert buildStepStack.size() == baseStack;
                return;
            }
            default -> {
            }
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            collectPlanFacts(plan.inputAt(i), plan);
        }
    }

    private EqualColumns equalColumnsAt(int depth) {
        while (equalColumnsPool.size() <= depth) {
            equalColumnsPool.add(new EqualColumns());
        }
        final EqualColumns eq = equalColumnsPool.getQuick(depth);
        eq.clear();
        return eq;
    }

    private boolean hasBarrierExpression(LogicalPlan plan) {
        barrierFinder.reset();
        plan.visitReads(barrierFinder);
        return barrierFinder.isFound;
    }

    /**
     * Checks whether {@code plan} or any node in its subtree contains a fallible or observed expression, cast,
     * filter, or aggregate finish; memoized in {@link #subtreeBarrierCache} for O(N) total work per query.
     */
    private boolean hasSubtreeBarrier(LogicalPlan plan) {
        final int cached = subtreeBarrierCache.get(plan);
        if (cached != -1) {
            return cached == 2;
        }
        boolean hasBarrier = hasBarrierExpression(plan);
        if (!hasBarrier) {
            switch (plan) {
                case GroupingPlan grouping -> hasBarrier = hasFallibleAggregates(grouping.getAggregates());
                case SetOperationPlan setOp -> hasBarrier = hasFallibleSetOpCast(setOp);
                case WindowPlan window -> hasBarrier = hasFallibleWindow(window);
                case WindowJoinPlan windowJoin -> hasBarrier = hasFallibleWindowJoin(windowJoin);
                default -> {
                }
            }
        }
        if (!hasBarrier) {
            switch (plan) {
                case SharedReadPlan read -> hasBarrier = hasSubtreeBarrier(read.getTarget());
                case SourceReadPlan read ->
                        hasBarrier = read.getSource().getInput() != null && hasSubtreeBarrier(read.getSource().getInput());
                case DomainReadPlan read -> hasBarrier = hasSubtreeBarrier(read.getProducer());
                default -> {
                    for (int i = 0, n = plan.inputCount(); i < n; i++) {
                        if (hasSubtreeBarrier(plan.inputAt(i))) {
                            hasBarrier = true;
                            break;
                        }
                    }
                }
            }
        }
        subtreeBarrierCache.put(plan, hasBarrier ? 2 : 1);
        return hasBarrier;
    }

    private @Nullable BatchScanProvider peekBatchScanProvider(FunctionSourcePlan source) throws SqlException {
        return context.getFunctionSources().peekSourceFactory(source, context.getExecutionContext()) instanceof BatchScanProvider provider
                ? provider
                : null;
    }

    /**
     * Checks whether any node strictly below {@code barrier} matches {@code (targetTable, targetBlock)}.
     */
    private boolean isTargetInsideBarrier(LogicalPlan barrier, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        subtreeVisited.clear();
        try {
            if (barrier instanceof SharedReadPlan read) {
                return matchesSubtree0(read.getTarget(), targetTable, targetBlock);
            }
            if (barrier instanceof SourceReadPlan read) {
                return read.getSource().getInput() != null && matchesSubtree0(read.getSource().getInput(), targetTable, targetBlock);
            }
            if (barrier instanceof DomainReadPlan read) {
                return matchesSubtree0(read.getProducer(), targetTable, targetBlock);
            }
            for (int i = 0, n = barrier.inputCount(); i < n; i++) {
                if (matchesSubtree0(barrier.inputAt(i), targetTable, targetBlock)) {
                    return true;
                }
            }
            return false;
        } finally {
            subtreeVisited.clear();
        }
    }

    private boolean matchesBuildSide(ObjList<JoinInput> ordered, int pos, boolean isSlaveBuild, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        subtreeVisited.clear();
        try {
            if (isSlaveBuild) {
                return matchesJoinInputOrSubtree0(ordered.getQuick(pos), targetTable, targetBlock);
            }
            for (int i = 0; i < pos; i++) {
                if (matchesJoinInputOrSubtree0(ordered.getQuick(i), targetTable, targetBlock)) {
                    return true;
                }
            }
            return false;
        } finally {
            subtreeVisited.clear();
        }
    }

    private boolean matchesCandidate(CandidateTarget candidate, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        if (matchesLeafNode(candidate.targetPlan, targetTable, targetBlock)) {
            return true;
        }
        // Match an enclosing JoinInput alias on the pushdown path (e.g. subquery alias `g` or CTE alias `c1`).
        // When `@block` is specified, require exact (alias, qbName) match on the JoinInput itself so that a
        // table `f@sub` strictly below a barrier inside `g` is reported as blocked by barrier rather than matched.
        for (int i = 0, n = candidate.ancestorInputs.size(); i < n; i++) {
            final JoinInput ancestor = candidate.ancestorInputs.getQuick(i);
            if (matchesName(ancestor.getBindingAlias(), ancestor.getQbName(), targetTable, targetBlock)) {
                return true;
            }
        }
        return false;
    }

    private boolean matchesJoinInputOrSubtree(JoinInput input, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        subtreeVisited.clear();
        try {
            return matchesJoinInputOrSubtree0(input, targetTable, targetBlock);
        } finally {
            subtreeVisited.clear();
        }
    }

    private boolean matchesJoinInputOrSubtree0(JoinInput input, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        if (matchesName(input.getBindingAlias(), input.getQbName(), targetTable, targetBlock)) {
            return true;
        }
        return input.getInput() != null && matchesSubtree0(input.getInput(), targetTable, targetBlock);
    }

    private boolean matchesSubtree0(LogicalPlan plan, CharSequence targetTable, @Nullable CharSequence targetBlock) {
        if (!subtreeVisited.add(plan)) {
            return false;
        }
        if (matchesLeafNode(plan, targetTable, targetBlock)) {
            return true;
        }
        if (plan instanceof JoinPlan join) {
            final ObjList<JoinInput> inputs = join.getOrderedInputs();
            for (int i = 0, n = inputs.size(); i < n; i++) {
                if (matchesJoinInputOrSubtree0(inputs.getQuick(i), targetTable, targetBlock)) {
                    return true;
                }
            }
            return false;
        }
        if (plan instanceof SharedReadPlan read) {
            return matchesSubtree0(read.getTarget(), targetTable, targetBlock);
        }
        if (plan instanceof SourceReadPlan read) {
            return read.getSource().getInput() != null && matchesSubtree0(read.getSource().getInput(), targetTable, targetBlock);
        }
        if (plan instanceof DomainReadPlan read) {
            return matchesSubtree0(read.getProducer(), targetTable, targetBlock);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            if (matchesSubtree0(plan.inputAt(i), targetTable, targetBlock)) {
                return true;
            }
        }
        return false;
    }

    private void parseDeclarationIfNew(CharSequence declaration) {
        for (int i = 0, n = parsedDeclarations.size(); i < n; i++) {
            if (parsedDeclarations.getQuick(i) == declaration) {
                return;
            }
        }
        parsedDeclarations.add(declaration);
        if (declaration.isEmpty()) {
            hintEntries.add(hintEntryPool.next().ofWide(declaration));
            return;
        }
        final HintArguments args = hintArguments.of(declaration);
        HintArguments.Token token;
        while ((token = args.next()) != HintArguments.Token.END) {
            if (token == HintArguments.Token.OPEN) {
                final int itemLo = args.getPosition() - 1;
                final HintArguments.Token first = args.next();
                final HintEntry entry = hintEntryPool.next();
                entry.beginDirected(declaration);
                if (first == HintArguments.Token.NAME) {
                    entry.setBuildName(args);
                }
                final HintArguments.Token second = args.next();
                if (second == HintArguments.Token.NAME) {
                    entry.setProbeName(args);
                }
                final HintArguments.Token close = args.next();
                assert first == HintArguments.Token.NAME && second == HintArguments.Token.NAME && close == HintArguments.Token.CLOSE;
                entry.setArgument(declaration.subSequence(itemLo, args.getPosition()));
                hintEntries.add(entry);
            } else {
                assert token == HintArguments.Token.NAME;
                final HintEntry entry = hintEntryPool.next();
                entry.ofProbeTarget(declaration, args.getName(), args);
                hintEntries.add(entry);
            }
        }
    }

    private void planDirection(
            JoinPlan join,
            ObjList<JoinInput> ordered,
            int pos,
            JoinInput step,
            boolean isSlaveBuild,
            Condition condition,
            boolean isWide,
            IntList keyIds,
            boolean isSecondOfPair
    ) throws SqlException {
        applicableEntries.clear();
        if (isWide) {
            applicableEntries.add(activeJoinEntries.getQuick(0));
        } else {
            for (int i = 0, n = activeJoinEntries.size(); i < n; i++) {
                final HintEntry entry = activeJoinEntries.getQuick(i);
                if (!entry.isDirected || matchesBuildSide(ordered, pos, isSlaveBuild, entry.buildTable, entry.hasBuildBlock ? entry.buildBlock : null)) {
                    applicableEntries.add(entry);
                }
            }
            if (applicableEntries.size() == 0) {
                return;
            }
        }

        currentCondition = condition;
        currentProducerJoin = join;
        currentProducerStep = step;
        producerBuildRoots.clear();
        if (isSlaveBuild) {
            if (step.getInput() != null) {
                producerBuildRoots.add(step.getInput());
            }
        } else {
            for (int i = 0; i < pos; i++) {
                final LogicalPlan in = ordered.getQuick(i).getInput();
                if (in != null) {
                    producerBuildRoots.add(in);
                }
            }
        }

        stepFilters.clear();
        final OutputSchema masterOut = ordered.getQuick(pos - 1).getOutput();
        final OutputSchema slaveOut = step.getSourceOutput();
        final ObjList<JoinKey> keys = step.getKeys();
        for (int k = 0, kn = keys.size(); k < kn; k++) {
            final JoinKey key = keys.getQuick(k);
            if (key.getLookupKeyIndex() != -1) {
                continue;
            }
            final int masterColId = key.getMasterColumnId();
            final int slaveColId = key.getSlaveColumnId();
            final int masterColIdx = masterOut.getColumnIndexById(masterColId);
            final int slaveColIdx = slaveOut.getColumnIndexById(slaveColId);
            if (masterColIdx < 0 || slaveColIdx < 0) {
                continue;
            }
            final int masterColType = masterOut.getColumnType(masterColIdx);
            final int slaveColType = slaveOut.getColumnType(slaveColIdx);
            final int buildColId = isSlaveBuild ? slaveColId : masterColId;
            final int buildColType = isSlaveBuild ? slaveColType : masterColType;
            final int probeColId = isSlaveBuild ? masterColId : slaveColId;
            final int probeColType = isSlaveBuild ? masterColType : slaveColType;
            if (!isSupportedKeyType(buildColType, probeColType)) {
                continue;
            }

            candidates.clear();
            candidatePool.clear();
            stoppedBarriers.clear();
            blockedJoinInputs.clear();
            ancestorJoinInputs.clear();

            if (isSlaveBuild) {
                if (pos == 1) {
                    final JoinInput first = ordered.getQuick(0);
                    if (first.getInput() != null) {
                        if (hasBarrierFilter(first)) {
                            blockedJoinInputs.add(first);
                        } else {
                            ancestorJoinInputs.add(first);
                            pushDown(first.getInput(), probeColId, probeColType, false, Long.MIN_VALUE, Long.MAX_VALUE, 0);
                            ancestorJoinInputs.setPos(0);
                        }
                    }
                } else {
                    pushIntoJoin(join, pos - 1, probeColId, probeColType, false, Long.MIN_VALUE, Long.MAX_VALUE, true, 0);
                }
            } else {
                if (step.getInput() != null) {
                    ancestorJoinInputs.add(step);
                    pushDown(step.getInput(), probeColId, probeColType, false, Long.MIN_VALUE, Long.MAX_VALUE, 0);
                    ancestorJoinInputs.setPos(0);
                }
            }

            keptCandidates.clear();
            if (isWide) {
                for (int c = 0, cn = candidates.size(); c < cn; c++) {
                    keptCandidates.add(candidates.getQuick(c));
                }
                if (keptCandidates.size() > 0) {
                    applicableEntries.getQuick(0).recordStatus(STATUS_MATCHED, join);
                }
            } else {
                for (int c = 0, cn = candidates.size(); c < cn; c++) {
                    final CandidateTarget candidate = candidates.getQuick(c);
                    boolean isKept = false;
                    for (int e = 0, en = applicableEntries.size(); e < en; e++) {
                        final HintEntry entry = applicableEntries.getQuick(e);
                        if (matchesCandidate(candidate, entry.probeTable, entry.hasProbeBlock ? entry.probeBlock : null)) {
                            isKept = true;
                            entry.recordStatus(STATUS_MATCHED, join);
                        }
                    }
                    if (isKept) {
                        keptCandidates.add(candidate);
                    }
                }
                // Any applicable entry that matched no candidate may have been blocked by a barrier on the probe path.
                for (int e = 0, en = applicableEntries.size(); e < en; e++) {
                    final HintEntry entry = applicableEntries.getQuick(e);
                    if (entry.status >= STATUS_BLOCKED_BY_BARRIER) {
                        continue;
                    }
                    final CharSequence pTable = entry.probeTable;
                    final CharSequence pBlock = entry.hasProbeBlock ? entry.probeBlock : null;
                    boolean isBlocked = false;
                    for (int b = 0, bn = stoppedBarriers.size(); b < bn && !isBlocked; b++) {
                        if (isTargetInsideBarrier(stoppedBarriers.getQuick(b), pTable, pBlock)) {
                            isBlocked = true;
                        }
                    }
                    for (int b = 0, bn = blockedJoinInputs.size(); b < bn && !isBlocked; b++) {
                        if (matchesJoinInputOrSubtree(blockedJoinInputs.getQuick(b), pTable, pBlock)) {
                            isBlocked = true;
                        }
                    }
                    if (isBlocked) {
                        entry.recordStatus(STATUS_BLOCKED_BY_BARRIER, join);
                    }
                }
            }

            if (keptCandidates.size() == 0) {
                continue;
            }
            int filterId;
            if (isSecondOfPair && k < keyIds.size() && keyIds.getQuick(k) > 0) {
                filterId = keyIds.getQuick(k);
            } else {
                filterId = catalog.allocateFilterId();
                if (!isSecondOfPair && k < keyIds.size()) {
                    keyIds.setQuick(k, filterId);
                }
            }
            final RuntimeFilterPlan rf = catalog.addFilter(
                    filterId,
                    condition,
                    join,
                    step,
                    pos,
                    k,
                    buildColId,
                    buildColType,
                    probeColId,
                    probeColType
            );
            for (int c = 0, cn = keptCandidates.size(); c < cn; c++) {
                final CandidateTarget kt = keptCandidates.getQuick(c);
                catalog.addTarget(
                        rf,
                        kt.targetPlan,
                        kt.targetColumnId,
                        kt.targetColumnType,
                        kt.placement,
                        kt.canPrunePartitions,
                        kt.canPruneRowGroups,
                        kt.canLateFilter,
                        kt.isWidenedCast,
                        kt.narrowedMinBound,
                        kt.narrowedMaxBound
                );
                recordWaitEdges(kt.targetPlan, step);
            }
            stepFilters.add(rf);
        }

        buildCompositeGroups(join, step, condition);
    }

    private void planJoin(JoinPlan join) throws SqlException {
        final CharSequence declaration = join.getRuntimeFilterHint();
        if (declaration == null) {
            return;
        }
        activeJoinEntries.clear();
        for (int i = 0, n = hintEntries.size(); i < n; i++) {
            final HintEntry entry = hintEntries.getQuick(i);
            if (entry.declaration == declaration) {
                activeJoinEntries.add(entry);
            }
        }
        if (activeJoinEntries.size() == 0) {
            return;
        }
        final boolean isWide = activeJoinEntries.size() == 1 && activeJoinEntries.getQuick(0).isWide;
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int pos = 1, n = ordered.size(); pos < n; pos++) {
            final JoinInput step = ordered.getQuick(pos);
            if (!isKeyedRelationalHashStep(step) || step.getNullKeyMatch() != null) {
                continue;
            }
            final BuildSide buildSide = JoinStepRules.buildSide(ordered, pos, observedCache);
            final boolean isSlaveEligible = (buildSide == BuildSide.SLAVE || buildSide == BuildSide.SMALLER) && isSlaveBuildEligible(step);
            final boolean isMasterEligible = (buildSide == BuildSide.MASTER || buildSide == BuildSide.SMALLER) && isMasterBuildEligible(step);

            if (!isWide) {
                recordWrongBuildSideHints(join, ordered, pos, isSlaveEligible, isMasterEligible);
            }
            if (!isSlaveEligible && !isMasterEligible) {
                continue;
            }
            if (buildSide == BuildSide.SMALLER) {
                pairedKeyIds.setAll(step.getKeys().size(), 0);
                if (isSlaveEligible) {
                    planDirection(join, ordered, pos, step, true, Condition.IF_SLAVE_BUILT, isWide, pairedKeyIds, false);
                }
                if (isMasterEligible) {
                    planDirection(join, ordered, pos, step, false, Condition.IF_MASTER_BUILT, isWide, pairedKeyIds, true);
                }
            } else if (isSlaveEligible) {
                planDirection(join, ordered, pos, step, true, Condition.ALWAYS, isWide, pairedKeyIds, false);
            } else {
                planDirection(join, ordered, pos, step, false, Condition.ALWAYS, isWide, pairedKeyIds, false);
            }
        }
    }

    private void pushDown(
            LogicalPlan plan,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        if (sharedProducers.contains(plan)) {
            addBarrierCandidate(plan, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        switch (plan) {
            case ScanPlan scan -> pushToScan(scan, colId, colType, isWidenedCast, minBound, maxBound);
            case FunctionSourcePlan fn -> pushToFunctionSource(fn, colId, colType, isWidenedCast, minBound, maxBound);
            case ProjectPlan project ->
                    pushThroughProject(project, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case FilterPlan filter -> {
                if (filter.getAlgorithm() == FilterPlan.Algorithm.WINDOW_KEEP_FLAG
                        || isBarrierExpression(filter.getPredicate())) {
                    addBarrierCandidate(filter, colId, colType, isWidenedCast, minBound, maxBound);
                } else {
                    pushDown(filter.getChild(), colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
                }
            }
            case SortPlan sort ->
                    pushDown(sort.getChild(), colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case DistinctPlan distinct ->
                    pushDown(distinct.getChild(), colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case AggregatePlan agg ->
                    pushThroughAggregate(agg, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case JoinPlan join ->
                    pushIntoJoin(join, join.getOrderedInputs().size() - 1, colId, colType, isWidenedCast, minBound, maxBound, false, joinDepth);
            case SetOperationPlan setOp ->
                    pushThroughSetOp(setOp, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case GuardedReadPlan guarded ->
                    pushThroughGuardedRead(guarded, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case WindowPlan window ->
                    pushThroughWindow(window, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case LatestByPlan latest ->
                    pushThroughLatestBy(latest, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case HorizonJoinPlan horizon ->
                    pushThroughHorizonJoin(horizon, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case WindowJoinPlan windowJoin ->
                    pushThroughWindowJoin(windowJoin, colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            case LimitPlan _, SampleByPlan _, FillPlan _, SharedReadPlan _, SourceReadPlan _, DomainReadPlan _ ->
                    addBarrierCandidate(plan, colId, colType, isWidenedCast, minBound, maxBound);
        }
    }

    private void pushIntoJoin(
            JoinPlan join,
            int lastPos,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            boolean isSameProducerJoin,
            int joinDepth
    ) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int primaryPos = findDefiningStep(ordered, lastPos, colId);
        if (primaryPos < 0) {
            if (!isSameProducerJoin) {
                addBarrierCandidate(join, colId, colType, isWidenedCast, minBound, maxBound);
            }
            return;
        }

        final EqualColumns eq = equalColumnsAt(joinDepth);
        final IntList clsCols = classColumnsAt(joinDepth);
        for (int i = 1; i <= lastPos; i++) {
            final JoinInput s = ordered.getQuick(i);
            final JoinKind kind = s.getJoinType();
            if (kind == JoinKind.INNER || kind == JoinKind.SEMI) {
                final OutputSchema mOut = ordered.getQuick(i - 1).getOutput();
                final OutputSchema sOut = s.getSourceOutput();
                final ObjList<JoinKey> keys = s.getKeys();
                for (int k = 0, kn = keys.size(); k < kn; k++) {
                    final JoinKey key = keys.getQuick(k);
                    if (key.getLookupKeyIndex() != -1) {
                        continue;
                    }
                    final int mIdx = mOut.getColumnIndexById(key.getMasterColumnId());
                    final int sIdx = sOut.getColumnIndexById(key.getSlaveColumnId());
                    if (mIdx >= 0 && sIdx >= 0 && LogicalPlans.isKeyEqualityType(mOut.getColumnType(mIdx), sOut.getColumnType(sIdx))) {
                        eq.equate(key.getMasterColumnId(), key.getSlaveColumnId());
                        clsCols.add(key.getMasterColumnId());
                        clsCols.add(key.getSlaveColumnId());
                    }
                }
            }
        }

        // Snapshot candidate (stepPos, colId, colType) triples into local frame before recursing.
        final int base = tmpStepCandidatesPos.size();
        tmpStepCandidatesPos.add(primaryPos);
        tmpStepCandidatesCol.add(colId);
        tmpStepCandidatesType.add(colType);

        for (int i = 0, n = clsCols.size(); i < n; i++) {
            final int cid = clsCols.getQuick(i);
            if (cid == colId || !eq.isEqual(cid, colId)) {
                continue;
            }
            final int candPos = findDefiningStep(ordered, lastPos, cid);
            if (candPos < 0) {
                continue;
            }
            boolean isDuplicate = false;
            for (int j = base, m = tmpStepCandidatesPos.size(); j < m; j++) {
                if (tmpStepCandidatesPos.getQuick(j) == candPos && tmpStepCandidatesCol.getQuick(j) == cid) {
                    isDuplicate = true;
                    break;
                }
            }
            if (isDuplicate) {
                continue;
            }
            final OutputSchema candOut = ordered.getQuick(candPos).getSourceOutput();
            final int candIdx = candOut.getColumnIndexById(cid);
            if (candIdx < 0) {
                continue;
            }
            final int candType = candOut.getColumnType(candIdx);
            if (!areFilterTypesCompatible(colType, candType)) {
                continue;
            }
            tmpStepCandidatesPos.add(candPos);
            tmpStepCandidatesCol.add(cid);
            tmpStepCandidatesType.add(candType);
        }

        final boolean hasPrefixStepBarrier = hasBarrierFilterInSteps(ordered, 0, lastPos);
        int firstBarrierInputPos = lastPos + 1;
        int lastNonEagerBarrierPos = -1;
        if (!hasPrefixStepBarrier) {
            for (int i = 0; i <= lastPos; i++) {
                final JoinInput step = ordered.getQuick(i);
                final LogicalPlan stepInput = step.getInput();
                if (stepInput != null && hasSubtreeBarrier(stepInput)) {
                    if (firstBarrierInputPos > lastPos) {
                        firstBarrierInputPos = i;
                    }
                    final boolean isEagerSlaveBuild = i >= 1
                            && isKeyedRelationalHashStep(step)
                            && JoinStepRules.buildSide(ordered, i, observedCache) == BuildSide.SLAVE;
                    if (!isEagerSlaveBuild) {
                        lastNonEagerBarrierPos = i;
                    }
                }
            }
        }

        boolean hasPushed = false;
        try {
            final int end = tmpStepCandidatesPos.size();
            for (int i = base; i < end; i++) {
                final int candPos = tmpStepCandidatesPos.getQuick(i);
                final int candColId = tmpStepCandidatesCol.getQuick(i);
                final int candColType = tmpStepCandidatesType.getQuick(i);
                final JoinInput candStep = ordered.getQuick(candPos);
                if (candStep.getInput() == null
                        || !LogicalPlans.canPushJoinFilter(ordered, candPos, lastPos)
                        || candStep.getJoinType() == JoinKind.ANTI
                        || hasPrefixStepBarrier
                        || firstBarrierInputPos < candPos
                        || lastNonEagerBarrierPos > candPos) {
                    blockedJoinInputs.add(candStep);
                    continue;
                }
                final int ancMark = ancestorJoinInputs.size();
                ancestorJoinInputs.add(candStep);
                final int beforeCandidates = candidates.size();
                pushDown(candStep.getInput(), candColId, candColType, isWidenedCast, minBound, maxBound, joinDepth + 1);
                ancestorJoinInputs.setPos(ancMark);
                if (candidates.size() > beforeCandidates) {
                    hasPushed = true;
                }
            }
        } finally {
            tmpStepCandidatesPos.setPos(base);
            tmpStepCandidatesCol.setPos(base);
            tmpStepCandidatesType.setPos(base);
        }

        if (!hasPushed && !isSameProducerJoin) {
            addBarrierCandidate(join, colId, colType, isWidenedCast, minBound, maxBound);
        }
    }

    private void pushThroughAggregate(
            AggregatePlan agg,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        final int idx = agg.getOutput().getColumnIndexById(colId);
        if (idx >= 0
                && idx < agg.getGroupingExpressions().size()
                && LogicalPlans.isKeyInEveryGroupingSet(agg, idx)
                && agg.getBucketKeyIndex() < 0
                && agg.getReaderCount() == 0
                && agg.getSharedConsumerCount() == 0
                && LogicalPlans.postingDistinctScan(agg) == null
                && !hasBarrierExpression(agg)
                && !hasFallibleAggregates(agg.getAggregates())
                && agg.getGroupingExpressions().getQuick(idx) instanceof ColumnExpression col) {
            final OutputSchema childOut = agg.getChild().getOutput();
            final int childIdx = childOut.getColumnIndexById(col.getColumnId());
            if (childIdx >= 0 && childOut.getColumnType(childIdx) == colType && col.getDataType() == colType) {
                pushDown(agg.getChild(), col.getColumnId(), childOut.getColumnType(childIdx), isWidenedCast, minBound, maxBound, joinDepth);
                return;
            }
        }
        addBarrierCandidate(agg, colId, colType, isWidenedCast, minBound, maxBound);
    }

    private void pushThroughGuardedRead(
            GuardedReadPlan guarded,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        if (isBarrierExpression(guarded.getGuard())) {
            addBarrierCandidate(guarded, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        final int idx = guarded.getOutput().getColumnIndexById(colId);
        if (idx < 0) {
            addBarrierCandidate(guarded, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        final int filteredColId = guarded.getFiltered().getOutput().getColumnId(idx);
        final int openColId = guarded.getOpen().getOutput().getColumnId(idx);
        pushDown(guarded.getFiltered(), filteredColId, colType, isWidenedCast, minBound, maxBound, joinDepth);
        pushDown(guarded.getOpen(), openColId, colType, isWidenedCast, minBound, maxBound, joinDepth);
    }

    private boolean hasHorizonJoinSlaveBarrier(HorizonJoinPlan horizon) {
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final LogicalPlan slaveInput = slaves.getQuick(i).getInput();
            if (slaveInput != null && hasSubtreeBarrier(slaveInput)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasWindowJoinSlaveBarrier(WindowJoinPlan windowJoin) {
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final LogicalPlan slave = steps.getQuick(i).getSlave();
            if (slave != null && hasSubtreeBarrier(slave)) {
                return true;
            }
        }
        return false;
    }

    private void pushThroughHorizonJoin(
            HorizonJoinPlan horizon,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        final OutputSchema masterOut = horizon.getMaster().getOutput();
        if (masterOut.getColumnIndexById(colId) >= 0
                && !hasBarrierExpression(horizon)
                && !hasHorizonJoinSlaveBarrier(horizon)) {
            pushDown(horizon.getMaster(), colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            return;
        }
        addBarrierCandidate(horizon, colId, colType, isWidenedCast, minBound, maxBound);
    }

    private void pushThroughLatestBy(
            LatestByPlan latest,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        if (latest.getKeyColumnIds().contains(colId) && !hasBarrierExpression(latest)) {
            pushDown(latest.getChild(), colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            return;
        }
        addBarrierCandidate(latest, colId, colType, isWidenedCast, minBound, maxBound);
    }

    private void pushThroughProject(
            ProjectPlan project,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        if (hasBarrierExpression(project)) {
            addBarrierCandidate(project, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        final int idx = project.getOutput().getColumnIndexById(colId);
        if (idx < 0) {
            addBarrierCandidate(project, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        BoundExpression cur = project.getExpressions().getQuick(idx);
        boolean isWidened = isWidenedCast;
        long minB = minBound;
        long maxB = maxBound;
        while (cur instanceof FunctionExpression call && call.isCast() && call.getArgumentCount() >= 1) {
            final BoundExpression arg = call.argumentAt(0);
            final int fromType = arg.getDataType();
            final int toType = call.getDataType();
            if (fromType == toType && !ColumnType.isNull(fromType)) {
                cur = arg;
                continue;
            }
            if (isLosslessSignedIntWidening(fromType, toType)) {
                final long tMin = signedIntMin(fromType);
                final long tMax = signedIntMax(fromType);
                minB = isWidened ? Math.max(minB, tMin) : tMin;
                maxB = isWidened ? Math.min(maxB, tMax) : tMax;
                isWidened = true;
                cur = arg;
                continue;
            }
            addBarrierCandidate(project, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        if (cur instanceof ColumnExpression col) {
            final OutputSchema childOut = project.getChild().getOutput();
            final int childIdx = childOut.getColumnIndexById(col.getColumnId());
            if (childIdx >= 0) {
                final int childType = childOut.getColumnType(childIdx);
                assert childType == col.getDataType() : "ColumnExpression type diverged from child schema";
                if (childType == col.getDataType()) {
                    pushDown(project.getChild(), col.getColumnId(), childType, isWidened, minB, maxB, joinDepth);
                    return;
                }
            }
        }
        addBarrierCandidate(project, colId, colType, isWidenedCast, minBound, maxBound);
    }

    private void pushThroughSetOp(
            SetOperationPlan setOp,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        final OutputSchema out = setOp.getOutput();
        final OutputSchema leftOut = setOp.getLeft().getOutput();
        final OutputSchema rightOut = setOp.getRight().getOutput();
        final int idx = out.getColumnIndexById(colId);
        if (idx < 0 || hasFallibleSetOpCast(setOp)) {
            addBarrierCandidate(setOp, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        final int outType = out.getColumnType(idx);
        final int leftType = leftOut.getColumnType(idx);
        final int rightType = rightOut.getColumnType(idx);
        final boolean isLeftDirect = leftType == outType
                || ColumnType.isSymbolOrStringOrVarchar(leftType) && ColumnType.isSymbolOrStringOrVarchar(outType);
        final boolean isLeftWidened = !isLeftDirect && isLosslessSignedIntWidening(leftType, outType);
        final boolean isRightDirect = rightType == outType
                || ColumnType.isSymbolOrStringOrVarchar(rightType) && ColumnType.isSymbolOrStringOrVarchar(outType);
        final boolean isRightWidened = !isRightDirect && isLosslessSignedIntWidening(rightType, outType);
        if ((!isLeftDirect && !isLeftWidened) || (!isRightDirect && !isRightWidened)) {
            addBarrierCandidate(setOp, colId, colType, isWidenedCast, minBound, maxBound);
            return;
        }
        final boolean isLeftResultWidened = isWidenedCast || isLeftWidened;
        final long lMin = isLeftWidened ? (isWidenedCast ? Math.max(minBound, signedIntMin(leftType)) : signedIntMin(leftType)) : minBound;
        final long lMax = isLeftWidened ? (isWidenedCast ? Math.min(maxBound, signedIntMax(leftType)) : signedIntMax(leftType)) : maxBound;
        final boolean isRightResultWidened = isWidenedCast || isRightWidened;
        final long rMin = isRightWidened ? (isWidenedCast ? Math.max(minBound, signedIntMin(rightType)) : signedIntMin(rightType)) : minBound;
        final long rMax = isRightWidened ? (isWidenedCast ? Math.min(maxBound, signedIntMax(rightType)) : signedIntMax(rightType)) : maxBound;

        pushDown(setOp.getLeft(), leftOut.getColumnId(idx), leftType, isLeftResultWidened, lMin, lMax, joinDepth);
        pushDown(setOp.getRight(), rightOut.getColumnId(idx), rightType, isRightResultWidened, rMin, rMax, joinDepth);
    }

    private void pushThroughWindow(
            WindowPlan window,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        if (window.getFunctionColumnIds().indexOf(colId, 0, window.getFunctionColumnIds().size()) < 0
                && window.getChild().getOutput().getColumnIndexById(colId) >= 0
                && isPartitionColumnInEverySpec(window, colId)
                && !hasBarrierExpression(window)
                && !hasFallibleWindow(window)) {
            pushDown(window.getChild(), colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            return;
        }
        addBarrierCandidate(window, colId, colType, isWidenedCast, minBound, maxBound);
    }

    private void pushThroughWindowJoin(
            WindowJoinPlan windowJoin,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound,
            int joinDepth
    ) throws SqlException {
        if (windowJoin.isEmpty()) {
            return;
        }
        if (windowJoin.getMaster().getOutput().getColumnIndexById(colId) >= 0
                && !hasBarrierExpression(windowJoin)
                && !hasFallibleWindowJoin(windowJoin)
                && !hasWindowJoinSlaveBarrier(windowJoin)) {
            pushDown(windowJoin.getMaster(), colId, colType, isWidenedCast, minBound, maxBound, joinDepth);
            return;
        }
        addBarrierCandidate(windowJoin, colId, colType, isWidenedCast, minBound, maxBound);
    }

    private void pushToFunctionSource(
            FunctionSourcePlan fn,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound
    ) throws SqlException {
        final BatchScanProvider provider = peekBatchScanProvider(fn);
        if (provider != null) {
            final boolean isRowGroupPrunable = provider.isParquetRead()
                    && context.isParquetRowGroupPruningEnabled()
                    && isParquetRowGroupPrunableType(colType);
            addCandidate(fn, colId, colType, Placement.LEAF_SCAN, false, isRowGroupPrunable, true, isWidenedCast, minBound, maxBound);
        } else {
            addCandidate(fn, colId, colType, Placement.ABOVE_OPERATOR, false, false, false, isWidenedCast, minBound, maxBound);
        }
    }

    private void pushToScan(
            ScanPlan scan,
            int colId,
            int colType,
            boolean isWidenedCast,
            long minBound,
            long maxBound
    ) {
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        if (accessPath == ScanPlan.AccessPath.EMPTY || accessPath == ScanPlan.AccessPath.UPDATE_STUB) {
            return;
        }
        if (scan.isUpdate() || isBarrierExpression(scan.getResidual()) || isBarrierExpression(scan.getFrameResidual())) {
            addCandidate(scan, colId, colType, Placement.ABOVE_OPERATOR, false, false, false, isWidenedCast, minBound, maxBound);
            return;
        }
        final boolean isPartitionPrunable = colId == scan.getNativeTimestampColumnId()
                && ColumnType.isTimestamp(colType)
                && !scan.getTableToken().isLiveView()
                && !isLatestIndexScan(scan);
        if (isPageFrameScan(scan)) {
            final boolean isRowGroupPrunable = context.isParquetRowGroupPruningEnabled() && isParquetRowGroupPrunableType(colType);
            addCandidate(scan, colId, colType, Placement.LEAF_SCAN, isPartitionPrunable, isRowGroupPrunable, true, isWidenedCast, minBound, maxBound);
        } else if (isIndexScan(scan)) {
            if (isPartitionPrunable) {
                addCandidate(scan, colId, colType, Placement.LEAF_SCAN, true, false, false, isWidenedCast, minBound, maxBound);
            }
        } else {
            addCandidate(scan, colId, colType, Placement.ABOVE_OPERATOR, false, false, false, isWidenedCast, minBound, maxBound);
        }
    }

    private void recordWaitEdges(LogicalPlan targetPlan, JoinInput producerStep) {
        stepEnclosingBuilds.clear();
        collectEnclosingBuildSteps(targetPlan, stepEnclosingBuilds);
        producerEnclosingBuilds.clear();
        collectEnclosingBuildSteps(currentProducerJoin, producerEnclosingBuilds);
        if (producerEnclosingBuilds.indexOf(producerStep) < 0) {
            producerEnclosingBuilds.add(producerStep);
        }
        for (int i = 0, n = stepEnclosingBuilds.size(); i < n; i++) {
            final JoinInput enclosing = stepEnclosingBuilds.getQuick(i);
            if (enclosing == producerStep || producerEnclosingBuilds.indexOf(enclosing) >= 0) {
                continue;
            }
            ObjList<JoinInput> edges = stepWaitEdges.get(enclosing);
            if (edges == null) {
                edges = stepListPool.next();
                stepWaitEdges.put(enclosing, edges);
            }
            for (int j = 0, m = producerEnclosingBuilds.size(); j < m; j++) {
                final JoinInput producerOwner = producerEnclosingBuilds.getQuick(j);
                if (stepEnclosingBuilds.indexOf(producerOwner) >= 0) {
                    continue;
                }
                if (edges.indexOf(producerOwner) < 0) {
                    edges.add(producerOwner);
                }
            }
        }
    }

    /**
     * Records {@link #STATUS_WRONG_BUILD_SIDE} for any directed {@code (build probe)} entry that matches this join
     * step's two sides in a direction the step does not build.
     */
    private void recordWrongBuildSideHints(
            JoinPlan join,
            ObjList<JoinInput> ordered,
            int pos,
            boolean isSlaveEligible,
            boolean isMasterEligible
    ) {
        for (int i = 0, n = activeJoinEntries.size(); i < n; i++) {
            final HintEntry entry = activeJoinEntries.getQuick(i);
            if (!entry.isDirected || entry.status >= STATUS_WRONG_BUILD_SIDE) {
                continue;
            }
            final CharSequence bTable = entry.buildTable;
            final CharSequence bBlock = entry.hasBuildBlock ? entry.buildBlock : null;
            final CharSequence pTable = entry.probeTable;
            final CharSequence pBlock = entry.hasProbeBlock ? entry.probeBlock : null;
            final boolean isBuildSlave = matchesBuildSide(ordered, pos, true, bTable, bBlock);
            final boolean isProbeMaster = matchesBuildSide(ordered, pos, false, pTable, pBlock);
            if (isBuildSlave && isProbeMaster && !isSlaveEligible) {
                entry.recordStatus(STATUS_WRONG_BUILD_SIDE, join);
                continue;
            }
            final boolean isBuildMaster = matchesBuildSide(ordered, pos, false, bTable, bBlock);
            final boolean isProbeSlave = matchesBuildSide(ordered, pos, true, pTable, pBlock);
            if (isBuildMaster && isProbeSlave && !isMasterEligible) {
                entry.recordStatus(STATUS_WRONG_BUILD_SIDE, join);
            }
        }
    }

    private void reportHintStatuses(PlanHints planHints) {
        for (int i = 0, n = hintEntries.size(); i < n; i++) {
            final HintEntry entry = hintEntries.getQuick(i);
            switch (entry.status) {
                case STATUS_MATCHED ->
                        planHints.match(SqlHints.RUNTIME_FILTER_HINT, entry.declaration, entry.argument, entry.matchedJoin);
                case STATUS_BLOCKED_BY_BARRIER ->
                        planHints.ignoreEntry(SqlHints.RUNTIME_FILTER_HINT, entry.declaration, entry.argument, PlanHints.RF_BLOCKED_BY_BARRIER);
                case STATUS_WRONG_BUILD_SIDE -> {
                    if (!PlanHints.RF_BLOCKED_BY_BARRIER.equals(planHints.getReason(SqlHints.RUNTIME_FILTER_HINT, entry.declaration, entry.argument))) {
                        planHints.ignoreEntry(SqlHints.RUNTIME_FILTER_HINT, entry.declaration, entry.argument, PlanHints.RF_WRONG_BUILD_SIDE);
                    }
                }
                default -> {
                    // Leave the default unmatched reason declared by SqlBinder (RF_NO_ELIGIBLE_JOIN or RF_UNMATCHED_TARGET).
                }
            }
        }
    }

    /**
     * Returns true when {@code from} transitively depends on {@code target} in {@link #stepWaitEdges}.
     */
    private boolean waitsFor(JoinInput from, JoinInput target) {
        final ObjList<JoinInput> first = stepWaitEdges.get(from);
        if (first == null) {
            return false;
        }
        cycleQueue.clear();
        cycleVisited.clear();
        cycleQueue.add(from);
        cycleVisited.add(from);
        for (int i = 0; i < cycleQueue.size(); i++) {
            final ObjList<JoinInput> next = stepWaitEdges.get(cycleQueue.getQuick(i));
            if (next == null) {
                continue;
            }
            for (int k = 0, kn = next.size(); k < kn; k++) {
                final JoinInput dep = next.getQuick(k);
                if (dep == target) {
                    return true;
                }
                if (cycleVisited.add(dep)) {
                    cycleQueue.add(dep);
                }
            }
        }
        return false;
    }

    private static final class BarrierExpressionFinder implements PlanExpressionVisitor {
        private boolean isFound;

        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            if (!isFound && isBarrierExpression(expression)) {
                isFound = true;
            }
            return expression;
        }

        void reset() {
            isFound = false;
        }
    }

    private static final class CandidateTarget implements Mutable {
        private final ObjList<JoinInput> ancestorInputs = new ObjList<>();
        private boolean canLateFilter;
        private boolean canPrunePartitions;
        private boolean canPruneRowGroups;
        private boolean isWidenedCast;
        private long narrowedMaxBound;
        private long narrowedMinBound;
        private Placement placement;
        private int targetColumnId;
        private int targetColumnType;
        private LogicalPlan targetPlan;

        @Override
        public void clear() {
            ancestorInputs.clear();
            canLateFilter = false;
            canPrunePartitions = false;
            canPruneRowGroups = false;
            isWidenedCast = false;
            narrowedMaxBound = Long.MAX_VALUE;
            narrowedMinBound = Long.MIN_VALUE;
            placement = null;
            targetColumnId = -1;
            targetColumnType = ColumnType.UNDEFINED;
            targetPlan = null;
        }

        void of(
                LogicalPlan targetPlan,
                int targetColumnId,
                int targetColumnType,
                Placement placement,
                boolean canPrunePartitions,
                boolean canPruneRowGroups,
                boolean canLateFilter,
                boolean isWidenedCast,
                long narrowedMinBound,
                long narrowedMaxBound,
                ObjList<JoinInput> ancestors
        ) {
            this.targetPlan = targetPlan;
            this.targetColumnId = targetColumnId;
            this.targetColumnType = targetColumnType;
            this.placement = placement;
            this.canPrunePartitions = canPrunePartitions;
            this.canPruneRowGroups = canPruneRowGroups;
            this.canLateFilter = canLateFilter;
            this.isWidenedCast = isWidenedCast;
            this.narrowedMinBound = narrowedMinBound;
            this.narrowedMaxBound = narrowedMaxBound;
            this.ancestorInputs.clear();
            this.ancestorInputs.addAll(ancestors);
        }
    }

    private static final class HintEntry implements Mutable {
        private final StringSink buildBlock = new StringSink();
        private final StringSink buildTable = new StringSink();
        private final StringSink probeBlock = new StringSink();
        private final StringSink probeTable = new StringSink();
        private CharSequence argument;
        private CharSequence declaration;
        private boolean hasBuildBlock;
        private boolean hasProbeBlock;
        private boolean isDirected;
        private boolean isWide;
        private JoinPlan matchedJoin;
        private int status;

        @Override
        public void clear() {
            buildBlock.clear();
            buildTable.clear();
            probeBlock.clear();
            probeTable.clear();
            argument = null;
            declaration = null;
            hasBuildBlock = false;
            hasProbeBlock = false;
            isDirected = false;
            isWide = false;
            matchedJoin = null;
            status = STATUS_NONE;
        }

        void beginDirected(CharSequence declaration) {
            clear();
            this.declaration = declaration;
            this.isDirected = true;
        }

        void ofProbeTarget(CharSequence declaration, CharSequence argument, HintArguments args) {
            clear();
            this.declaration = declaration;
            this.argument = argument;
            setProbeName(args);
        }

        HintEntry ofWide(CharSequence declaration) {
            clear();
            this.declaration = declaration;
            this.argument = declaration;
            this.isWide = true;
            return this;
        }

        void recordStatus(int newStatus, JoinPlan join) {
            if (newStatus > status) {
                status = newStatus;
                matchedJoin = join;
            }
        }

        void setArgument(CharSequence argument) {
            this.argument = argument;
        }

        void setBuildName(HintArguments args) {
            buildTable.clear();
            buildTable.put(args.getTableSource(), args.getTableLo(), args.getTableHi());
            buildBlock.clear();
            hasBuildBlock = args.hasBlock();
            if (hasBuildBlock) {
                buildBlock.put(args.getBlockSource(), args.getBlockLo(), args.getBlockHi());
            }
        }

        void setProbeName(HintArguments args) {
            probeTable.clear();
            probeTable.put(args.getTableSource(), args.getTableLo(), args.getTableHi());
            probeBlock.clear();
            hasProbeBlock = args.hasBlock();
            if (hasProbeBlock) {
                probeBlock.put(args.getBlockSource(), args.getBlockLo(), args.getBlockHi());
            }
        }
    }
}
