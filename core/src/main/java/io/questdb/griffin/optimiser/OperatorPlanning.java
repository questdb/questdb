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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.SampleBySortStrategy;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HashJoinAggregation;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortKeys;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * Owns the order-sensitive physical operators. Once {@link AccessPathPlanning} has planned the inputs of a node, it
 * calls {@link #planOperators}, which decides from the {@link PhysicalProperties} of the inputs how the generator
 * implements the node and records it on the plan: the sort algorithm, the operator that applies a LIMIT, the windows
 * whose order the input delivers and the window factory, the SAMPLE BY factory and the order a fill reads its input
 * in, the merge of a UNION ALL, the LATEST BY algorithm of a derived input, and whether a filter runs in parallel. It
 * delegates join, time-series join, window join and horizon join planning to {@link JoinOperatorPlanning}, fused
 * hash-join aggregation to {@link HashJoinAggregationPlanning}, and row-copy placement to {@link RowCopyPlanning}. The
 * walk asks {@link #requiresInputTimestamp} which inputs of a node must designate their timestamp and, before it plans
 * a query level, counts the source reads that read each aggregate, see {@link #countSharedConsumers}; it decides how a
 * decorrelation domain reads the master input that defines its outer columns, see {@link #planSourceRead}, and
 * whether a domain read reads its producer through a shared cursor, when the producer's GROUP BY serves them, or builds
 * the producer's plan again, see {@link #planDomainRead}. The generator builds exactly what it records.
 */
final class OperatorPlanning implements Mutable {
    // The parallel GROUP BY over grouping sets needs one map per set for the owner and for each worker.
    private static final int PARALLEL_GROUPING_SETS_MAP_BUDGET = 256;
    private static final PlanVisitor SHARED_CONSUMER_COUNTS = plan -> {
        if (plan instanceof AggregatePlan aggregate) {
            aggregate.setSharedConsumerCount(0);
            aggregate.setSourceReadCount(0);
        }
        return TreeWalk.CONTINUE;
    };
    private final CairoConfiguration configuration;
    private final OptimiserContext context;
    private final ObjList<JoinInput> generatedInputs = new ObjList<>();
    private final HashJoinAggregationPlanning hashJoinPlanning;
    private final JoinOperatorPlanning joinPlanning;
    private final PlanNodePools planNodes;
    private final OrderProof proof = new OrderProof();
    private final RowCopyPlanning rowCopyPlanning;
    private final ObjList<SortPlan> selectionSorts = new ObjList<>();
    private final ColumnReads sourceColumnReads = new ColumnReads();
    private final IntHashSet sourceReadColumnIds = new IntHashSet();
    private final PlanVisitor sourceReads = plan -> {
        if (plan instanceof SourceReadPlan read) {
            countSourceRead(read);
        }
        return TreeWalk.CONTINUE;
    };
    private int frameInputLo;

    OperatorPlanning(CairoConfiguration configuration, OptimiserContext context, PlanNodePools planNodes) {
        this.configuration = configuration;
        this.context = context;
        this.planNodes = planNodes;
        this.rowCopyPlanning = new RowCopyPlanning(context);
        this.joinPlanning = new JoinOperatorPlanning(context, rowCopyPlanning, proof);
        this.hashJoinPlanning = new HashJoinAggregationPlanning(context, planNodes);
    }

    @Override
    public void clear() {
        generatedInputs.clear();
        hashJoinPlanning.clear();
        joinPlanning.clear();
        frameInputLo = 0;
        proof.clear();
        selectionSorts.clear();
        sourceColumnReads.clear();
        sourceReadColumnIds.clear();
    }

    private static void countSharedConsumer(@Nullable AggregatePlan aggregate) {
        if (aggregate != null) {
            aggregate.setSharedConsumerCount(aggregate.getSharedConsumerCount() + 1);
        }
    }

    private static boolean hasEarlyExit(ObjList<FunctionExpression> aggregates) {
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if ((aggregates.getQuick(i).getFunctionFlags() & BoundExpression.EARLY_EXIT) == 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the factory the generator builds for the plan carries a filter: the parallel, serial or gating filter
     * over the predicate of a filter node or the residual of a scan, which a selection, a sort or LIMIT the input
     * implements, a single-input join and a null-extending window join pass through.
     */
    private static boolean hasFilter(LogicalPlan plan) {
        while (true) {
            switch (plan) {
                case ProjectPlan project when PlanToFactoryRules.projectionFactory(project)
                        == PlanToFactoryRules.ProjectionFactory.SELECTION -> plan = project.getChild();
                case SortPlan sort when sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder() ->
                        plan = sort.getChild();
                case LimitPlan limit when limit.getApplication() == LimitPlan.Application.INPUT ->
                        plan = limit.getChild();
                case JoinPlan join when join.getOrderedInputs().size() == 1 ->
                        plan = join.getOrderedInputs().getQuick(0).getInput();
                case FilterPlan filter when !PlanToFactoryRules.isFusedFilter(filter) -> {
                    switch (filter.getAlgorithm()) {
                        case FOLDED_TRUE -> plan = filter.getChild();
                        case FOLDED_FALSE -> {
                            return false;
                        }
                        case SERIAL, PARALLEL, GATE, WINDOW_KEEP_FLAG -> {
                            return true;
                        }
                    }
                }
                case FilterPlan filter -> {
                    return hasScanFilter((ScanPlan) filter.getChild());
                }
                case ScanPlan scan -> {
                    return hasScanFilter(scan);
                }
                case WindowJoinPlan windowJoin -> {
                    if (windowJoin.getNullExtension() == WindowJoinStep.NullExtension.NONE) {
                        return false;
                    }
                    plan = windowJoin.getMaster();
                }
                case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _,
                     GuardedReadPlan _, HorizonJoinPlan _, JoinPlan _, LatestByPlan _, LimitPlan _, ProjectPlan _,
                     SampleByPlan _, SetOperationPlan _, SharedReadPlan _, SortPlan _, SourceReadPlan _,
                     WindowPlan _ -> {
                    return false;
                }
            }
        }
    }

    private static boolean hasScanFilter(ScanPlan scan) {
        final BoundExpression residual = scan.getResidual();
        return switch (scan.getAccessPath()) {
            case PAGE_FRAMES -> residual != null && !scan.getResidualAlgorithm().isFolded();
            case SYMBOL_INDEX -> scan.getIndexRead() == ScanPlan.IndexRead.COVERING && residual != null;
            case SYMBOL_PATTERN -> true;
            case null, default -> false;
        };
    }

    /**
     * True when the LIMIT bound is absent or a constant, which execution resolves to the same value every time.
     */
    private static boolean isConstantBound(@Nullable BoundExpression bound) {
        return bound == null || bound instanceof ConstantExpression;
    }

    private static boolean isEncodedKey(WindowSpec spec, OutputSchema input) {
        final IntList keys = spec.getOrderByColumnIds();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (!SortKeyEncoder.isEncodable(ColumnType.tagOf(input.getColumnType(input.getColumnIndexById(keys.getQuick(i)))))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when every key of the SAMPLE BY is its timestamp or one SYMBOL column and every aggregate is first() or
     * last() of a non-array column, the shape a SAMPLE BY reads from the index of its symbol key.
     */
    private static boolean isFirstLastShape(SampleByPlan sample, int timestampIndex, int baseTimestampIndex, int symbolIndex) {
        final OutputSchema input = sample.getChild().getOutput();
        final ObjList<BoundExpression> keys = sample.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final ColumnExpression column = (ColumnExpression) keys.getQuick(i);
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index == timestampIndex && index == baseTimestampIndex) {
                continue;
            }
            if (input.getColumnType(index) != ColumnType.SYMBOL || index != symbolIndex || !column.isDirectReference()) {
                return false;
            }
        }
        final ObjList<FunctionExpression> aggregates = sample.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression call = aggregates.getQuick(i);
            final FunctionFactory.PartialMerge merge = call.getPartialMerge();
            if (call.getArgumentCount() != 1 || !(call.argumentAt(0) instanceof ColumnExpression column)
                    || !column.isDirectReference() || ColumnType.isArray(column.getDataType())
                    || merge != FunctionFactory.PartialMerge.FIRST && merge != FunctionFactory.PartialMerge.LAST) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when operator planning decided that the light INNER hash join step hashes its master and streams its slave.
     */
    private static boolean isMasterHashed(JoinInput step) {
        return step.isAlgorithmDecided() && step.getBuildSide() == BuildSide.MASTER;
    }

    /**
     * Whether the cursor of the join finds its row count only by reading its rows: a step other than an ASOF or LT join,
     * which emits one row for each master row, or a CROSS join without a filter over its slave.
     */
    private static boolean isSizeUnknown(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final boolean isSizeKnown = switch (step.getJoinType()) {
                case ASOF, LT -> true;
                case CROSS -> !hasFilter(step.getInput());
                default -> false;
            };
            if (!isSizeKnown || step.getPostJoinFilter() != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a sort by the column of the output may run as a long top-K over the map of a GROUP BY: the column is a
     * LONG or a TIMESTAMP.
     */
    private static boolean isLongTopKColumn(OutputSchema output, int columnId) {
        final int index = output.getColumnIndexById(columnId);
        if (index < 0) {
            return false;
        }
        final int type = output.getColumnType(index);
        return type == ColumnType.LONG || ColumnType.isTimestamp(type);
    }

    /**
     * Whether the generator may compile the residual of the scan with the JIT where the execution context enables it,
     * see {@link ScanPlan#isResidualJitEligible}: the residual of a page-frame scan it filters in parallel.
     */
    static boolean isJitResidualShape(ScanPlan scan) {
        return scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && scan.getResidualAlgorithm() == FilterPlan.Algorithm.PARALLEL;
    }

    /**
     * Whether the generator may compile the residual of the LATEST BY scan with the JIT where the execution context and
     * the configuration enable it, see {@link ScanPlan#isResidualJitEligible}: a residual of a scan that reads no index
     * whose value is neither a constant nor a runtime constant and stays the same within an execution.
     */
    static boolean isJitLatestByResidualShape(ScanPlan scan) {
        final BoundExpression residual = scan.getResidual();
        return switch (scan.getAccessPath()) {
            case LATEST_BY_SUBQUERY, LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_ALL_INDEXED, LATEST_BY_STATIC_SYMBOL,
                 LATEST_BY_SYMBOLS, LATEST_BY_ALL ->
                    residual != null && scan.getIndexRead() == ScanPlan.IndexRead.NONE && !residual.isConstantOrRuntimeConstant()
                            && LogicalPlans.isStableWithinExecution(residual);
            case null, default -> false;
        };
    }

    /**
     * Whether a step of the join may emit its rows in another order than its master's, see
     * {@link JoinInput#isMasterOrderLost}.
     */
    static boolean isMasterOrderLost(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).isMasterOrderLost()) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the generator runs the filter over the residual of a fused scan in parallel, given the parallel filter
     * is enabled: over page frames and within a pattern scan; over a covering index without a backup index scan,
     * unless a LIMIT that may be negative asks a multi-key covering index for the backward frames it cannot serve.
     */
    static boolean isParallelResidual(ScanPlan scan) {
        return switch (scan.getAccessPath()) {
            case PAGE_FRAMES, SYMBOL_PATTERN -> true;
            case SYMBOL_INDEX -> {
                final BoundExpression limit = scan.getCoveredFilterLimit();
                yield !scan.hasCoveringBackup() && (limit == null || scan.getIndexKeys().size() == 1 || !LogicalPlans.mayBeNegativeLimit(limit));
            }
            default -> false;
        };
    }

    /**
     * Decides how the generator reads the producer of a domain read: through a shared cursor of the factory it builds
     * once for the producer when the producer's GROUP BY serves them, counting the read as one more consumer of the
     * producer's rows, else from a factory it builds for the producer's plan again.
     */
    private static void planDomainRead(DomainReadPlan read) {
        final AggregatePlan producer = read.getProducer();
        if (PhysicalProperties.supportsSharedCursors(producer) == PhysicalProperties.Capability.YES) {
            read.setAlgorithm(ReadPlan.Algorithm.SHARED);
            producer.setSharedConsumerCount(producer.getSharedConsumerCount() + 1);
        } else {
            read.setAlgorithm(ReadPlan.Algorithm.REGENERATED);
        }
    }

    /**
     * The table scan the SAMPLE BY, which nothing fills, reads the first and last values of its buckets from the index
     * of: under a fused filter or pass-through projections, the scan of the index of a single SYMBOL key without a
     * residual, which the SAMPLE BY keys by that symbol or by none; null when the SAMPLE BY reads no such scan.
     */
    static ScanPlan firstLastIndexScan(SampleByPlan sample, LogicalPlan base) {
        base = PlanToFactoryRules.skipPassThroughProjections(base);
        if (base instanceof FilterPlan filter && PlanToFactoryRules.isFusedFilter(filter)) {
            base = filter.getChild();
        }
        if (sample.getFillModes().size() > 0 || sample.isFillInput() || !(base instanceof ScanPlan scan)
                || scan.getAccessPath() != ScanPlan.AccessPath.SYMBOL_INDEX || scan.getIndexKeys().size() != 1
                || scan.getResidual() != null || scan.getIndexRead() == ScanPlan.IndexRead.COVERING
                || scan.getTableToken().isLiveView() && !scan.isUpdate()) {
            return null;
        }
        final int baseTimestampIndex = PhysicalProperties.timestampIndex(scan);
        final int timestampIndex = sample.isTimestampRequired() ? baseTimestampIndex
                : sample.getChild().getOutput().getColumnIndexById(sample.getTimestampColumnId());
        return isFirstLastShape(sample, timestampIndex, baseTimestampIndex, scan.getOutput().getColumnIndexById(scan.getIndexColumnId()))
                ? scan : null;
    }

    /**
     * How the generator applies the predicate over its input when it builds no filter that evaluates the predicate on
     * each row: it folds a constant, when {@code isFoldable}, to true or false, and gates its input once on a runtime
     * constant; null when it builds such a filter.
     */
    static FilterPlan.Algorithm foldedAlgorithm(BoundExpression predicate, boolean isFoldable) {
        if (predicate instanceof ConstantExpression constant) {
            return !isFoldable ? null : constant.getLongValue() != 0 ? FilterPlan.Algorithm.FOLDED_TRUE : FilterPlan.Algorithm.FOLDED_FALSE;
        }
        return isRuntimeConstant(predicate.getFunctionFlags()) && !(predicate instanceof ColumnExpression) ? FilterPlan.Algorithm.GATE : null;
    }

    static boolean hasNoParallelism(ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if ((expressions.getQuick(i).getFunctionFlags() & BoundExpression.NO_PARALLELISM) != 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when every key and aggregate function of the aggregate supports parallelism.
     */
    static boolean hasParallelFunctions(GroupingPlan grouping) {
        return !hasNoParallelism(grouping.getGroupingExpressions()) && !hasNoParallelism(grouping.getAggregates());
    }

    /**
     * True when operator planning records how the generator applies the residual of the scan, see
     * {@link ScanPlan#getResidualAlgorithm}: over page frames, where it may fold or gate it, as over a fused live view's
     * scan, and the filter over a covering index and the pattern scan's filter; an index scan applies its residual
     * itself.
     */
    static boolean hasResidualFilterChoice(ScanPlan scan) {
        final BoundExpression residual = scan.getResidual();
        if (residual == null) {
            return false;
        }
        return switch (scan.getAccessPath()) {
            case PAGE_FRAMES -> true;
            case SORTED_SYMBOL_INDEX -> isFiltering(residual);
            case SYMBOL_INDEX -> scan.getIndexRead() == ScanPlan.IndexRead.COVERING;
            case SYMBOL_PATTERN -> true;
            case null, default -> false;
        };
    }

    /**
     * True when the light cached window reads its input: every window result is fixed-width and every window that
     * orders its own rows sorts by keys that encode.
     */
    static boolean isCachedLightShape(WindowPlan window) {
        final OutputSchema input = window.getChild().getOutput();
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            if (ColumnType.isVarSize(window.getFunctions().getQuick(i).getDataType())
                    || spec.getOrderByColumnIds().size() > 0 && !spec.isOrderDelivered() && !isEncodedKey(spec, input)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the fill reads its input in the order the input delivers: ascending by the bucket, see
     * {@link PhysicalProperties#isFillBucketOrdered}. A fill that reads the rows of PREV values again by row id, see
     * {@link PlanToFactoryRules#isPrevRowRead}, needs an input with random access as well, or a copy that gives it, see
     * {@link RowCopyPlanning#isRandomAccessible}. Adds to {@code proof} the steps the order relies on.
     */
    static boolean isFillInputOrdered(FillPlan fill, OrderProof proof) {
        return PhysicalProperties.isFillBucketOrdered(fill, proof)
                && (!PlanToFactoryRules.isPrevRowRead(fill) || RowCopyPlanning.isRandomAccessible(fill.getChild()));
    }

    /**
     * True when the SAMPLE BY fills no bucket: it names no FILL, or FILL(NONE).
     */
    static boolean isFillNone(SampleByPlan sample) {
        final ObjList<FillMode> fill = sample.getFillModes();
        return fill.size() == 0 || fill.size() == 1 && fill.getQuick(0) == FillMode.NONE;
    }

    /**
     * True when the generator builds a filter for the predicate, which it neither folds nor gates once, see
     * {@link #foldedAlgorithm}.
     */
    static boolean isFiltering(BoundExpression predicate) {
        return foldedAlgorithm(predicate, true) == null;
    }

    /**
     * True when the generator gates its input once on the predicate, a runtime constant, see {@link #foldedAlgorithm}.
     */
    static boolean isGate(BoundExpression predicate) {
        return foldedAlgorithm(predicate, true) == FilterPlan.Algorithm.GATE;
    }

    /**
     * True when the factory of the plan applies the LIMIT over it: the filter under any projections, whether fused
     * into a table scan or standalone in parallel over page frames, reads only the rows the LIMIT keeps. A gate or a
     * filter folded to true reports the capability of its input, which applies a LIMIT of its own, not this one.
     */
    static boolean isInputLimit(LogicalPlan plan) {
        LogicalPlan cur = plan;
        while (cur instanceof ProjectPlan project) {
            if (project.isSharedProducer()) {
                return false;
            }
            cur = project.getChild();
        }
        return cur instanceof FilterPlan filter && !filter.isSharedProducer() && !filter.getChild().isSharedProducer()
                && (PlanToFactoryRules.isFusedFilter(filter) || filter.getAlgorithm() == FilterPlan.Algorithm.PARALLEL)
                && PhysicalProperties.implementsLimit(plan) == PhysicalProperties.Capability.YES;
    }

    /**
     * Whether a capability an algorithm choice reads holds; the plan must carry it.
     */
    static boolean isKnownYes(PhysicalProperties.Capability capability) {
        if (capability == PhysicalProperties.Capability.UNKNOWN) {
            throw new IllegalStateException("physical capability is unknown at planning");
        }
        return capability == PhysicalProperties.Capability.YES;
    }

    /**
     * True when the SAMPLE BY interpolates its empty buckets: FILL(LINEAR).
     */
    static boolean isLinearFill(SampleByPlan sample) {
        final ObjList<FillMode> fill = sample.getFillModes();
        return fill.size() == 1 && fill.getQuick(0) == FillMode.LINEAR;
    }

    static boolean isPageFrameSource(LogicalPlan plan) {
        return PhysicalProperties.supportsPageFrameCursor(plan) == PhysicalProperties.Capability.YES;
    }

    /**
     * True when the GROUP BY over the base runs in parallel once it reads page frames: every key and aggregate
     * function supports parallelism, and a keyless aggregate that stops early reads a filtered base.
     */
    static boolean isParallelGroupBy(AggregatePlan aggregate, LogicalPlan base) {
        return hasParallelFunctions(aggregate) && !(aggregate.getGroupingExpressions().size() == 0
                && (aggregate.hasGroupingSets() || hasEarlyExit(aggregate.getAggregates()) && !hasFilter(base)));
    }

    /**
     * True when a UNION ALL that merges its branches by the output column at {@code orderIndex} may sort its right
     * branch into that order: every branch designates a timestamp and the leftmost one that column, see
     * {@link SetOperationPlan#isTimestampOrderPushable}, and the right branch is no sort, whose order the merge would
     * replace.
     */
    static boolean isRightBranchSortable(SetOperationPlan operation, int orderIndex) {
        return operation.isTimestampOrderPushable(orderIndex) && !(LogicalPlans.skipProjects(operation.getRight()) instanceof SortPlan);
    }

    /**
     * True when an expression of the flags is a runtime constant and no constant.
     */
    static boolean isRuntimeConstant(int functionFlags) {
        return (functionFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) == BoundExpression.RUNTIME_CONSTANT;
    }

    /**
     * True when the fill reads the rows of a SAMPLE BY cursor that fills no bucket itself.
     */
    static boolean isSampleByRowsFill(FillPlan fill) {
        return fill.getChild() instanceof SampleByPlan sample && sample.getAlgorithm() == SampleByPlan.Algorithm.FILL_NONE;
    }

    /**
     * True when the consumer steals the filter the generator builds for the plan and reads the frames under it: a
     * parallel filter without a LIMIT, within a pattern scan or above it; the serial filter of a table scan, which a
     * top-K and a frame reducer steal, and of a covering index scan, which a frame reducer steals; and a gate over page frames,
     * which a temporal join steals when the factory under the filter serves time frames, as it must for any filter.
     */
    static boolean isStolenFilter(LogicalPlan plan, FilterConsumer consumer) {
        final FilterPlan filter = PlanToFactoryRules.stolenFilter(plan);
        if (filter == null) {
            return false;
        }
        final boolean isSerialScanFilterStolen = consumer == FilterConsumer.TOP_K || consumer == FilterConsumer.FRAME_REDUCER;
        final boolean isGateStolen = consumer == FilterConsumer.TEMPORAL_JOIN;
        final boolean isStolen;
        if (!PlanToFactoryRules.isFusedFilter(filter)) {
            final FilterPlan.Algorithm algorithm = filter.getAlgorithm();
            isStolen = isPageFrameSource(filter.getChild())
                    && (algorithm != null && algorithm.isParallel() && filter.getLimitCount() == null
                    || isGateStolen && algorithm == FilterPlan.Algorithm.GATE);
        } else {
            final ScanPlan scan = (ScanPlan) filter.getChild();
            final FilterPlan.Algorithm algorithm = scan.getResidualAlgorithm();
            final boolean isLimited = PhysicalProperties.implementsLimit(filter) == PhysicalProperties.Capability.YES;
            final boolean isCovering = scan.getIndexRead() == ScanPlan.IndexRead.COVERING;
            final boolean isParallel = algorithm != null && algorithm.isParallel();
            isStolen = switch (scan.getAccessPath()) {
                case PAGE_FRAMES -> algorithm != null && (algorithm.isFiltering()
                        ? (isParallel || isSerialScanFilterStolen) && !isLimited : isGateStolen && algorithm == FilterPlan.Algorithm.GATE);
                case SYMBOL_INDEX -> isCovering && algorithm != null && !scan.hasCoveringBackup()
                        && (isParallel ? !isLimited : consumer == FilterConsumer.FRAME_REDUCER);
                case SYMBOL_PATTERN -> !isCovering ? isParallel : isParallel ? !isLimited : isSerialScanFilterStolen;
                case null, default -> false;
            };
        }
        return isStolen && (consumer != FilterConsumer.TEMPORAL_JOIN
                || PhysicalProperties.supportsLeafTimeFrameCursor(filter) == PhysicalProperties.Capability.YES);
    }

    /**
     * True when the window function evaluates in one pass over rows its input delivers in the window's order.
     */
    static boolean isStreamedWindow(WindowSpec spec, FunctionExpression function) {
        return !function.isAggregate() && (spec.getOrderByColumnIds().size() == 0 || spec.isOrderDelivered())
                && (function.getFunctionFlags() & BoundExpression.MULTI_PASS) == 0;
    }

    /**
     * True when a LIMIT of {@code lo} and {@code hi} is a count a top-K keeps: a constant
     * {@code 0 < lo <= Integer.MAX_VALUE} without a hi.
     */
    static boolean isTopKCount(BoundExpression lo, BoundExpression hi) {
        if (hi != null || !(lo instanceof ConstantExpression count)) {
            return false;
        }
        final long value = LogicalPlans.limitValue(count);
        return value > 0 && value <= Integer.MAX_VALUE;
    }

    /**
     * The direction a validation reads, which the plan must carry, see {@link #validatedDirection}, adding to
     * {@code proof} the steps it relies on, see {@link PhysicalProperties#scanDirection(LogicalPlan, OrderProof)}.
     */
    static PhysicalProperties.ScanDirection scanDirection(LogicalPlan plan, OrderProof proof) {
        return validatedDirection(PhysicalProperties.scanDirection(plan, proof));
    }

    static int timestampIndex(LogicalPlan plan) {
        final int timestampIndex = PhysicalProperties.timestampIndex(plan);
        if (timestampIndex == PhysicalProperties.UNKNOWN_TIMESTAMP) {
            throw new IllegalStateException("designated timestamp is unknown at planning");
        }
        return timestampIndex;
    }

    static void validateConsumedTimestamp(LogicalPlan input) throws SqlException {
        if (!(input instanceof ProjectPlan) || PhysicalProperties.timestampIndex(input) != -1) {
            return;
        }
        final LogicalPlan source = LogicalPlans.skipProjects(input);
        if (source instanceof LatestByPlan latest && latest.isTimestampOrderInherited()) {
            throw SqlException.$(latest.getPosition(), "TIMESTAMP column is required but not provided");
        }
    }

    /**
     * Rejects an aggregate function that requires the designated timestamp of its input as its second argument when
     * the argument is not that column, at {@code timestampIndex} of {@code input}, and one that requires ascending
     * designated timestamp order when the input does not deliver it.
     */
    static void validateTimestampAggregates(ObjList<FunctionExpression> aggregates, OutputSchema input, int timestampIndex,
                                            boolean isAscending) throws SqlException {
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression call = aggregates.getQuick(i);
            final int flags = call.getFunctionFlags();
            if ((flags & BoundExpression.TIMESTAMP_ARGUMENT) != 0 && (timestampIndex < 0
                    || !(call.argumentAt(1) instanceof ColumnExpression column) || input.getColumnIndexById(column.getColumnId()) != timestampIndex)) {
                throw SqlException.$(call.getPosition(), call.getName()).put("() requires the table's designated timestamp as the second argument");
            }
            if ((flags & BoundExpression.ASCENDING_TIMESTAMP) != 0 && !isAscending) {
                throw SqlException.$(call.getPosition(), call.getName()).put("() requires the base query to provide ascending designated timestamp order");
            }
        }
    }

    /**
     * Rejects a window whose function relies on its ordering by the designated timestamp of its input, a RANGE frame,
     * when the factory of the input designates no timestamp, such as a LATEST BY whose light algorithm drops it, see
     * {@link PhysicalProperties#timestampIndex}: the error and position are those the window function reports when
     * it is built.
     */
    static void validateWindowTimestamp(WindowPlan window) throws SqlException {
        final LogicalPlan input = window.getChild();
        final int timestampId = input.getOutput().getTimestampColumnId();
        if (timestampId < 0 || PhysicalProperties.timestampIndex(input) != -1) {
            return;
        }
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            final IntList order = spec.getOrderByColumnIds();
            if ((window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0
                    && order.size() > 0 && order.getQuick(0) == timestampId) {
                throw SqlException.$(spec.getOrderByPositions().getQuick(0), "RANGE is supported only for queries ordered by designated timestamp");
            }
        }
    }

    /**
     * The direction a validation reads; the plan must carry it.
     */
    static PhysicalProperties.ScanDirection validatedDirection(PhysicalProperties.ScanDirection direction) {
        if (direction == PhysicalProperties.ScanDirection.UNKNOWN) {
            throw new IllegalStateException("scan direction is unknown at planning");
        }
        return direction;
    }

    /**
     * The GROUP BY the generator builds over the base it reads: the vectorised one for an aggregate of that shape
     * over page frames of a table whose parquet partitions store no column in a converted type, which the vectorised
     * one cannot read, else the parallel one when every key and aggregate function supports parallelism and the base
     * exposes page frames or a filter the GROUP BY steals, unless a keyless aggregate stops early over an unfiltered
     * base; serial otherwise, as is a decorrelation domain that reads its master input, see {@link SourceReadPlan}. The
     * parallel GROUP BY over grouping sets also needs workers and a bounded number of maps.
     */
    private AggregatePlan.Algorithm aggregateAlgorithm(AggregatePlan aggregate, LogicalPlan base) {
        final int workerCount = context.getExecutionContext().getSharedQueryWorkerCount();
        if (!context.isParallelGroupByEnabled()
                || aggregate.hasGroupingSets() && (workerCount == 0 || aggregate.getGroupingSets().size() > PARALLEL_GROUPING_SETS_MAP_BUDGET / (workerCount + 1))) {
            return AggregatePlan.Algorithm.SERIAL;
        }
        final boolean isPageFrameSource = isPageFrameSource(base);
        if (isPageFrameSource && PlanToFactoryRules.hasVectorShape(aggregate) && !hasParquetConvertedColumns(base)) {
            return AggregatePlan.Algorithm.VECTORISED;
        }
        final boolean isFilterStolen = !isPageFrameSource && isStolenFilter(base, FilterConsumer.FRAME_REDUCER);
        if (!isParallelGroupBy(aggregate, base) || !isPageFrameSource && !isFilterStolen) {
            return AggregatePlan.Algorithm.SERIAL;
        }
        return isFilterStolen ? AggregatePlan.Algorithm.PARALLEL_STOLEN_FILTER : AggregatePlan.Algorithm.PARALLEL;
    }

    /**
     * Records the shape of the read's source, judged by the columns the read reads, see
     * {@link SourceReadPlan#getShape()}, and counts the read on the aggregate it will read through a shared cursor, see
     * {@link #sourceReadTarget}. It judges the shape again rather than reading the judgement of source read inlining,
     * since the passes after inlining change the source: column pruning has left only read columns in the source's
     * output, so a copy of its rows must hold them all, where inlining judged a copy by the columns the query reads.
     */
    private void countSourceRead(SourceReadPlan read) {
        sourceColumnReads.ofSourceRead(read, sourceReadColumnIds);
        read.setShape(PlanToFactoryRules.sourceReadShape(read.getTarget(), context.isParallelGroupByEnabled(),
                sourceReadColumnIds, null));
        final AggregatePlan target = sourceReadTarget(read);
        if (target != null) {
            target.setSourceReadCount(target.getSourceReadCount() + 1);
        }
    }

    /**
     * The algorithm of a sort whose input already delivers its order to a consumer that requires the designated
     * timestamp when {@code isTimestampRequired}, see {@link PhysicalProperties#deliveredSortAlgorithm}; null for any
     * other sort and for one whose consumer reads its rows by row id where the input gives none, see
     * {@link #isRowIdSortRequired}. Adds to {@code proof}, when it returns an algorithm, the steps the answer relies on.
     */
    private SortPlan.Algorithm deliveredSortAlgorithm(SortPlan sort, boolean isTimestampRequired, OrderProof proof) {
        return isRowIdSortRequired(sort) ? null : PhysicalProperties.deliveredSortAlgorithm(sort, isTimestampRequired, context.isBatch(), proof);
    }

    /**
     * The sort of the buckets of a fill that sorts them, see {@link FillPlan.Algorithm#SORTED}: the sort of copies of
     * the rows where the configured strategy asks for it, see {@link CairoConfiguration#getSampleByFillSortStrategy},
     * unless a copy cannot hold them, see {@link RowCopyPlanning#copyFallback}, else the sort of any input, see
     * {@link #sortAlgorithm}.
     */
    private SortPlan.Algorithm fillSortAlgorithm(LogicalPlan input) throws SqlException {
        final int strategy = configuration.getSampleByFillSortStrategy();
        return strategy == SampleBySortStrategy.FULL_ENCODED || strategy == SampleBySortStrategy.FULL_RECORDCHAIN
                ? RowCopyPlanning.copyFallback(input, SortPlan.Algorithm.MATERIALIZED, SortPlan.Algorithm.LIGHT, "sort")
                : sortAlgorithm(input);
    }

    /**
     * True when a LATEST BY over {@code base}, which has no random access, keeps copies of the latest rows instead of
     * reading the base again for them, see {@link LatestByPlan.Algorithm#COPY}: on the BATCH engine, which reads its
     * input once, and where a second read may yield other values, see {@link LogicalPlans#isRewindStable}; unless a
     * column of the base holds a value no copy holds, see {@link PlanToFactoryRules#copyRejectedColumn}.
     */
    private boolean isLatestByCopied(LogicalPlan base) {
        return (context.isBatch() || !LogicalPlans.isRewindStable(base))
                && PlanToFactoryRules.copyRejectedColumn(base) < 0;
    }

    /**
     * How the generator applies the predicate of a filter that is not fused with its scan, over an input that offers
     * page frames when {@code isPageFrameInput}: folded or gated when it is constant, by the window's keep flag, else in
     * parallel over the page frames or serially.
     */
    private FilterPlan.Algorithm filterAlgorithm(FilterPlan filter, boolean isPageFrameInput) {
        final FilterPlan.Algorithm folded = foldedAlgorithm(filter.getPredicate(), true);
        if (folded != null) {
            return folded;
        }
        if (PlanToFactoryRules.isWindowKeepFlag(filter)) {
            return FilterPlan.Algorithm.WINDOW_KEEP_FLAG;
        }
        return isParallelFilterEnabled(filter) && isPageFrameInput ? FilterPlan.Algorithm.PARALLEL : FilterPlan.Algorithm.SERIAL;
    }

    private boolean isParallelFilterEnabled(FilterPlan filter) {
        return context.isParallelFilterEnabled()
                && !(filter.getPredicate().isVolatile() && LogicalPlans.hasUpdateScan(filter.getChild()));
    }

    /**
     * True when the page frames the plan serves come from a table whose parquet partitions store a column under a
     * converted type.
     */
    private boolean hasParquetConvertedColumns(LogicalPlan plan) {
        while (plan.inputCount() == 1) {
            plan = plan.inputAt(0);
        }
        return plan instanceof ScanPlan scan && context.getTableAccessInfo(scan).hasParquetConvertedColumns();
    }

    /**
     * Whether the generator sorts by encoded keys: sorting by them is enabled, or a key moves its NULLs, which only the
     * encoded sort does, see {@link SortPlan#getNullPlacement}, and every key has an encodable type.
     */
    private boolean isEncodedSort(SortPlan sort) {
        if (!configuration.isSqlOrderBySortEnabled() && !sort.hasNullPlacement()) {
            return false;
        }
        final OutputSchema input = sort.getChild().getOutput();
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            if (!SortKeyEncoder.isEncodable(ColumnType.tagOf(input.getColumnType(input.getColumnIndexById(sort.getColumnIds().getQuick(i)))))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the sort of the buckets of a fill that sorts them compares encoded keys, as the configured strategy asks,
     * see {@link CairoConfiguration#getSampleByFillSortStrategy}; the bucket timestamp always encodes.
     */
    private boolean isFillSortEncoded() {
        final int strategy = configuration.getSampleByFillSortStrategy();
        return switch (strategy) {
            case SampleBySortStrategy.LIGHT_ENCODED, SampleBySortStrategy.FULL_ENCODED -> true;
            case SampleBySortStrategy.LIGHT_RECORDCHAIN, SampleBySortStrategy.FULL_RECORDCHAIN -> false;
            default ->
                    throw new IllegalStateException("unknown sample-by fill sort strategy: " + SampleBySortStrategy.toString(strategy));
        };
    }

    /**
     * True when the SAMPLE BY reads the first and last values of its buckets from the index of its base, see
     * {@link #firstLastIndexScan}, the bitmap index of a table whose parquet partitions store no column under a
     * converted type.
     */
    private boolean isFirstLastIndexScan(SampleByPlan sample, LogicalPlan base) {
        final ScanPlan scan = firstLastIndexScan(sample, base);
        if (scan == null) {
            return false;
        }
        final TableAccessInfo table = context.getTableAccessInfo(scan);
        final OutputSchema output = scan.getOutput();
        return !table.hasParquetConvertedColumns()
                && IndexType.isBitmap(table.getIndexType(table.getColumnIndex(output.getColumnName(output.getColumnIndexById(scan.getIndexColumnId())))));
    }

    /**
     * True when the generator builds the factory of the join input before the node operator planning plans now, in the
     * same generation frame, see {@link #addGeneratedInput}.
     */
    private boolean isGenerated(JoinInput input) {
        return generatedInputs.indexOf(input) >= frameInputLo;
    }

    /**
     * True when the frame reader of a sort or scan, see {@link SortPlan#getRowIdFrameReader} and
     * {@link ScanPlan#getRowIdFrameReader}, reads the page frames of rows without random access in parallel: a filter
     * that runs in parallel over them, which supplies the random access itself, or a HORIZON JOIN that reads them in
     * parallel.
     */
    boolean isParallelFrameReader(LogicalPlan frameReader) {
        return switch (frameReader) {
            case FilterPlan filter -> filterAlgorithm(filter, true) == FilterPlan.Algorithm.PARALLEL;
            case HorizonJoinPlan horizon -> joinPlanning.isParallelHorizon(horizon, true, false);
            case AggregatePlan aggregate ->
                    joinPlanning.isParallelHorizon((HorizonJoinPlan) aggregate.getChild(), hasParallelFunctions(aggregate), false);
            case null -> false;
            case DistinctPlan _, DomainReadPlan _, FillPlan _, FunctionSourcePlan _, GuardedReadPlan _, JoinPlan _,
                 LatestByPlan _, LimitPlan _, ProjectPlan _, SampleByPlan _, ScanPlan _, SetOperationPlan _,
                 SharedReadPlan _, SortPlan _, SourceReadPlan _, WindowJoinPlan _, WindowPlan _ -> false;
        };
    }

    /**
     * True when a consumer reads the rows of the sort back by row id, see {@link SortPlan#isRowIdRead}, its input lacks
     * the random access the sort gives them, and no frame reader above takes their page frames in parallel instead, see
     * {@link #isParallelFrameReader}: the sort runs even when the rows already arrive in its order. Rows that lack random
     * access because a stream GROUP BY's do need no sort either: the consumer reads a copy of them, see
     * {@link RowCopyPlanning#copyRows}. No operator of the batch engine reads the rows of its input again.
     */
    private boolean isRowIdSortRequired(SortPlan sort) {
        final LogicalPlan input = sort.getChild();
        return !context.isBatch() && sort.isRowIdRead() && !RowCopyPlanning.isRandomAccess(input)
                && PhysicalProperties.isRandomAccessLostToStream(input) != PhysicalProperties.Capability.YES
                && !(isPageFrameSource(input) && isParallelFrameReader(sort.getRowIdFrameReader()));
    }

    /**
     * True when a stream GROUP BY may aggregate the rows of the grouping: stream GROUP BY is enabled, the input yields
     * the same rows on every evaluation, every expression is stable within the execution, and every aggregate keeps its
     * whole state in its map value, see {@link BoundExpression#SELF_CONTAINED_STATE}; the batch engine streams any state.
     */
    private boolean isStreamable(GroupingPlan grouping, LogicalPlan base) {
        final SqlExecutionContext executionContext = context.getExecutionContext();
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        if (!executionContext.isStreamGroupByEnabled()
                || !(context.isBatch() ? LogicalPlans.isBatchStreamBaseStable(base, context.isParallelGroupByEnabled())
                : LogicalPlans.isResultStable(base, context.isParallelGroupByEnabled(), null))) {
            return false;
        }
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final int flags = aggregates.getQuick(i).getFunctionFlags();
            if ((flags & BoundExpression.STABLE_WITHIN_EXECUTION) == 0 || (flags & BoundExpression.SELF_CONTAINED_STATE) == 0 && !context.isBatch()) {
                return false;
            }
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (!LogicalPlans.isStableWithinExecution(keys.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Chooses the parallel top-K of a bounded sort, which reads the page frames under its input: it builds at most one
     * projection over itself, see {@link PlanToFactoryRules#parallelTopKProjection}, reads every sort key from the input of
     * that projection, and reads the page frames of that input, or steals its filter. When the projection's input is
     * another projection, the whole input must be a source of page frames.
     */
    private SortPlan.Algorithm parallelTopK(SortPlan sort) {
        if (!context.isParallelTopKEnabled()) {
            return SortPlan.Algorithm.LIMITED;
        }
        final LogicalPlan base = PlanToFactoryRules.generatedPlan(sort.getChild());
        final ProjectPlan projection = PlanToFactoryRules.parallelTopKProjection(sort);
        if (projection == null && PlanToFactoryRules.isPeelableProjection(base)) {
            return isPageFrameSource(base) ? SortPlan.Algorithm.PARALLEL_TOP_K : SortPlan.Algorithm.LIMITED;
        }
        final LogicalPlan source = projection != null ? PlanToFactoryRules.generatedPlan(projection.getChild()) : base;
        final SortPlan.Algorithm algorithm;
        if (isPageFrameSource(source)) {
            algorithm = SortPlan.Algorithm.PARALLEL_TOP_K;
        } else if (isStolenFilter(source, FilterConsumer.TOP_K)) {
            algorithm = SortPlan.Algorithm.PARALLEL_FILTERED_TOP_K;
        } else {
            return SortPlan.Algorithm.LIMITED;
        }
        if (projection == null || !LogicalPlans.isComputedProjection(projection)) {
            return algorithm;
        }
        final OutputSchema input = projection.getChild().getOutput();
        final OutputSchema sorted = sort.getChild().getOutput();
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            final int index = sorted.getColumnIndexById(sort.getColumnIds().getQuick(i));
            if (projection.hasUpdateConversions() || !(projection.getExpressions().getQuick(index) instanceof ColumnExpression column)
                    || input.getColumnIndexById(column.getColumnId()) < 0) {
                return SortPlan.Algorithm.LIMITED;
            }
        }
        return algorithm;
    }

    /**
     * Fixes the master side of every light INNER hash join step whose rows a LIMIT with a bound only execution knows
     * reads as they stream, see {@link OrderProof#pin}, so that every bound of the factory slices the rows of the
     * master's order, which no step that leaves the input to hash to execution keeps, see {@link BuildSide#SMALLER}.
     * The pin passes projections and filters, and reaches the input each join streams: its master, unless a step hashes
     * its master, see {@link BuildSide#MASTER}, and streams its slave. A sort that keeps the order its input delivers
     * pinned the steps that order relies on already.
     */
    private void pinBoundIndependentOrder(LimitPlan limit) {
        if (isConstantBound(limit.getLo()) && isConstantBound(limit.getHi())) {
            return;
        }
        final OrderProof proof = this.proof.open();
        LogicalPlan plan = limit.getChild();
        while (true) {
            if (plan instanceof ProjectPlan || plan instanceof FilterPlan) {
                plan = plan.inputAt(0);
            } else if (plan instanceof JoinPlan join) {
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                int streamed = ordered.size() - 1;
                while (streamed > 0 && !isMasterHashed(ordered.getQuick(streamed))) {
                    streamed--;
                }
                proof.addSteps(join, streamed + 1, ordered.size());
                plan = ordered.getQuick(streamed).getInput();
            } else {
                break;
            }
        }
        proof.pin();
    }

    /**
     * Decides how the generator builds the aggregate: the factory, see {@link AggregatePlan#getFactory}, and, for a GROUP
     * BY or the aggregate over a horizon join, its algorithm. A GROUP BY whose functions read the designated timestamp
     * of its base or depend on the order of its rows, see {@link LogicalPlans#hasTimestampAggregate} and
     * {@link LogicalPlans#hasTableOrderAggregate}, pins the steps the direction of the base relies on, and a stream
     * GROUP BY those the order of its key relies on, see {@link OrderProof#pin}; any other GROUP BY reads no order.
     */
    private void planAggregate(AggregatePlan aggregate) throws SqlException {
        final PlanToFactoryRules.AggregateFactory factory = PlanToFactoryRules.derivedAggregateFactory(aggregate);
        aggregate.setFactory(factory);
        if (factory == PlanToFactoryRules.AggregateFactory.HORIZON) {
            joinPlanning.planHorizonAggregate(aggregate, (HorizonJoinPlan) aggregate.getChild());
            return;
        }
        if (!context.isBatch() && context.isParallelHashJoinGroupByEnabled()
                && (factory == PlanToFactoryRules.AggregateFactory.GROUP_BY || factory == PlanToFactoryRules.AggregateFactory.COUNT)) {
            final HashJoinAggregation hashJoin = hashJoinPlanning.plan(aggregate);
            if (hashJoin != null) {
                planFrameRead(hashJoin.getProbeInput());
                planFrameRead(hashJoin.getBuildInput());
                aggregate.setHashJoin(hashJoin);
                return;
            }
        }
        if (factory != PlanToFactoryRules.AggregateFactory.GROUP_BY) {
            return;
        }
        final LogicalPlan base = PlanToFactoryRules.aggregateBase(aggregate);
        final OrderProof proof = this.proof.open();
        if (LogicalPlans.hasTimestampAggregate(aggregate.getAggregates())) {
            final LogicalPlan input = LogicalPlans.skipRenames(aggregate.getChild());
            final int baseTimestampIndex = timestampIndex(base);
            final int timestampIndex = base != input ? PlanToFactoryRules.projectedTimestampIndex((ProjectPlan) input, baseTimestampIndex) : baseTimestampIndex;
            final boolean isAscending = scanDirection(base, proof) == PhysicalProperties.ScanDirection.FORWARD;
            validateTimestampAggregates(aggregate.getAggregates(), aggregate.getChild().getOutput(), timestampIndex,
                    baseTimestampIndex == timestampIndex && isAscending);
        } else if (LogicalPlans.hasTableOrderAggregate(aggregate.getAggregates())) {
            scanDirection(base, proof);
        }
        proof.pin();
        aggregate.setAlgorithm(aggregateAlgorithm(aggregate, base));
        planStream(aggregate, base);
    }

    /**
     * Decides how the generator removes the duplicates of the DISTINCT, see {@link DistinctPlan.Algorithm}: by time
     * series over an input that keeps the rows of each designated timestamp together, see
     * {@link PhysicalProperties#isTimeSeriesInput}, and has random access, which the batch engine does without, pinning
     * the steps that order relies on, see {@link OrderProof#pin}; by hash otherwise.
     */
    private void planDistinct(DistinctPlan distinct) {
        final OrderProof proof = this.proof.open();
        final boolean isTimeSeries = proof.pinIf((context.isBatch() || isKnownYes(PhysicalProperties.supportsRandomAccess(distinct.getChild())))
                && PhysicalProperties.isTimeSeriesInput(distinct, proof));
        distinct.setAlgorithm(isTimeSeries ? DistinctPlan.Algorithm.TIME_SERIES : DistinctPlan.Algorithm.HASH);
    }

    /**
     * Decides how the fill reads the buckets of its input, and the copy it reads them from, see
     * {@link RowCopyPlanning#copyInput}: in the order the input delivers, see {@link #isFillInputOrdered}, when the
     * input, or a copy of it, also gives row ids to a fill that reads the rows of PREV values again by them, see
     * {@link PlanToFactoryRules#isPrevRowRead}, pinning the steps that order relies on, see {@link OrderProof#pin};
     * else after sorting them, see {@link #fillSortAlgorithm}.
     */
    private void planFill(FillPlan fill) throws SqlException {
        if (isSampleByRowsFill(fill)) {
            fill.setAlgorithm(FillPlan.Algorithm.SAMPLE_BY_ROWS);
        } else {
            final OrderProof proof = this.proof.open();
            if (proof.pinIf(isFillInputOrdered(fill, proof))) {
                fill.setAlgorithm(FillPlan.Algorithm.INPUT_ORDER);
            } else {
                fill.setAlgorithm(FillPlan.Algorithm.SORTED, fillSortAlgorithm(fill.getChild()), isFillSortEncoded());
            }
        }
        rowCopyPlanning.copyInput(fill, 0);
    }

    /**
     * Decides whether the generator runs a filter in parallel: over the page frames of its input when the parallel
     * filter is enabled, recorded on the filter, or, for a filter fused into the scan under it, as
     * {@link #isParallelResidual} decides, recorded on the scan.
     */
    private void planFilter(FilterPlan filter) {
        final boolean isParallelEnabled = isParallelFilterEnabled(filter);
        if (!PlanToFactoryRules.isFusedFilter(filter)) {
            final FilterPlan.Algorithm algorithm = filterAlgorithm(filter, isKnownYes(PhysicalProperties.supportsPageFrameCursor(filter.getChild())));
            filter.setAlgorithm(algorithm);
            filter.setJitEligible(algorithm == FilterPlan.Algorithm.PARALLEL && context.isJitApplicable(LogicalPlans.hasUpdateScan(filter.getChild())));
            if (filter.getChild() instanceof FunctionSourcePlan source) {
                ParquetPushdownPlanning.plan(source, filter.getPredicate(), context.isParquetRowGroupPruningEnabled());
            }
            return;
        }
        final ScanPlan scan = (ScanPlan) filter.getChild();
        if (!hasResidualFilterChoice(scan)) {
            scan.setResidualAlgorithm(null);
        } else {
            final FilterPlan.Algorithm folded = scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES ? foldedAlgorithm(scan.getResidual(), true) : null;
            scan.setResidualAlgorithm(folded != null ? folded
                    : isParallelEnabled && isParallelResidual(scan) ? FilterPlan.Algorithm.PARALLEL : FilterPlan.Algorithm.SERIAL);
        }
        planResidualJit(scan);
    }

    /**
     * Makes the table scan of an input of a fused hash join read page frames where it reads a symbol index, as
     * {@link HashJoinAggregationPlanning} chose, and decides how its filter runs over them.
     */
    private void planFrameRead(LogicalPlan input) {
        if (input instanceof FilterPlan filter && HashJoinAggregationPlanning.isIndexRead(input)) {
            final ScanPlan scan = (ScanPlan) filter.getChild();
            scan.readFrames();
            ParquetPushdownPlanning.plan(scan, context.isParquetRowGroupPruningEnabled());
            planFilter(filter);
        }
    }

    /**
     * Decides how the LIMIT applies over its input when no sort under it applies it: from a growing suffix of the
     * master rows of the join under it, see {@link #planMasterSuffix}, or as an operator over every row, see
     * {@link #pinBoundIndependentOrder}.
     */
    private LimitPlan.Application planJoinLimit(LimitPlan limit) {
        if (planMasterSuffix(limit)) {
            return LimitPlan.Application.MASTER_SUFFIX;
        }
        pinBoundIndependentOrder(limit);
        return LimitPlan.Application.OPERATOR;
    }

    /**
     * Decides how a LATEST BY that does not scan a table reads its base: by row id when the base offers it, else twice,
     * the latest row of each key and then the rows at their positions, from a copy of rows a stream GROUP BY would
     * compute again, see {@link RowCopyPlanning#copyInput}, or once, copying the rows, see {@link #isLatestByCopied}.
     * The light one that takes the last row of a key as its latest pins the steps the ascending order of its input
     * relies on, see {@link OrderProof#pin}.
     */
    private boolean isBatchReversedNonRandomAccess(LogicalPlan base) {
        if (!context.isBatch()) {
            return false;
        }
        final LogicalPlan node = LogicalPlans.skipProjectsAndFilters(base);
        return node instanceof SortPlan sort
                && LogicalPlans.skipProjects(sort.getChild()) instanceof LimitPlan limit
                && limit.getChild() instanceof SortPlan reversal
                && reversal.isReversal()
                && !RowCopyPlanning.isRandomAccess(reversal.getChild());
    }

    private void planLatestBy(LatestByPlan latest) {
        final ScanPlan scan = PlanToFactoryRules.latestByScan(latest);
        if (scan != null) {
            planResidualJit(scan);
            return;
        }
        final LogicalPlan base = PlanToFactoryRules.latestByBase(latest);
        final OrderProof proof = this.proof.open();
        final boolean isAscending = PhysicalProperties.isAscendingLatestBy(latest, proof);
        latest.setAlgorithm(!RowCopyPlanning.isRandomAccess(base) || isBatchReversedNonRandomAccess(base)
                ? isLatestByCopied(base) ? LatestByPlan.Algorithm.COPY : LatestByPlan.Algorithm.MATERIALIZED
                : isAscending ? LatestByPlan.Algorithm.ASCENDING_LIGHT : LatestByPlan.Algorithm.LIGHT);
        proof.pinIf(latest.getAlgorithm() == LatestByPlan.Algorithm.ASCENDING_LIGHT);
        rowCopyPlanning.copyInput(latest, 0);
    }

    /**
     * Decides which operator applies the LIMIT and, over a sort, how the sort implements it, the copy a LIMIT
     * operator that counts its rows reads them again from, see {@link RowCopyPlanning#copyInput}, and the most rows of
     * its NULL key chain a RIGHT or FULL join under it matches per pass over its probed rows, see
     * {@link JoinOperatorPlanning#planDeferredNullKeyMatch}.
     */
    private void planLimit(LimitPlan limit, boolean isTimestampRequired) throws SqlException {
        planLimitApplication(limit, isTimestampRequired);
        JoinOperatorPlanning.planDeferredNullKeyMatch(limit);
        rowCopyPlanning.copyInput(limit, 0);
    }

    /**
     * Decides which operator applies the LIMIT and how the sort under it implements it, whose consumer requires the
     * designated timestamp when {@code isTimestampRequired}. A sort that keeps the order its input delivers, or stops
     * early by the proven order of its first key, pins the steps that order relies on, see {@link OrderProof#pin}; a
     * sort that sorts its input whole pins none.
     */
    private void planLimitApplication(LimitPlan limit, boolean isTimestampRequired) throws SqlException {
        final LogicalPlan limited = limit.getChild();
        if (!LogicalPlans.hasSortUnderStableProjects(limited)) {
            limit.setApplication(isInputLimit(limited) ? LimitPlan.Application.INPUT : planJoinLimit(limit));
            return;
        }
        final SortPlan sort = (SortPlan) LogicalPlans.skipProjects(limited);
        sort.setEncoded(isEncodedSort(sort));
        final LogicalPlan input = sort.getChild();
        final int keyIndex = input.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0));
        final OrderProof proof = this.proof.open();
        final SortPlan.Algorithm deliveredAlgorithm = deliveredSortAlgorithm(sort, isTimestampRequired, proof);
        final boolean isInputLimit = isInputLimit(input);
        if (isInputLimit || deliveredAlgorithm != null) {
            proof.pinIf(deliveredAlgorithm != null);
            sort.setAlgorithm(deliveredAlgorithm != null ? deliveredAlgorithm : sortAlgorithm(input));
            limit.setApplication(isInputLimit ? LimitPlan.Application.INPUT : planJoinLimit(limit));
            return;
        }
        final BoundExpression lo = limit.getLo();
        final BoundExpression hi = limit.getHi();
        final boolean isRandomAccess = RowCopyPlanning.isRandomAccess(input);
        // a LIMIT from a row to n rows before the last needs the size of the sorted rows
        if (lo instanceof ConstantExpression loConstant && hi instanceof ConstantExpression hiConstant
                && LogicalPlans.limitValue(loConstant) >= 0 && LogicalPlans.limitValue(hiConstant) < 0
                || !isRandomAccess && !sort.isEncoded()) {
            proof.drop();
            limit.setApplication(LimitPlan.Application.OPERATOR);
            sort.setAlgorithm(sortAlgorithm(input));
            return;
        }
        limit.setApplication(LimitPlan.Application.SORT);
        if (!isRandomAccess) {
            if (proof.pinIf(PhysicalProperties.isCopiedPresorted(sort, proof))) {
                sort.setAlgorithm(SortPlan.Algorithm.PRESORTED_COPIED_LIMITED, PhysicalProperties.isScanAgainstOrder(sort));
            } else {
                sort.setAlgorithm(SortPlan.Algorithm.COPIED_LIMITED);
            }
            return;
        }
        if (proof.pinIf(PhysicalProperties.isTimestampOrdered(sort, proof))) {
            sort.setAlgorithm(SortPlan.Algorithm.PRESORTED_LIMITED);
        } else if (!isTopKCount(lo, hi)) {
            sort.setAlgorithm(SortPlan.Algorithm.LIMITED);
        } else if (sort.getColumnIds().size() == 1 && !sort.hasNullPlacement()
                && PhysicalProperties.supportsLongTopK(input, keyIndex) == PhysicalProperties.Capability.YES) {
            sort.setAlgorithm(SortPlan.Algorithm.LONG_TOP_K);
        } else {
            sort.setAlgorithm(parallelTopK(sort));
        }
    }

    /**
     * Records whether the generator compiles the residual of the scan with the JIT, see
     * {@link ScanPlan#isResidualJitEligible}: the residual of a scan that runs it in parallel, see
     * {@link #isJitResidualShape}, or, where the configuration enables the JIT for LATEST BY, of a LATEST BY scan, see
     * {@link #isJitLatestByResidualShape}, when the execution context lets the JIT compile it. The one rule serves the
     * filter fused into the scan and the LATEST BY over the scan, so neither overrides what the other records.
     */
    private void planResidualJit(ScanPlan scan) {
        scan.setResidualJitEligible((isJitResidualShape(scan) || configuration.isSqlLatestByJitEnabled() && isJitLatestByResidualShape(scan))
                && context.isJitApplicable(scan.isUpdate()));
    }

    private void planSampleBy(SampleByPlan sample) throws SqlException {
        final LogicalPlan sampled = sample.getChild();
        if (sample.isTimestampRequired()) {
            validateConsumedTimestamp(sampled);
        }
        final LogicalPlan base = PlanToFactoryRules.sampleByBase(sample);
        final int baseTimestampIndex = timestampIndex(base);
        final int timestampIndex = sample.isTimestampRequired() ? baseTimestampIndex : sampled.getOutput().getColumnIndexById(sample.getTimestampColumnId());
        if (timestampIndex < 0) {
            throw SqlException.$(sample.getPosition(), "base query does not provide designated TIMESTAMP column");
        }
        final OrderProof proof = this.proof.open();
        if (scanDirection(base, proof) != PhysicalProperties.ScanDirection.FORWARD) {
            throw SqlException.$(sample.getPosition(), sample.isJoinInput()
                    ? "ASC order over TIMESTAMP column is required but not provided"
                    : "base query does not provide ASC order over designated TIMESTAMP column");
        }
        validateTimestampAggregates(sample.getAggregates(), sampled.getOutput(), timestampIndex, baseTimestampIndex == timestampIndex);
        proof.pin();
        sample.setAlgorithm(sampleByAlgorithm(sample, base));
        proof.open();
        final AggregatePlan.Algorithm preAggregation = sample.getAlgorithm() == SampleByPlan.Algorithm.INTERPOLATE
                ? preAggregation(sample, base, proof) : null;
        proof.pinIf(preAggregation != null);
        sample.setPreAggregation(preAggregation);
    }

    /**
     * Decides whether a UNION ALL merges its branches in the requested timestamp order: the left branch must emit
     * that order, and the right branch emits it or is sorted into it. A right branch is sorted only for the merge, as
     * the consumer of a concatenation sorts all of its rows again. A merge pins the steps the order of each branch it
     * does not sort relies on, see {@link OrderProof#pin}.
     */
    private void planSetOperation(SetOperationPlan operation) throws SqlException {
        final int orderIndex = PhysicalProperties.mergeColumnIndex(operation);
        if (orderIndex < 0) {
            operation.setMerge(false, null);
            return;
        }
        final PhysicalProperties.ScanDirection requested = PhysicalProperties.ScanDirection.of(operation.getRequestedOrderDirection());
        final LogicalPlan right = operation.getRight();
        final OrderProof proof = this.proof.open();
        final boolean isRightOrdered = PhysicalProperties.isOrdered(right, orderIndex, requested, proof);
        final boolean isRightSorted = !isRightOrdered && isRightBranchSortable(operation, orderIndex);
        final boolean isMerged = proof.pinIf((isRightOrdered || isRightSorted) && PhysicalProperties.isOrdered(operation.getLeft(), orderIndex, requested, proof));
        final SortPlan.Algorithm rightSort = isMerged && isRightSorted ? sortAlgorithm(right) : null;
        operation.setMerge(isMerged, rightSort, rightSort != null && configuration.isSqlOrderBySortEnabled());
        rowCopyPlanning.copyInput(operation, 1);
    }

    /**
     * Decides how the generator implements a sort without a LIMIT over it, and the copy a light sort reads its input
     * from by row id, see {@link RowCopyPlanning#copyInput}; the LIMIT over a bounded sort decides again, over that
     * copy. A sort that keeps the order its input delivers pins the steps that order relies on, see
     * {@link OrderProof#pin}.
     */
    private void planSort(SortPlan sort, boolean isTimestampRequired) throws SqlException {
        final OrderProof proof = this.proof.open();
        final SortPlan.Algorithm deliveredAlgorithm = deliveredSortAlgorithm(sort, isTimestampRequired, proof);
        proof.pinIf(deliveredAlgorithm != null);
        sort.setAlgorithm(deliveredAlgorithm != null ? deliveredAlgorithm : sortAlgorithm(sort.getChild()));
        sort.setEncoded(isEncodedSort(sort));
        if (sort.getChild() instanceof ProjectPlan) {
            selectionSorts.add(sort);
        }
        rowCopyPlanning.copyInput(sort, 0);
    }

    /**
     * Decides how the generator reads the rows of the source of the read, the master input that defines the outer
     * columns of a decorrelation domain, which the generator builds before the read in the same frame, see
     * {@link #isGenerated}: through a shared cursor of the factory it builds for the source when that factory serves
     * them; else as the shape of the source the walk recorded for the read decides, see
     * {@link SourceReadPlan#getShape()}: from a factory it builds for the source's plan again, which reads the head of
     * the source's set operations through a shared cursor where the head serves them, see
     * {@link SourceReadPlan#getSharedHead()}, or through a shared cursor of a copy of the source's rows, which the join
     * then reads too, see {@link RowCopy#SHARED}. Counts each shared cursor of a GROUP BY it plans, see
     * {@link AggregatePlan#getSharedConsumerCount()}. Rejects a source the generator may neither build again nor copy.
     */
    private void planSourceRead(SourceReadPlan read) throws SqlException {
        final JoinInput source = read.getSource();
        final LogicalPlan input = source.getInput();
        assert context.isBatch() || isGenerated(source) : "source read precedes its source";
        final SourceReadPlan.Shape shape = read.getShape();
        assert shape != null : "source read outside the counted query level";
        if (PhysicalProperties.supportsSharedCursors(input) == PhysicalProperties.Capability.YES) {
            read.setAlgorithm(ReadPlan.Algorithm.SHARED);
            countSharedConsumer(LogicalPlans.sharedCursorAggregate(input));
        } else if (shape.isRebuilt()) {
            read.setAlgorithm(ReadPlan.Algorithm.REGENERATED);
            final LogicalPlan head = PhysicalProperties.sharedHead(input);
            if (head != null) {
                read.setSharedHead(head);
                Objects.requireNonNull(LogicalPlans.leadingOperation(input)).setHeadShared(true);
                countSharedConsumer(LogicalPlans.sharedCursorAggregate(head));
            }
        } else {
            if (shape == SourceReadPlan.Shape.UNREADABLE) {
                throw RowCopyPlanning.copyRejection(input, PlanToFactoryRules.copyRejectedColumn(input), "share");
            }
            input.setOutputCopy(RowCopy.SHARED);
            read.setAlgorithm(ReadPlan.Algorithm.SHARED);
        }
    }

    /**
     * Decides whether the LIMIT reads the last rows of the join under it from a growing suffix of the join's master
     * rows, see {@link LimitPlan.Application#MASTER_SUFFIX}, and has the master scan return them, see
     * {@link ScanPlan#readMasterSuffix}: from its parallel filter, which counts the rows of an UNNEST step as it
     * filters, see {@link ScanPlan#getCountedUnnest}, or from its page frames, read last one first. Each older read
     * rewinds the join, so a join with a step whose rewind reads its slave again from the first row, see
     * {@link PlanToFactoryRules#isSlaveReplayedOnRewind}, runs once over every master row instead. The
     * filter of a join that emits a row for each master row stops by itself at the plain count order planning gave it,
     * so the LIMIT applies over that join as over any input. The LIMIT reads the rows of each master row together, in
     * master order, from every step of the join, so it fixes the master side of every light INNER hash join step. Over a
     * master without a filter it does so only where the join tells its row count by reading its rows alone, see
     * {@link #isSizeUnknown}, and where no step would hash the master otherwise, see
     * {@link JoinOperatorPlanning#isBuildSideKept}: hashing the larger input costs more than the scan of the master saves.
     * The scan of an interval reports no row count, so where the row counts of the tables leave the choice to execution,
     * the join hashes its slave there too, and reading the suffix first skips the hash when the interval holds no row,
     * as a filter that keeps none does.
     */
    private boolean planMasterSuffix(LimitPlan limit) {
        final JoinPlan join = PlanToFactoryRules.masterSuffixJoin(limit);
        final ScanPlan scan = join == null ? null : PlanToFactoryRules.masterSuffixScan(limit);
        if (scan == null) {
            return false;
        }
        final boolean isPlainLimit = limit.getHi() == null && scan.getLimitLo() == limit.getLo() && LogicalPlans.isMasterRowPreserved(join);
        final FilterPlan.Algorithm filter = scan.getResidualAlgorithm();
        final boolean isPageFrames = scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && !scan.getTableToken().isLiveView()
                && !scan.isUpdate() && !scan.isSequencedUpdate() && !OrderPlanning.isPastFilterCapacity(limit, configuration);
        final OrderProof proof = this.proof.open();
        final boolean isOrdered = !isMasterOrderLost(join) && !PlanToFactoryRules.isSlaveReplayedOnRewind(join);
        proof.addSteps(join, join.getOrderedInputs().size());
        final boolean isSuffixRead;
        if (filter != null && filter.isParallel()) {
            isSuffixRead = isOrdered && !isPlainLimit && (isPageFrames || scan.getLimitLo() == limit.getLo() && limit.getHi() == null);
            if (!isSuffixRead && !isPlainLimit) {
                scan.readMasterSuffix(null, null);
            }
        } else if (filter == FilterPlan.Algorithm.SERIAL) {
            isSuffixRead = isOrdered && isPageFrames && LogicalPlans.isStableWithinExecution(scan.getResidual());
        } else {
            isSuffixRead = isOrdered && isPageFrames && filter != FilterPlan.Algorithm.FOLDED_FALSE && isSizeUnknown(join)
                    && joinPlanning.isBuildSideKept(proof, scan.isIntervalScan());
            if (isSuffixRead) {
                joinPlanning.keepBuildSides(proof, scan.isIntervalScan());
            }
        }
        if (proof.pinIf(isSuffixRead)) {
            scan.readMasterSuffix(limit, PlanToFactoryRules.countedUnnest(join, scan));
        }
        return isSuffixRead;
    }

    /**
     * Decides whether the GROUP BY streams, see {@link AggregatePlan#getStreamKeyIndex()}, and records it. A GROUP BY
     * keeps its map when its consumer bounds a sort by one LONG column, or a TIMESTAMP column other than the stream
     * key, by a top-K count: the long top-K of the map, which the batch engine lacks, scans the map in place. It keeps
     * its map too when the order of its key relies on a hash join that would hash its master, or choose at execution,
     * if no consumer read that order, see {@link JoinOperatorPlanning#isBuildSideKept}: hashing the larger input costs
     * more than streaming saves. A stream GROUP BY scans its input backward for a consumer that requests the key
     * descending, which only the parallel one and that of the batch engine can, and the latter also wherever its input
     * arrives so. It pins the steps the order of its key relies on, see {@link OrderProof#pin}, for as long as the row
     * counts of their tables keep the choice, see {@link JoinOperatorPlanning#keepBuildSides}. A consumer that reads its
     * rows again or by row id reads a copy of them, see {@link RowCopyPlanning#copyRows}.
     */
    private void planStream(AggregatePlan aggregate, LogicalPlan base) throws SqlException {
        final OrderProof proof = this.proof.open();
        final int keyIndex = streamKeyIndex(aggregate, base, proof);
        final int keyColumnId = keyIndex < 0 ? -1 : aggregate.getOutput().getColumnId(keyIndex);
        final int requestedColumnId = aggregate.getRequestedOrderColumnId();
        final int topKColumnId = aggregate.getRequestedTopKColumnId();
        final LimitPlan topK = aggregate.getRequestedTopK();
        if (keyIndex < 0 || !context.isBatch() && topK != null && isTopKCount(topK.getLo(), topK.getHi()) && isLongTopKColumn(aggregate.getOutput(), topKColumnId)
                && (topKColumnId != keyColumnId || aggregate.getOutput().getColumnType(keyIndex) == ColumnType.LONG)
                || !joinPlanning.isBuildSideKept(proof, false)) {
            proof.drop();
            aggregate.setStreaming(-1, false);
            return;
        }
        final boolean isBackward;
        final boolean isInputReversed;
        if (context.isBatch() && PhysicalProperties.keyOrder(aggregate.getChild(), aggregate.getGroupingExpressions().getQuick(keyIndex), OrderProof.NONE)
                == PhysicalProperties.ScanDirection.BACKWARD) {
            isBackward = true;
            isInputReversed = requestedColumnId == keyColumnId && aggregate.getRequestedDirection() == SortDirection.DESCENDING
                    && (aggregate.getAggregates().size() == 0 || LogicalPlans.isAggregateOrderIndependent(aggregate))
                    && LogicalPlans.skipProjectsAndFilters(aggregate.getChild()) instanceof ScanPlan;
        } else {
            final boolean isRequestedDescending = requestedColumnId == keyColumnId && aggregate.getRequestedDirection() == SortDirection.DESCENDING;
            if (context.isBatch()) {
                isInputReversed = isRequestedDescending && reverseScan(aggregate);
                isBackward = isInputReversed;
            } else {
                isInputReversed = false;
                isBackward = isRequestedDescending && aggregate.getAlgorithm().isParallel();
            }
        }
        aggregate.setStreaming(keyIndex, isBackward, isInputReversed);
        joinPlanning.keepBuildSides(proof, false);
        proof.pin();
    }

    /**
     * Decides which windows read their order from the input and the window factory: a window whose order the input
     * delivers by the order advice of its scans, see {@link PhysicalProperties#isOrderAdviceDelivered}, or by its
     * designated timestamp, see {@link PhysicalProperties#isTimestampKeyOrdered}, as a window that orders by a single
     * key or reads its input in order does, pins the steps that order relies on, see {@link OrderProof#pin}. The batch
     * engine reads any order that the input delivers, see {@link PhysicalProperties#isWindowOrdered}. A cached
     * window sorts the rows of each window it orders itself by encoded keys where they encode, see
     * {@link WindowSpec#isEncoded}. The light cached window reads its input by row id, from a copy where one gives it
     * random access, see {@link RowCopyPlanning#copyInput}.
     */
    private void planWindow(WindowPlan window) throws SqlException {
        final LogicalPlan input = window.getChild();
        validateWindowTimestamp(window);
        final SortKeys queryOrder = window.getQueryOrder();
        final boolean isAdviceDelivered = PhysicalProperties.isOrderAdviceDelivered(input, OrderProof.NONE);
        boolean isAdviceRead = false;
        final OrderProof proof = this.proof.open();
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            final boolean isAdviceOrder = isAdviceDelivered && spec.isOrderedByQueryOrder(queryOrder);
            final boolean isTimestampKeyRead = queryOrder.size() < 2 || (window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.ORDERED_INPUT) != 0;
            final boolean isLegacyOrder = isAdviceOrder
                    || isTimestampKeyRead && PhysicalProperties.isTimestampKeyOrdered(input, spec, context.isBatch(), proof);
            final boolean isBatchOrder = !isLegacyOrder && context.isBatch()
                    && PhysicalProperties.isWindowOrdered(input, spec, proof);
            spec.setOrderSource(isLegacyOrder ? WindowSpec.OrderSource.INPUT
                    : isBatchOrder ? WindowSpec.OrderSource.BATCH_INPUT : WindowSpec.OrderSource.WINDOW);
            isAdviceRead |= isAdviceOrder;
        }
        if (isAdviceRead) {
            PhysicalProperties.isOrderAdviceDelivered(input, proof);
        }
        proof.pin();
        final WindowPlan.Algorithm algorithm = windowAlgorithm(window);
        window.setAlgorithm(algorithm);
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            spec.setEncoded(algorithm != WindowPlan.Algorithm.STREAMING && configuration.isSqlOrderBySortEnabled()
                    && spec.getOrderByColumnIds().size() > 0 && !spec.isOrderDelivered() && isEncodedKey(spec, input.getOutput()));
        }
        rowCopyPlanning.copyInput(window, 0);
    }

    /**
     * How the stream GROUP BY that aggregates the buckets of an interpolating SAMPLE BY runs, see
     * {@link SampleByPlan#getPreAggregation()}; null when the interpolating factory aggregates the rows itself. The
     * SAMPLE BY binds a bucket, see {@link SampleByPlan#getBucket()}, that never decreases along the rows of the base
     * read forward, see {@link PhysicalProperties#isAscendingKey}, and may stream, see {@link #isStreamable}, with aggregates whose
     * fixed-size states the interpolation copies whole, see {@link BoundExpression#SCALAR_STATE} and
     * {@link BoundExpression#SELF_CONTAINED_STATE}. It runs in parallel where a
     * GROUP BY over the base would. Adds to {@code proof} the steps the order of the bucket relies on.
     */
    private AggregatePlan.Algorithm preAggregation(SampleByPlan sample, LogicalPlan base, OrderProof proof) throws SqlException {
        final BoundExpression bucket = sample.getBucket();
        if (bucket == null || !LogicalPlans.isStableWithinExecution(bucket) || !isStreamable(sample, base)
                || !PhysicalProperties.isAscendingKey(sample, bucket, false, proof)) {
            return null;
        }
        final int required = BoundExpression.SCALAR_STATE | BoundExpression.SELF_CONTAINED_STATE;
        final ObjList<FunctionExpression> aggregates = sample.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if ((aggregates.getQuick(i).getFunctionFlags() & required) != required) {
                return null;
            }
        }
        if (!context.isParallelGroupByEnabled() || (bucket.getFunctionFlags() & BoundExpression.NO_PARALLELISM) != 0
                || !hasParallelFunctions(sample)) {
            return AggregatePlan.Algorithm.SERIAL;
        }
        if (isPageFrameSource(base)) {
            return AggregatePlan.Algorithm.PARALLEL;
        }
        return isStolenFilter(base, FilterConsumer.FRAME_REDUCER) ? AggregatePlan.Algorithm.PARALLEL_STOLEN_FILTER : AggregatePlan.Algorithm.SERIAL;
    }

    /**
     * The SAMPLE BY factory: the interpolating one for FILL(LINEAR), the one that reads first and last values from
     * the index of its base, see {@link #isFirstLastIndexScan}, or the SAMPLE BY cursor, without a fill or filling
     * with constants.
     */
    private SampleByPlan.Algorithm sampleByAlgorithm(SampleByPlan sample, LogicalPlan base) {
        if (isLinearFill(sample)) {
            return SampleByPlan.Algorithm.INTERPOLATE;
        }
        if (isFirstLastIndexScan(sample, base)) {
            return SampleByPlan.Algorithm.FIRST_LAST_INDEX;
        }
        return isFillNone(sample) ? SampleByPlan.Algorithm.FILL_NONE : SampleByPlan.Algorithm.FILL_VALUE;
    }

    /**
     * The sort of an input that does not deliver the sort's order: the light sort, which reads the rows back by row id,
     * over an input with random access, else the sort of copies of the rows, or the light sort over a copy that gives
     * the input random access under a column no copy holds, see {@link RowCopyPlanning#copyFallback}, which the
     * consumer reads, see {@link RowCopyPlanning#copyInput}.
     */
    private SortPlan.Algorithm sortAlgorithm(LogicalPlan input) throws SqlException {
        if (RowCopyPlanning.isRandomAccess(input)) {
            return SortPlan.Algorithm.LIGHT;
        }
        if (context.isBatch() && PlanToFactoryRules.isBatchRecordCopy(input)) {
            return SortPlan.Algorithm.MATERIALIZED;
        }
        return RowCopyPlanning.copyFallback(input, SortPlan.Algorithm.MATERIALIZED, SortPlan.Algorithm.LIGHT, "sort");
    }

    /**
     * The aggregate whose rows the source read will read through a shared cursor once {@link #planSourceRead} plans
     * it, as far as the shape of the plan decides it: the read's source under column projections, when its factory may
     * serve shared cursors, see {@link PlanToFactoryRules#mayServeSharedCursors}, or the head of the source's set
     * operations, when the generator also builds the source again for the read, see
     * {@link SourceReadPlan.Shape#isRebuilt()}, and reads the head through a shared cursor. Null otherwise, as for a
     * read of a copy of the source's rows.
     */
    private @Nullable AggregatePlan sourceReadTarget(SourceReadPlan read) {
        final LogicalPlan input = read.getTarget();
        final AggregatePlan target = LogicalPlans.sharedReadTarget(input);
        if (target == null || !PlanToFactoryRules.mayServeSharedCursors(target)) {
            return null;
        }
        return LogicalPlans.leadingBranch(input) == input || read.getShape().isRebuilt() ? target : null;
    }

    private static boolean hasMergesInOrderAggregate(AggregatePlan aggregate) {
        final ObjList<FunctionExpression> aggregates = aggregate.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (BatchAggregateCompiler.mergesInOrder(aggregates.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Has the scan under {@code aggregate} read its table from the last row to the first, and returns whether it does: the
     * batch engine reads the rows of a stage in the order that the plan states, where the page frames of any other GROUP BY
     * come in the order that it asks for. The rows of a join or of an index have one order only, and aggregates whose
     * states merge in input order (such as {@code isOrdered} and {@code haversine_dist_deg}) require forward scan order.
     */
    private static boolean reverseScan(AggregatePlan aggregate) {
        if (hasMergesInOrderAggregate(aggregate)) {
            return false;
        }
        LogicalPlan cur = aggregate.getChild();
        while (cur instanceof ProjectPlan || cur instanceof FilterPlan) {
            if (cur.isSharedProducer()) {
                return false;
            }
            cur = cur.inputAt(0);
        }
        if (cur instanceof ScanPlan scan && !scan.isSharedProducer()
                && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && scan.getScanDirection() == SortDirection.ASCENDING) {
            scan.setScanDirection(SortDirection.DESCENDING);
            return true;
        }
        return false;
    }

    /**
     * The index of the grouping expression a stream GROUP BY can finish its groups by, -1 for none: one that never
     * decreases along the input rows, see {@link PhysicalProperties#isAscendingKey}, of a serial or parallel GROUP BY
     * without grouping sets or shared consumers that may stream at all, see {@link #isStreamable}. Adds to {@code proof}
     * the steps the order of that key relies on.
     */
    private int streamKeyIndex(AggregatePlan aggregate, LogicalPlan base, OrderProof proof) throws SqlException {
        final AggregatePlan.Algorithm algorithm = aggregate.getAlgorithm();
        final boolean isParallel = algorithm.isParallel();
        if (aggregate.getGroupingExpressions().size() == 0 || aggregate.hasGroupingSets()
                || aggregate.hasSharedConsumers() || !isParallel && algorithm != AggregatePlan.Algorithm.SERIAL || !isStreamable(aggregate, base)) {
            return -1;
        }
        final ObjList<BoundExpression> keys = aggregate.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (PhysicalProperties.isAscendingKey(aggregate, keys.getQuick(i), isParallel || context.isBatch(), proof)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The window factory: the streaming one when every window function evaluates in one pass over rows its input
     * delivers in the window's order; else the light cached one when the configuration enables it and encoded sorts,
     * the input supports random access, every window that orders its own rows sorts by keys that encode and every
     * window result is fixed-width; else the cached one, which keeps copies of the input rows, or, where the window has
     * the light shape, the light cached one over a copy that gives the input random access under a column no copy
     * holds, see {@link RowCopyPlanning#copyFallback}.
     */
    private WindowPlan.Algorithm windowAlgorithm(WindowPlan window) throws SqlException {
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            if (!isStreamedWindow(window.getSpecs().getQuick(i), window.getFunctions().getQuick(i))) {
                final LogicalPlan input = window.getChild();
                final boolean isLightShape = configuration.isSqlWindowCachedLightEnabled() && configuration.isSqlOrderBySortEnabled()
                        && isCachedLightShape(window);
                if (isLightShape && isKnownYes(PhysicalProperties.supportsRandomAccess(input))) {
                    return WindowPlan.Algorithm.CACHED_LIGHT;
                }
                return RowCopyPlanning.copyFallback(input, WindowPlan.Algorithm.CACHED, isLightShape ? WindowPlan.Algorithm.CACHED_LIGHT : null, "cache window");
            }
        }
        return WindowPlan.Algorithm.STREAMING;
    }

    /**
     * Records that the generator has built the factory of the join input once access path planning planned the input,
     * which a source read the generator builds later in the same frame may then share, see {@link #planSourceRead}.
     */
    void addGeneratedInput(JoinInput input) {
        generatedInputs.add(input);
    }

    /**
     * Records on every source read of the query level the shape of its source, see {@link SourceReadPlan#getShape()},
     * and on every aggregate of the level how many of the reads will read it through a shared cursor, see
     * {@link #sourceReadTarget}, before access path planning plans it: whether other consumers read a
     * serial GROUP BY decides whether it serves shared cursors, see {@link PhysicalProperties#supportsSharedCursors},
     * which the reads then use, see {@link #planSourceRead}, and keeps it from streaming or fusing into a hash join.
     * {@link #planSourceRead} and {@link #planDomainRead} count the shared cursors the generator then hands out, see
     * {@link AggregatePlan#getSharedConsumerCount()}. A statement without such a read leaves every count at zero.
     */
    void countSharedConsumers(LogicalPlan root) {
        if (context.hasSharedSources()) {
            root.walkTopDown(SHARED_CONSUMER_COUNTS);
            root.walkTopDown(sourceReads);
        }
    }

    /**
     * Starts the generation frame of a sub-query, which shares only the join inputs the generator builds in it; returns
     * the start of the enclosing frame, for {@link #exitFrame}.
     */
    int enterFrame() {
        final int enclosingLo = frameInputLo;
        frameInputLo = generatedInputs.size();
        return enclosingLo;
    }

    /**
     * Ends the generation frame {@link #enterFrame} started, returning to the enclosing frame starting at
     * {@code enclosingLo}.
     */
    void exitFrame(int enclosingLo) {
        generatedInputs.setPos(frameInputLo);
        frameInputLo = enclosingLo;
    }

    /**
     * Decides, once access path planning has planned every input of {@code plan}, how the generator implements the
     * order-sensitive operators of the node: whether a sort runs and how, which operator applies a LIMIT, whether a
     * window orders its rows, whether a UNION ALL merges its branches, how each join step joins and whether a filter
     * runs in parallel. Fixes the master side of every light INNER hash join that an order a decision acts on relies on,
     * see {@link OrderProof#pin}, or that keeps the designated timestamp the consumer of the node requires:
     * {@code isTimestampRequired}. Rejects an input the node consumes the designated timestamp of when the input's
     * factory designates none, see {@link #validateConsumedTimestamp}, and an input that does not deliver the ascending
     * designated timestamp order the node requires.
     */
    void planOperators(LogicalPlan plan, boolean isTimestampRequired) throws SqlException {
        if (!(plan instanceof JoinPlan)) {
            SymbolTablePropagation.syncNode(plan, planNodes);
        }
        switch (plan) {
            case FilterPlan filter -> planFilter(filter);
            case DistinctPlan distinct -> planDistinct(distinct);
            case SortPlan sort -> planSort(sort, isTimestampRequired);
            case LimitPlan limit -> planLimit(limit, isTimestampRequired);
            case WindowPlan window -> planWindow(window);
            case SetOperationPlan operation -> planSetOperation(operation);
            case JoinPlan join -> {
                joinPlanning.planJoin(join);
                if (isTimestampRequired || join.hasExplicitTimestamp()) {
                    final OrderProof proof = this.proof.open();
                    PhysicalProperties.scanDirection(join, proof);
                    proof.pin();
                }
            }
            case WindowJoinPlan windowJoin -> joinPlanning.planWindowJoin(windowJoin);
            case HorizonJoinPlan horizon -> joinPlanning.planHorizon(horizon);
            case AggregatePlan aggregate -> planAggregate(aggregate);
            case DomainReadPlan read -> planDomainRead(read);
            case SharedReadPlan read -> read.setAlgorithm(ReadPlan.Algorithm.SHARED);
            case SourceReadPlan read -> planSourceRead(read);
            case SampleByPlan sample -> planSampleBy(sample);
            case FillPlan fill -> planFill(fill);
            case LatestByPlan latest -> planLatestBy(latest);
            case FunctionSourcePlan _, GuardedReadPlan _, ProjectPlan _, ScanPlan _ -> {
            }
        }
    }

    /**
     * Pins, for the UPDATE whose target the plan reads, see {@link ScanPlan#isUpdate}, the steps the direction of the
     * plan relies on, see {@link PhysicalProperties#scanDirection(LogicalPlan, OrderProof)}: the UPDATE writes the target's
     * rows back by row id in the order the target scan reads them, so every light INNER hash join they pass through
     * keeps its master side.
     */
    void readUpdateOrder(LogicalPlan root) {
        if (LogicalPlans.hasUpdateScan(root)) {
            final OrderProof proof = this.proof.open();
            PhysicalProperties.scanDirection(root, proof);
            proof.pin();
        }
    }

    /**
     * True when the node requires the designated timestamp of its input at {@code inputIndex}, the ordered input of
     * a join: it consumes it, see {@link LogicalPlans#consumesInputTimestamp}, or its own consumer requires its timestamp,
     * {@code isTimestampRequired}, and its factory designates that input's, see
     * {@link PhysicalProperties#timestampSource}. A sort designates its own key, so it requires nothing of its input. A
     * guarded read designates the timestamp only when both its inputs do.
     */
    boolean requiresInputTimestamp(LogicalPlan plan, int inputIndex, boolean isTimestampRequired) {
        if (plan instanceof GuardedReadPlan) {
            return isTimestampRequired;
        }
        return LogicalPlans.consumesInputTimestamp(plan, inputIndex)
                || isTimestampRequired && PhysicalProperties.timestampSource(plan) == inputIndex;
    }

    /**
     * Lets the smaller input drive every light INNER hash join that no decision pinned since {@link #planOperators}
     * planned it, then plans what the outer join steps read of the later steps, see
     * {@link JoinOperatorPlanning#settleJoinSteps()}.
     */
    void settleJoinSteps() throws SqlException {
        joinPlanning.settleJoinSteps();
    }

    /**
     * Records, once the sorts and the join steps under them are settled, whether the selection under each sort keeps
     * the designated timestamp of its input, see {@link PlanToFactoryRules#isSortInputTimestampKept}: a LIMIT over the
     * sort decides its algorithm again, and a join step that settles its build side the timestamp the input designates.
     */
    void settleSortInputTimestamps() {
        for (int i = 0, n = selectionSorts.size(); i < n; i++) {
            final SortPlan sort = selectionSorts.getQuick(i);
            ((ProjectPlan) sort.getChild()).setInputTimestampKept(PlanToFactoryRules.isSortInputTimestampKept(sort));
        }
        selectionSorts.clear();
    }

    /**
     * The parallel operator that steals the filter of its input. A {@link #FRAME_REDUCER} is a GROUP BY or a HORIZON
     * JOIN, aggregating or not, which reduce the page frames under the filter alike; a {@link #HASH_JOIN_INPUT} is a
     * GROUP BY fused into a hash join, which steals only a parallel filter of each input.
     */
    enum FilterConsumer {
        FRAME_REDUCER, HASH_JOIN_INPUT, TEMPORAL_JOIN, TOP_K, WINDOW_JOIN
    }
}
