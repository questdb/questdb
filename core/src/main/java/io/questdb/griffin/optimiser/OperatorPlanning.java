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
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.BuildSideRule;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HashJoinAggregation;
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
 * in, the merge of a UNION ALL, the algorithm and master side of each join step and how a keyed ASOF join scans the
 * time frames of its slave, the LATEST BY algorithm of a derived
 * input, the timestamp a projection over a window join drops and whether a filter runs in parallel. The walk asks
 * {@link #requiresInputTimestamp} which inputs of a node must designate their timestamp and, before it plans a query
 * level, counts the source reads that read each aggregate, see {@link #countSharedConsumers}; it decides how a
 * decorrelation domain reads the master input that defines its outer columns, see {@link #planSourceRead}, and
 * whether a domain read reads its producer through a shared cursor, when the producer's GROUP BY serves them, or builds
 * the producer's plan again, see {@link #planDomainRead}. The generator builds exactly what it records. From the same
 * properties it rejects a time series join, a SAMPLE BY and an aggregate function whose input does not deliver the
 * ascending designated timestamp order they require, and a full-fat ASOF or LT join whose slave has a column the join
 * cannot carry.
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
    private final ColumnReads sourceColumnReads = new ColumnReads();
    private final IntHashSet sourceReadColumnIds = new IntHashSet();
    private final PlanVisitor sourceReads = plan -> {
        if (plan instanceof SourceReadPlan read) {
            countSourceRead(read);
        }
        return TreeWalk.CONTINUE;
    };
    private final CairoConfiguration configuration;
    private final OptimiserContext context;
    private final ObjList<JoinInput> generatedInputs = new ObjList<>();
    private final HashJoinAggregationPlanning hashJoinPlanning;
    private final IntHashSet keyColumnIds = new IntHashSet();
    private final PlanNodePools planNodes;
    private final OrderProof proof = new OrderProof();
    private final IntList undecidedInputIndexes = new IntList();
    private final ObjList<JoinPlan> undecidedJoins = new ObjList<>();
    private final ObjList<JoinInput> undecidedSteps = new ObjList<>();
    private int frameInputLo;
    private boolean isFullFatJoins;
    // The id of the column columnSource() stopped at, in the plan it returned.
    private int sourceColumnId;

    OperatorPlanning(CairoConfiguration configuration, OptimiserContext context, PlanNodePools planNodes) {
        this.configuration = configuration;
        this.context = context;
        this.planNodes = planNodes;
        this.hashJoinPlanning = new HashJoinAggregationPlanning(context, planNodes);
    }

    @Override
    public void clear() {
        generatedInputs.clear();
        hashJoinPlanning.clear();
        frameInputLo = 0;
        keyColumnIds.clear();
        proof.clear();
        sourceColumnReads.clear();
        sourceReadColumnIds.clear();
        undecidedInputIndexes.clear();
        undecidedJoins.clear();
        undecidedSteps.clear();
    }

    /**
     * What a factory that computes column {@code columnId} of the plan exposes of its symbol table: the one the plan
     * records for it, without an index.
     */
    private static JoinInput.SymbolKey computedSymbolKey(LogicalPlan plan, int columnId) {
        final OutputSchema output = plan.getOutput();
        return output.isSymbolTableStatic(output.getColumnIndexById(columnId)) ? JoinInput.SymbolKey.STATIC : JoinInput.SymbolKey.NONE;
    }

    /**
     * The algorithm of a consumer of {@code input} that keeps copies of its rows unless they have a value no copy
     * holds: {@code copied} when a copy holds every column of the input, see
     * {@link PlanToFactoryRules#copyRejectedColumn}; else {@code byRowId}, when the consumer has one, which reads the
     * rows back by row id, where the input finds random access, of its own or from a copy under the column no copy
     * holds, see {@link #isRandomAccessible}; else no algorithm of the consumer carries the column, see
     * {@link #copyRejection}.
     */
    private static <T> T copyFallback(LogicalPlan input, T copied, @Nullable T byRowId, String action) throws SqlException {
        final int rejectedIndex = PlanToFactoryRules.copyRejectedColumn(input);
        if (rejectedIndex < 0) {
            return copied;
        }
        if (byRowId != null && isRandomAccessible(input)) {
            return byRowId;
        }
        throw copyRejection(input, rejectedIndex, action);
    }

    /**
     * The error for an operator that would {@code action} the rows of {@code input} but can neither keep copies of
     * them nor read them back by row id: the column at {@code rejectedIndex} holds a value no copy holds, see
     * {@link PlanToFactoryRules#copyRejectedColumn}, such as the RECORD of a cursor function in the select list, and
     * no copy gives the input random access under it, see {@link #isRandomAccessCopyable}. It points at the plan the
     * column comes from, through the left branch of a set operation.
     */
    private static SqlException copyRejection(LogicalPlan input, int rejectedIndex, String action) {
        final OutputSchema output = input.getOutput();
        return SqlException.position(LogicalPlans.columnSource(input, output.getColumnId(rejectedIndex), true).getPosition())
                .put("cannot ").put(action).put(" rows with a ").put(ColumnType.nameOf(output.getColumnType(rejectedIndex)))
                .put(" column [column=").put(output.getColumnName(rejectedIndex)).put(']');
    }

    /**
     * Has the consumer of {@code input}, which reads the input's rows as {@code read} says, read the copy {@code copy} of
     * them, see {@link LogicalPlan#getOutputCopy()}, at the node {@link #copyTarget} finds; returns whether it does.
     */
    private static boolean copyRows(LogicalPlan input, RowCopy copy, PlanToFactoryRules.InputAccess read) {
        final LogicalPlan target = copyTarget(input, read);
        if (target == null) {
            return false;
        }
        target.setOutputCopy(copy);
        return true;
    }

    /**
     * Has the consumer of {@code input}, which reads the input again as {@code read} says, read the copy {@code copy}
     * of the input's rows where rewinding the input computes them again, see {@link #copyRows}. Rows that come through
     * filters, LIMITs and projections from a join or a set operation are joined or combined again from copies of those
     * of its inputs a rewind reads again, see {@link PlanToFactoryRules#isRewoundInput}, when each such input can be
     * replayed: such copies hold fewer rows, see {@link #rereadInputCopy}.
     */
    private static void copyRowsForReread(LogicalPlan input, RowCopy copy, PlanToFactoryRules.InputAccess read) {
        if (!isCopyNeeded(input, read)) {
            return;
        }
        final LogicalPlan source = rowSource(input);
        if (!isReplayable(source, read)) {
            copyRows(input, copy, read);
            return;
        }
        for (int i = 0, n = PlanToFactoryRules.accessedInputCount(source); i < n; i++) {
            if (PlanToFactoryRules.isRewoundInput(source, i)) {
                copyRowsForReread(PlanToFactoryRules.accessedInput(source, i), rereadInputCopy(read), read);
            }
        }
    }

    /**
     * The node whose rows a copy of the rows of {@code plan} holds, null when the consumer, which reads the rows as
     * {@code read} says, needs no copy, see {@link #isCopyNeeded}, or none can hold them: the plan, as its consumer
     * reads them, above filters and projections, so the copy holds the fewest and narrowest rows; unless the plan has a
     * value no copy holds, such as a RECORD, see {@link PlanToFactoryRules#copyRejectedColumn}: then the input that
     * still needs the copy. A copy for a read by row id goes only into the input whose random access the operator has,
     * see {@link PhysicalProperties#randomAccessInput}, as under any other it gives the plan none; a copy for a read
     * again goes into the input whose rows a rewind of the operator computes again, see {@link #recomputedInput}. A
     * node whose rows have a copy already holds no other.
     */
    private static LogicalPlan copyTarget(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        if (!isCopyNeeded(plan, read)) {
            return null;
        }
        while (PlanToFactoryRules.copyRejectedColumn(plan) >= 0) {
            plan = read == PlanToFactoryRules.InputAccess.BY_ROW_ID ? PhysicalProperties.randomAccessInput(plan) : recomputedInput(plan, read);
            if (plan == null || !isCopyNeeded(plan, read)) {
                return null;
            }
        }
        return plan.getOutputCopy() == null ? plan : null;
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
                case ProjectPlan project when PlanToFactoryRules.projectionFactory(project) == PlanToFactoryRules.ProjectionFactory.SELECTION ->
                        plan = project.getChild();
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
                        default -> {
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
                default -> {
                    return false;
                }
            }
        }
    }

    /**
     * True when a join key of the step has another type on the master than on the slave.
     */
    private static boolean hasMixedKeyTypes(OutputSchema master, JoinInput step) {
        final OutputSchema slave = step.getInput().getOutput();
        for (int i = 0, n = step.getKeys().size(); i < n; i++) {
            final JoinKey key = step.getKeys().getQuick(i);
            if (master.getColumnType(master.getColumnIndexById(key.getMasterColumnId()))
                    != slave.getColumnType(slave.getColumnIndexById(key.getSlaveColumnId()))) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasNoParallelism(ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if ((expressions.getQuick(i).getFunctionFlags() & BoundExpression.NO_PARALLELISM) != 0) {
                return true;
            }
        }
        return false;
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
     * True when the factory of the projection selects columns of its input: a selection, or the projection over a
     * window join.
     */
    private static boolean isColumnSelection(ProjectPlan project) {
        return switch (PlanToFactoryRules.projectionFactory(project)) {
            case SELECTION, WINDOW_JOIN -> true;
            default -> false;
        };
    }

    /**
     * True when a consumer that reads the rows of the plan as {@code read} says reads a copy of them, see
     * {@link #copyRows}: by row id, the plan lacks random access because a stream GROUP BY under it does, see
     * {@link PhysicalProperties#isRandomAccessLostToStream}; again, rewinding it computes them again. A consumer that
     * reads them once more takes a copy only where no copy holds them on their way, see
     * {@link PhysicalProperties#rewindRecomputesUncopied}: a copy under the plan that replays them already spares the
     * second run while it holds them, which is all another such copy could do. A consumer that reads them again for
     * each row of another input takes one wherever they come from a copy that may read its input again, see
     * {@link PhysicalProperties#rewindRecomputes}. The copy stands in for the map of a hash GROUP BY, which gives row
     * ids, replays its rows and only the query memory limit bounds.
     */
    private static boolean isCopyNeeded(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        return switch (read) {
            case BY_ROW_ID -> PhysicalProperties.isRandomAccessLostToStream(plan);
            case REREAD -> PhysicalProperties.rewindRecomputesUncopied(plan);
            case REWOUND -> PhysicalProperties.rewindRecomputes(plan);
            case ONCE, MAYBE_BY_ROW_ID -> throw new IllegalStateException("no copy serves a read of the rows once");
        } == PhysicalProperties.Capability.YES;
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
     * Whether a capability an algorithm choice reads holds; the plan must carry it.
     */
    private static boolean isKnownYes(PhysicalProperties.Capability capability) {
        if (capability == PhysicalProperties.Capability.UNKNOWN) {
            throw new IllegalStateException("physical capability is unknown at planning");
        }
        return capability == PhysicalProperties.Capability.YES;
    }

    /**
     * True when the generator runs the filter over the residual of a fused scan in parallel, given the parallel filter
     * is enabled: over page frames and within a pattern scan; over a covering index without a backup index scan,
     * unless a LIMIT that may be negative asks a multi-key covering index for the backward frames it cannot serve.
     */
    private static boolean isParallelResidual(ScanPlan scan) {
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
     * True when a consumer that reads the rows of the plan by row id reads them from a copy, see {@link #copyRows}.
     */
    private static boolean isRandomAccessCopyable(LogicalPlan plan) {
        return copyTarget(plan, PlanToFactoryRules.InputAccess.BY_ROW_ID) != null;
    }

    /**
     * True when the plan is a join or a set operation each of whose inputs a rewind reads again, see
     * {@link PlanToFactoryRules#isRewoundInput}, computes no rows again for the read or can be replayed, see
     * {@link #copyRowsForReread}.
     */
    private static boolean isReplayable(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        if (!(plan instanceof JoinPlan) && !(plan instanceof SetOperationPlan)) {
            return false;
        }
        for (int i = 0, n = PlanToFactoryRules.accessedInputCount(plan); i < n; i++) {
            if (PlanToFactoryRules.isRewoundInput(plan, i)) {
                final LogicalPlan input = PlanToFactoryRules.accessedInput(plan, i);
                if (isCopyNeeded(input, read) && !isReplayable(rowSource(input), read) && copyTarget(input, read) == null) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * True when an expression of the flags is a runtime constant and no constant.
     */
    private static boolean isRuntimeConstant(int functionFlags) {
        return (functionFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) == BoundExpression.RUNTIME_CONSTANT;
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
     * The first input a rewind of the plan reads again, see {@link PlanToFactoryRules#isRewoundInput}, that computes
     * its rows again for the read, see {@link #isCopyNeeded}; null when the plan computes them again itself, as a
     * stream GROUP BY does.
     */
    private static @Nullable LogicalPlan recomputedInput(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        LogicalPlan recomputed = null;
        for (int i = 0, n = PlanToFactoryRules.accessedInputCount(plan); i < n && recomputed == null; i++) {
            if (PlanToFactoryRules.isRewoundInput(plan, i) && isCopyNeeded(PlanToFactoryRules.accessedInput(plan, i), read)) {
                recomputed = PlanToFactoryRules.accessedInput(plan, i);
            }
        }
        return recomputed;
    }

    /**
     * The copy that holds the rows of an input of a join or a set operation a consumer that reads its rows again as
     * {@code read} says replays, see {@link #copyRowsForReread}: one that replays them for a consumer that reads them
     * once more, and one with row ids, which fails at the memory limit, for a consumer that reads them again for each
     * row of another input.
     */
    private static RowCopy rereadInputCopy(PlanToFactoryRules.InputAccess read) {
        return read == PlanToFactoryRules.InputAccess.REREAD ? RowCopy.REPLAY : RowCopy.RANDOM_ACCESS;
    }

    /**
     * The node the plan passes on the rows of, see {@link #isRowPassedThrough}.
     */
    private static LogicalPlan rowSource(LogicalPlan plan) {
        while (PhysicalProperties.isRowPassedThrough(plan)) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    /**
     * Rejects the full-fat temporal join step whose map value cannot hold a slave column, see
     * {@link PlanToFactoryRules#fullFatTemporalRejectedColumn}.
     */
    private static void validateFullFatTemporalSlave(JoinInput step) throws SqlException {
        final int rejectedIndex = PlanToFactoryRules.fullFatTemporalRejectedColumn(step);
        if (rejectedIndex >= 0) {
            throw SqlException.position(step.getPosition()).put("right side column '")
                    .put(PlanToFactoryRules.factoryColumnName(step.getInput(), rejectedIndex)).put("' is of unsupported type");
        }
    }

    /**
     * Rejects an aggregate function that requires the designated timestamp of its input as its second argument when
     * the argument is not that column, at {@code timestampIndex} of {@code input}, and one that requires ascending
     * designated timestamp order when the input does not deliver it.
     */
    private static void validateTimestampAggregates(ObjList<FunctionExpression> aggregates, OutputSchema input, int timestampIndex,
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
     * The direction a validation reads; the plan must carry it.
     */
    private static PhysicalProperties.ScanDirection validatedDirection(PhysicalProperties.ScanDirection direction) {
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
        final SqlExecutionContext executionContext = context.getExecutionContext();
        final int workerCount = executionContext.getSharedQueryWorkerCount();
        if (!executionContext.isParallelGroupByEnabled()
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
     * The plan whose factory reads or computes column {@code columnId} of {@code plan}: down the factories that pass the
     * column on from their input, filters, sorts, LIMITs, LATEST BYs, single-input joins, selections and the master
     * columns of window joins, to the scan that reads it from its table or the plan that computes it. Leaves the id of
     * the column in that plan in {@link #sourceColumnId}.
     */
    private LogicalPlan columnSource(LogicalPlan plan, int columnId) {
        while (true) {
            switch (plan) {
                case FilterPlan filter -> plan = filter.getChild();
                case SortPlan sort -> plan = sort.getChild();
                case LimitPlan limit -> plan = limit.getChild();
                case LatestByPlan latest -> plan = latest.getChild();
                case JoinPlan join when join.getOrderedInputs().size() == 1 ->
                        plan = join.getOrderedInputs().getQuick(0).getInput();
                case ProjectPlan project when isColumnSelection(project) -> {
                    columnId = ((ColumnExpression) project.getExpressions().getQuick(project.getOutput().getColumnIndexById(columnId))).getColumnId();
                    plan = project.getChild();
                }
                case WindowJoinPlan windowJoin -> {
                    if (windowJoin.getMaster().getOutput().getColumnIndexById(columnId) < 0) {
                        sourceColumnId = columnId;
                        return plan;
                    }
                    plan = windowJoin.getMaster();
                }
                default -> {
                    sourceColumnId = columnId;
                    return plan;
                }
            }
        }
    }

    /**
     * Has the consumer read a copy of the rows of its input {@code index}, see {@link PlanToFactoryRules#accessedInput},
     * where it reads them otherwise than once, see {@link PlanToFactoryRules#inputAccess}, and the input serves that
     * read only by computing its rows again or not at all. It reads them by row id from a copy with row ids, see
     * {@link #copyRows}, which a light hash join takes in batches, of its master as of its slave, and a light temporal
     * join copies a slave without random access within the join budget. It reads them once more from copies that
     * replay them, see {@link #copyRowsForReread}, falling back to computing them once more at the memory limit, unless
     * it passes their row ids on to its own consumer, see {@link PlanToFactoryRules#isInputRowIdPassedOn}. It reads
     * them again for each row of another input from strict copies, which fail at the memory limit, as the map of a hash
     * GROUP BY would, instead of computing them again for each row, and a nested loop also caches a slave join it may
     * materialize within the join budget, see {@link #isSlaveMaterialized}.
     */
    private void copyInput(LogicalPlan consumer, int index) {
        final LogicalPlan input = PlanToFactoryRules.accessedInput(consumer, index);
        final ObjList<JoinInput> ordered = consumer instanceof JoinPlan join ? join.getOrderedInputs() : null;
        final JoinInput step = ordered != null && index > 0 ? ordered.getQuick(index) : null;
        switch (PlanToFactoryRules.inputAccess(consumer, index)) {
            case BY_ROW_ID -> {
                // the first step reads the master by row id
                final boolean isBatched = ordered != null && ordered.getQuick(Math.max(index, 1)).getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH;
                if (!copyRows(input, isBatched ? RowCopy.RANDOM_ACCESS_IN_BATCHES : RowCopy.RANDOM_ACCESS, PlanToFactoryRules.InputAccess.BY_ROW_ID)
                        && step != null && step.getAlgorithm() == JoinInput.Algorithm.TEMPORAL && input.getOutputCopy() == null
                        && !isRandomAccess(input)) {
                    input.setOutputCopy(RowCopy.JOIN_RANDOM_ACCESS);
                }
            }
            case REREAD -> copyRowsForReread(input,
                    PlanToFactoryRules.isInputRowIdPassedOn(consumer) ? RowCopy.RANDOM_ACCESS : RowCopy.REPLAY, PlanToFactoryRules.InputAccess.REREAD);
            case REWOUND -> {
                copyRowsForReread(input, RowCopy.RANDOM_ACCESS, PlanToFactoryRules.InputAccess.REWOUND);
                if (step != null && input.getOutputCopy() == null && isSlaveMaterialized((JoinPlan) consumer, step)) {
                    input.setOutputCopy(RowCopy.JOIN_CACHE);
                }
            }
            case ONCE -> {
            }
            case MAYBE_BY_ROW_ID ->
                    throw new IllegalStateException("input read is undecided after its consumer is planned");
        }
    }

    /**
     * Has the join read copies of the inputs whose reads the step at ordered position {@code index} decides once its
     * algorithm is set, see {@link #copyInput}: its slave, and, for the first step, the master as well, which a SPLICE
     * or markout first step reads by row id.
     */
    private void copyStepInputs(JoinPlan join, int index) {
        if (index == 1) {
            copyInput(join, 0);
        }
        copyInput(join, index);
    }

    /**
     * The algorithm of a sort whose input already delivers its order to a consumer that requires the designated
     * timestamp when {@code isTimestampRequired}, see {@link PhysicalProperties#deliveredSortAlgorithm}; null for any
     * other sort and for one whose consumer reads its rows by row id where the input gives none, see
     * {@link #isRowIdSortRequired}. Adds to {@code proof}, when it returns an algorithm, the steps the answer relies on.
     */
    private SortPlan.Algorithm deliveredSortAlgorithm(SortPlan sort, boolean isTimestampRequired, OrderProof proof) {
        return isRowIdSortRequired(sort) ? null : PhysicalProperties.deliveredSortAlgorithm(sort, isTimestampRequired, proof);
    }

    /**
     * The sort of the buckets of a fill that sorts them, see {@link FillPlan.Algorithm#SORTED}: the sort of copies of
     * the rows where the configured strategy asks for it, see {@link CairoConfiguration#getSampleByFillSortStrategy},
     * unless a copy cannot hold them, see {@link #copyFallback}, else the sort of any input, see {@link #sortAlgorithm}.
     */
    private SortPlan.Algorithm fillSortAlgorithm(LogicalPlan input) throws SqlException {
        final int strategy = configuration.getSampleByFillSortStrategy();
        return strategy == SampleBySortStrategy.FULL_ENCODED || strategy == SampleBySortStrategy.FULL_RECORDCHAIN
                ? copyFallback(input, SortPlan.Algorithm.MATERIALIZED, SortPlan.Algorithm.LIGHT, "sort") : sortAlgorithm(input);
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
        return context.getExecutionContext().isParallelFilterEnabled() && isPageFrameInput ? FilterPlan.Algorithm.PARALLEL : FilterPlan.Algorithm.SERIAL;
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
     * How the generator reads the master of the HORIZON JOIN: in parallel over its page frames, or over the frames
     * under a filter it steals from the master, when the functions of its consumer support parallelism and a
     * projection over a master with random access stays {@link PlanToFactoryRules#isHorizonWithinSlotCap within the
     * slot cap}; by row id otherwise, from a copy of a master whose random access a stream GROUP BY lost, see
     * {@link #copyInput}, which rejects any other master without random access.
     */
    private HorizonJoinPlan.Algorithm horizonAlgorithm(HorizonJoinPlan horizon, boolean hasParallelFunctions) throws SqlException {
        final LogicalPlan master = horizon.getMaster();
        final boolean isRandomAccess = isRandomAccessible(master);
        HorizonJoinPlan.Algorithm algorithm = HorizonJoinPlan.Algorithm.SERIAL;
        if (isParallelHorizon(horizon, hasParallelFunctions, isRandomAccess)) {
            if (isPageFrameSource(master)) {
                algorithm = HorizonJoinPlan.Algorithm.PARALLEL;
            } else if (isStolenFilter(master, FilterConsumer.FRAME_REDUCER)) {
                algorithm = HorizonJoinPlan.Algorithm.PARALLEL_STOLEN_FILTER;
            }
        }
        if (algorithm == HorizonJoinPlan.Algorithm.SERIAL && !isRandomAccess) {
            throw SqlException.$(horizon.getSlaves().getQuick(0).getPosition(), "left-hand side of HORIZON JOIN can only be a table with an optional filter");
        }
        return algorithm;
    }

    /**
     * Whether the generator sorts by encoded keys: sorting by them is enabled, and every key has an encodable type.
     */
    private boolean isEncodedSort(SortPlan sort) {
        if (!configuration.isSqlOrderBySortEnabled()) {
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
     * Whether the fill reads its input in the order the input delivers: ascending by the bucket, see
     * {@link PhysicalProperties#isFillBucketOrdered}. A fill that reads the rows of PREV values again by row id, see
     * {@link PlanToFactoryRules#isPrevRowRead}, needs an input with random access as well, or a copy that gives it, see
     * {@link #isRandomAccessible}. Adds to {@code proof} the steps the order relies on.
     */
    static boolean isFillInputOrdered(FillPlan fill, OrderProof proof) {
        return PhysicalProperties.isFillBucketOrdered(fill, proof)
                && (!PlanToFactoryRules.isPrevRowRead(fill) || isRandomAccessible(fill.getChild()));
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
     * True when the temporal join step at {@code inputIndex} of the join's ordered inputs matches on keys, see
     * {@link PlanToFactoryRules#isKeyedTemporalJoin}.
     */
    private boolean isKeyedTemporalStep(JoinPlan join, int inputIndex, JoinInput step) {
        return PlanToFactoryRules.isKeyedTemporalJoin(step, join.getOrderedInputs().getQuick(inputIndex - 1).getOutput(),
                PhysicalProperties.masterTimestampIndex(join, inputIndex), timestampIndex(step.getInput()));
    }

    /**
     * True when the frame reader of a sort, see {@link SortPlan#getRowIdFrameReader}, reads the page frames of rows the
     * sort passes on without random access in parallel: a filter that runs in parallel over them, which supplies the
     * random access itself, or a HORIZON JOIN that reads them in parallel.
     */
    private boolean isParallelFrameReader(LogicalPlan frameReader) {
        return switch (frameReader) {
            case FilterPlan filter -> filterAlgorithm(filter, true) == FilterPlan.Algorithm.PARALLEL;
            case HorizonJoinPlan horizon -> isParallelHorizon(horizon, true, false);
            case AggregatePlan aggregate ->
                    isParallelHorizon((HorizonJoinPlan) aggregate.getChild(), hasParallelFunctions(aggregate), false);
            case null, default -> false;
        };
    }

    /**
     * True when the HORIZON JOIN reads the page frames of its master, or the frames under a filter it steals from the
     * master, in parallel once the master offers them, see {@link #horizonAlgorithm}: its slaves serve the concurrent
     * time frames its workers read.
     */
    private boolean isParallelHorizon(HorizonJoinPlan horizon, boolean hasParallelFunctions, boolean isRandomAccessMaster) {
        if (!context.getExecutionContext().isParallelHorizonJoinEnabled() || !hasParallelFunctions
                || horizon.getConsumer() != HorizonJoinPlan.Consumer.AGGREGATE && isRandomAccessMaster && !PlanToFactoryRules.isHorizonWithinSlotCap(horizon)) {
            return false;
        }
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            if (!isKnownYes(PhysicalProperties.supportsHorizonSlaveConcurrentTimeFrameCursor(slaves.getQuick(i).getInput()))) {
                return false;
            }
        }
        return true;
    }

    private boolean isRandomAccess(LogicalPlan plan) {
        return PhysicalProperties.supportsRandomAccess(plan) == PhysicalProperties.Capability.YES;
    }

    /**
     * True when a consumer reads the rows of the sort back by row id, see {@link SortPlan#isRowIdRead}, its input lacks
     * the random access the sort gives them, and no frame reader above takes their page frames in parallel instead, see
     * {@link #isParallelFrameReader}: the sort runs even when the rows already arrive in its order. Rows that lack random
     * access because a stream GROUP BY's do need no sort either: the consumer reads a copy of them, see {@link #copyRows}.
     */
    private boolean isRowIdSortRequired(SortPlan sort) {
        final LogicalPlan input = sort.getChild();
        return sort.isRowIdRead() && !isRandomAccess(input)
                && PhysicalProperties.isRandomAccessLostToStream(input) != PhysicalProperties.Capability.YES
                && !(isPageFrameSource(input) && isParallelFrameReader(sort.getRowIdFrameReader()));
    }

    /**
     * True when column {@code masterId} of {@code master} and column {@code slaveId} of {@code slave} pass on the same
     * column of the same table, see {@link #columnSource}, whose symbol table both factories then read.
     */
    private boolean isSameTableColumn(LogicalPlan master, int masterId, LogicalPlan slave, int slaveId) {
        if (!(columnSource(master, masterId) instanceof ScanPlan masterScan)) {
            return false;
        }
        final int masterIndex = tableColumnIndex(masterScan, sourceColumnId);
        return columnSource(slave, slaveId) instanceof ScanPlan slaveScan && masterIndex >= 0
                && masterScan.getTableToken().equals(slaveScan.getTableToken()) && masterIndex == tableColumnIndex(slaveScan, sourceColumnId);
    }

    /**
     * True when the step {@link PlanToFactoryRules#isSlaveMaterializable may cache its slave rows} and every step of the
     * slave join is {@link LogicalPlans#isStableJoinStep stable}, so every evaluation yields its rows.
     */
    private boolean isSlaveMaterialized(JoinPlan join, JoinInput step) {
        if (!PlanToFactoryRules.isSlaveMaterializable(join, step) || PlanToFactoryRules.copyRejectedColumn(step.getInput()) >= 0) {
            return false;
        }
        final boolean isParallelGroupByEnabled = context.getExecutionContext().isParallelGroupByEnabled();
        final ObjList<JoinInput> steps = ((JoinPlan) step.getInput()).getOrderedInputs();
        for (int i = 0, n = steps.size(); i < n; i++) {
            if (!LogicalPlans.isStableJoinStep(steps.getQuick(i), isParallelGroupByEnabled, null)) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when an ASOF join steals the filter of its slave, read directly or through the selection the generator
     * builds the slave from.
     */
    private boolean isStolenTemporalFilter(LogicalPlan slave) {
        final FilterPlan filter = PlanToFactoryRules.temporalStolenFilter(slave);
        return filter != null && isStolenFilter(filter, FilterConsumer.TEMPORAL_JOIN);
    }

    /**
     * The filter the generator applies over the rows the join step joins, see {@link JoinInput#getJoinedRowFilter}.
     */
    private BoundExpression joinedRowFilter(JoinInput step) throws SqlException {
        final BoundExpression onResidual = step.getOnResidual();
        return PlanToFactoryRules.isOnResidualFiltered(step)
                ? context.getRewriter().combineConjunction(onResidual, step.getPostJoinFilter(), onResidual.getPosition())
                : step.getPostJoinFilter();
    }

    /**
     * The predicate over {@code output}, the output of the master or of the slave, that the columns of the keys it holds
     * all hold the values a NULL record reads for them, one check per column, see {@link JoinInput#getNullKeyCheck} and
     * {@link JoinInput#getSlaveNullKeyCheck}.
     */
    private BoundExpression nullKeyCheck(JoinInput step, OutputSchema output) throws SqlException {
        final ObjList<JoinKey> keys = step.getKeys();
        keyColumnIds.clear();
        BoundExpression nullKeyCheck = null;
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int columnId = output.getColumnIndexById(key.getMasterColumnId()) >= 0 ? key.getMasterColumnId() : key.getSlaveColumnId();
            if (keyColumnIds.add(columnId)) {
                nullKeyCheck = context.getRewriter().combineConjunction(nullKeyCheck,
                        context.bindNullValueCheck(columnId, output, key.getPosition()), key.getPosition());
            }
        }
        return nullKeyCheck;
    }

    /**
     * Chooses the parallel top-K of a bounded sort, which reads the page frames under its input: it builds at most one
     * projection over itself, see {@link PlanToFactoryRules#parallelTopKProjection}, reads every sort key from the input of
     * that projection, and reads the page frames of that input, or steals its filter. When the projection's input is
     * another projection, the whole input must be a source of page frames.
     */
    private SortPlan.Algorithm parallelTopK(SortPlan sort) {
        final SqlExecutionContext executionContext = context.getExecutionContext();
        if (!executionContext.isParallelTopKEnabled()) {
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
     * Decides whether the GROUP BY streams, see {@link AggregatePlan#getStreamKeyIndex()}, and records it. A GROUP BY
     * keeps its map when its consumer bounds a sort by one LONG column, or a TIMESTAMP column other than the stream
     * key, by a top-K count: the long top-K of the map scans the map in place. A stream GROUP BY scans its input
     * backward for a consumer that requests the key descending, which only the parallel one can, and pins the steps the
     * order of its key relies on, see {@link OrderProof#pin}. A consumer that reads its rows again or by row id reads a copy
     * of them, see {@link #copyRows}.
     */
    private void planStream(AggregatePlan aggregate, LogicalPlan base) throws SqlException {
        final OrderProof proof = this.proof.open();
        final int keyIndex = streamKeyIndex(aggregate, base, proof);
        final int keyColumnId = keyIndex < 0 ? -1 : aggregate.getOutput().getColumnId(keyIndex);
        final int requestedColumnId = aggregate.getRequestedOrderColumnId();
        final int topKColumnId = aggregate.getRequestedTopKColumnId();
        final LimitPlan topK = aggregate.getRequestedTopK();
        if (keyIndex < 0 || topK != null && isTopKCount(topK.getLo(), topK.getHi()) && isLongTopKColumn(aggregate.getOutput(), topKColumnId)
                && (topKColumnId != keyColumnId || aggregate.getOutput().getColumnType(keyIndex) == ColumnType.LONG)) {
            proof.drop();
            aggregate.setStreaming(-1, false);
            return;
        }
        final AggregatePlan.Algorithm algorithm = aggregate.getAlgorithm();
        final boolean isBackward = requestedColumnId == keyColumnId && aggregate.getRequestedDirection() == SortDirection.DESCENDING
                && algorithm.isParallel();
        aggregate.setStreaming(keyIndex, isBackward);
        proof.pin();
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
            if (PhysicalProperties.isAscendingKey(aggregate, keys.getQuick(i), isParallel, proof)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * True when a stream GROUP BY may aggregate the rows of the grouping: stream GROUP BY is enabled, the input yields
     * the same rows on every evaluation, every aggregate keeps its whole state in its map value, see
     * {@link BoundExpression#SELF_CONTAINED_STATE}, and every expression is stable within the execution.
     */
    private boolean isStreamable(GroupingPlan grouping, LogicalPlan base) {
        final SqlExecutionContext executionContext = context.getExecutionContext();
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        if (!executionContext.isStreamGroupByEnabled() || !LogicalPlans.isResultStable(base, executionContext.isParallelGroupByEnabled(), null)) {
            return false;
        }
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final int flags = aggregates.getQuick(i).getFunctionFlags();
            if ((flags & BoundExpression.SELF_CONTAINED_STATE) == 0 || (flags & BoundExpression.STABLE_WITHIN_EXECUTION) == 0) {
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
     * How the stream GROUP BY that aggregates the buckets of an interpolating SAMPLE BY runs, see
     * {@link SampleByPlan#getPreAggregation()}; null when the interpolating factory aggregates the rows itself. The
     * SAMPLE BY binds a bucket, see {@link SampleByPlan#getBucket()}, that never decreases along the rows of the base
     * read forward, see {@link PhysicalProperties#isAscendingKey}, and may stream, see {@link #isStreamable}, with aggregates whose
     * fixed-size states the interpolation copies, see {@link BoundExpression#SCALAR_STATE}. It runs in parallel where a
     * GROUP BY over the base would. Adds to {@code proof} the steps the order of the bucket relies on.
     */
    private AggregatePlan.Algorithm preAggregation(SampleByPlan sample, LogicalPlan base, OrderProof proof) throws SqlException {
        final BoundExpression bucket = sample.getBucket();
        if (bucket == null || !LogicalPlans.isStableWithinExecution(bucket) || !isStreamable(sample, base)
                || !PhysicalProperties.isAscendingKey(sample, bucket, false, proof)) {
            return null;
        }
        final ObjList<FunctionExpression> aggregates = sample.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if ((aggregates.getQuick(i).getFunctionFlags() & BoundExpression.SCALAR_STATE) == 0) {
                return null;
            }
        }
        if (!context.getExecutionContext().isParallelGroupByEnabled() || (bucket.getFunctionFlags() & BoundExpression.NO_PARALLELISM) != 0
                || !hasParallelFunctions(sample)) {
            return AggregatePlan.Algorithm.SERIAL;
        }
        if (isPageFrameSource(base)) {
            return AggregatePlan.Algorithm.PARALLEL;
        }
        return isStolenFilter(base, FilterConsumer.FRAME_REDUCER) ? AggregatePlan.Algorithm.PARALLEL_STOLEN_FILTER : AggregatePlan.Algorithm.SERIAL;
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
            final HorizonJoinPlan horizon = (HorizonJoinPlan) aggregate.getChild();
            validateHorizonInputs(horizon);
            planHorizonKeyLookups(horizon);
            validateTimestampAggregates(aggregate.getAggregates(), horizon.getOutput(), timestampIndex(horizon.getMaster()), false);
            aggregate.setAlgorithm(switch (horizonAlgorithm(horizon, hasParallelFunctions(aggregate))) {
                case SERIAL -> AggregatePlan.Algorithm.SERIAL;
                case PARALLEL -> AggregatePlan.Algorithm.PARALLEL;
                case PARALLEL_STOLEN_FILTER -> AggregatePlan.Algorithm.PARALLEL_STOLEN_FILTER;
            });
            copyInput(aggregate, 0);
            return;
        }
        if (context.getExecutionContext().isParallelHashJoinGroupByEnabled()
                && (factory == PlanToFactoryRules.AggregateFactory.GROUP_BY || factory == PlanToFactoryRules.AggregateFactory.COUNT)) {
            final HashJoinAggregation hashJoin = hashJoinPlanning.plan(aggregate);
            if (hashJoin != null) {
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
     * Records the input the light INNER hash join step at {@code inputIndex} that the smaller input drives hashes: the
     * slave when its master, the first {@code inputIndex} ordered inputs, lacks the random access a hashed master needs;
     * the execution's choice, {@link BuildSide#SMALLER}, over a master of several inputs or when an input has no row
     * bound; else the input the {@link BuildSideRule} of the two inputs picks from the row counts of their tables, with
     * the rule, which the join applies again at each cursor open. The rule picks the input proven never to hold more
     * rows than the other, and leaves the choice to execution where neither is, such as where a filter, an interval or
     * a GROUP BY leaves an unknown part of the table of each input.
     */
    private void planBuildSide(JoinPlan join, int inputIndex, JoinInput step) {
        if (PhysicalProperties.masterSupportsRandomAccess(join, inputIndex) != PhysicalProperties.Capability.YES) {
            step.setBuildSide(BuildSide.SLAVE);
            return;
        }
        if (inputIndex != 1) {
            step.setBuildSide(BuildSide.SMALLER);
            return;
        }
        final LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
        final LogicalPlan slave = step.getInput();
        final ScanPlan masterScan = PhysicalProperties.rowBoundScan(master);
        final ScanPlan slaveScan = PhysicalProperties.rowBoundScan(slave);
        final long masterLimit = PhysicalProperties.rowBoundLimit(master);
        final long slaveLimit = PhysicalProperties.rowBoundLimit(slave);
        if (masterScan == null && masterLimit == Long.MAX_VALUE || slaveScan == null && slaveLimit == Long.MAX_VALUE) {
            step.setBuildSide(BuildSide.SMALLER);
            return;
        }
        final BuildSideRule rule = new BuildSideRule(
                masterScan != null ? masterScan.observeRowCount() : null,
                masterLimit,
                PhysicalProperties.rowCountScan(master) != null,
                PhysicalProperties.hasRuntimeLimitsOf(master, slave),
                slaveScan != null ? slaveScan.observeRowCount() : null,
                slaveLimit,
                PhysicalProperties.rowCountScan(slave) != null,
                PhysicalProperties.hasRuntimeLimitsOf(slave, master)
        );
        step.setBuildSide(rule.choose(tableRowCount(masterScan), tableRowCount(slaveScan)), rule);
    }

    /**
     * Decides how the generator removes the duplicates of the DISTINCT, see {@link DistinctPlan.Algorithm}: by time
     * series over an input with random access that keeps the rows of each designated timestamp together, see
     * {@link PhysicalProperties#isTimeSeriesInput}, pinning the steps that order relies on, see {@link OrderProof#pin}; by
     * hash otherwise.
     */
    private void planDistinct(DistinctPlan distinct) {
        final OrderProof proof = this.proof.open();
        final boolean isTimeSeries = proof.pinIf(isKnownYes(PhysicalProperties.supportsRandomAccess(distinct.getChild()))
                && PhysicalProperties.isTimeSeriesInput(distinct, proof));
        distinct.setAlgorithm(isTimeSeries ? DistinctPlan.Algorithm.TIME_SERIES : DistinctPlan.Algorithm.HASH);
    }

    /**
     * Decides how the fill reads the buckets of its input, and the copy it reads them from, see {@link #copyInput}: in
     * the order the input delivers, see {@link #isFillInputOrdered}, when the input, or a copy of it, also gives row ids
     * to a fill that reads the rows of PREV values again by them, see {@link PlanToFactoryRules#isPrevRowRead}, pinning
     * the steps that order relies on, see {@link OrderProof#pin}; else after sorting them, see
     * {@link #fillSortAlgorithm}.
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
        copyInput(fill, 0);
    }

    /**
     * Decides whether the generator runs a filter in parallel: over the page frames of its input when the parallel
     * filter is enabled, recorded on the filter, or, for a filter fused into the scan under it, as
     * {@link #isParallelResidual} decides, recorded on the scan.
     */
    private void planFilter(FilterPlan filter) {
        final boolean isParallelEnabled = context.getExecutionContext().isParallelFilterEnabled();
        if (!PlanToFactoryRules.isFusedFilter(filter)) {
            filter.setAlgorithm(filterAlgorithm(filter, isKnownYes(PhysicalProperties.supportsPageFrameCursor(filter.getChild()))));
            return;
        }
        final ScanPlan scan = (ScanPlan) filter.getChild();
        if (!hasResidualFilterChoice(scan)) {
            scan.setResidualAlgorithm(null);
            return;
        }
        final FilterPlan.Algorithm folded = scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES ? foldedAlgorithm(scan.getResidual(), true) : null;
        scan.setResidualAlgorithm(folded != null ? folded
                : isParallelEnabled && isParallelResidual(scan) ? FilterPlan.Algorithm.PARALLEL : FilterPlan.Algorithm.SERIAL);
    }

    /**
     * Decides how the generator reads the master of a HORIZON JOIN whose rows a projection reads; the projection
     * evaluates its expressions on the thread that reads the rows, so they never stop the join running in parallel.
     */
    private void planHorizon(HorizonJoinPlan horizon) throws SqlException {
        if (horizon.getConsumer() != HorizonJoinPlan.Consumer.PROJECTION) {
            throw new IllegalStateException("fused horizon join is planned by its aggregate");
        }
        validateHorizonInputs(horizon);
        planHorizonKeyLookups(horizon);
        horizon.setAlgorithm(horizonAlgorithm(horizon, true));
        copyInput(horizon, 0);
    }

    private void planHorizonKeyLookups(HorizonJoinPlan horizon) throws SqlException {
        final OutputSchema master = horizon.getMaster().getOutput();
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final HorizonJoinSlave slave = slaves.getQuick(i);
            slave.setKeyCheck(planKeyLookups(slave.getKeys(), master));
        }
    }

    private void planJoin(JoinPlan join) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 0, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getInput() != null && LogicalPlans.consumesInputTimestamp(join, i)) {
                validateConsumedTimestamp(step.getInput());
            }
        }
        SymbolTablePropagation.syncJoinStepOutput(null, ordered.getQuick(0));
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final OutputSchema masterOutput = ordered.getQuick(i - 1).getOutput();
            SymbolTablePropagation.syncJoinStepOutput(masterOutput, step);
            final LogicalPlan slave = step.getInput();
            if (step.getJoinType().isRelational()) {
                planRelationalStep(join, i, step);
            } else {
                switch (step.getJoinType()) {
                    case UNNEST -> step.setAlgorithm(JoinInput.Algorithm.UNNEST);
                    case ASOF, LT -> {
                        validateTimeSeriesOrders(join, i, slave, step.getPosition());
                        final JoinInput.Algorithm algorithm = temporalAlgorithm(join, i, step);
                        if (algorithm == JoinInput.Algorithm.FULL_FAT_TEMPORAL) {
                            validateFullFatTemporalSlave(step);
                        }
                        step.setAlgorithm(algorithm);
                    }
                    case SPLICE -> {
                        validateTimeSeriesOrders(join, i, slave, step.getPosition());
                        step.setAlgorithm(JoinInput.Algorithm.SPLICE);
                    }
                }
            }
            if (step.getAlgorithm() == JoinInput.Algorithm.FULL_FAT_TEMPORAL) {
                SymbolTablePropagation.applyFullFatTemporalKeys(masterOutput, step);
            }
            copyStepInputs(join, i);
            // The random access SPLICE needs and the tables the time-frame scan maps symbol keys by include the copies.
            planKeyMappings(join, i, step);
            switch (step.getJoinType()) {
                case ASOF, LT -> {
                    step.setKeyCheck(planKeyLookups(step.getKeys(), ordered.getQuick(i - 1).getOutput()));
                    if (step.getAlgorithm() == JoinInput.Algorithm.TEMPORAL_TIME_FRAME && step.getJoinType() == JoinKind.ASOF
                            && isKeyedTemporalStep(join, i, step)) {
                        final JoinInput.SymbolKey key = singleSymbolKey(step);
                        step.setTimeFrameScan(timeFrameScan(step.getHints(), key), key);
                    } else {
                        step.setTimeFrameScan(null, null);
                    }
                }
                case SPLICE -> validateSplice(join, i, step);
                default -> {
                }
            }
            step.setMatchFilter(PlanToFactoryRules.isOnResidualFiltered(step) ? null : step.getOnResidual());
            step.setFilterAlgorithm(joinFilterAlgorithm(step));
            step.setJoinedRowFilter(joinedRowFilter(step));
        }
        final OutputSchema lastOutput = ordered.getLast().getOutput();
        final OutputSchema joinOutput = join.getOutput();
        for (int i = 0, n = joinOutput.getColumnCount(); i < n; i++) {
            final int index = lastOutput.getColumnIndexById(joinOutput.getColumnId(i));
            if (index >= 0) {
                joinOutput.setSymbolTableStatic(i, lastOutput.isSymbolTableStatic(index));
            }
        }
    }

    /**
     * Decides which keys of an ASOF, LT or HORIZON JOIN the join looks up, see {@link #lookupKeyIndex}, and returns its
     * key check over {@code master}, the output the master columns of the keys come from, see
     * {@link JoinInput#getKeyCheck}.
     */
    private BoundExpression planKeyLookups(ObjList<JoinKey> keys, OutputSchema master) throws SqlException {
        BoundExpression keyCheck = null;
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int lookupKeyIndex = lookupKeyIndex(keys, k, master);
            key.setLookupKeyIndex(lookupKeyIndex);
            if (lookupKeyIndex > -1) {
                final int lookupId = keys.getQuick(lookupKeyIndex).getMasterColumnId();
                if (lookupId != key.getMasterColumnId()) {
                    keyCheck = context.getRewriter().combineConjunction(keyCheck,
                            context.bindEquality(lookupId, key.getMasterColumnId(), master, key.getPosition()), key.getPosition());
                }
            }
        }
        return keyCheck;
    }

    /**
     * Records how the join step at {@code inputIndex} compares each key, see {@link JoinKey#getMapping}: by symbol key
     * when both columns pass on the same SYMBOL column of a self-join's table, see {@link PlanToFactoryRules#isSelfJoin}
     * and {@link #isSameTableColumn}, unless the step is a full-fat temporal join, which reads slave key symbols back
     * from its map as text; by the slave's symbol key when the step maps master values onto the static symbol tables
     * of its slave, see {@link JoinInput#isSlaveSymbolKeyMapped}, the slave column is a SYMBOL with one, see
     * {@link #symbolKey}, and the master column a SYMBOL, STRING or VARCHAR; by value otherwise.
     */
    private void planKeyMappings(JoinPlan join, int inputIndex, JoinInput step) {
        final ObjList<JoinKey> keys = step.getKeys();
        if (keys.size() == 0) {
            return;
        }
        final OutputSchema master = join.getOrderedInputs().getQuick(inputIndex - 1).getOutput();
        final LogicalPlan slave = step.getInput();
        final OutputSchema slaveOutput = slave.getOutput();
        final boolean isSymbolTableShareable = PlanToFactoryRules.isSelfJoin(join, inputIndex)
                && step.getAlgorithm() != JoinInput.Algorithm.FULL_FAT_TEMPORAL;
        final boolean isSlaveSymbolKeyMapped = step.isSlaveSymbolKeyMapped();
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int masterType = master.getColumnType(master.getColumnIndexById(key.getMasterColumnId()));
            JoinKey.Mapping mapping = JoinKey.Mapping.VALUE;
            if (slaveOutput.getColumnType(slaveOutput.getColumnIndexById(key.getSlaveColumnId())) == ColumnType.SYMBOL) {
                if (masterType == ColumnType.SYMBOL && isSymbolTableShareable
                        && isSameTableColumn(join.getOrderedInputs().getQuick(0).getInput(), key.getMasterColumnId(), slave, key.getSlaveColumnId())) {
                    mapping = JoinKey.Mapping.SHARED_SYMBOL_TABLE;
                } else if (isSlaveSymbolKeyMapped && symbolKey(slave, key.getSlaveColumnId()) != JoinInput.SymbolKey.NONE) {
                    mapping = switch (masterType) {
                        case ColumnType.SYMBOL -> JoinKey.Mapping.SYMBOL_TO_SYMBOL;
                        case ColumnType.STRING -> JoinKey.Mapping.STRING_TO_SYMBOL;
                        case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> JoinKey.Mapping.VARCHAR_TO_SYMBOL;
                        default -> JoinKey.Mapping.VALUE;
                    };
                }
            }
            key.setMapping(mapping);
        }
    }

    /**
     * Decides how a LATEST BY that does not scan a table reads its base: by row id when the base offers it, else twice,
     * the latest row of each key and then the rows at their positions, from a copy of rows a stream GROUP BY would
     * compute again, see {@link #copyInput}. The light one that takes the last row of a key as its latest pins the steps
     * the ascending order of its input relies on, see {@link OrderProof#pin}.
     */
    private void planLatestBy(LatestByPlan latest) {
        if (PlanToFactoryRules.latestByScan(latest) != null) {
            return;
        }
        final LogicalPlan base = PlanToFactoryRules.latestByBase(latest);
        final OrderProof proof = this.proof.open();
        final boolean isAscending = PhysicalProperties.isAscendingLatestBy(latest, proof);
        latest.setAlgorithm(!isRandomAccess(base) ? LatestByPlan.Algorithm.MATERIALIZED
                : isAscending ? LatestByPlan.Algorithm.ASCENDING_LIGHT : LatestByPlan.Algorithm.LIGHT);
        proof.pinIf(latest.getAlgorithm() == LatestByPlan.Algorithm.ASCENDING_LIGHT);
        copyInput(latest, 0);
    }

    /**
     * Records the input a light hash join step hashes, see {@link JoinInput#getBuildSide}: an INNER step over a master
     * without random access hashes the slave in the master's order, and any other INNER step waits for
     * {@link #settleMasterSides}; a FULL step over a master with random access hashes the smaller input at execution,
     * and any other FULL step the slave.
     */
    private void planLightBuildSide(JoinPlan join, int inputIndex, JoinInput step) {
        final PhysicalProperties.Capability isMasterRandomAccess = PhysicalProperties.masterSupportsRandomAccess(join, inputIndex);
        switch (step.getJoinType()) {
            case INNER -> {
                if (isMasterRandomAccess == PhysicalProperties.Capability.NO) {
                    step.setBuildSide(BuildSide.FIXED_MASTER);
                } else {
                    undecidedSteps.add(step);
                    undecidedJoins.add(join);
                    undecidedInputIndexes.add(inputIndex);
                }
            }
            case FULL_OUTER ->
                    step.setBuildSide(isMasterRandomAccess == PhysicalProperties.Capability.YES ? BuildSide.SMALLER : BuildSide.SLAVE);
            default -> {
            }
        }
    }

    /**
     * Decides which operator applies the LIMIT and, over a sort, how the sort implements it, and the copy a LIMIT
     * operator that counts its rows reads them again from, see {@link #copyInput}.
     */
    private void planLimit(LimitPlan limit, boolean isTimestampRequired) throws SqlException {
        planLimitApplication(limit, isTimestampRequired);
        copyInput(limit, 0);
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
            if (isInputLimit(limited)) {
                limit.setApplication(LimitPlan.Application.INPUT);
            } else if (PlanToFactoryRules.masterSuffixScan(limit) != null) {
                limit.setApplication(LimitPlan.Application.MASTER_SUFFIX);
                readMasterSuffixOrder(PlanToFactoryRules.masterSuffixJoin(limit));
            } else {
                limit.setApplication(LimitPlan.Application.OPERATOR);
            }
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
            limit.setApplication(isInputLimit ? LimitPlan.Application.INPUT : LimitPlan.Application.OPERATOR);
            proof.pinIf(deliveredAlgorithm != null);
            sort.setAlgorithm(deliveredAlgorithm != null ? deliveredAlgorithm : sortAlgorithm(input));
            return;
        }
        final BoundExpression lo = limit.getLo();
        final BoundExpression hi = limit.getHi();
        final boolean isRandomAccess = isRandomAccess(input);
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
        } else if (sort.getColumnIds().size() == 1
                && PhysicalProperties.supportsLongTopK(input, keyIndex) == PhysicalProperties.Capability.YES) {
            sort.setAlgorithm(SortPlan.Algorithm.LONG_TOP_K);
        } else {
            sort.setAlgorithm(parallelTopK(sort));
        }
    }

    /**
     * Decides how the relational join step at {@code inputIndex} joins: by the markout join, see
     * {@link PhysicalProperties#isMarkoutEligible}, over a master that finds random access, see
     * {@link #isMasterRandomAccessible}, by a nested loop without keys, else by a light hash join over a slave it reads
     * back by row id, see {@link #isRandomAccessible}, or one that hashes its master and streams a slave nothing else
     * carries, see {@link #isMasterBuildForced}, or by a hash join that keeps copies of the slave rows, see
     * {@link #copyFallback}.
     */
    private void planRelationalStep(JoinPlan join, int inputIndex, JoinInput step) throws SqlException {
        final LogicalPlan slave = step.getInput();
        final OutputSchema master = join.getOrderedInputs().getQuick(inputIndex - 1).getOutput();
        step.setNullKeyCheck(PlanToFactoryRules.isMasterNullKeyChecked(step) ? nullKeyCheck(step, master) : null);
        final OrderProof proof = this.proof.open();
        if (proof.pinIf(PhysicalProperties.isMarkoutEligible(join, inputIndex, step, proof) && isMasterRandomAccessible(join, inputIndex))) {
            step.setAlgorithm(JoinInput.Algorithm.MARKOUT);
        } else if (!step.isKeyed()) {
            step.setAlgorithm(JoinInput.Algorithm.NESTED_LOOP);
        } else {
            final boolean isSlaveEmptied = PlanToFactoryRules.isSlaveEmptied(step);
            if (!isFullFatJoins && (isSlaveEmptied || isRandomAccessible(slave))) {
                step.setAlgorithm(JoinInput.Algorithm.LIGHT_HASH);
                planLightBuildSide(join, inputIndex, step);
            } else if (!isFullFatJoins && isMasterBuildForced(join, inputIndex, step)) {
                step.setAlgorithm(JoinInput.Algorithm.LIGHT_HASH);
                step.setBuildSide(BuildSide.MASTER);
            } else {
                step.setAlgorithm(isSlaveEmptied ? JoinInput.Algorithm.HASH : copyFallback(slave, JoinInput.Algorithm.HASH, null, "join"));
            }
        }
        step.setSlaveNullKeyCheck(PlanToFactoryRules.isSlaveNullKeyChecked(step) ? nullKeyCheck(step, slave.getOutput()) : null);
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
        operation.setMerge(isMerged, isMerged && isRightSorted ? sortAlgorithm(right) : null);
        copyInput(operation, 1);
    }

    /**
     * Decides how the generator implements a sort without a LIMIT over it, and the copy a light sort reads its input
     * from by row id, see {@link #copyInput}; the LIMIT over a bounded sort decides again, over that copy. A sort that
     * keeps the order its input delivers pins the steps that order relies on, see {@link OrderProof#pin}.
     */
    private void planSort(SortPlan sort, boolean isTimestampRequired) throws SqlException {
        final OrderProof proof = this.proof.open();
        final SortPlan.Algorithm deliveredAlgorithm = deliveredSortAlgorithm(sort, isTimestampRequired, proof);
        proof.pinIf(deliveredAlgorithm != null);
        sort.setAlgorithm(deliveredAlgorithm != null ? deliveredAlgorithm : sortAlgorithm(sort.getChild()));
        sort.setEncoded(isEncodedSort(sort));
        copyInput(sort, 0);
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
        assert isGenerated(source) : "source read precedes its source";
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
                throw copyRejection(input, PlanToFactoryRules.copyRejectedColumn(input), "share");
            }
            input.setOutputCopy(RowCopy.SHARED);
            read.setAlgorithm(ReadPlan.Algorithm.SHARED);
        }
    }

    /**
     * Decides which windows read their order from the input and the window factory: a window whose order the input
     * delivers by the order advice of its scans, see {@link PhysicalProperties#isOrderAdviceDelivered}, or by its
     * designated timestamp, see {@link PhysicalProperties#isTimestampKeyOrdered}, as a window that orders by a single
     * key or reads its input in order does, pins the steps that order relies on, see {@link OrderProof#pin}. A cached
     * window sorts the rows of each window it orders itself by encoded keys where they encode, see
     * {@link WindowSpec#isEncoded}. The light cached window reads its input by row id, from a copy where one gives it
     * random access, see {@link #copyInput}.
     */
    private void planWindow(WindowPlan window) throws SqlException {
        final LogicalPlan input = window.getChild();
        final SortKeys queryOrder = window.getQueryOrder();
        final boolean isAdviceDelivered = PhysicalProperties.isOrderAdviceDelivered(input, OrderProof.NONE);
        boolean isAdviceRead = false;
        final OrderProof proof = this.proof.open();
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            final boolean isAdviceOrder = isAdviceDelivered && spec.isOrderedByQueryOrder(queryOrder);
            final boolean isTimestampKeyRead = queryOrder.size() < 2 || (window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.ORDERED_INPUT) != 0;
            spec.setOrderDelivered(isAdviceOrder || isTimestampKeyRead && PhysicalProperties.isTimestampKeyOrdered(input, spec, proof));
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
        copyInput(window, 0);
    }

    /**
     * A step joins in parallel when it reads the page frames of the master, or steals the master's parallel filter,
     * its aggregate functions support parallelism and its slave serves time frames. A step whose filter is constant
     * false null-extends the master instead, keeping its page frames for the next step when it pads with NULL, see
     * {@link WindowJoinStep.NullExtension#NULL_PADDING}; a step that joins leaves neither page frames nor a filter to the
     * next.
     */
    private void planWindowJoin(WindowJoinPlan windowJoin) throws SqlException {
        final LogicalPlan master = windowJoin.getMaster();
        validateConsumedTimestamp(master);
        for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
            validateConsumedTimestamp(windowJoin.getSteps().getQuick(i).getSlave());
        }
        final SqlExecutionContext executionContext = context.getExecutionContext();
        final int masterTimestampIndex = timestampIndex(master);
        final boolean isPageFrameMaster = isPageFrameSource(master);
        for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
            final WindowJoinStep step = windowJoin.getSteps().getQuick(i);
            validateTimeSeriesOrders(master, step.getSlave(), step.getPosition());
            validateTimestampAggregates(step.getAggregates(), step.getScope(), masterTimestampIndex, false);
            planWindowJoinSymbolKey(windowJoin, step);
            if (step.getNullExtension() != WindowJoinStep.NullExtension.NONE) {
                continue;
            }
            final boolean hasPageFrames = isPageFrameMaster && windowJoin.getNullExtension(i) == WindowJoinStep.NullExtension.NULL_PADDING;
            final boolean isFilterStolen = i == 0 && !isPageFrameMaster && isStolenFilter(master, FilterConsumer.WINDOW_JOIN);
            final boolean isParallel = executionContext.isParallelWindowJoinEnabled() && (hasPageFrames || isFilterStolen)
                    && isParallelWindowJoinStep(step);
            if (!isParallel && !isKnownYes(PhysicalProperties.supportsTimeFrameCursor(step.getSlave()))) {
                final ScanPlan expiring = step.isTableSource() ? LogicalPlans.expiringScan(step.getSlave()) : null;
                if (expiring != null) {
                    throw SqlException.position(expiring.getPosition())
                            .put("right side of window join cannot be materialized view '").put(expiring.getTableToken().getTableName())
                            .put("' because its EXPIRE ROWS policy is not a cutoff on the designated timestamp");
                }
                throw SqlException.position(step.getPosition()).put("right side of window join must be a table, not sub-query");
            }
            step.setAlgorithm(!isParallel ? WindowJoinStep.Algorithm.SERIAL
                    : isFilterStolen ? WindowJoinStep.Algorithm.PARALLEL_STOLEN_FILTER : WindowJoinStep.Algorithm.PARALLEL);
        }
    }

    /**
     * Records the symbol key of the window join step, see {@link WindowJoinStep#getMasterSymbolKeyColumnId}, the first
     * conjunct of its filter that equates a master SYMBOL column with a slave one, see {@link #windowJoinSymbolEquality},
     * when its window bounds are constant, and the filter it evaluates besides, see
     * {@link WindowJoinStep#getResidualFilter}.
     */
    private void planWindowJoinSymbolKey(WindowJoinPlan windowJoin, WindowJoinStep step) throws SqlException {
        final BoundExpression filter = step.getFilter();
        final FunctionExpression equality = filter != null && !step.isDynamic() ? windowJoinSymbolEquality(windowJoin, step, filter) : null;
        if (equality == null) {
            step.setSymbolKey(-1, -1, filter);
            return;
        }
        final int leftId = ((ColumnExpression) equality.argumentAt(0)).getColumnId();
        final int rightId = ((ColumnExpression) equality.argumentAt(1)).getColumnId();
        final boolean isLeftMaster = step.getScope().getColumnIndexById(leftId) < step.getScope().getColumnIndexById(rightId);
        step.setSymbolKey(isLeftMaster ? leftId : rightId, isLeftMaster ? rightId : leftId, context.getRewriter().removeConjunct(filter, equality));
    }

    /**
     * A MASTER_SUFFIX LIMIT whose master's parallel filter returns the last rows of the master reads the rows of each
     * master row together, in master order, from every step of the join, so it fixes the master side of every light
     * INNER hash join step.
     */
    private void readMasterSuffixOrder(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (PhysicalProperties.implementsLimit(ordered.getQuick(0).getInput()) != PhysicalProperties.Capability.NO) {
            final OrderProof proof = this.proof.open();
            proof.addSteps(join, ordered.size());
            proof.pin();
        }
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
     * The direction a validation reads, which the plan must carry, see {@link #validatedDirection}, adding to
     * {@code proof} the steps it relies on, see {@link PhysicalProperties#scanDirection(LogicalPlan, OrderProof)}.
     */
    private PhysicalProperties.ScanDirection scanDirection(LogicalPlan plan, OrderProof proof) {
        return validatedDirection(PhysicalProperties.scanDirection(plan, proof));
    }

    /**
     * The slave column of the single symbol key of the ASOF join step, see {@link #symbolKey}: the one key the join
     * looks up, when the generator maps the master's value onto the slave's symbol table, see
     * {@link #isSymbolKeyMapped}. {@link JoinInput.SymbolKey#NONE} otherwise.
     */
    private JoinInput.SymbolKey singleSymbolKey(JoinInput step) {
        return isSymbolKeyMapped(step) ? symbolKey(step.getInput(), step.getKeys().getQuick(0).getSlaveColumnId()) : JoinInput.SymbolKey.NONE;
    }

    /**
     * The sort of an input that does not deliver the sort's order: the light sort, which reads the rows back by row id,
     * over an input with random access, else the sort of copies of the rows, or the light sort over a copy that gives
     * the input random access under a column no copy holds, see {@link #copyFallback}, which the consumer reads, see
     * {@link #copyInput}.
     */
    private SortPlan.Algorithm sortAlgorithm(LogicalPlan input) throws SqlException {
        return isRandomAccess(input) ? SortPlan.Algorithm.LIGHT : copyFallback(input, SortPlan.Algorithm.MATERIALIZED, SortPlan.Algorithm.LIGHT, "sort");
    }

    /**
     * What the factory of a plan exposes of the symbol table and the index of its SYMBOL column {@code columnId}: those
     * of the table column of the scan the factories under it pass the column on from, see {@link #columnSource}; a
     * column a factory computes has the symbol table the plan records for it and no index.
     */
    private JoinInput.SymbolKey symbolKey(LogicalPlan plan, int columnId) {
        final LogicalPlan source = columnSource(plan, columnId);
        if (source instanceof ScanPlan scan) {
            final TableAccessInfo table = context.getTableAccessInfo(scan);
            final int columnIndex = tableColumnIndex(scan, sourceColumnId);
            return !table.isSymbolTableStatic(columnIndex) ? JoinInput.SymbolKey.NONE
                    : table.isIndexed(columnIndex) ? JoinInput.SymbolKey.INDEXED_STATIC : JoinInput.SymbolKey.STATIC;
        }
        return computedSymbolKey(source, sourceColumnId);
    }

    /**
     * The index of column {@code columnId} of the scan among the columns of the table it reads, -1 for none.
     */
    private int tableColumnIndex(ScanPlan scan, int columnId) {
        final OutputSchema output = scan.getOutput();
        return context.getTableAccessInfo(scan).getColumnIndex(output.getColumnName(output.getColumnIndexById(columnId)));
    }

    /**
     * The row count the compile read of the table the scan reads, 0 for no scan.
     */
    private long tableRowCount(@Nullable ScanPlan scan) {
        return scan != null ? context.getTableAccessInfo(scan).getRowCount() : 0;
    }

    /**
     * The ASOF or LT join the generator builds: full-fat when full-fat joins are asked for. Over a slave without random
     * access, a linear scan of a copy of the slave, see {@link #copyInput}, in place of a full-fat join whose map value
     * cannot hold a slave column, see {@link PlanToFactoryRules#fullFatTemporalRejectedColumn}, or, over the rows of a
     * stream GROUP BY, would expose slave keys of another type than the master's in the master's type; full-fat
     * otherwise. Both keep copies of the slave rows, so a slave column no copy holds leaves the linear scan over a copy
     * that gives the slave random access under that column, see {@link #copyFallback}. Over a slave with random
     * access, one that steals the filter of its slave, one that reads the time frames of its slave unless the
     * {@code asof_linear} hint asks for a linear scan or an LT join is keyed, and a linear scan of the slave otherwise.
     */
    private JoinInput.Algorithm temporalAlgorithm(JoinPlan join, int inputIndex, JoinInput step) throws SqlException {
        final LogicalPlan slave = step.getInput();
        if (isFullFatJoins) {
            return copyFallback(slave, JoinInput.Algorithm.FULL_FAT_TEMPORAL, null, "join");
        }
        if (!isRandomAccess(slave)) {
            final boolean isValueRejected = PlanToFactoryRules.fullFatTemporalRejectedColumn(step) >= 0;
            if ((isValueRejected || hasMixedKeyTypes(join.getOrderedInputs().getQuick(inputIndex - 1).getOutput(), step))
                    && isRandomAccessCopyable(slave)) {
                return JoinInput.Algorithm.TEMPORAL;
            }
            return copyFallback(slave, isValueRejected ? JoinInput.Algorithm.TEMPORAL : JoinInput.Algorithm.FULL_FAT_TEMPORAL,
                    JoinInput.Algorithm.TEMPORAL, "join");
        }
        if ((step.getHints() & JoinInput.HINT_ASOF_LINEAR) != 0) {
            return JoinInput.Algorithm.TEMPORAL;
        }
        if (step.getJoinType() == JoinKind.ASOF) {
            if (isStolenTemporalFilter(slave)) {
                return JoinInput.Algorithm.TEMPORAL_STOLEN_FILTER;
            }
        } else if (isKeyedTemporalStep(join, inputIndex, step)) {
            return JoinInput.Algorithm.TEMPORAL;
        }
        return isKnownYes(PhysicalProperties.supportsTimeFrameCursor(slave)) ? JoinInput.Algorithm.TEMPORAL_TIME_FRAME : JoinInput.Algorithm.TEMPORAL;
    }

    private int timestampIndex(LogicalPlan plan) {
        final int timestampIndex = PhysicalProperties.timestampIndex(plan);
        if (timestampIndex == PhysicalProperties.UNKNOWN_TIMESTAMP) {
            throw new IllegalStateException("designated timestamp is unknown at planning");
        }
        return timestampIndex;
    }

    private void validateConsumedTimestamp(LogicalPlan input) throws SqlException {
        if (!(input instanceof ProjectPlan) || PhysicalProperties.timestampIndex(input) != -1) {
            return;
        }
        LogicalPlan source = input;
        do {
            source = source.inputAt(0);
        } while (source instanceof ProjectPlan);
        if (source instanceof LatestByPlan latest && latest.isTimestampOrderInherited()) {
            throw SqlException.$(latest.getPosition(), "TIMESTAMP column is required but not provided");
        }
    }

    /**
     * Rejects a HORIZON JOIN input the join consumes the designated timestamp of when its factory designates none, an
     * input that does not deliver ascending designated timestamp order, and a slave whose rows the join cannot match
     * through time-frame cursors.
     */
    private void validateHorizonInputs(HorizonJoinPlan horizon) throws SqlException {
        final LogicalPlan master = horizon.getMaster();
        validateConsumedTimestamp(master);
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final HorizonJoinSlave slave = slaves.getQuick(i);
            validateConsumedTimestamp(slave.getInput());
            validateTimeSeriesOrders(master, slave.getInput(), slave.getPosition());
        }
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final HorizonJoinSlave slave = slaves.getQuick(i);
            if (!isKnownYes(PhysicalProperties.supportsHorizonSlaveTimeFrameCursor(slave.getInput()))) {
                final ScanPlan expiring = slave.isTableSource() ? LogicalPlans.expiringScan(slave.getInput()) : null;
                if (expiring != null) {
                    // A join that takes a per-row filter off its right-hand side accepts a value WHEN policy, so the
                    // cause it reports is a KEEP or window-function policy, which has no per-row filter to take.
                    throw SqlException.position(expiring.getPosition())
                            .put("right-hand side of HORIZON JOIN cannot be materialized view '").put(expiring.getTableToken().getTableName())
                            .put("' because its EXPIRE ROWS policy uses KEEP or a window function");
                }
                throw SqlException.$(slave.getPosition(), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
            }
        }
    }

    /**
     * Rejects a time series join slave that does not emit its rows in ascending designated timestamp order, else pins
     * the steps that order and the master's order the caller read relies on, see {@link OrderProof#pin}.
     */
    private void validateSlaveOrder(LogicalPlan slave, int position, OrderProof proof) throws SqlException {
        if (scanDirection(slave, proof) != PhysicalProperties.ScanDirection.FORWARD) {
            throw SqlException.$(position, "right side of time series join doesn't have ASC timestamp order");
        }
        proof.pin();
    }

    /**
     * Rejects a SPLICE step whose master or slave factory lacks random access, which the SPLICE join reads both back
     * by, and a SPLICE step under full-fat joins.
     */
    private void validateSplice(JoinPlan join, int inputIndex, JoinInput step) throws SqlException {
        if (!isKnownYes(PhysicalProperties.masterSupportsRandomAccess(join, inputIndex))) {
            throw SqlException.$(step.getPosition(), "left side of splice join doesn't support random access");
        }
        if (!isKnownYes(PhysicalProperties.supportsRandomAccess(step.getInput()))) {
            throw SqlException.$(step.getPosition(), "right side of splice join doesn't support random access");
        }
        if (isFullFatJoins) {
            throw SqlException.$(step.getPosition(), "splice join doesn't support full fat mode");
        }
    }

    /**
     * Rejects a time series join step whose master, the first {@code inputCount} ordered inputs of the join,
     * designates no timestamp, which binding defers for a master ordered by a key that is not a timestamp, or whose
     * master or slave does not emit its rows in ascending designated timestamp order.
     */
    private void validateTimeSeriesOrders(JoinPlan join, int inputCount, LogicalPlan slave, int position) throws SqlException {
        if (LogicalPlans.joinTimestampColumnId(join, inputCount) < 0) {
            throw SqlException.$(position, "left side of time series join has no timestamp");
        }
        if (PhysicalProperties.masterTimestampIndex(join, inputCount) == -1) {
            throw SqlException.$(position, "left side of time series join has no timestamp");
        }
        final OrderProof proof = this.proof.open();
        if (validatedDirection(PhysicalProperties.masterScanDirection(join, inputCount, proof)) != PhysicalProperties.ScanDirection.FORWARD) {
            throw SqlException.$(position, "left side of time series join doesn't have ASC timestamp order");
        }
        validateSlaveOrder(slave, position, proof);
    }

    /**
     * Rejects a time series join step whose master designates no timestamp, as for the join above, or whose master or
     * slave does not emit its rows in ascending designated timestamp order.
     */
    private void validateTimeSeriesOrders(LogicalPlan master, LogicalPlan slave, int position) throws SqlException {
        if (timestampIndex(master) < 0) {
            throw SqlException.$(position, "left side of time series join has no timestamp");
        }
        final OrderProof proof = this.proof.open();
        if (scanDirection(master, proof) != PhysicalProperties.ScanDirection.FORWARD) {
            throw SqlException.$(position, "left side of time series join doesn't have ASC timestamp order");
        }
        validateSlaveOrder(slave, position, proof);
    }

    /**
     * The window factory: the streaming one when every window function evaluates in one pass over rows its input
     * delivers in the window's order; else the light cached one when the configuration enables it and encoded sorts,
     * the input supports random access, every window that orders its own rows sorts by keys that encode and every
     * window result is fixed-width; else the cached one, which keeps copies of the input rows, or, where the window has
     * the light shape, the light cached one over a copy that gives the input random access under a column no copy
     * holds, see {@link #copyFallback}.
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
                return copyFallback(input, WindowPlan.Algorithm.CACHED, isLightShape ? WindowPlan.Algorithm.CACHED_LIGHT : null, "cache window");
            }
        }
        return WindowPlan.Algorithm.STREAMING;
    }

    /**
     * The first conjunct of {@code predicate}, the filter of the window join step, left to right, that equates two
     * SYMBOL columns with static symbol tables, one of the master, before the step's slave in its scope, and one of the
     * slave; null when none does. A column of the master of the window join and a slave column have the symbol table
     * of their source, see {@link #symbolKey}, and an aggregate of an earlier step the one its scope records.
     */
    private FunctionExpression windowJoinSymbolEquality(WindowJoinPlan windowJoin, WindowJoinStep step, BoundExpression predicate) {
        if (!(predicate instanceof FunctionExpression call)) {
            return null;
        }
        if (call.isAnd() && call.getArgumentCount() == 2) {
            final FunctionExpression left = windowJoinSymbolEquality(windowJoin, step, call.argumentAt(0));
            return left != null ? left : windowJoinSymbolEquality(windowJoin, step, call.argumentAt(1));
        }
        if (!call.isEquality() || !(call.argumentAt(0) instanceof ColumnExpression left) || !(call.argumentAt(1) instanceof ColumnExpression right)) {
            return null;
        }
        final OutputSchema scope = step.getScope();
        final int splitIndex = scope.getColumnCount() - step.getSlave().getOutput().getColumnCount();
        final int leftIndex = scope.getColumnIndexById(left.getColumnId());
        final int rightIndex = scope.getColumnIndexById(right.getColumnId());
        if (leftIndex < 0 || rightIndex < 0 || (leftIndex < splitIndex) == (rightIndex < splitIndex)
                || scope.getColumnType(leftIndex) != ColumnType.SYMBOL || scope.getColumnType(rightIndex) != ColumnType.SYMBOL) {
            return null;
        }
        final int masterId = leftIndex < splitIndex ? left.getColumnId() : right.getColumnId();
        final int slaveId = leftIndex < splitIndex ? right.getColumnId() : left.getColumnId();
        final LogicalPlan master = windowJoin.getMaster();
        final boolean isMasterStatic = master.getOutput().getColumnIndexById(masterId) >= 0
                ? symbolKey(master, masterId) != JoinInput.SymbolKey.NONE : scope.isSymbolTableStatic(Math.min(leftIndex, rightIndex));
        return isMasterStatic && symbolKey(step.getSlave(), slaveId) != JoinInput.SymbolKey.NONE ? call : null;
    }

    /**
     * The table scan the SAMPLE BY, which nothing fills, reads the first and last values of its buckets from the index
     * of: under a fused filter or pass-through projections, the scan of the index of a single SYMBOL key without a
     * residual, which the SAMPLE BY keys by that symbol or by none; null when the SAMPLE BY reads no such scan.
     */
    static ScanPlan firstLastIndexScan(SampleByPlan sample, LogicalPlan base) {
        while (base instanceof ProjectPlan project && PlanToFactoryRules.isPassThroughProjection(project)) {
            base = project.getChild();
        }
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
     * True when the factory of the plan applies the LIMIT over it: the access path of the table scan the plan
     * filters, under any projections, reads only the rows the LIMIT keeps.
     */
    static boolean isInputLimit(LogicalPlan plan) {
        return PlanToFactoryRules.hasNativeFilterInput(plan) && PhysicalProperties.implementsLimit(plan) == PhysicalProperties.Capability.YES;
    }

    /**
     * True when the SAMPLE BY interpolates its empty buckets: FILL(LINEAR).
     */
    static boolean isLinearFill(SampleByPlan sample) {
        final ObjList<FillMode> fill = sample.getFillModes();
        return fill.size() == 1 && fill.getQuick(0) == FillMode.LINEAR;
    }

    /**
     * True when the INNER hash join step at {@code inputIndex} hashes its master and streams its slave, see
     * {@link BuildSide#MASTER}, as no other hash join carries the slave: the slave has a column no copy holds, see
     * {@link PlanToFactoryRules#copyRejectedColumn}, and finds no random access, see {@link #isRandomAccessible},
     * while its master does, see {@link #isMasterRandomAccessible}.
     */
    static boolean isMasterBuildForced(JoinPlan join, int inputIndex, JoinInput step) {
        final LogicalPlan slave = step.getInput();
        return step.getJoinType() == JoinKind.INNER && PlanToFactoryRules.copyRejectedColumn(slave) >= 0
                && !isRandomAccessible(slave) && isMasterRandomAccessible(join, inputIndex);
    }

    /**
     * True when a join step at {@code inputIndex} that reads its master, the first {@code inputIndex} ordered inputs,
     * by row id finds random access: the master has it, or, for the first step, a copy gives it to the first input,
     * see {@link #copyStepInputs}.
     */
    static boolean isMasterRandomAccessible(JoinPlan join, int inputIndex) {
        return PhysicalProperties.masterSupportsRandomAccess(join, inputIndex) == PhysicalProperties.Capability.YES
                || inputIndex == 1 && isRandomAccessCopyable(join.getOrderedInputs().getQuick(0).getInput());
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
     * True when the window join step runs in parallel once it reads the master's page frames: its aggregate functions
     * support parallelism and its slave serves concurrent time frames.
     */
    static boolean isParallelWindowJoinStep(WindowJoinStep step) {
        return !hasNoParallelism(step.getAggregates()) && isKnownYes(PhysicalProperties.supportsConcurrentTimeFrameCursor(step.getSlave()));
    }

    /**
     * True when a consumer that reads the rows of the plan by row id finds random access: the plan has it, or a copy
     * gives it, see {@link #isRandomAccessCopyable}.
     */
    static boolean isRandomAccessible(LogicalPlan plan) {
        return PhysicalProperties.supportsRandomAccess(plan) == PhysicalProperties.Capability.YES || isRandomAccessCopyable(plan);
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
                    && (algorithm == FilterPlan.Algorithm.PARALLEL || isGateStolen && algorithm == FilterPlan.Algorithm.GATE);
        } else {
            final ScanPlan scan = (ScanPlan) filter.getChild();
            final FilterPlan.Algorithm algorithm = scan.getResidualAlgorithm();
            final boolean isLimited = PhysicalProperties.implementsLimit(filter) == PhysicalProperties.Capability.YES;
            final boolean isCovering = scan.getIndexRead() == ScanPlan.IndexRead.COVERING;
            final boolean isParallel = algorithm == FilterPlan.Algorithm.PARALLEL;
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
        return (spec.getOrderByColumnIds().size() == 0 || spec.isOrderDelivered()) && (function.getFunctionFlags() & BoundExpression.MULTI_PASS) == 0;
    }

    /**
     * Whether the generator maps the master's value of the single key the ASOF join step looks up onto the symbol table
     * of the slave, as {@link JoinKey.Mapping#isSlaveSymbolKey} records it for the step's key.
     */
    static boolean isSymbolKeyMapped(JoinInput step) {
        return JoinKey.lookupKeyCount(step.getKeys()) == 1 && step.getKeys().getQuick(0).getMapping().isSlaveSymbolKey();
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
     * How the generator applies the filter over the rows the join step joins, see {@link JoinInput#getFilterAlgorithm}:
     * on one thread, after folding a constant as {@link PlanToFactoryRules#isPostJoinFilterFolded} decides, or gating a
     * runtime constant; null when the step has no such filter.
     */
    static FilterPlan.Algorithm joinFilterAlgorithm(JoinInput step) {
        final BoundExpression postJoinFilter = step.getPostJoinFilter();
        final BoundExpression onResidual = PlanToFactoryRules.isOnResidualFiltered(step) ? step.getOnResidual() : null;
        if (onResidual != null && postJoinFilter != null) {
            return isRuntimeConstant(BoundExpressionRewriter.conjunctionFlags(onResidual, postJoinFilter)) ? FilterPlan.Algorithm.GATE : FilterPlan.Algorithm.SERIAL;
        }
        final BoundExpression filter = onResidual != null ? onResidual : postJoinFilter;
        if (filter == null) {
            return null;
        }
        final FilterPlan.Algorithm folded = foldedAlgorithm(filter, PlanToFactoryRules.isPostJoinFilterFolded(step, filter));
        return folded != null ? folded : FilterPlan.Algorithm.SERIAL;
    }

    /**
     * Keeps a choice to hash {@code built}, bounded by {@code builtRows} rows, and probe it with {@code probe}, which the
     * choice takes to hold {@code probeRows} rows: the row count of the table {@code probeScan} reads, capped by the
     * LIMITs of constant bounds along the way, see {@link PhysicalProperties#rowBoundLimit}, and 0 when no table gives
     * them, {@code probeScan} null. The choice holds while the hashed input holds at most twice the rows of the other
     * one. The scan whose table bounds the hashed input, see {@link PhysicalProperties#rowBoundScan}, and
     * {@code probeScan} keep the row counts that guarantee it: the probed one at least half its rows and at least the
     * square root of half the product of the two, and the hashed one at most twice that, so it may grow to at least the
     * rows of the probed one. A cursor open past them compiles the statement again, and a compile at the same row
     * counts keeps them. Inputs whose rows one table gives record none when the LIMITs of the hashed one allow no more
     * rows than those of the other, as its row bound then never exceeds the other's. A fused GROUP BY over a hash join
     * keeps its choice this way, as its choice shapes the factory; a light hash join makes its choice again at each
     * cursor open, see {@link BuildSideRule}.
     */
    static void keepBuildSide(LogicalPlan built, long builtRows, LogicalPlan probe, @Nullable ScanPlan probeScan, long probeRows) {
        final ScanPlan builtScan = PhysicalProperties.rowBoundScan(built);
        final long builtLimit = PhysicalProperties.rowBoundLimit(built);
        if (builtScan != null && probeScan != null && builtScan.getTableToken().equals(probeScan.getTableToken())
                && builtLimit <= PhysicalProperties.rowBoundLimit(probe)) {
            return;
        }
        final long minProbeRows = Math.max((long) Math.ceil(Math.sqrt((double) builtRows * probeRows / 2)), (probeRows + 1) / 2);
        final long maxBuiltRows = 2 * minProbeRows;
        if (builtScan != null && builtLimit > maxBuiltRows) {
            builtScan.keepRowCountWithin(0, maxBuiltRows);
        }
        if (probeScan != null) {
            probeScan.keepRowCountWithin(minProbeRows, Long.MAX_VALUE);
        }
    }

    /**
     * The index of the key an ASOF, LT or HORIZON JOIN looks up instead of the key at {@code keyIndex}, whose index it
     * records as the key's {@link JoinKey#getLookupKeyIndex}, or -1 when it looks that key up: the first earlier key it
     * looks up on the same slave column, when the join keys compare the master columns of the two keys as {@code =}
     * does, see {@link LogicalPlans#isKeyMatchType}. A slave row equals both master columns only when they hold the
     * same value, so the join looks up one key per slave column and answers a master row whose columns differ with no
     * slave row, as the keys it no longer looks up would. {@code master} is the output the master columns of the keys come from; the earlier keys
     * hold their decision.
     */
    static int lookupKeyIndex(ObjList<JoinKey> keys, int keyIndex, OutputSchema master) {
        final JoinKey key = keys.getQuick(keyIndex);
        final int masterType = master.getColumnType(master.getColumnIndexById(key.getMasterColumnId()));
        for (int i = 0; i < keyIndex; i++) {
            final JoinKey lookup = keys.getQuick(i);
            if (lookup.getLookupKeyIndex() == -1 && lookup.getSlaveColumnId() == key.getSlaveColumnId()
                    && LogicalPlans.isKeyMatchType(master.getColumnType(master.getColumnIndexById(lookup.getMasterColumnId())), masterType)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * How a keyed ASOF join step with the {@code hints}, which navigates the time frames of its slave, finds the slave
     * row of each master row, given what the slave exposes of its single symbol key, see {@link #singleSymbolKey}: the
     * dense scan the {@code asof_dense} hint asks for, of the single symbol key when the step joins on one; over a
     * single symbol key, the index scan the {@code asof_index} hint asks for when the slave's key column has an index,
     * else the memoized scan the {@code asof_memoized} hints ask for; the fast scan otherwise.
     */
    static JoinInput.TimeFrameScan timeFrameScan(int hints, JoinInput.SymbolKey key) {
        if ((hints & JoinInput.HINT_ASOF_DENSE) != 0) {
            return key == JoinInput.SymbolKey.NONE ? JoinInput.TimeFrameScan.DENSE : JoinInput.TimeFrameScan.DENSE_SINGLE_SYMBOL;
        }
        if (key == JoinInput.SymbolKey.NONE) {
            return JoinInput.TimeFrameScan.FAST;
        }
        if ((hints & JoinInput.HINT_ASOF_INDEX) != 0 && key == JoinInput.SymbolKey.INDEXED_STATIC) {
            return JoinInput.TimeFrameScan.INDEXED;
        }
        if ((hints & JoinInput.HINT_ASOF_MEMOIZED_DRIVEBY) != 0) {
            return JoinInput.TimeFrameScan.MEMOIZED_DRIVEBY;
        }
        return (hints & JoinInput.HINT_ASOF_MEMOIZED) != 0 ? JoinInput.TimeFrameScan.MEMOIZED : JoinInput.TimeFrameScan.FAST;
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

    private static void countSharedConsumer(@Nullable AggregatePlan aggregate) {
        if (aggregate != null) {
            aggregate.setSharedConsumerCount(aggregate.getSharedConsumerCount() + 1);
        }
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
                planJoin(join);
                if (isTimestampRequired || join.hasExplicitTimestamp()) {
                    final OrderProof proof = this.proof.open();
                    PhysicalProperties.scanDirection(join, proof);
                    proof.pin();
                }
            }
            case WindowJoinPlan windowJoin -> planWindowJoin(windowJoin);
            case HorizonJoinPlan horizon -> planHorizon(horizon);
            case AggregatePlan aggregate -> planAggregate(aggregate);
            case DomainReadPlan read -> planDomainRead(read);
            case SourceReadPlan read -> planSourceRead(read);
            case SampleByPlan sample -> planSampleBy(sample);
            case FillPlan fill -> planFill(fill);
            case LatestByPlan latest -> planLatestBy(latest);
            default -> {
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
     * {@link PhysicalProperties#timestampSource}. A sort designates its own key, so it requires nothing of its input.
     */
    boolean requiresInputTimestamp(LogicalPlan plan, int inputIndex, boolean isTimestampRequired) {
        return LogicalPlans.consumesInputTimestamp(plan, inputIndex)
                || isTimestampRequired && PhysicalProperties.timestampSource(plan) == inputIndex;
    }

    void setFullFatJoins(boolean isFullFatJoins) {
        this.isFullFatJoins = isFullFatJoins;
    }

    /**
     * Lets the smaller input drive every light INNER hash join that no decision pinned since {@link #planOperators}
     * planned it, recording the input {@link #planBuildSide} decides it hashes; a decision that acted on an order the
     * step's master gave pinned it to {@link BuildSide#FIXED_MASTER}, see {@link OrderProof#pin}.
     */
    void settleMasterSides() {
        for (int i = 0, n = undecidedSteps.size(); i < n; i++) {
            final JoinInput step = undecidedSteps.getQuick(i);
            if (!step.isAlgorithmDecided()) {
                planBuildSide(undecidedJoins.getQuick(i), undecidedInputIndexes.getQuick(i), step);
            }
        }
        undecidedInputIndexes.clear();
        undecidedJoins.clear();
        undecidedSteps.clear();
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
