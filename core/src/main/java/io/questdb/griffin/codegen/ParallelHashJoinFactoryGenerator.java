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

package io.questdb.griffin.codegen;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.HashJoinGroupByKeys;
import io.questdb.griffin.HashJoinKeyLayout;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinSpec;
import io.questdb.griffin.engine.table.HashJoinInput;
import io.questdb.griffin.engine.table.HashJoinStageSpec;
import io.questdb.griffin.optimiser.HashJoinAggregationPlanning;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.HashJoinAggregation;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.MatchFilterScope;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Runs the leading INNER and LEFT equi-joins of a join over page frame inputs as one {@link AsyncHashJoinRecordCursorFactory}:
 * the first join, whose left input the operator streams, and every later join whose keys read the left input's columns
 * alone, a star join, as a stage of its own. The generator decides it from the plan that operator planning settled,
 * before it builds the inputs, since the operator steals the parallel filters of its inputs: each input is a table
 * scan, possibly under a filter the operator steals and under column projections, see {@link #frameSource}, which it
 * reads as {@link HashJoinAggregationPlanning#inputRead} says, as the GROUP BY fused into a hash join does. An input
 * that reads its table through a symbol index, covering or not, keeps the serial join, see {@link #isTableFrameSource}.
 * <p>
 * The operator keeps the order and the designated timestamp of the serial joins it replaces, and answers the questions
 * about its order as the plan derives the answers for them, see
 * {@link PhysicalProperties#masterFollowsOrderAdvice(JoinPlan, int, boolean)}. An INNER first join whose planner left
 * the input it hashes to its inputs' sizes or row counts picks it as the serial join does, and may then hash its left
 * input, see {@link AsyncHashJoinSpec#setBuildSide}. An INNER first join that may hash its right input on trial and its
 * left one instead, see {@link JoinInput#isTrialBuildPossible}, keeps the serial plan, and so do the joins after it: only
 * the serial join makes that switch.
 * <p>
 * Each join runs its filters on the workers, for each pair: a LEFT join's ON residual, whose leading conjuncts that
 * read the join's right input alone may filter that input's rows instead, an INNER join's conjuncts that the serial
 * light hash join checks per row of the input it streams, see {@link JoinInput#getSlaveFilter}, and the filter over
 * the rows the join joins when it runs per row and in parallel. A join whose filter over its joined rows does not is
 * the operator's last, and that filter runs over the operator's rows as the serial plan runs it.
 */
final class ParallelHashJoinFactoryGenerator {
    private static final PlanVisitor PAGE_FRAME_SCANS = plan -> plan instanceof ScanPlan scan
            && scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final BytecodeAssembler asm;
    private final SqlCodeGenerator codeGenerator;
    private final CairoConfiguration configuration;
    private final FilterFactoryGenerator filterGenerator;
    private final FunctionInstantiator instantiator;
    private final JoinFactoryGenerator joinGenerator;
    private final PageFrameReduceTaskFactory reduceTaskFactory;
    private final BoundExpressionRewriter rewriter;

    ParallelHashJoinFactoryGenerator(
            CairoConfiguration configuration,
            SqlCodeGenerator codeGenerator,
            JoinFactoryGenerator joinGenerator,
            FilterFactoryGenerator filterGenerator,
            FunctionInstantiator instantiator,
            BoundExpressionRewriter rewriter,
            BytecodeAssembler asm,
            PageFrameReduceTaskFactory reduceTaskFactory
    ) {
        this.configuration = configuration;
        this.codeGenerator = codeGenerator;
        this.joinGenerator = joinGenerator;
        this.filterGenerator = filterGenerator;
        this.instantiator = instantiator;
        this.rewriter = rewriter;
        this.asm = asm;
        this.reduceTaskFactory = reduceTaskFactory;
    }

    /**
     * Builds the parallel hash join of the first join's left input and the steps from 1 the first {@link #plan} of the
     * join accepted, and applies the filter over the rows of its last step that it did not absorb, as the serial plan
     * applies it. The frame holds what the generator placed from {@code placementLo} on. Returns the operator, which
     * the caller joins the later steps to, as the serial plan joins them to the joins before them.
     */
    RecordCursorFactory generate(
            GenerationFrame frame,
            JoinPlan join,
            Plan plan,
            int placementLo,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput first = ordered.getQuick(0);
        final int workerCount = ParallelWorkers.count(executionContext);
        final int stepCount = plan.getStepCount();
        AsyncHashJoinSpec spec = null;
        HashJoinInput leftInput = null;
        JoinRecordMetadata joinMetadata = null;
        HashJoinStageSpec stage = null;
        RecordCursorFactory factory;
        try {
            leftInput = generateInput(frame, plan.getLeftSource(), plan.getLeftFrameColumns(), workerCount, executionContext);
            RecordMetadata masterMetadata = inputMetadata(first.getInput(), plan.getLeftSource(), leftInput);
            CharSequence masterAlias = first.getBindingAlias();
            for (int i = 1; i <= stepCount; i++) {
                final StepPlan stepPlan = plan.getStep(i);
                final JoinInput step = ordered.getQuick(i);
                HashJoinInput buildInput = generateInput(frame, stepPlan.source, stepPlan.frameColumns, workerCount, executionContext);
                try {
                    final RecordMetadata slaveMetadata = inputMetadata(step.getInput(), stepPlan.source, buildInput);
                    final int timestampIndex = PlanToFactoryRules.isMasterTimestampKept(join, i) ? masterMetadata.getTimestampIndex() : -1;
                    joinMetadata = joinGenerator.createJoinMetadata(masterAlias, masterMetadata, step.getBindingAlias(), slaveMetadata, timestampIndex);
                    if (joinMetadata.getColumnCount() != step.getOutput().getColumnCount()) {
                        throw new IllegalStateException("parallel hash join metadata differs from the joined output");
                    }
                } catch (Throwable th) {
                    Misc.free(buildInput, th);
                    throw th;
                }
                // The stage takes the build input; the metadata stays with this frame until the spec adopts it.
                final HashJoinInput buildInputToTransfer = buildInput;
                buildInput = null;
                stage = generateStage(join, i, stepPlan, spec != null ? spec.getLeftInput() : leftInput, buildInputToTransfer, masterMetadata,
                        joinMetadata, spec != null, workerCount, executionContext);
                final HashJoinStageSpec stageToTransfer = stage;
                stage = null;
                final JoinRecordMetadata joinMetadataToTransfer = joinMetadata;
                joinMetadata = null;
                if (spec == null) {
                    final HashJoinInput leftInputToTransfer = leftInput;
                    leftInput = null;
                    spec = newSpec(join, stepCount, plan.isLastFilterExcluded(), leftInputToTransfer, stageToTransfer, joinMetadataToTransfer);
                    if (stepPlan.swapKeys != null) {
                        spec.setBuildSide(step.getBuildSide(), step.getBuildSideRule());
                    }
                } else {
                    spec.addStage(stageToTransfer, joinMetadataToTransfer);
                }
                masterMetadata = joinMetadataToTransfer;
                masterAlias = null;
            }
            final AsyncHashJoinSpec specToTransfer = spec;
            spec = null;
            factory = newFactory(specToTransfer, workerCount, executionContext);
        } catch (Throwable th) {
            Misc.free(stage, th);
            Misc.free(joinMetadata, th);
            Misc.free(leftInput, th);
            Misc.free(spec, th);
            throw th;
        }
        final JoinInput last = ordered.getQuick(stepCount);
        if (plan.isLastFilterExcluded()) {
            factory = filterGenerator.generatePostJoin(frame, last, last.getJoinedRowFilter(), factory, placementLo, executionContext);
        }
        return factory;
    }

    /**
     * Decides which of the steps of the join, from the first, one parallel hash join runs, from the plan alone, and
     * returns them, or null when the join keeps its serial plan. Reads the tables the inputs scan for Parquet
     * partitions, see {@link #isParquetPayloadRead}.
     */
    @Nullable Plan plan(GenerationFrame frame, JoinPlan join, SqlExecutionContext executionContext) throws SqlException {
        if (!executionContext.isParallelHashJoinEnabled()
                || ParallelWorkers.count(executionContext) < 1
                // the LIMIT reads the last rows of the join's master through the serial join, see MasterSuffixRows
                || frame.masterSuffixJoin == join) {
            return null;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int inputCount = ordered.size();
        if (inputCount < 2) {
            return null;
        }
        final JoinInput first = ordered.getQuick(0);
        final IntList leftFrameColumns = new IntList();
        final LogicalPlan leftSource = frameSource(first.getInput(), leftFrameColumns);
        // UPDATE reads the rows it updates by row id, which the operator does not serve.
        if (first.isDependent() || leftSource == null || LogicalPlans.hasUpdateScan(first.getInput())) {
            return null;
        }
        final Plan plan = new Plan(leftSource, leftFrameColumns);
        for (int i = 1; i < inputCount && i <= AsyncHashJoinSpec.MAX_STAGE_COUNT; i++) {
            // An OUTER CROSS step gates the master of the step before it, which the operator holds.
            if (i + 1 < inputCount && ordered.getQuick(i + 1).getJoinType() == JoinKind.OUTER_CROSS) {
                break;
            }
            final StepPlan stepPlan = planStep(join, i, plan, executionContext);
            if (stepPlan == null) {
                break;
            }
            plan.addStep(stepPlan);
            if (stepPlan.joinedRowFilter != null && !stepPlan.isJoinedRowFilterAbsorbed) {
                // the filter runs over the operator's rows, so no later step can join them in it
                break;
            }
        }
        return plan.getStepCount() > 0 ? plan : null;
    }

    private static void collectConjuncts(BoundExpression expression, ObjList<BoundExpression> conjuncts) {
        if (expression instanceof FunctionExpression call && call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectConjuncts(call.argumentAt(i), conjuncts);
            }
        } else {
            conjuncts.add(expression);
        }
    }

    /**
     * The frame source of a join input, past its column projections and the sorts its input delivers the order of, or
     * null when the operator cannot read its page frames, see {@link #inputRead}. Every projection must pass a column of
     * its input through, of the same type, and no plan on the way may copy its rows. Leaves in {@code frameColumns}, for
     * each column of the input's output, the column of the frame source's output, see
     * {@link HashJoinAggregation#frameOutput}, that holds it.
     */
    private static @Nullable LogicalPlan frameSource(LogicalPlan input, IntList frameColumns) {
        frameColumns.clear();
        final OutputSchema output = input.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            frameColumns.add(output.getColumnId(i));
        }
        LogicalPlan plan = input;
        while (true) {
            if (plan.getOutputCopy() != null) {
                return null;
            }
            if (inputRead(plan) != null) {
                break;
            }
            if (plan instanceof SortPlan sort && sort.getAlgorithm() == SortPlan.Algorithm.INPUT_ORDER) {
                // the generator builds no sort, and the input's scan runs in the sort's order
                plan = sort.getChild();
                continue;
            }
            if (!(plan instanceof ProjectPlan project)) {
                break;
            }
            final OutputSchema projected = project.getOutput();
            final OutputSchema childOutput = project.getChild().getOutput();
            final ObjList<BoundExpression> expressions = project.getExpressions();
            for (int i = 0, n = frameColumns.size(); i < n; i++) {
                final int index = projected.getColumnIndexById(frameColumns.getQuick(i));
                if (index < 0 || !(expressions.getQuick(index) instanceof ColumnExpression column)) {
                    return null;
                }
                final int childIndex = childOutput.getColumnIndexById(column.getColumnId());
                if (childIndex < 0 || childOutput.getColumnType(childIndex) != projected.getColumnType(index)) {
                    return null;
                }
                frameColumns.setQuick(i, column.getColumnId());
            }
            plan = project.getChild();
        }
        if (inputRead(plan) == null) {
            return null;
        }
        final OutputSchema frameOutput = HashJoinAggregation.frameOutput(plan);
        for (int i = 0, n = frameColumns.size(); i < n; i++) {
            final int index = frameOutput.getColumnIndexById(frameColumns.getQuick(i));
            if (index < 0) {
                return null;
            }
            frameColumns.setQuick(i, index);
        }
        return plan;
    }

    /**
     * How the operator reads the page frames of a frame source, see {@link HashJoinAggregationPlanning#inputRead}: those
     * of a table scan, possibly under a filter it steals, or those of any other plan whose factory serves the page frames
     * of its tables, see {@link #isTableFrameSource}, such as {@code read_parquet()}, possibly under a parallel filter it
     * steals; null when it can read neither, as for a source that reads a table through a symbol index, covering or not. A
     * frame source without a copy of its rows serves its page frames in the order its record cursor returns their rows.
     */
    private static HashJoinAggregation.@Nullable InputRead inputRead(LogicalPlan source) {
        if (source.getOutputCopy() != null) {
            return null;
        }
        final HashJoinAggregation.InputRead read = HashJoinAggregationPlanning.inputRead(source);
        if (read != null) {
            return read;
        }
        final ScanPlan frameScan = HashJoinAggregationPlanning.frameScan(source);
        if (frameScan != null) {
            return isLimitedFilterStolen(source, frameScan) ? HashJoinAggregation.InputRead.STOLEN_FILTER : null;
        }
        if (isTableFrameSource(source)) {
            return HashJoinAggregation.InputRead.PAGE_FRAMES;
        }
        if (source instanceof FilterPlan filter && !PlanToFactoryRules.isFusedFilter(filter)) {
            final LogicalPlan child = filter.getChild();
            // The filter may stop at the rows a LIMIT over the join needs; the operator takes that LIMIT itself, see
            // AsyncHashJoinRecordCursorFactory.setLimitRows().
            return PlanToFactoryRules.stolenFilter(filter) == filter
                    && child.getOutputCopy() == null
                    && isTableFrameSource(child)
                    && filter.getAlgorithm() != null && filter.getAlgorithm().isParallel()
                    && HashJoinAggregationPlanning.isParallelStable(filter.getPredicate())
                    ? HashJoinAggregation.InputRead.STOLEN_FILTER : null;
        }
        return null;
    }

    /**
     * True when the operator steals the parallel filter fused into the page frame scan of a frame source whose consumers
     * read at most the rows of a LIMIT, see {@link ScanPlan#getLimitLo}, as a LIMIT over a LEFT join reads the join's
     * master: such a filter would stop at those rows, where {@link HashJoinAggregationPlanning#inputRead} reads no
     * limited scan. The LIMIT stays over the operator, which takes it at each execution, see
     * {@code AsyncHashJoinRecordCursorFactory.setLimitRows()}, so the operator reads the frames and filters them as it
     * does under no LIMIT. A scan whose filter reads the last rows a LIMIT keeps, from the table's end, as under a LIMIT
     * that may be negative or one that reads the last rows of the join, see {@link ScanPlan#isMasterSuffixRead}, keeps
     * the serial join, which reads those rows alone.
     */
    private static boolean isLimitedFilterStolen(LogicalPlan source, ScanPlan scan) {
        final BoundExpression limitLo = scan.getLimitLo();
        if (!(source instanceof FilterPlan filter) || !PlanToFactoryRules.isFusedFilter(filter)
                || scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES || scan.isMasterSuffixRead()
                || limitLo == null && scan.getLimitHi() == null
                || limitLo != null && LogicalPlans.mayBeNegativeLimit(limitLo)) {
            return false;
        }
        final BoundExpression residual = scan.getResidual();
        final FilterPlan.Algorithm algorithm = scan.getResidualAlgorithm();
        return residual != null && algorithm != null && algorithm.isParallel() && algorithm.isFiltering()
                && HashJoinAggregationPlanning.isParallelStable(residual);
    }

    /**
     * True when the factory of the plan serves page frames, and every scan under it reads the frames of its table. The
     * frames of a covering index scan name rows of a posting index: their consumer decodes them, through an index reader
     * that it freezes first, so that no commit remaps it under the workers. The operator does neither: over such frames,
     * it would return NULL for the covered columns, or crash. Asks for the frames first, so that the walk visits only the
     * plans that pass frames on, rather than every join under a join.
     */
    private static boolean isTableFrameSource(LogicalPlan plan) {
        return PhysicalProperties.supportsPageFrameCursor(plan) == PhysicalProperties.Capability.YES && plan.walkTopDown(PAGE_FRAME_SCANS);
    }

    /**
     * The table scan the frame source reads, under the plans over it that read one input each and the WINDOW JOINs
     * that serve the page frames of their master, or null for a source that reads no table, such as a function source.
     */
    private static @Nullable ScanPlan tableScan(LogicalPlan source) {
        final ScanPlan scan = HashJoinAggregationPlanning.frameScan(source);
        if (scan != null) {
            return scan;
        }
        LogicalPlan plan = source;
        while (plan.inputCount() == 1 || plan instanceof WindowJoinPlan) {
            plan = plan instanceof WindowJoinPlan windowJoin ? windowJoin.getMaster() : plan.inputAt(0);
            if (plan instanceof ScanPlan tableScan) {
                return tableScan;
            }
        }
        return null;
    }

    private static IntList identityColumns(int columnCount) {
        final IntList columns = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columns.add(i);
        }
        return columns;
    }

    /**
     * The metadata of a join input as the serial plan compiles it, from the frame source the operator reads in its
     * place: the frame source's own, or, for an input over the frame source, the frame source's columns the input
     * passes through, under its names, designating the timestamp the plan derives for the input.
     */
    private static RecordMetadata inputMetadata(LogicalPlan input, LogicalPlan source, HashJoinInput frameInput) {
        final RecordMetadata frameMetadata = frameInput.getMetadata();
        if (input == source) {
            return frameMetadata;
        }
        final OutputSchema output = input.getOutput();
        final IntList columnMap = frameInput.getColumnMap();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            metadata.add(TableColumnMetadata.copyOf(frameMetadata, columnMap.getQuick(i), SqlUtil.toColumnName(output.getColumnName(i))));
        }
        metadata.setTimestampIndex(PhysicalProperties.timestampIndex(input));
        return metadata;
    }

    private static boolean readsOnly(BoundExpression expression, OutputSchema schema) {
        return expression.walk(node -> node instanceof ColumnExpression column && schema.getColumnIndexById(column.getColumnId()) < 0
                ? TreeWalk.STOP : TreeWalk.CONTINUE);
    }

    /**
     * True when the frame source reads the page frames of a live view, whose dictionary may hold a text under two keys.
     */
    private static boolean isLiveView(LogicalPlan source) {
        final ScanPlan scan = tableScan(source);
        return scan != null && scan.getTableToken() != null && scan.getTableToken().isLiveView();
    }

    private RecordCursorFactory newFactory(AsyncHashJoinSpec spec, int workerCount, SqlExecutionContext executionContext) {
        try {
            return new AsyncHashJoinRecordCursorFactory(
                    executionContext.getCairoEngine(),
                    configuration,
                    executionContext.getMessageBus(),
                    spec,
                    reduceTaskFactory,
                    workerCount
            );
        } catch (Throwable th) {
            Misc.free(spec, th);
            throw th;
        }
    }

    /**
     * The spec of the operator over its first stage, which answers the questions about its order as the plan derives
     * the answers for the serial joins of the steps the operator runs, with the filter over the rows the last of them
     * joins unless the operator leaves that filter to a filter over it. Takes the left input, the stage and the
     * metadata, also on failure.
     */
    private AsyncHashJoinSpec newSpec(
            JoinPlan join,
            int stepCount,
            boolean isLastFilterExcluded,
            HashJoinInput leftInput,
            HashJoinStageSpec stage,
            RecordMetadata metadata
    ) {
        final int inputCount = stepCount + 1;
        final boolean isAdviceFollowed;
        final int scanDirection;
        try {
            isAdviceFollowed = PhysicalProperties.masterFollowsOrderAdvice(join, inputCount, isLastFilterExcluded) == PhysicalProperties.Capability.YES;
            scanDirection = PhysicalProperties.masterScanDirection(join, inputCount, isLastFilterExcluded).factoryDirection();
        } catch (Throwable th) {
            Misc.free(stage, th);
            final Throwable failure = Misc.freeIfCloseableBestEffort(null, metadata);
            if (failure != null && failure != th) {
                th.addSuppressed(failure);
            }
            Misc.free(leftInput, th);
            throw th;
        }
        return new AsyncHashJoinSpec(leftInput, stage, metadata, isAdviceFollowed, scanDirection);
    }

    /**
     * Builds the frame source of an input, read as {@link HashJoinAggregationPlanning#inputRead} says: whole, for its
     * page frames, or without the filter the operator steals from it, which it prepares to run on the workers. The
     * input takes the factory and the filter context.
     */
    private HashJoinInput generateInput(
            GenerationFrame frame,
            LogicalPlan source,
            IntList frameColumns,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final IntList columnMap = new IntList(frameColumns.size());
        columnMap.addAll(frameColumns);
        if (inputRead(source) == HashJoinAggregation.InputRead.STOLEN_FILTER) {
            final PreparedFilter prepared = frame.pushPreparedFilter();
            Throwable primary = null;
            try {
                final RecordCursorFactory leaf = codeGenerator.generateSource(frame, source, prepared, executionContext);
                final AsyncFilterContext filterContext;
                try {
                    filterGenerator.prepareParallel(frame, prepared, leaf, executionContext);
                    try (AsyncFilterResources resources = prepared.adopt()) {
                        filterContext = new AsyncFilterContext(configuration, resources, workerCount, 0, 0, 0);
                    }
                } catch (Throwable th) {
                    Misc.free(leaf, th);
                    throw th;
                }
                return new HashJoinInput(leaf, columnMap, filterContext);
            } catch (Throwable th) {
                primary = th;
                throw th;
            } finally {
                frame.popPreparedFilter(primary);
            }
        }
        final RecordCursorFactory factory = codeGenerator.generateSource(frame, source, null, executionContext);
        final AsyncFilterContext filterContext;
        try {
            filterContext = new AsyncFilterContext(configuration, new AsyncFilterResources(), workerCount, 0, 0, 0);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        return new HashJoinInput(factory, columnMap, filterContext);
    }

    /**
     * Builds the stage of the step at {@code position} over its build input, which it takes, also on failure, and the
     * joined rows' metadata, which it borrows: its keys, and the filters it runs, in the order the serial plan
     * instantiates them, so that a bind variable without a type takes the type the serial plan infers. The stage owns
     * what it takes; the caller hands it to the spec.
     */
    private HashJoinStageSpec generateStage(
            JoinPlan join,
            int position,
            StepPlan stepPlan,
            HashJoinInput leftInput,
            HashJoinInput buildInput,
            RecordMetadata masterMetadata,
            RecordMetadata joinMetadata,
            boolean isLaterStage,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final boolean isOuter = step.getJoinType() == JoinKind.LEFT_OUTER;
        final OutputSchema joinedOutput = step.getOutput();
        HashJoinInput buildInputOwned = buildInput;
        Function onFilter = null;
        ObjList<Function> workerOnFilters = null;
        HashJoinStageSpec.BuildOnFilter buildOnFilter = null;
        HashJoinStageSpec.RightRowFilter rightRowFilter = null;
        Function postFilter = null;
        ObjList<Function> workerPostFilters = null;
        HashJoinStageSpec stage = null;
        try {
            // The keys address the frame columns of the left input and of the build input, which the probe and the
            // build records read.
            final RecordMetadata leftFrameMetadata = leftInput.getMetadata();
            final RecordMetadata buildFrameMetadata = buildInput.getMetadata();
            final CharSequence leftAlias = join.getOrderedInputs().getQuick(0).getBindingAlias();
            final HashJoinKeyLayout keyLayout = new HashJoinKeyLayout(configuration, asm, stepPlan.keys, leftAlias, leftFrameMetadata,
                    identityColumns(leftFrameMetadata.getColumnCount()), step.getBindingAlias(), buildFrameMetadata,
                    identityColumns(buildFrameMetadata.getColumnCount()));
            final HashJoinKeyLayout swapKeyLayout = stepPlan.swapKeys != null
                    ? new HashJoinKeyLayout(configuration, asm, stepPlan.swapKeys, step.getBindingAlias(), buildFrameMetadata,
                    identityColumns(buildFrameMetadata.getColumnCount()), leftAlias, leftFrameMetadata,
                    identityColumns(leftFrameMetadata.getColumnCount()))
                    : null;
            // Swapped, a later stage reads its keys from the first stage's payload, which holds the left input's
            // columns as the joined rows lead with them.
            final HashJoinKeyLayout swapKeySourceLayout = stepPlan.stackSwapKeys != null
                    ? new HashJoinKeyLayout(configuration, asm, stepPlan.stackSwapKeys, null, masterMetadata,
                    identityColumns(masterMetadata.getColumnCount()), step.getBindingAlias(), buildFrameMetadata,
                    identityColumns(buildFrameMetadata.getColumnCount()))
                    : null;
            final String condition = joinGenerator.conditionText(step);
            final BoundExpression matchFilter = isOuter ? step.getMatchFilter() : null;
            if (matchFilter != null) {
                onFilter = instantiator.instantiate(matchFilter, joinedOutput, joinMetadata, executionContext);
                workerOnFilters = ParallelWorkers.cloneFunction(instantiator, matchFilter, joinedOutput, joinMetadata, onFilter, workerCount,
                        executionContext);
                buildOnFilter = generateBuildOnFilter(matchFilter, step, stepPlan, buildInput, joinedOutput, joinMetadata, workerCount,
                        executionContext);
            }
            final BoundExpression slaveFilter = isOuter ? null : step.getSlaveFilter();
            BoundExpression postExpression = stepPlan.isJoinedRowFilterAbsorbed ? stepPlan.joinedRowFilter : null;
            if (slaveFilter != null) {
                if (swapKeyLayout != null) {
                    assert stepPlan.pairFilter != null;
                    rightRowFilter = generateRightRowFilter(slaveFilter, stepPlan.pairFilter, joinedOutput, joinMetadata, workerCount, executionContext);
                } else {
                    // A stage that never swaps its inputs runs the conjuncts over each pair, ahead of the rest of the filter.
                    postExpression = postExpression != null
                            ? rewriter.combineConjunction(slaveFilter, postExpression, slaveFilter.getPosition())
                            : slaveFilter;
                }
            }
            IntHashSet postFilterColumns = null;
            if (postExpression != null) {
                postFilter = instantiator.instantiate(postExpression, joinedOutput, joinMetadata, executionContext);
                workerPostFilters = ParallelWorkers.cloneFunction(instantiator, postExpression, joinedOutput, joinMetadata, postFilter,
                        workerCount, executionContext);
                postFilterColumns = new IntHashSet();
                FilterFactoryGenerator.collectColumnIndexes(postExpression, joinedOutput, postFilterColumns);
            }
            IntHashSet onFilterColumns = null;
            if (matchFilter != null) {
                onFilterColumns = new IntHashSet();
                FilterFactoryGenerator.collectColumnIndexes(matchFilter, joinedOutput, onFilterColumns);
            }
            // The stage takes the build input, the ON residual and its worker copies on entry.
            final HashJoinInput buildInputToTransfer = buildInputOwned;
            buildInputOwned = null;
            final Function onFilterToTransfer = onFilter;
            onFilter = null;
            final ObjList<Function> workerOnFiltersToTransfer = workerOnFilters;
            workerOnFilters = null;
            if (!isLaterStage) {
                stage = new HashJoinStageSpec(buildInputToTransfer, keyLayout, swapKeyLayout, isOuter, condition, joinMetadata,
                        onFilterToTransfer, workerOnFiltersToTransfer);
            } else {
                stage = new HashJoinStageSpec(buildInputToTransfer, keyLayout, isOuter, condition, joinMetadata, onFilterToTransfer,
                        workerOnFiltersToTransfer, swapKeySourceLayout);
            }
            stage.setOnFilterColumns(onFilterColumns);
            stage.setMasterOnlyOnFilter(onFilterToTransfer != null && step.getMatchFilterScope() == MatchFilterScope.PER_MASTER_ROW);
            if (buildOnFilter != null) {
                stage.ofBuildOnFilter(buildOnFilter);
                buildOnFilter = null;
            }
            if (rightRowFilter != null) {
                stage.ofRightRowFilter(rightRowFilter);
                rightRowFilter = null;
            }
            if (postFilter != null) {
                stage.ofPostFilter(postFilter, workerPostFilters, postFilterColumns);
                postFilter = null;
                workerPostFilters = null;
            }
            return stage;
        } catch (Throwable th) {
            Misc.freeObjList(workerPostFilters, th);
            Misc.free(postFilter, th);
            Misc.free(rightRowFilter, th);
            Misc.free(buildOnFilter, th);
            Misc.freeObjList(workerOnFilters, th);
            Misc.free(onFilter, th);
            Misc.free(buildInputOwned, th);
            Misc.free(stage, th);
            throw th;
        }
    }

    /**
     * Compiles the leading conjuncts of a LEFT join's ON residual that read the join's right input alone against the
     * columns of that input's frame source, which the stage may run over its build's rows instead of over the pairs,
     * and the rest of the residual against the joined rows, with the workers' copies of both; see
     * {@link HashJoinStageSpec.BuildOnFilter}. Returns null when the residual leads with no such conjunct, or with
     * constants alone. Leading conjuncts that can cost far more on a build row than the hash insert they spare, see
     * {@link HashJoinAggregationPlanning#isExpensive}, run over the build's rows only for a build table no larger than
     * the probe table.
     */
    private @Nullable HashJoinStageSpec.BuildOnFilter generateBuildOnFilter(
            BoundExpression matchFilter,
            JoinInput step,
            StepPlan stepPlan,
            HashJoinInput buildInput,
            OutputSchema joinedOutput,
            RecordMetadata joinMetadata,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final OutputSchema slaveOutput = step.getInput().getOutput();
        final ObjList<BoundExpression> conjuncts = new ObjList<>();
        collectConjuncts(matchFilter, conjuncts);
        int pushedCount = 0;
        for (int n = conjuncts.size(); pushedCount < n; pushedCount++) {
            if (!readsOnly(conjuncts.getQuick(pushedCount), slaveOutput)) {
                break;
            }
        }
        if (pushedCount == 0) {
            return null;
        }
        BoundExpression pushed = conjuncts.getQuick(0);
        for (int i = 1; i < pushedCount; i++) {
            pushed = rewriter.combineConjunction(pushed, conjuncts.getQuick(i), conjuncts.getQuick(i).getPosition());
        }
        if ((pushed.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
            // Leading conjuncts that are TRUE constants drop no row; a FALSE one would have emptied the right input.
            return null;
        }
        // The conjuncts read the right input's columns, which its frame source holds under the ids it gives them.
        final OutputSchema frameOutput = HashJoinAggregation.frameOutput(stepPlan.source);
        if (step.getInput() instanceof ProjectPlan) {
            final IntIntHashMap frameIds = new IntIntHashMap();
            for (int i = 0, n = slaveOutput.getColumnCount(); i < n; i++) {
                frameIds.put(slaveOutput.getColumnId(i), frameOutput.getColumnId(stepPlan.frameColumns.getQuick(i)));
            }
            pushed = rewriter.copyRemappedColumns(pushed, frameIds);
        }
        final RecordMetadata buildFrameMetadata = buildInput.getMetadata();
        final boolean isSized = HashJoinAggregationPlanning.isExpensive(pushed);
        final Function filter = instantiator.instantiate(pushed, frameOutput, buildFrameMetadata, executionContext);
        final IntHashSet filterColumns = new IntHashSet();
        HashJoinStageSpec.BuildOnFilter buildOnFilter = null;
        try {
            FilterFactoryGenerator.collectColumnIndexes(pushed, frameOutput, filterColumns);
            buildOnFilter = new HashJoinStageSpec.BuildOnFilter(filter, isSized, filterColumns);
        } catch (Throwable th) {
            Misc.free(filter, th);
            throw th;
        }
        try {
            buildOnFilter.ofWorkerFilters(ParallelWorkers.cloneFunction(instantiator, pushed, frameOutput, buildFrameMetadata, filter,
                    workerCount, executionContext));
            if (pushedCount < conjuncts.size()) {
                BoundExpression remainder = conjuncts.getQuick(pushedCount);
                for (int i = pushedCount + 1, n = conjuncts.size(); i < n; i++) {
                    remainder = rewriter.combineConjunction(remainder, conjuncts.getQuick(i), conjuncts.getQuick(i).getPosition());
                }
                final Function remainderFilter = instantiator.instantiate(remainder, joinedOutput, joinMetadata, executionContext);
                buildOnFilter.ofRemainder(remainderFilter);
                buildOnFilter.ofWorkerRemainders(ParallelWorkers.cloneFunction(instantiator, remainder, joinedOutput, joinMetadata,
                        remainderFilter, workerCount, executionContext));
            }
            return buildOnFilter;
        } catch (Throwable th) {
            Misc.free(buildOnFilter, th);
            throw th;
        }
    }

    /**
     * Compiles the conjuncts the serial light hash join of an INNER first join checks per row of the input it streams,
     * see {@link JoinInput#getSlaveFilter}, in the two forms the stage runs them in, see
     * {@link HashJoinStageSpec.RightRowFilter}: the conjuncts that read the right input's key columns in place of the
     * left input's, and the conjuncts as written, see {@link #slaveFilterAsWritten}. Over a pair, whose keys hold equal
     * values, both forms hold the same value.
     */
    private HashJoinStageSpec.RightRowFilter generateRightRowFilter(
            BoundExpression slaveFilter,
            BoundExpression pairExpression,
            OutputSchema joinedOutput,
            RecordMetadata joinMetadata,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        Function filter = null;
        Function pairFilter = null;
        HashJoinStageSpec.RightRowFilter rightRowFilter = null;
        try {
            filter = instantiator.instantiate(slaveFilter, joinedOutput, joinMetadata, executionContext);
            pairFilter = instantiator.instantiate(pairExpression, joinedOutput, joinMetadata, executionContext);
            final IntHashSet filterColumns = new IntHashSet();
            FilterFactoryGenerator.collectColumnIndexes(slaveFilter, joinedOutput, filterColumns);
            final IntHashSet pairFilterColumns = new IntHashSet();
            FilterFactoryGenerator.collectColumnIndexes(pairExpression, joinedOutput, pairFilterColumns);
            rightRowFilter = new HashJoinStageSpec.RightRowFilter(filter, filterColumns, pairFilter, pairFilterColumns);
            filter = null;
            pairFilter = null;
            // The plan checked that the workers can run the conjuncts.
            assert rightRowFilter.supportsParallelism();
            rightRowFilter.ofWorkerFilters(ParallelWorkers.cloneFunction(instantiator, slaveFilter, joinedOutput, joinMetadata,
                    rightRowFilter.getFilter(), workerCount, executionContext));
            rightRowFilter.ofWorkerPairFilters(ParallelWorkers.cloneFunction(instantiator, pairExpression, joinedOutput, joinMetadata,
                    rightRowFilter.getPairFilter(), workerCount, executionContext));
            return rightRowFilter;
        } catch (Throwable th) {
            Misc.free(filter, th);
            Misc.free(pairFilter, th);
            Misc.free(rightRowFilter, th);
            throw th;
        }
    }

    /**
     * True when the frame source reads Parquet frames as the query compiles: a function source, such as
     * {@code read_parquet()}, or a scan of a table with Parquet partitions; an execution reads the table as it stands
     * then, which may differ.
     */
    private boolean isParquetSource(LogicalPlan source, SqlExecutionContext executionContext) {
        final ScanPlan scan = tableScan(source);
        if (scan == null) {
            return true;
        }
        final TableToken tableToken = scan.getTableToken();
        if (tableToken == null || tableToken.isLiveView()) {
            return false;
        }
        try (TableReader reader = executionContext.getReader(tableToken)) {
            return reader.hasParquetPartitions();
        }
    }

    /**
     * True when the probe tasks of the operator that would run the step at {@code position} would read a STRING,
     * VARCHAR, BINARY or ARRAY payload column of a build whose table holds Parquet partitions: a probe task reads a
     * stage's payload through its slot's reader, whose share of the Parquet decode cache such a payload outgrows. Such
     * a step keeps the serial plan. A probe task reads the columns the step's filters read; a column of a build is a
     * payload column: one of the step's right input, or of an earlier step's. A column of the left input is the probe
     * record's, but for a join whose first step may swap its inputs: an execution that swaps them hashes the left
     * input, whose columns its probe tasks then read from the first stage's payload, for the filters and, in a later
     * step, for the step's keys.
     */
    private boolean isParquetPayloadRead(
            JoinPlan join,
            int position,
            Plan plan,
            LogicalPlan source,
            boolean isSwapCandidate,
            @Nullable BoundExpression pairFilter,
            SqlExecutionContext executionContext
    ) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput step = ordered.getQuick(position);
        final OutputSchema joinedOutput = step.getOutput();
        final int leftColumnCount = ordered.getQuick(0).getInput().getOutput().getColumnCount();
        final int masterColumnCount = ordered.getQuick(position - 1).getOutput().getColumnCount();
        final IntHashSet columns = new IntHashSet();
        if (step.getMatchFilter() != null) {
            FilterFactoryGenerator.collectColumnIndexes(step.getMatchFilter(), joinedOutput, columns);
        }
        if (pairFilter != null) {
            // The swapped orientation runs the conjuncts over the rows of the right input that its probe frames
            // hold, and the other one runs them as written, over the left input's probe rows and the right input's
            // payload.
            final IntHashSet pairColumns = new IntHashSet();
            FilterFactoryGenerator.collectColumnIndexes(pairFilter, joinedOutput, pairColumns);
            for (int i = 0, n = pairColumns.size(); i < n; i++) {
                final int column = pairColumns.get(i);
                if (column >= masterColumnCount && ColumnType.isVarSize(joinedOutput.getColumnType(column)) && isParquetSource(source, executionContext)) {
                    return true;
                }
            }
        } else if (step.getSlaveFilter() != null) {
            FilterFactoryGenerator.collectColumnIndexes(step.getSlaveFilter(), joinedOutput, columns);
        }
        if (step.getJoinedRowFilter() != null) {
            FilterFactoryGenerator.collectColumnIndexes(step.getJoinedRowFilter(), joinedOutput, columns);
        }
        if (isSwapCandidate && position > 1) {
            final OutputSchema leftOutput = ordered.getQuick(0).getOutput();
            for (int k = 0, n = step.getKeys().size(); k < n; k++) {
                final int index = leftOutput.getColumnIndexById(step.getKeys().getQuick(k).getMasterColumnId());
                if (ColumnType.isVarSize(leftOutput.getColumnType(index))) {
                    if (isParquetSource(plan.getLeftSource(), executionContext)) {
                        return true;
                    }
                    break;
                }
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int column = columns.get(i);
            if (!ColumnType.isVarSize(joinedOutput.getColumnType(column))) {
                continue;
            }
            final LogicalPlan payloadSource;
            if (column >= masterColumnCount) {
                payloadSource = source;
            } else if (column < leftColumnCount) {
                if (!isSwapCandidate) {
                    continue;
                }
                payloadSource = plan.getLeftSource();
            } else {
                // a payload column of an earlier stage
                int stageEnd = leftColumnCount;
                LogicalPlan stageSource = null;
                for (int s = 1; s < position; s++) {
                    stageEnd += ordered.getQuick(s).getInput().getOutput().getColumnCount();
                    if (column < stageEnd) {
                        stageSource = plan.getStep(s).source;
                        break;
                    }
                }
                assert stageSource != null;
                payloadSource = stageSource;
            }
            if (isParquetSource(payloadSource, executionContext)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The plan of the step at {@code position}, or null when it keeps its serial plan, and so do the steps after it: an
     * INNER or LEFT light hash join of keys, NULL-extended by its keys, over an input the operator reads page frames of,
     * whose keys read the left input's columns alone, reconcile as the serial join reconciles them and translate
     * SYMBOL keys through static symbol tables, whose serial join does not switch the input it hashes, see
     * {@link JoinInput#isTrialBuildPossible}, and whose filters the workers can run.
     */
    private @Nullable StepPlan planStep(JoinPlan join, int position, Plan plan, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput step = ordered.getQuick(position);
        final JoinKind joinType = step.getJoinType();
        if ((joinType != JoinKind.INNER && joinType != JoinKind.LEFT_OUTER)
                || step.getAlgorithm() != JoinInput.Algorithm.LIGHT_HASH
                || !step.isKeyed()
                || step.isDependent()
                || step.getMasterCopy() != null
                || step.getKeyTableStep() != null
                || step.getNullKeyGate() != null
                || step.getNullKeyCheck() != null
                || step.getSlaveNullKeyCheck() != null
                || step.getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL
                || step.getDeferredNullKeyBatchRows() != 0
                || step.isTrialBuildPossible()
                || PlanToFactoryRules.isSlaveEmptied(step)
                || PlanToFactoryRules.isMasterEmptied(step)
                || LogicalPlans.hasUpdateScan(step.getInput())) {
            return null;
        }
        final BoundExpression onFilter = joinType == JoinKind.LEFT_OUTER ? step.getMatchFilter() : null;
        final BoundExpression slaveFilter = joinType == JoinKind.INNER ? step.getSlaveFilter() : null;
        if (onFilter != null && !HashJoinAggregationPlanning.isParallelStable(onFilter)
                || slaveFilter != null && !HashJoinAggregationPlanning.isParallelStable(slaveFilter)) {
            return null;
        }
        final IntList frameColumns = new IntList();
        final LogicalPlan source = frameSource(step.getInput(), frameColumns);
        if (source == null) {
            return null;
        }
        final LogicalPlan leftSource = plan.getLeftSource();
        final IntList leftFrameColumns = plan.getLeftFrameColumns();
        final OutputSchema leftOutput = ordered.getQuick(0).getOutput();
        final OutputSchema leftFrameOutput = HashJoinAggregation.frameOutput(leftSource);
        final OutputSchema slaveOutput = step.getInput().getOutput();
        final OutputSchema slaveFrameOutput = HashJoinAggregation.frameOutput(source);
        final boolean isFirst = position == 1;
        final boolean isSwapCandidate = isFirst
                ? joinType == JoinKind.INNER && (step.getBuildSideRule() != null || step.getBuildSide() != BuildSide.FIXED_MASTER && step.getBuildSide() != BuildSide.SLAVE)
                : plan.isSwapCandidate();
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        final HashJoinGroupByKeys swapKeys = isFirst && isSwapCandidate ? new HashJoinGroupByKeys() : null;
        final HashJoinGroupByKeys stackSwapKeys = !isFirst && isSwapCandidate ? new HashJoinGroupByKeys() : null;
        final ObjList<JoinKey> joinKeys = step.getKeys();
        for (int k = 0, n = joinKeys.size(); k < n; k++) {
            final JoinKey key = joinKeys.getQuick(k);
            if (key.getLookupKeyIndex() != -1) {
                return null;
            }
            // a star join: every key reads a column of the left input
            final int leftIndex = leftOutput.getColumnIndexById(key.getMasterColumnId());
            final int slaveIndex = slaveOutput.getColumnIndexById(key.getSlaveColumnId());
            if (leftIndex < 0 || slaveIndex < 0) {
                return null;
            }
            final int leftFrameIndex = leftFrameColumns.getQuick(leftIndex);
            final int slaveFrameIndex = frameColumns.getQuick(slaveIndex);
            final int leftType = leftFrameOutput.getColumnType(leftFrameIndex);
            final int slaveType = slaveFrameOutput.getColumnType(slaveFrameIndex);
            if (leftType != leftOutput.getColumnType(leftIndex) || slaveType != slaveOutput.getColumnType(slaveIndex)
                    || !keys.add(leftFrameIndex, leftType, slaveFrameIndex, slaveType)
                    || ColumnType.isSymbol(leftType) && !leftFrameOutput.isSymbolTableStatic(leftFrameIndex)
                    || ColumnType.isSymbol(slaveType) && !slaveFrameOutput.isSymbolTableStatic(slaveFrameIndex)) {
                return null;
            }
            if (swapKeys != null && !swapKeys.add(slaveFrameIndex, slaveType, leftFrameIndex, leftType)) {
                return null;
            }
            if (stackSwapKeys != null && !stackSwapKeys.add(leftIndex, leftType, slaveFrameIndex, slaveType)) {
                return null;
            }
        }
        // A SYMBOL key translates into the build's dictionary, which must hold each text once, as a table's does.
        if (keys.hasTranslatedSymbol() && isLiveView(source) || swapKeys != null && swapKeys.hasTranslatedSymbol() && isLiveView(leftSource)) {
            return null;
        }
        final BoundExpression joinedRowFilter = step.getJoinedRowFilter();
        final boolean isJoinedRowFilterAbsorbed = joinedRowFilter != null
                && step.getFilterAlgorithm() == FilterPlan.Algorithm.SERIAL
                && HashJoinAggregationPlanning.isParallelStable(joinedRowFilter);
        final BoundExpression pairFilter = slaveFilter != null && swapKeys != null ? slaveFilterAsWritten(step, slaveFilter, leftOutput) : null;
        if (isParquetPayloadRead(join, position, plan, source, isSwapCandidate, pairFilter, executionContext)) {
            return null;
        }
        final StepPlan stepPlan = new StepPlan(source, frameColumns, keys, swapKeys, stackSwapKeys, pairFilter, joinedRowFilter, isJoinedRowFilterAbsorbed);
        if (isFirst) {
            plan.setSwapCandidate(isSwapCandidate);
        }
        return stepPlan;
    }

    /**
     * The conjuncts of the step's slave filter, see {@link JoinInput#getSlaveFilter}, as the query wrote them: each key
     * column of the right input that operator planning read in place of the left input's key column reads that left
     * column again. Over a pair, whose keys hold equal values, the two hold the same value, but the filter as written
     * reads the left input's columns, which an execution that does not swap reads from its probe frames rather than
     * from the right input's payload.
     */
    private BoundExpression slaveFilterAsWritten(JoinInput step, BoundExpression slaveFilter, OutputSchema leftOutput) {
        final OutputSchema joinedOutput = step.getOutput();
        final OutputSchema slaveOutput = step.getInput().getOutput();
        final IntIntHashMap columnIds = new IntIntHashMap();
        for (int i = 0, n = joinedOutput.getColumnCount(); i < n; i++) {
            columnIds.put(joinedOutput.getColumnId(i), joinedOutput.getColumnId(i));
        }
        final ObjList<JoinKey> keys = step.getKeys();
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int masterIndex = leftOutput.getColumnIndexById(key.getMasterColumnId());
            final int slaveIndex = slaveOutput.getColumnIndexById(key.getSlaveColumnId());
            final int type = leftOutput.getColumnType(masterIndex);
            // operator planning read the slave column in place of the master column of the same type, see
            // JoinOperatorPlanning
            if (type == slaveOutput.getColumnType(slaveIndex) && LogicalPlans.isKeyMatchType(type, type)
                    && columnIds.get(key.getSlaveColumnId()) == key.getSlaveColumnId()) {
                columnIds.put(key.getSlaveColumnId(), key.getMasterColumnId());
            }
        }
        return rewriter.copyRemappedColumns(slaveFilter, columnIds);
    }

    /**
     * The steps from 1 that one parallel hash join runs, and how it reads their inputs.
     */
    static final class Plan {
        private final IntList leftFrameColumns;
        private final LogicalPlan leftSource;
        private final ObjList<StepPlan> steps = new ObjList<>();
        private boolean isSwapCandidate;

        private Plan(LogicalPlan leftSource, IntList leftFrameColumns) {
            this.leftSource = leftSource;
            this.leftFrameColumns = leftFrameColumns;
            steps.add(null);
        }

        int getStepCount() {
            return steps.size() - 1;
        }

        /**
         * True when the operator applies the filter over the rows its last step joins as the serial plan applies it,
         * over the operator's rows, rather than absorb it.
         */
        boolean isLastFilterExcluded() {
            final StepPlan last = steps.getLast();
            return last.joinedRowFilter != null && !last.isJoinedRowFilterAbsorbed;
        }

        private void addStep(StepPlan step) {
            steps.add(step);
        }

        private IntList getLeftFrameColumns() {
            return leftFrameColumns;
        }

        private LogicalPlan getLeftSource() {
            return leftSource;
        }

        private StepPlan getStep(int position) {
            return steps.getQuick(position);
        }

        private boolean isSwapCandidate() {
            return isSwapCandidate;
        }

        private void setSwapCandidate(boolean isSwapCandidate) {
            this.isSwapCandidate = isSwapCandidate;
        }
    }

    private static final class StepPlan {
        private final IntList frameColumns;
        private final boolean isJoinedRowFilterAbsorbed;
        private final @Nullable BoundExpression joinedRowFilter;
        private final HashJoinGroupByKeys keys;
        // The conjuncts of the first join's slave filter as written, see slaveFilterAsWritten(); null for a join
        // that runs no right row filter.
        private final @Nullable BoundExpression pairFilter;
        private final LogicalPlan source;
        private final @Nullable HashJoinGroupByKeys stackSwapKeys;
        private final @Nullable HashJoinGroupByKeys swapKeys;

        private StepPlan(
                LogicalPlan source,
                IntList frameColumns,
                HashJoinGroupByKeys keys,
                @Nullable HashJoinGroupByKeys swapKeys,
                @Nullable HashJoinGroupByKeys stackSwapKeys,
                @Nullable BoundExpression pairFilter,
                @Nullable BoundExpression joinedRowFilter,
                boolean isJoinedRowFilterAbsorbed
        ) {
            this.source = source;
            this.frameColumns = frameColumns;
            this.keys = keys;
            this.swapKeys = swapKeys;
            this.stackSwapKeys = stackSwapKeys;
            this.pairFilter = pairFilter;
            this.joinedRowFilter = joinedRowFilter;
            this.isJoinedRowFilterAbsorbed = isJoinedRowFilterAbsorbed;
        }
    }
}
