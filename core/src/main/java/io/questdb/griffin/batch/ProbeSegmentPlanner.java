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

package io.questdb.griffin.batch;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.BatchAggregatePlanner.Fusion;
import io.questdb.griffin.batch.JoinStepRules.StepAlgorithm;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchAggregatePlanner.hasDirectAggregateArguments;
import static io.questdb.griffin.batch.BatchJoinPlanner.addJoinColumns;
import static io.questdb.griffin.batch.BatchJoinPlanner.joinOperation;
import static io.questdb.griffin.batch.BatchJoinPlanner.joinValueTypes;
import static io.questdb.griffin.batch.JoinStepRules.buildSide;
import static io.questdb.griffin.batch.JoinStepRules.emitsUnmatchedBuildRows;
import static io.questdb.griffin.batch.JoinStepRules.isBlockScan;
import static io.questdb.griffin.batch.JoinStepRules.isBuildSideChosen;
import static io.questdb.griffin.batch.JoinStepRules.isMasterBuildable;
import static io.questdb.griffin.batch.JoinStepRules.isParallelFilter;
import static io.questdb.griffin.batch.JoinStepRules.isReplayableBlockInput;
import static io.questdb.griffin.batch.JoinStepRules.scanUnderFilter;
import static io.questdb.griffin.batch.JoinStepRules.stepFilter;
import static io.questdb.griffin.batch.PlanRules.selectsColumns;
import static io.questdb.griffin.batch.PlanRules.uniqueName;

/**
 * The steps of a join whose operators run in the drivers of one segment, which {@link BatchJoinPlanner#joinSubplan}
 * adds one at a time, each over the rows of the steps before it, and describes as a {@link JoinSegmentDescriptor}. The
 * drivers read a table scan, or the batches of a serial stage through a fan-out, which a first hash step owns when it
 * builds the input the plan or the execution chooses; with one driver the serial stage runs the steps itself. Every
 * later hash step builds its slave, and the drivers of a block join share one copy of the input it does not drive by:
 * the builds complete, then the copies, before the drivers start. The rows of a RIGHT or FULL step that nothing matched
 * follow every row before them, from drivers of their own that run the steps after it as well, see
 * {@link JoinSegmentDescriptor.Unmatched}. A step whose filter cannot run in parallel ends the segment, and an ordered
 * gather restores the order of the rows the drivers read. Each step adds the descriptor of its stage to each chain of
 * stages, see {@link #chains}, and the description of the build or copy the step's stages share to those the segment
 * builds before its stages, see {@link JoinSegmentDescriptor}. Owns what it is given and every descriptor it adds, on
 * success or failure, until {@link #finish} hands them to the subplan it returns.
 */
final class ProbeSegmentPlanner implements QuietCloseable {
    // the progress that the builds of the segment's hash steps signal as they collect their first rows
    private final Handle<AsyncQueryProgressState> buildProgress = new Handle<>("hash build progress");
    // the builds of the segment's hash steps, by handle, and the step of each, in step order
    private final ObjList<Handle<HashBuild>> builds = new ObjList<>();
    private final IntList buildSteps = new IntList();
    // the stages of the drivers: over the segment's input, then over the ranges of each unmatched rows' segment
    private final ObjList<ObjList<OperatorDescriptor<?>>> chains = new ObjList<>();
    // the copies of the block join steps, and the step of each
    private final ObjList<BlockJoinDescriptor.Copy> copies = new ObjList<>();
    private final IntList copySteps = new IntList();
    private final int drivers;
    private final BatchPlanGenerator generator;
    private final JoinPlan join;
    private final ObjList<ExplainNode> ownerNodes = new ObjList<>();
    private final ObjList<OperatorDescriptor<?>> ownerOperators = new ObjList<>();
    private final Handle<DriverSegment> probes = new Handle<>("probe drivers");
    private final GenerationState state;
    // the builds of the hash steps the segment builds, all but the relay's, in step order
    private final ObjList<HashBuildDescriptor> stepBuilds = new ObjList<>();
    // the rows nothing matched of the RIGHT and FULL steps, in step order
    private final ObjList<JoinSegmentDescriptor.Unmatched> unmatched = new ObjList<>();
    // the copy of the segment's only step, a block join over the scan that evaluates nothing, whose rows it counts
    private @Nullable Handle<BatchBlockJoin.Table> countedCopy;
    // the probes of a counting last step, by driver, whose matches the aggregate over the join counts
    private @Nullable Handle<ObjList<BatchHashProbe>> countingProbes;
    private @Nullable PipelineDescriptor input;
    // the driver segment of the input's table scan, when its drivers can collect it for the first step's build
    private @Nullable Handle<DriverSegment> inputBuild;
    private RecordMetadata inputMetadata;
    private boolean isCountedScanPreserved;
    private boolean isEnded;
    private boolean isEvaluating;
    private int last;
    private StepAlgorithm lastAlgorithm;
    private RecordMetadata metadata;
    private ExplainNode node;
    private @Nullable HashJoinDescriptor relay;
    private RecordMetadata relayMetadata;
    private @Nullable JoinScan scan;
    private int stepCount;

    /**
     * A segment whose drivers read {@code probePlan}, a table scan with its filter.
     */
    ProbeSegmentPlanner(BatchPlanGenerator generator, JoinPlan join, ScanPlan probePlan, int drivers) throws SqlException {
        this.generator = generator;
        this.state = generator.state;
        this.join = join;
        this.drivers = drivers;
        scan = generator.segments.scan(probePlan);
        try {
            metadata = scan.getMetadata();
            final ObjList<OperatorDescriptor<?>> stages = new ObjList<>();
            chains.add(stages);
            if (probePlan.getResidual() != null) {
                stages.add(generator.describeFilter(probePlan.getResidual(), null, probePlan.getOutput(), metadata, metadata, null, null, null));
            }
            isEvaluating = probePlan.getResidual() != null;
            node = generator.explainer.explainScan(probePlan, probePlan.getResidual() != null,
                    state.context().isOverriddenIntrinsics(probePlan.getTableToken())).workers(drivers);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    /**
     * A segment whose drivers read the batches of {@code master}, a serial stage. Takes {@code master}.
     */
    ProbeSegmentPlanner(BatchPlanGenerator generator, JoinPlan join, Subplan master, int drivers) {
        this.generator = generator;
        this.state = generator.state;
        this.join = join;
        this.drivers = drivers;
        input = master.pipeline();
        chains.add(new ObjList<>());
        inputBuild = master.localBuild() != null ? master.localBuild().getHandle() : null;
        if (master.localBuild() != null) {
            // the segment's start runs the build beside the others, see BatchHashBuilds
            master.localBuild().yieldEachStep();
        }
        inputMetadata = metadata = master.metadata();
        node = master.node();
    }

    @Override
    public void close() {
        for (int i = 0, n = chains.size(); i < n; i++) {
            Misc.freeObjList(chains.getQuick(i));
        }
        chains.clear();
        Misc.freeObjListAndClear(stepBuilds);
        Misc.freeObjListAndClear(copies);
        Misc.freeObjListAndClear(ownerOperators);
        relay = Misc.free(relay);
        input = Misc.free(input);
        scan = Misc.free(scan);
    }

    /**
     * The value of a key of a counting build whose step emits the build rows nothing matched: the row count and whether
     * a probe row found the key.
     */
    private static ArrayColumnTypes markedCountTypes() {
        final ArrayColumnTypes types = new ArrayColumnTypes();
        types.add(ColumnType.INT);
        types.add(ColumnType.BOOLEAN);
        return types;
    }

    private void added(int position, StepAlgorithm algorithm) {
        stepCount++;
        last = position;
        lastAlgorithm = algorithm;
    }

    /**
     * {@code copiedRows}: the rows of the steps before a RIGHT step, which it copies, or null for a step that
     * copies an input of its own, the first input for a RIGHT step. Owns {@code copiedRows}, on success or failure.
     */
    private void addBlockJoin(int position, @Nullable Subplan copiedRows) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final JoinKind kind = step.getJoinType();
        final boolean isMirrored = kind == JoinKind.RIGHT_OUTER;
        final boolean isFull = kind == JoinKind.FULL_OUTER;
        // a RIGHT step drives by its right input, the segment's input, and copies the rows of the steps before it
        final LogicalPlan copied = steps.getQuick(isMirrored ? 0 : position).getInput();
        final ScanPlan candidateCopied = copiedRows == null ? scanUnderFilter(PlanRules.joinInput(copied)) : null;
        final ScanPlan copiedScan = candidateCopied != null && !generator.sharedResults.isSharedUpTo(copied, candidateCopied)
                ? candidateCopied : null;
        final BlockJoinDescriptor.Copy copy;
        final ExplainNode copyNode;
        if (copiedRows != null) {
            copy = new BlockJoinDescriptor.Copy(generator.configuration, copiedRows.pipeline(), copiedRows.metadata(), false, false);
            copyNode = copiedRows.node();
        } else if (copiedScan != null && isBlockScan(copiedScan)) {
            copy = new BlockJoinDescriptor.Copy(generator.configuration, generator.segments.scan(copiedScan), isFull, copiedScan.getResidual(),
                    copiedScan.getOutput());
            copyNode = generator.explainer.explainScan(copiedScan, copiedScan.getResidual() != null, state.context().isOverriddenIntrinsics(copiedScan.getTableToken()));
        } else {
            final Subplan other = generator.subplan(copied);
            try {
                copy = new BlockJoinDescriptor.Copy(generator.configuration, other.pipeline(), other.metadata(), isFull,
                        isReplayableBlockInput(copied, other.metadata(), generator.functionSources));
            } catch (Throwable th) {
                Misc.free(other.pipeline(), th);
                throw th;
            }
            copyNode = other.node();
        }
        // the segment builds the copy before its stages, from the description it takes
        copies.add(copy);
        copySteps.add(position);
        final Handle<BatchBlockJoin.Table> table = copy.getHandle();
        final RecordMetadata driving = metadata;
        final RecordMetadata left = isMirrored ? copy.getMetadata() : driving;
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        addJoinColumns(joined, left, position == 1 ? steps.getQuick(0).getBindingAlias() : null);
        addJoinColumns(joined, isMirrored ? driving : copy.getMetadata(), step.getBindingAlias());
        joined.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position) ? left.getTimestampIndex() : -1);
        final boolean isDrivingPreserved = isFull || kind == JoinKind.LEFT_OUTER || isMirrored;
        final BoundExpression stepFilter = stepFilter(step);
        for (int i = 0, n = chains.size(); i < n; i++) {
            chains.getQuick(i).add(new BlockJoinDescriptor(table, driving.getColumnCount(), joined, stepFilter, step.getOutput(),
                    isDrivingPreserved, isMirrored));
        }
        final ExplainNode stepNode = new ExplainNode(joinOperation(kind, false)).workers(drivers).output(step.getOutput());
        if (stepFilter != null) {
            stepNode.predicate("filter", generator.printer.expressionText(stepFilter));
        }
        node = stepNode.child(isMirrored ? copyNode : node).child(isMirrored ? node : copyNode);
        if (isFull) {
            unmatched.add(new JoinSegmentDescriptor.Unmatched(position, table));
            final ObjList<OperatorDescriptor<?>> emitted = new ObjList<>();
            emitted.add(new UnmatchedRows.Descriptor(generator.configuration, table, joined.getColumnCount(), probes, chains.getQuick(0).size() - 1));
            chains.add(emitted);
        } else if (stepCount == 0 && scan != null && !isEvaluating && stepFilter == null && step.getJoinedRowFilter() == null) {
            countedCopy = table;
            isCountedScanPreserved = isDrivingPreserved;
        }
        isEvaluating = true;
        metadata = joined;
        addFilter(step);
    }

    /**
     * The filter of the joined rows of {@code step}, if any: in the drivers where it can run there, otherwise on the
     * owner after the gather, which ends the segment.
     */
    private void addFilter(JoinInput step) throws SqlException {
        final BoundExpression filter = step.getJoinedRowFilter();
        if (filter == null) {
            return;
        }
        final ExplainNode filterNode = new ExplainNode("Filter").predicate("filter", generator.printer.expressionText(filter)).output(step.getOutput());
        if (isParallelFilter(step)) {
            for (int i = 0, n = chains.size(); i < n; i++) {
                chains.getQuick(i).add(generator.describeFilter(filter, step.getFilterAlgorithm(), step.getOutput(), metadata, metadata, null, null, null));
            }
            node = filterNode.workers(drivers).child(node);
        } else {
            ownerOperators.add(generator.describeFilter(filter, step.getFilterAlgorithm(), step.getOutput(), metadata, metadata, null, null, null));
            ownerNodes.add(filterNode);
            isEnded = true;
        }
        generator.subqueries.withSubqueries(filterNode, filter);
    }

    private void addFrameLookup(int position) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final ScanPlan right = scanUnderFilter(PlanRules.joinInput(step.getInput()));
        final JoinScan slaveScan = generator.segments.scan(right);
        final RecordMetadata masterMetadata = metadata;
        final RecordMetadata slaveMetadata = slaveScan.getMetadata();
        final OutputSchema masterOutput = steps.getQuick(position - 1).getOutput();
        final boolean isKeyed = LogicalPlans.isKeyedTemporalJoin(step, masterOutput, masterMetadata.getTimestampIndex(),
                slaveMetadata.getTimestampIndex());
        final JoinKeys keys;
        try {
            keys = isKeyed ? new JoinKeys(JoinKeyLayout.of(masterOutput, step.getInput().getOutput(), step.getKeys(), masterMetadata, slaveMetadata, false),
                    generator.configuration, generator.asm, masterMetadata, slaveMetadata) : null;
        } catch (Throwable th) {
            Misc.free(slaveScan, th);
            throw th;
        }
        // a time-series step follows no RIGHT or FULL step, whose rows have no timestamp, so the segment's own chain is
        // its only one
        assert chains.size() == 1;
        chains.getQuick(0).add(new FrameLookupDescriptor(generator.mapConfiguration, masterMetadata, slaveScan, step.getJoinType() == JoinKind.LT,
                step.getToleranceInterval(), right.getResidual(), right.getOutput(), keys));
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        addJoinColumns(joined, masterMetadata, position == 1 ? steps.getQuick(0).getBindingAlias() : null);
        addJoinColumns(joined, slaveMetadata, step.getBindingAlias());
        joined.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position) ? masterMetadata.getTimestampIndex() : -1);
        final ExplainNode lookup = new ExplainNode(joinOperation(step.getJoinType(), isKeyed) + " Frame Lookup").workers(drivers)
                .output(step.getOutput()).child(node)
                .child(generator.explainer.explainScan(right, true, state.context().isOverriddenIntrinsics(right.getTableToken())));
        if (isKeyed) {
            lookup.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
        }
        if (step.getToleranceInterval() != Numbers.LONG_NULL) {
            lookup.predicate("tolerance", generator.explainer.toleranceText(step.getToleranceInterval(), ColumnType.getHigherPrecisionTimestampType(
                    masterMetadata.getColumnType(masterMetadata.getTimestampIndex()), slaveMetadata.getColumnType(slaveMetadata.getTimestampIndex()))));
        }
        node = lookup;
        isEvaluating = true;
        metadata = joined;
    }

    private void addHashProbe(int position, boolean isCountingStep) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        // the first step over a serial stage owns the stage and builds the input the plan or the execution chooses;
        // the scan of an input the execution may build collects it in its drivers when the execution builds it
        final boolean isRelay = input != null && stepCount == 0;
        // a later step builds its slave: the plan builds a master only where it supports random access, which the
        // rows of a join never do
        assert isRelay || buildSide(step) == BuildSide.SLAVE;
        final BuildSide side = isRelay ? buildSide(step) : BuildSide.SLAVE;
        final BoundExpression stepFilter = stepFilter(step);
        final boolean isCountingTable = isCountingStep && stepFilter == null;
        final Subplan buildInput = generator.subplan(step.getInput(), null, side != BuildSide.MASTER);
        final SegmentDescriptor localBuild = buildInput.localBuild();
        if (localBuild != null) {
            // the segment's start runs the build beside the others, see BatchHashBuilds
            localBuild.yieldEachStep();
        }
        final boolean isSideChosen = isRelay && isBuildSideChosen(step);
        Subplan slave = buildInput;
        if (localBuild != null && !isSideChosen) {
            final ExplainNode buildNode = new ExplainNode("Hash Build").workers(drivers).output(step.getInput().getOutput()).child(buildInput.node());
            slave = new Subplan(buildInput.pipeline(), buildInput.metadata(), isCountingTable ? buildNode.note("counts matches per key") : buildNode);
        }
        final OutputSchema masterOutput = steps.getQuick(position - 1).getOutput();
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        final HashBuildDescriptor build;
        final JoinKeys keys;
        try {
            final ScanPlan left = position == 1 ? scanUnderFilter(steps.getQuick(0).getInput()) : null;
            final ScanPlan right = scanUnderFilter(step.getInput());
            keys = new JoinKeys(JoinKeyLayout.of(masterOutput, step.getInput().getOutput(), step.getKeys(), metadata, slave.metadata(),
                    left != null && right != null && left.getTableToken().equals(right.getTableToken())), generator.configuration, generator.asm, metadata,
                    slave.metadata());
            final boolean isMarking = isCountingTable && emitsUnmatchedBuildRows(step);
            addJoinColumns(joined, metadata, position == 1 ? steps.getQuick(0).getBindingAlias() : null);
            addJoinColumns(joined, slave.metadata(), step.getBindingAlias());
            joined.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position) ? metadata.getTimestampIndex() : -1);
            build = new HashBuildDescriptor(generator.mapConfiguration, slave.pipeline(), metadata, slave.metadata(), step.getJoinType(), side, keys,
                    isMarking ? markedCountTypes() : joinValueTypes(), step.visitsNewestMatchFirst(), isCountingTable, isMarking, null, false,
                    isRelay && inputBuild != null && isMasterBuildable(step) ? inputBuild : null, localBuild != null ? localBuild.getHandle() : null,
                    buildProgress);
        } catch (Throwable th) {
            Misc.free(slave.pipeline(), th);
            throw th;
        }
        if (isRelay) {
            try {
                relay = new HashJoinDescriptor(input, build, step.getJoinType(), side, stepFilter != null, null);
            } catch (Throwable th) {
                Misc.free(build, th);
                throw th;
            }
            input = null;
            relayMetadata = joined;
        } else {
            // the segment builds the build before its stages, from the description it takes
            stepBuilds.add(build);
        }
        builds.add(build.getHandle());
        buildSteps.add(position);
        if (isCountingStep) {
            // the probes of the only chain, by driver
            assert chains.size() == 1;
            countingProbes = new Handle<>("counting probes");
        }
        for (int i = 0, n = chains.size(); i < n; i++) {
            chains.getQuick(i).add(new HashProbeDescriptor(build.getHandle(), build.canReadAhead(), isCountingStep, joined, stepFilter,
                    step.getOutput(), -1, null, null, null, null, null, null, keys, countingProbes));
        }
        if (emitsUnmatchedBuildRows(step) && !isCountingStep) {
            unmatched.add(new JoinSegmentDescriptor.Unmatched(position, build.getHandle()));
            final ObjList<OperatorDescriptor<?>> emitted = new ObjList<>();
            emitted.add(new UnmatchedRows.Descriptor(generator.configuration, build.getHandle(), joined.getColumnCount(), probes, chains.getQuick(0).size() - 1));
            chains.add(emitted);
        }
        final ExplainNode stepNode = generator.subqueries.withJoinSubqueries(new ExplainNode(joinOperation(step.getJoinType(), true)).workers(drivers)
                .output(step.getOutput()).predicate("condition", generator.printer.joinKeysText(step.getKeys())), step);
        if (stepFilter != null) {
            stepNode.predicate("filter", generator.printer.expressionText(stepFilter));
        }
        if (isSideChosen && (localBuild != null || inputBuild != null)) {
            stepNode.note("builds the input that reports fewer rows when it executes, which its scan's drivers collect, and probes the other");
        }
        if (isRelay && inputBuild != null && side == BuildSide.MASTER) {
            node = new ExplainNode("Hash Build").workers(drivers).output(steps.getQuick(0).getInput().getOutput()).child(node);
        }
        node = stepNode.child(node).child(slave.node());
        metadata = joined;
        isEvaluating |= stepFilter != null || step.getJoinedRowFilter() != null;
        addFilter(step);
    }

    private void addUnnest(int position) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final UnnestSpec spec = step.getUnnest();
        final OutputSchema masterOutput = steps.getQuick(position - 1).getOutput();
        final ObjList<BoundExpression> expressions = spec.getExpressions();
        final OutputSchema elements = spec.getOutput();
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        final GenericRecordMetadata elementMetadata = new GenericRecordMetadata();
        addJoinColumns(joined, metadata, position == 1 ? steps.getQuick(0).getBindingAlias() : null);
        joined.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position) ? metadata.getTimestampIndex() : -1);
        final CharSequence alias = step.getBindingAlias();
        for (int i = 0, n = elements.getColumnCount(); i < n; i++) {
            final String name = SqlUtil.toColumnName(elements.getColumnName(i));
            elementMetadata.add(new TableColumnMetadata(name, elements.getColumnType(i)));
            joined.add(new TableColumnMetadata(uniqueName(joined, alias != null ? alias + "." + name : name), elements.getColumnType(i)));
        }
        for (int i = 0, n = chains.size(); i < n; i++) {
            chains.getQuick(i).add(new UnnestDescriptor(spec, masterOutput, metadata, elementMetadata, metadata.getColumnCount(),
                    generator.configuration.getJsonUnnestMaxValueSize()));
        }
        final ExplainNode unnest = generator.subqueries.withSubqueries(new ExplainNode("Unnest").workers(drivers)
                .detail("expressions", generator.printer.expressionsText(expressions))
                .detail("columns", generator.printer.outputNamesText(elements)), spec);
        if (spec.hasOrdinality()) {
            unnest.detail("ordinality", "true");
        }
        node = unnest.output(step.getOutput()).child(node);
        isEvaluating = true;
        metadata = joined;
        addFilter(step);
    }

    /**
     * The delivery of the drivers' rows to the consumer on the owner, which reads the chain above the join, or the
     * aggregate over it: in any order only where the consumer reads none, the segment ends the join, no driver
     * evaluates what can fail and the consumer only selects columns, whose errors would then arrive in another order
     * than a serial execution raises them. A segment that ends before the join does feeds the next step in order,
     * and so does a segment with the unmatched rows of a RIGHT or FULL step.
     */
    private BatchDelivery delivery(@Nullable AggregatePlan aggregate, int base) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final BatchDelivery delivery = generator.deliveries.of(aggregate != null ? aggregate.getChild() : join);
        boolean isEvaluationOrderFree = last == steps.size() - 1 && unmatched.size() == 0 && !isEvaluating && ownerOperators.size() == 0;
        if (aggregate != null) {
            isEvaluationOrderFree &= hasDirectAggregateArguments(aggregate);
        } else {
            for (int i = base, n = state.chain.size(); i < n && isEvaluationOrderFree; i++) {
                isEvaluationOrderFree = state.chain.getQuick(i) instanceof ProjectPlan project && selectsColumns(project.getExpressions());
            }
        }
        return delivery.toSerialConsumer(isEvaluationOrderFree);
    }

    /**
     * Lowers the projections of the chain above the join, from its top down to {@code projections}, into the
     * stages of a chain, and returns their output's metadata.
     */
    private RecordMetadata project(int projections, ObjList<OperatorDescriptor<?>> stages, @Nullable ObjList<ExplainNode> explained) throws SqlException {
        RecordMetadata projected = metadata;
        for (int stage = state.chain.size() - 1; stage >= projections; stage--) {
            projected = generator.lowering.lower(state.chain.getQuick(stage), null, null, projected, stages, explained);
        }
        return projected;
    }

    /**
     * Adds join step {@code position}, which runs by {@code algorithm} in the drivers. {@code isCountingStep}: the
     * step is the last of the join, a hash probe, under a global {@code count()} without a filter after the join,
     * which the drivers compute by counting the rows the probe would join.
     */
    void add(StepAlgorithm algorithm, int position, boolean isCountingStep) throws SqlException {
        switch (algorithm) {
            case HASH_PROBE -> addHashProbe(position, isCountingStep);
            case BLOCK -> addBlockJoin(position, null);
            case FRAME_LOOKUP -> addFrameLookup(position);
            default -> addUnnest(position);
        }
        added(position, algorithm);
    }

    /**
     * Adds RIGHT block join step {@code position}, the first of the segment, whose drivers read its right input
     * and which copies {@code master}, the rows of the steps before it, or the join's first input when null. Owns
     * {@code master}, on success or failure.
     */
    void addRightBlockJoin(int position, @Nullable Subplan master) throws SqlException {
        assert stepCount == 0;
        addBlockJoin(position, master);
        added(position, StepAlgorithm.BLOCK);
    }

    boolean isEnded() {
        return isEnded;
    }

    /**
     * Whether the segment ends with a hash probe over the drivers of a table scan, whose drivers can compute an
     * aggregate over the join, see {@link BatchJoinPlanner#drivenAggregate}.
     */
    boolean isAggregating() {
        return canCount() && lastAlgorithm == StepAlgorithm.HASH_PROBE;
    }

    /**
     * Whether the drivers read a table scan and are the only drivers that run the segment's steps, so their states
     * can count or aggregate every row: no RIGHT or FULL step has unmatched rows that other drivers run.
     */
    boolean canCount() {
        return scan != null && unmatched.size() == 0;
    }

    /**
     * Whether every row of the join passes the drivers last, so they can run projections above it: no stage on
     * the owner follows them.
     */
    boolean canProject() {
        return ownerOperators.size() == 0;
    }

    /**
     * Hands the segment to the subplan it returns, on success or failure. With {@code fusion}, the drivers of a
     * segment {@link #isAggregating} aggregate the joined rows, a global aggregate into one partial state each that
     * the owner merges, a keyed one in partitions, and the subplan holds the chain from {@code base} up to the
     * aggregate. A counting last step counts the rows its probes would join, and the build rows of a RIGHT or FULL
     * step nothing matched once every probe finished. The drivers also run the projections of the chain above the
     * join from its top down to {@code projections}, which they can only where {@link #canProject}. The output of
     * the segment's drivers is followed by the unmatched rows of each RIGHT or FULL step in step order, from a
     * segment of their own whose drivers run the steps after it. The plan's first execution builds the segment as
     * the plan is described.
     */
    Subplan finish(@Nullable Fusion fusion, int base, int projections) throws SqlException {
        final AggregatePlan aggregate = fusion != null ? fusion.plan() : null;
        assert aggregate == null || isAggregating() && ownerOperators.size() == 0;
        assert projections > state.chain.size() - 1 || canProject();
        if (scan == null && drivers == 1) {
            // one driver over a serial stage, which runs the time-frame lookups itself
            assert builds.size() == 0 && copies.size() == 0 && ownerOperators.size() == 0 && chains.size() == 1;
            final Subplan inline = new Subplan(PipelineDescriptor.of(input, chains.getQuick(0)), metadata, node);
            input = null;
            chains.clear();
            return inline;
        }
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput lastStep = steps.getQuick(last);
        // the partial aggregates of the execution's drivers, which a counting last step's probes count the matches of
        final Handle<ObjList<BatchPartialAggregate>> partialStates = fusion != null && !fusion.isPartitioned() ? new Handle<>("partial aggregates") : null;
        final String order = scan != null ? "restores scan order" : relay != null ? "restores probe order" : "restores input order";
        final int top = state.chain.size() - 1;
        final OutputSchema output = projections <= top ? state.chain.getQuick(projections).getOutput() : lastStep.getOutput();
        final JoinSegmentDescriptor segment;
        try {
            if (partialStates != null) {
                // the partial of each driver joins the list the execution holds under partialStates
                fusion.addPartial(generator.aggregates, metadata, chains.getQuick(0), partialStates, false, false);
            }
            if (projections <= top) {
                final ObjList<ExplainNode> explained = new ObjList<>();
                RecordMetadata projected = metadata;
                for (int i = 0, n = chains.size(); i < n; i++) {
                    projected = project(projections, chains.getQuick(i), i == 0 ? explained : null);
                }
                for (int i = 0, n = explained.size(); i < n; i++) {
                    node = explained.getQuick(i).workers(drivers).child(node);
                }
                metadata = projected;
                isEvaluating = true;
            }
            final BatchDelivery delivery = delivery(aggregate, base);
            final boolean isLocal = partialStates != null;
            // the builds in build order, the last step first, as a serial execution builds them
            HashBuildsDescriptor hashBuilds = null;
            if (builds.size() > 0) {
                final ObjList<Handle<HashBuild>> buildOrder = new ObjList<>(builds.size());
                final IntList buildOrderSteps = new IntList(builds.size());
                for (int i = builds.size() - 1; i >= 0; i--) {
                    buildOrder.add(builds.getQuick(i));
                    buildOrderSteps.add(buildSteps.getQuick(i));
                }
                hashBuilds = new HashBuildsDescriptor(buildOrder, buildOrderSteps, buildProgress);
            }
            final SourceDescriptor<?> fanIn = relay != null ? relay : input;
            final JoinSegmentDescriptor.MatchCounts matchCounts = partialStates != null && countingProbes != null
                    ? new JoinSegmentDescriptor.MatchCounts(partialStates, countingProbes, builds.getLast(), emitsUnmatchedBuildRows(lastStep)) : null;
            segment = JoinSegmentDescriptor.ofJoin(generator.configuration, scan, fanIn, relay != null ? relayMetadata : inputMetadata,
                    new ObjList<>(chains), new ObjList<>(unmatched), hashBuilds, new ObjList<>(stepBuilds), new ObjList<>(copies), copySteps,
                    stepCount == 1 ? countedCopy : null, isCountedScanPreserved, matchCounts, metadata, delivery, isLocal, drivers > 1, probes);
            scan = null;
            relay = null;
            input = null;
            chains.clear();
            stepBuilds.clear();
            copies.clear();
            node = isLocal ? Fusion.partialNode(drivers, output, node)
                    : drivers > 1 ? BatchSegmentPlanner.gather(delivery, drivers, order, output, node) : node;
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
        if (aggregate == null) {
            try {
                segment.describe(state.scope());
            } catch (Throwable th) {
                Misc.free(segment, th);
                Misc.free(this, th);
                throw th;
            }
            for (int i = 0, n = ownerNodes.size(); i < n; i++) {
                node = ownerNodes.getQuick(i).child(node);
            }
            final ObjList<OperatorDescriptor<?>> operators = new ObjList<>(ownerOperators);
            ownerOperators.clear();
            return new Subplan(PipelineDescriptor.of(segment, operators), metadata, node);
        }
        final int outerTop = state.chain.size() - 2;
        try {
            segment.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(segment, th);
            Misc.free(this, th);
            throw th;
        }
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>();
        final ObjList<ExplainNode> explained = new ObjList<>();
        try {
            metadata = fusion.finish(generator.aggregates, metadata, operators, explained, partialStates, drivers, false);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        return generator.pipeline(segment, metadata, node, base, outerTop, null, null, operators, explained);
    }
}
