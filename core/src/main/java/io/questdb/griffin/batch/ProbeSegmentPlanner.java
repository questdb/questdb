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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchAggregatePlanner.Fusion;
import io.questdb.griffin.batch.JoinStepRules.StepAlgorithm;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchJoinPlanner.joinValueTypes;
import static io.questdb.griffin.batch.JoinStepRules.buildSide;
import static io.questdb.griffin.batch.JoinStepRules.emitsUnmatchedBuildRows;
import static io.questdb.griffin.batch.JoinStepRules.isBlockScan;
import static io.questdb.griffin.batch.JoinStepRules.isBuildSideChosen;
import static io.questdb.griffin.batch.JoinStepRules.isMasterBuildable;
import static io.questdb.griffin.batch.JoinStepRules.isParallelFilter;
import static io.questdb.griffin.batch.JoinStepRules.isReplayableBlockInput;
import static io.questdb.griffin.batch.JoinStepRules.keySetBuild;
import static io.questdb.griffin.batch.JoinStepRules.scanUnderFilter;
import static io.questdb.griffin.batch.JoinStepRules.stepFilter;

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
    private @Nullable HashJoinDescriptor relay;
    private RecordMetadata relayMetadata;
    private @Nullable JoinScan scan;
    private int stepCount;

    /**
     * A segment whose drivers read {@code driving}, a scan with the stages they run over its batches first, see
     * {@link BatchSegmentPlanner#drivingScan}. Takes {@code driving}.
     */
    ProbeSegmentPlanner(BatchPlanGenerator generator, JoinPlan join, DrivingScan driving, int drivers) {
        this.generator = generator;
        this.state = generator.state;
        this.join = join;
        this.drivers = drivers;
        scan = driving.scan();
        chains.add(driving.stages());
        metadata = driving.metadata();
        isEvaluating = driving.isEvaluating();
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
        if (copiedRows != null) {
            copy = new BlockJoinDescriptor.Copy(generator.configuration, copiedRows.pipeline(), copiedRows.metadata(), false, false);
        } else if (copiedScan != null && isBlockScan(copiedScan)) {
            final JoinScan copiedTable = generator.segments.scan(copiedScan);
            copy = new BlockJoinDescriptor.Copy(generator.configuration, copiedTable, isFull, copiedScan.getResidual(), copiedScan.getOutput());
            copiedTable.show(generator.explainer.explainScan(copiedScan, copiedScan.getResidual() != null,
                    state.context().isOverriddenIntrinsics(copiedScan.getTableToken())));
        } else {
            final Subplan other = generator.subplan(copied);
            try {
                copy = new BlockJoinDescriptor.Copy(generator.configuration, other.pipeline(), other.metadata(), isFull,
                        isReplayableBlockInput(copied, other.metadata(), generator.functionSources));
            } catch (Throwable th) {
                Misc.free(other.pipeline(), th);
                throw th;
            }
        }
        // the segment builds the copy before its stages, from the description it takes
        copies.add(copy);
        copySteps.add(position);
        final Handle<BatchBlockJoin.Table> table = copy.getHandle();
        final RecordMetadata driving = metadata;
        final RecordMetadata left = isMirrored ? copy.getMetadata() : driving;
        final RecordMetadata right = isMirrored ? driving : copy.getMetadata();
        final RecordMetadata joined = JoinStepLayout.joined(join, position, left, right);
        final boolean isDrivingPreserved = isFull || kind == JoinKind.LEFT_OUTER || isMirrored;
        final BoundExpression stepFilter = stepFilter(step);
        for (int i = 0, n = chains.size(); i < n; i++) {
            chains.getQuick(i).add(new BlockJoinDescriptor(table, driving.getColumnCount(), joined, stepFilter, step.getOutput(),
                    isDrivingPreserved, isMirrored));
        }
        // EXPLAIN shows the step in the segment's own chain, see JoinSegmentDescriptor#explain
        final BlockJoinDescriptor shown = (BlockJoinDescriptor) chains.getQuick(0).getLast();
        shown.showCopy(copy);
        shown.show(generator.joinSteps.explainStep(step, "", false, null, left, right).workers(drivers));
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
        if (isParallelFilter(step)) {
            for (int i = 0, n = chains.size(); i < n; i++) {
                chains.getQuick(i).add(generator.describeFilter(filter, step.getFilterAlgorithm(), step.getOutput(), metadata));
            }
            chains.getQuick(0).getLast().show(generator.joinSteps.explainFilter(step).workers(drivers));
        } else {
            ownerOperators.add(generator.describeFilter(filter, step.getFilterAlgorithm(), step.getOutput(), metadata));
            ownerOperators.getLast().show(generator.joinSteps.explainFilter(step));
            isEnded = true;
        }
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
            keys = isKeyed ? generator.joinSteps.keys(steps, position, masterMetadata, slaveMetadata) : null;
        } catch (Throwable th) {
            Misc.free(slaveScan, th);
            throw th;
        }
        // a time-series step follows no RIGHT or FULL step, whose rows have no timestamp, so the segment's own chain is
        // its only one
        assert chains.size() == 1;
        chains.getQuick(0).add(new FrameLookupDescriptor(generator.mapConfiguration, masterMetadata, slaveScan, step.getJoinType() == JoinKind.LT,
                step.getToleranceInterval(), right.getResidual(), right.getOutput(), keys));
        slaveScan.show(generator.explainer.explainScan(right, true, state.context().isOverriddenIntrinsics(right.getTableToken())));
        chains.getQuick(0).getLast().show(generator.joinSteps.explainStep(step, " Frame Lookup", isKeyed, null, masterMetadata, slaveMetadata)
                .workers(drivers));
        isEvaluating = true;
        metadata = JoinStepLayout.joined(join, position, masterMetadata, slaveMetadata);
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
        // a SEMI or ANTI step without keys builds its input whole, whose drivers then feed no build of their own
        final boolean isKeyed = step.isKeyed();
        assert isKeyed || step.getJoinType().isFiltering();
        final Subplan buildInput = generator.subplan(step.getInput(), null, side != BuildSide.MASTER && isKeyed);
        final OutputSchema masterOutput = steps.getQuick(position - 1).getOutput();
        final KeySetBuild keySet = keySetBuild(step, masterOutput, metadata, buildInput.metadata());
        final boolean isCountingTable = isCountingStep && stepFilter == null || keySet != null && keySet.isCounting();
        // the probe over a summary of the keys evaluates no filter, which the summary of a row's key decides
        final BoundExpression probeFilter = keySet != null && keySet.isFilterSummarized() ? null : stepFilter;
        final SegmentDescriptor localBuild = buildInput.localBuild();
        if (localBuild != null) {
            // the segment's start runs the build beside the others, see BatchHashBuilds
            localBuild.yieldEachStep();
        }
        final boolean isSideChosen = isRelay && isBuildSideChosen(step);
        final Subplan slave = buildInput;
        // the build that the drivers of the slave's scan feed, which EXPLAIN shows over the slave, unless the execution
        // chooses the side to build
        final ExplainNode buildNode = localBuild != null && !isSideChosen
                ? generator.joinSteps.explainBuild(step, keySet, isCountingTable, drivers) : null;
        final RecordMetadata joined = JoinStepLayout.joined(join, position, metadata, slave.metadata());
        final HashBuildDescriptor build;
        final JoinKeys keys;
        try {
            keys = isKeyed ? generator.joinSteps.keys(steps, position, metadata, slave.metadata()) : null;
            final boolean isMarking = isCountingTable && emitsUnmatchedBuildRows(step);
            build = new HashBuildDescriptor(generator.mapConfiguration, slave.pipeline(), metadata, slave.metadata(), step.getJoinType(), side, keys,
                    keySet, isMarking ? markedCountTypes() : joinValueTypes(), step.visitsNewestMatchFirst(), isCountingTable, isMarking, null, false,
                    isRelay && inputBuild != null && isMasterBuildable(step) ? inputBuild : null, localBuild != null ? localBuild.getHandle() : null,
                    buildProgress);
        } catch (Throwable th) {
            Misc.free(slave.pipeline(), th);
            throw th;
        }
        if (buildNode != null) {
            build.show(buildNode);
        }
        if (isRelay) {
            try {
                relay = new HashJoinDescriptor(input, build, step.getJoinType(), side, probeFilter != null, null);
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
        // EXPLAIN shows the step in the segment's own chain, see JoinSegmentDescriptor#explain
        final int probeIndex = chains.getQuick(0).size();
        for (int i = 0, n = chains.size(); i < n; i++) {
            chains.getQuick(i).add(new HashProbeDescriptor(build.getHandle(), build.canReadAhead(), isCountingStep, joined, probeFilter,
                    step.getOutput(), -1, null, null, null, null, null, null, keys, countingProbes));
        }
        if (emitsUnmatchedBuildRows(step) && !isCountingStep) {
            unmatched.add(new JoinSegmentDescriptor.Unmatched(position, build.getHandle()));
            final ObjList<OperatorDescriptor<?>> emitted = new ObjList<>();
            emitted.add(new UnmatchedRows.Descriptor(generator.configuration, build.getHandle(), joined.getColumnCount(), probes, chains.getQuick(0).size() - 1));
            chains.add(emitted);
        }
        final ExplainNode stepNode = generator.joinSteps.explainStep(step, "", isKeyed, keySet, metadata, slave.metadata()).workers(drivers);
        if (isSideChosen && (localBuild != null || inputBuild != null)) {
            stepNode.note("builds the input that reports fewer rows when it executes, which its scan's drivers collect, and probes the other");
        }
        if (isRelay && inputBuild != null && side == BuildSide.MASTER) {
            relay.showMasterBuild(new ExplainNode("Hash Build").workers(drivers).output(steps.getQuick(0).getInput().getOutput()));
        }
        if (isRelay) {
            relay.show(stepNode);
        } else {
            final HashProbeDescriptor probe = (HashProbeDescriptor) chains.getQuick(0).getQuick(probeIndex);
            probe.showBuild(build);
            probe.show(stepNode);
        }
        metadata = joined;
        isEvaluating |= stepFilter != null || step.getJoinedRowFilter() != null;
        addFilter(step);
    }

    private void addUnnest(int position) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final JoinStepLayout.Unnest layout = JoinStepLayout.unnest(join, position, metadata);
        for (int i = 0, n = chains.size(); i < n; i++) {
            chains.getQuick(i).add(layout.descriptor(generator.configuration.getJsonUnnestMaxValueSize()));
        }
        chains.getQuick(0).getLast().show(generator.joinSteps.explainUnnest(step).workers(drivers));
        isEvaluating = true;
        metadata = layout.joined();
        addFilter(step);
    }

    /**
     * The delivery of the drivers' rows to the consumer on the owner, which reads the chain above the join, or the
     * aggregate over it: in any order only where the consumer reads none, the segment ends the join, no filter runs on
     * the owner before the consumer, and the consumer evaluates nothing that can fail, see
     * {@link BatchDelivery#toSerialConsumer}, whose errors would then arrive in another order than a serial execution
     * raises them. A segment that ends before the join does feeds the next step in order, and so does a segment with
     * the unmatched rows of a RIGHT or FULL step.
     */
    private BatchDelivery delivery(@Nullable AggregatePlan aggregate) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final BatchDelivery delivery = generator.deliveries.of(aggregate != null ? aggregate.getChild() : join);
        return delivery.toSerialConsumer(last == steps.size() - 1 && unmatched.size() == 0 && ownerOperators.size() == 0);
    }

    /**
     * Lowers the projections of the chain above the join, from its top down to {@code projections}, into the
     * stages of a chain, and returns their output's metadata.
     */
    private RecordMetadata project(int projections, ObjList<OperatorDescriptor<?>> stages, boolean isShown) throws SqlException {
        RecordMetadata projected = metadata;
        for (int stage = state.chain.size() - 1; stage >= projections; stage--) {
            projected = generator.lowering.lower(state.chain.getQuick(stage), null, null, projected, stages, isShown);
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
     * Whether the segment ends with a hash probe whose drivers can compute an aggregate over the join, see
     * {@link BatchJoinPlanner#drivenAggregate}: they are the only drivers that run the segment's steps, as no RIGHT or
     * FULL step has unmatched rows that other drivers run, and read a table scan, or the batches of a serial stage
     * through a fan-out, which hands each batch to one of them.
     */
    boolean isAggregating() {
        return unmatched.size() == 0 && (scan != null || drivers > 1) && lastAlgorithm == StepAlgorithm.HASH_PROBE;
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
     * Hands the segment to the subplan it returns, on success or failure. The drivers run the projections of the chain
     * above the join from its top down to {@code projections}, which they can only where {@link #canProject}. With
     * {@code fusion}, the drivers of a segment {@link #isAggregating} then aggregate the rows, a global aggregate into
     * one partial state each that the owner merges, a keyed one in partial states as well or in partitions, see
     * {@link BatchJoinPlanner}, and the subplan holds the chain from {@code base} up to the aggregate, the plan below
     * {@code projections}. A counting last step counts the rows its probes would join, and the build rows of a RIGHT
     * or FULL step nothing matched once every probe finished. The output of
     * the segment's drivers is followed by the unmatched rows of each RIGHT or FULL step in step order, from a
     * segment of their own whose drivers run the steps after it.
     */
    Subplan finish(@Nullable Fusion fusion, int base, int projections) throws SqlException {
        final AggregatePlan aggregate = fusion != null ? fusion.plan() : null;
        assert aggregate == null || isAggregating() && ownerOperators.size() == 0 && state.chain.getQuick(projections - 1) == aggregate;
        assert projections > state.chain.size() - 1 || canProject();
        if (scan == null && drivers == 1) {
            // one driver over a serial stage, which runs the time-frame lookups itself
            assert builds.size() == 0 && copies.size() == 0 && ownerOperators.size() == 0 && chains.size() == 1;
            final Subplan inline = new Subplan(PipelineDescriptor.of(input, chains.getQuick(0)), metadata);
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
            if (projections <= top) {
                RecordMetadata projected = metadata;
                for (int i = 0, n = chains.size(); i < n; i++) {
                    // EXPLAIN shows the segment's own chain, see JoinSegmentDescriptor#explain
                    projected = project(projections, chains.getQuick(i), i == 0);
                }
                metadata = projected;
                isEvaluating = true;
            }
            RecordMetadata driverOutput = metadata;
            if (partialStates != null) {
                // the partial of each driver, over the projected rows, joins the list the execution holds under partialStates
                driverOutput = fusion.addPartial(generator.aggregates, metadata, chains.getQuick(0), partialStates, false, false);
                chains.getQuick(0).getLast().show(Fusion.partialNode(output));
            }
            final BatchDelivery delivery = delivery(aggregate);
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
                    stepCount == 1 ? countedCopy : null, isCountedScanPreserved, matchCounts, driverOutput, delivery, isLocal, drivers, probes);
            scan = null;
            relay = null;
            input = null;
            chains.clear();
            stepBuilds.clear();
            copies.clear();
            if (!isLocal && drivers > 1) {
                segment.show(BatchSegmentPlanner.gather(delivery, drivers, order, output));
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
        if (aggregate == null) {
            final ObjList<OperatorDescriptor<?>> operators = new ObjList<>(ownerOperators);
            ownerOperators.clear();
            return new Subplan(PipelineDescriptor.of(segment, operators), metadata);
        }
        // the chain above the aggregate
        final int outerTop = projections - 2;
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>();
        try {
            metadata = fusion.finish(generator.aggregates, metadata, operators, partialStates, drivers, false);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        return generator.pipeline(segment, metadata, base, outerTop, null, null, operators);
    }
}
