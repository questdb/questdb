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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.HandedOutRows;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.MemoryTurns;
import io.questdb.griffin.batch.PhysicalBatchGate;
import io.questdb.griffin.batch.PhysicalFanOutInput;
import io.questdb.griffin.batch.PhysicalGate;
import io.questdb.griffin.batch.PhysicalGuardedInput;
import io.questdb.griffin.batch.PhysicalUnionInput;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.FirstObservation;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.agg.PhysicalHashGroups;
import io.questdb.griffin.batch.agg.PhysicalHashGroupsInput;
import io.questdb.griffin.batch.agg.PhysicalStreamGroupBy;
import io.questdb.griffin.batch.agg.RoundsSpec;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.join.PhysicalJoinBuild;
import io.questdb.griffin.batch.join.PhysicalJoinProbe;
import io.questdb.griffin.batch.join.PhysicalTimeBuild;
import io.questdb.griffin.batch.join.PhysicalTimeBuildStage;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.agg.PhysicalDistinct;
import io.questdb.griffin.batch.window.PhysicalAdaptiveWindowInput;
import io.questdb.griffin.batch.window.PhysicalWindowInput;
import io.questdb.griffin.batch.window.PhysicalWindowStep;
import io.questdb.griffin.batch.window.RowPartitioning;
import io.questdb.griffin.batch.window.WindowStep;
import io.questdb.griffin.batch.window.WindowSteps;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Rows that drivers produce, which the plan describes stage by stage: whatever reads the rows next adds its stages to
 * the drivers that produce them, as far as drivers can run them, so that a stage stays parallel over any input, however
 * deep the plan nests. A consumer on one driver then takes the rows through a gather, see {@link #gather}, and one that
 * keeps its state in each driver takes them in the drivers' local sinks, see {@link #collect}.
 * <p>
 * The rows of its build that a join step among the stages returns by themselves follow those of the input, through the
 * stages after that step, see {@code UnmatchedRows}. Owns the physical nodes it is given until it hands them to the segment it
 * describes.
 */
final class DriverRows implements PlanRows {
    private final int drivers;
    private final BatchPlanGenerator generator;
    // each execution that cuts the input into the same morsels has the same rows in them
    private boolean hasFixedRows = true;
    // the rows have an order, that of the input of the drivers, which a consumer may observe
    private final boolean isOrdered;
    private final Handle<MemoryTurns> memoryTurns = new Handle<>("turns of the drivers");
    // what an ordered gather restores
    private final String order;
    private @Nullable ObjList<PhysicalOperator<?>> stages = new ObjList<>();
    private @Nullable PhysicalSegmentInput input;
    // the gates between the stages, and the builds that the join steps among them read, but for those that belong to the
    // stages of the driver of a serial stage
    private PhysicalPreparations preparations = new PhysicalPreparations();
    // the probe of the last step that marks its rows, see JoinSpec#HAS_MASTER, and its number
    private @Nullable PhysicalJoinProbe markingProbe;
    private int markingStep = -1;
    private RecordMetadata metadata;
    private OutputSchema output;
    // the keys whose rows a morsel holds together, or null for none
    private @Nullable RowPartitioning partitioning;
    // the plan whose rows these are
    private LogicalPlan plan;
    private int stepCount;

    /**
     * The rows of {@code input}, those of {@code plan}, which {@code metadata} describes, on {@code drivers} drivers.
     * {@code order}: what an ordered gather restores, or null for rows without an order. Takes {@code input}.
     */
    DriverRows(BatchPlanGenerator generator, PhysicalSegmentInput input, LogicalPlan plan, RecordMetadata metadata, int drivers, @Nullable String order) {
        this.generator = generator;
        this.plan = plan;
        this.output = plan.getOutput();
        this.metadata = metadata;
        this.drivers = drivers;
        this.isOrdered = order != null;
        this.order = order != null ? order : "restores input order";
        this.input = input;
    }

    /**
     * The groups of {@code plan}, which the drivers of {@code segment} find as {@code groups}. The {@code drivers} drivers
     * of the next segment read them, see {@code HashGroupsInput}, which {@code label} shows. Takes {@code segment} and
     * {@code groups}.
     */
    static DriverRows ofGroups(BatchPlanGenerator generator, PhysicalSegment segment, PhysicalHashGroups groups, AggregatePlan plan,
                               ExplainNode label, int drivers) {
        PhysicalHashGroupsInput input = null;
        DriverRows rows = null;
        try {
            input = new PhysicalHashGroupsInput(segment, groups);
            input.show(label);
            rows = new DriverRows(generator, input, plan, input.getMetadata(), drivers, null);
            input = null;
            rows.partitioning = plan.hasGroupingSets() ? null : RowPartitioning.ofGroups(plan);
            return rows;
        } catch (Throwable th) {
            if (rows != null) {
                Misc.free(rows, th);
            } else if (input != null) {
                Misc.free(input, th);
            } else {
                Misc.free(groups, th);
                Misc.free(segment, th);
            }
            throw th;
        }
    }

    /**
     * The rows of {@code rows}, those of {@code plan}, on {@code drivers} drivers: as they are where as many put them out,
     * otherwise through a fan-out of the batches of one driver. Takes {@code rows}, on success or failure.
     */
    static DriverRows of(BatchPlanGenerator generator, PlanRows rows, LogicalPlan plan, int drivers) {
        if (rows instanceof DriverRows driven && driven.drivers == drivers) {
            return driven;
        }
        return fannedOut(generator, rows, plan, drivers);
    }

    /**
     * As {@link #of}, for a segment that reads the rows as one of its inputs: the stages of one driver over a serial
     * stage, see {@link #isSerial}, may end their output early, which the rows of a segment cannot, so they run behind
     * the fan-out.
     */
    static DriverRows ofInput(BatchPlanGenerator generator, PlanRows rows, LogicalPlan plan, int drivers) {
        return of(generator, rows instanceof DriverRows driven && driven.isSerial() ? rows.serial() : rows, plan, drivers);
    }

    /**
     * The rows of {@code rows}, those of {@code plan}, whose stages the consumer runs. Takes {@code rows}, on success or
     * failure.
     */
    static DriverRows ofConsumer(BatchPlanGenerator generator, PlanRows rows, LogicalPlan plan) {
        return fannedOut(generator, rows, plan, 1);
    }

    private static DriverRows fannedOut(BatchPlanGenerator generator, PlanRows rows, LogicalPlan plan, int drivers) {
        final Subplan serial = rows.serial();
        PhysicalFanOutInput fanOut = null;
        try {
            fanOut = new PhysicalFanOutInput(serial.pipeline(), serial.metadata(), null);
            return new DriverRows(generator, fanOut, plan, serial.metadata(), drivers, "restores input order");
        } catch (Throwable th) {
            if (fanOut != null) {
                Misc.free(fanOut, th);
            } else {
                Misc.free(serial, th);
            }
            throw th;
        }
    }

    /**
     * The rows of {@code filtered} or of {@code unfiltered}, both of {@code metadata}, by the guard of {@code read}, which
     * {@code label} shows, see {@code GuardedInput}. As many drivers put out either. Takes both.
     */
    static DriverRows ofGuarded(BatchPlanGenerator generator, DriverRows filtered, DriverRows unfiltered, GuardedReadPlan read, RecordMetadata metadata,
                                ExplainNode label) throws SqlException {
        PhysicalSegmentRows firstRows = null;
        PhysicalSegmentRows secondRows = null;
        PhysicalGuardedInput guarded = null;
        try {
            firstRows = filtered.takeRows();
            secondRows = unfiltered.takeRows();
            guarded = new PhysicalGuardedInput(firstRows, secondRows, read.getGuard(), filtered.drivers);
            firstRows = secondRows = null;
            return ofEither(generator, filtered, unfiltered, read, metadata, label, guarded);
        } catch (Throwable th) {
            Misc.free(guarded, th);
            Misc.free(secondRows, th);
            Misc.free(firstRows, th);
            throw th;
        }
    }

    /**
     * The rows of {@code first}, then those of {@code second}, both of {@code metadata}: those of {@code union}, a UNION
     * ALL, which {@code label} shows. Their drivers, as many for both, read one after the other. Takes both.
     */
    static DriverRows ofUnion(BatchPlanGenerator generator, DriverRows first, DriverRows second, LogicalPlan union, RecordMetadata metadata, ExplainNode label) {
        PhysicalSegmentRows firstRows = null;
        PhysicalSegmentRows secondRows = null;
        PhysicalUnionInput unionInput = null;
        try {
            firstRows = first.takeRows();
            secondRows = second.takeRows();
            unionInput = new PhysicalUnionInput(firstRows, secondRows, first.drivers);
            firstRows = secondRows = null;
            return ofEither(generator, first, second, union, metadata, label, unionInput);
        } catch (Throwable th) {
            Misc.free(unionInput, th);
            Misc.free(secondRows, th);
            Misc.free(firstRows, th);
            throw th;
        }
    }

    /**
     * The rows of {@code input}, which reads those of {@code first} and {@code second}: they have an order where either
     * have one.
     */
    private static DriverRows ofEither(BatchPlanGenerator generator, DriverRows first, DriverRows second, LogicalPlan plan, RecordMetadata metadata,
                                       ExplainNode label, PhysicalSegmentInput input) {
        assert first.drivers == second.drivers;
        input.show(label);
        final DriverRows rows = new DriverRows(generator, input, plan, metadata, first.drivers,
                first.isOrdered || second.isOrdered ? "restores input order" : null);
        rows.hasFixedRows = first.hasFixedRows && second.hasFixedRows;
        return rows;
    }

    @Override
    public void close() {
        Throwable failure = null;
        if (stages != null) {
            failure = Misc.freeObjListBestEffort(null, stages);
            stages.clear();
            stages = null;
        }
        failure = Misc.freeBestEffort(failure, preparations);
        preparations = null;
        failure = Misc.freeBestEffort(failure, input);
        input = null;
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public DriverRows compute(InputProjection values, ExecutionScope scope) throws SqlException {
        values.addTo(stages, scope);
        metadata = values.getMetadata();
        return this;
    }

    @Override
    public RecordMetadata metadata() {
        return metadata;
    }

    @Override
    public Subplan serial() {
        return serial(generator.deliveries.of(plan).toSerialConsumer());
    }

    /**
     * The rows for a consumer on one driver that requires {@code delivery}, whatever that of their plan does. Takes the
     * rows, on success or failure.
     */
    Subplan serial(BatchDelivery delivery) {
        PhysicalSource<?> gathered = null;
        try {
            gathered = gather(delivery);
            final PhysicalPipeline pipeline = PhysicalPipeline.of(gathered, new ObjList<>());
            gathered = null;
            return new Subplan(pipeline, metadata);
        } catch (Throwable th) {
            if (gathered != null) {
                Misc.free(gathered, th);
            } else {
                Misc.free(this, th);
            }
            throw th;
        }
    }

    /**
     * The segment that delivers the rows. Takes the input, the stages and the preparations.
     */
    private PhysicalSegment segment(BatchDelivery delivery, boolean isLocal) {
        final PhysicalSegmentRows taken = takeRows();
        try {
            return new PhysicalSegment(generator.configuration, taken, metadata, delivery, isLocal);
        } catch (Throwable th) {
            Misc.free(taken, th);
            throw th;
        }
    }

    /**
     * The description of the rows, which takes the input, the stages and the preparations.
     */
    PhysicalSegmentRows takeRows() {
        final ObjList<PhysicalOperator<?>> takenStages = stages;
        final PhysicalSegmentRows rows = new PhysicalSegmentRows(input, preparations, takenStages, drivers);
        input = null;
        preparations = null;
        stages = null;
        return rows;
    }

    /**
     * Adds the stage of {@code stage}, a plan over the rows that the drivers can run, see
     * {@link BatchSegmentPlanner#runsInDrivers}.
     */
    void add(LogicalPlan stage) throws SqlException {
        if (stage instanceof FilterPlan filter && PlanRules.isGate(filter.getAlgorithm())) {
            generator.lowering.explain(filter, null, addGate(filter.getPredicate()));
        } else {
            metadata = generator.segments.driverStage(stage, metadata, stages);
        }
        output = stage.getOutput();
        plan = stage;
        if (stage instanceof ProjectPlan project && partitioning != null) {
            partitioning = partitioning.through(project.getExpressions(), output);
        }
        if (stage instanceof FilterPlan) {
            preparations.countProduct(null);
        }
    }

    /**
     * Adds a filter by {@code predicate}, some of the conjuncts of the filter over the rows.
     */
    void addFilter(BoundExpression predicate) throws SqlException {
        stages.add(generator.describeFilter(predicate, null, output, metadata));
        stages.getLast().show(generator.explainer.explainFilter(predicate, output));
        preparations.countProduct(null);
    }

    /**
     * Adds {@code stage}, which passes every row on, as one of {@code metadata}, whose columns {@code output} names in the
     * plan.
     */
    void add(PhysicalOperator<?> stage, RecordMetadata metadata, OutputSchema output) {
        stages.add(stage);
        setRows(metadata, output);
    }

    /**
     * Adds {@code aggregate}, whose groups the rows {@link #holdsGroups hold} whole in their morsels: each driver
     * aggregates the rows of a morsel and puts their groups out as the morsel ends.
     */
    void addAggregate(AggregatePlan aggregate) throws SqlException {
        assert partitioning != null;
        metadata = generator.aggregates.aggregateMorsels(aggregate, metadata, stages, drivers);
        output = aggregate.getOutput();
        plan = aggregate;
        partitioning = partitioning.through(aggregate.getGroupingExpressions(), output);
        preparations.countProduct(null);
    }

    /**
     * Each driver passes on the keys of {@code aggregate}, a GROUP BY without aggregates, that are new to it, as many as
     * {@code limit} reads.
     */
    void addDistinct(AggregatePlan aggregate, LimitPlan limit) throws SqlException {
        final GroupSpec spec = GroupSpec.of(aggregate, metadata);
        spec.addProjection(stages, generator.state.scope());
        final PhysicalDistinct distinct = new PhysicalDistinct(spec.getRows(), spec.getTupleColumns(), limit, true);
        distinct.show(BatchPlanExplainer.partialGroups(output));
        stages.add(distinct);
        setRows(spec.getMetadata(), aggregate.getOutput());
        plan = aggregate;
        partitioning = null;
        preparations.countProduct(null);
    }

    /**
     * Whether the rows are those of a scan that no index selects, through stages that pass them on, so that a consumer
     * behind the drivers may read some of their columns after it took the rows, see {@link DriverSegment#retainScanRows}.
     */
    boolean canReadLate() {
        return partitioning == null && PhysicalSegmentRows.canReadLate(input, ChainTraits.ofPhysical(stages));
    }

    /**
     * The rows with the results of {@code step}, a step of a window. Drivers whose morsels hold its partitions whole
     * compute them as a stage, and so do those that get their rows in the order of the window and need no later ones, in
     * turns, see {@code WindowStream}. Others keep the rows, and those of the rows this returns read them with the
     * results, see {@code WindowInput}. Takes the rows then, unless it fails.
     */
    DriverRows addWindowStep(WindowStep step, boolean isAdaptive, boolean isUnorderedSliding) throws SqlException {
        final boolean isWithin = step.isWithin(partitioning);
        if (!isWithin && step.isStreamed() && isAdaptive
                && (isUnorderedSliding || step.isUnpartitioned() && step.hasHeavyCalls())) {
            final LogicalPlan rows = plan;
            final RecordMetadata upstreamMetadata = metadata;
            final PhysicalSegmentRows taken = takeRows();
            PhysicalAdaptiveWindowInput adaptive = null;
            try {
                adaptive = new PhysicalAdaptiveWindowInput(generator.configuration, taken, upstreamMetadata, step, isUnorderedSliding);
                return new DriverRows(generator, adaptive, rows, step.getMetadata(), drivers,
                        isOrdered ? "restores input order" : null);
            } catch (Throwable th) {
                if (adaptive != null) {
                    Misc.free(adaptive, th);
                } else {
                    Misc.free(taken, th);
                }
                throw th;
            }
        }
        if (isWithin || step.isStreamed()) {
            stages.add(isWithin ? new PhysicalWindowStep(step, null) : PhysicalWindowStep.inDrivers(step, drivers > 1 || isShared()));
            metadata = step.getMetadata();
            return this;
        }
        final LogicalPlan rows = plan;
        final PhysicalSegment collected = collect();
        PhysicalWindowInput windowInput = null;
        try {
            windowInput = new PhysicalWindowInput(collected, step);
            return new DriverRows(generator, windowInput, rows, step.getMetadata(), drivers,
                    isOrdered ? "restores input order" : null);
        } catch (Throwable th) {
            if (windowInput != null) {
                Misc.free(windowInput, th);
            } else {
                Misc.free(collected, th);
            }
            throw th;
        }
    }

    /**
     * The rows are those of {@code window} now, which went through its {@code steps}.
     */
    void endWindow(WindowPlan window, WindowSteps steps) {
        steps.addLateRead(stages);
        if (steps.getStepCount() > 0) {
            ExplainNode node = generator.explainer.explainWindow(window, steps.getStep(0).isStreamed()).workers(drivers);
            if (holdsPartitions(window)) {
                node = node.note("finds each partition in one part of its input");
            }
            if (stages.size() > 0) {
                final PhysicalOperator<?> last = stages.getLast();
                last.show(node);
                if (input instanceof PhysicalAdaptiveWindowInput adaptive) {
                    adaptive.shownBy(last);
                }
            } else {
                input.show(node);
            }
        }
        setRows(steps.getMetadata(), window.getOutput());
        plan = window;
    }

    /**
     * Adds {@code build}, the build of step {@code step}, which joins rows by time, and takes it. A stage completes the
     * build of rows whose stages the driver of a serial stage runs, see {@link #isSerial}, and the start of the segment
     * that of others.
     */
    void addBuild(int step, PhysicalTimeBuild build) {
        if (isSerial()) {
            stages.add(new PhysicalTimeBuildStage(build, metadata.getColumnCount()));
            return;
        }
        preparations.addBuild(step, build);
    }

    /**
     * The rows now join {@code step}, an INNER join, over columns of {@code built}, called before {@link #setRows}.
     */
    void addEqualColumns(JoinInput step, OutputSchema built) {
        if (partitioning != null) {
            partitioning.addEqualColumns(step, output, built);
        }
    }

    /**
     * Adds the probe of {@code build}, the build of a relational join step, whose rows are of {@code metadata} and
     * {@code output}. The probe of rows whose stages the driver of a serial stage runs, see {@link #isSerial}, completes
     * the build and returns the rows that the join returns by themselves; the start of the segment does the former for the
     * drivers of others, see {@link PhysicalPreparations}. Takes {@code build}.
     */
    PhysicalJoinProbe addProbe(PhysicalJoinBuild build, RecordMetadata metadata, OutputSchema output) {
        final int step = addStep();
        final boolean isInline = isSerial();
        final PhysicalJoinProbe probe = new PhysicalJoinProbe(build, isInline);
        stages.add(probe);
        if (!isInline) {
            preparations.addBuild(step, build, build.isGate() ? markingStep - 1 : step, stages.size());
        } else if (build.isGate()) {
            probe.gate(markingProbe);
        }
        if (build.getSpec().isMarking()) {
            markingProbe = probe;
            markingStep = step;
        }
        if (build.returnsBuildRows()) {
            // their NULL keys are in morsels of their own
            partitioning = null;
        }
        setRows(metadata, output);
        return probe;
    }

    /**
     * Adds {@code aggregate}, whose groups come in the order of a key of the rows, see
     * {@link BatchAggregatePlanner#canStream}: each driver puts out the groups that it finds complete. {@code stage}: the
     * stage of the plan that returns the groups, the aggregate itself or a DISTINCT, see
     * {@link BatchAggregatePlanner#distinctGroups}.
     */
    void addStream(AggregatePlan aggregate, UnaryPlan stage) throws SqlException {
        assert isOrdered : "a stream GROUP BY over rows without an order";
        final GroupSpec spec = PhysicalStreamGroupBy.addTo(stages, aggregate, metadata, true, generator.state.scope());
        stages.getLast().show(generator.explainer.explain(stage).workers(drivers));
        setGroups(spec.getMetadata(), stage);
        // no two rows have the same keys
        partitioning = RowPartitioning.ofGroups(aggregate);
    }

    /**
     * Adds the groups of the buckets of {@code sample}, which the last column of the rows holds, see
     * {@link BatchAggregatePlanner#addBuckets}.
     */
    void addBucketGroups(SampleByPlan sample) throws SqlException {
        setSampleBy(sample, generator.aggregates.addBucketGroups(sample, metadata, stages, true));
    }

    /**
     * Adds {@code sample}, whose rows arrive in the order of their timestamps, see {@link BatchAggregatePlanner#canSample}:
     * each driver finds their buckets, on a grid that the first row of all of them may anchor, and puts out the groups that
     * it finds complete.
     */
    void addSampleBy(SampleByPlan sample) throws SqlException {
        final int start = stages.size();
        final boolean needsFirstObservation = drivers > 1
                && sample.getOffset() == null
                && !isConstantNonNull(sample.getTimezone())
                && !isConstantNonNull(sample.getFrom());
        final Handle<FirstObservation> first = needsFirstObservation ? new Handle<>("first observation") : null;
        final boolean canPeekOrigin = first != null && canPeekScanOrigin(sample);
        setSampleBy(sample, generator.aggregates.addOrderedGroups(sample, metadata, stages, first, canPeekOrigin, true));
        PhysicalOperator.joinLast(stages, start);
    }

    private static boolean isConstantNonNull(@Nullable BoundExpression expression) {
        if (!(expression instanceof ConstantExpression constant) || constant.isNull()) {
            return false;
        }
        return ColumnType.tagOf(constant.getDataType()) != ColumnType.CHAR || constant.getCharValue() != 0;
    }

    /**
     * Whether plan-time lineage proves that the first timestamp of the underlying table scan is the exact first
     * observation of {@code sample}: a direct forward non-indexed, unfiltered table scan with no gates/preparations,
     * only row-preserving streaming stages before the SAMPLE BY, and the sampled timestamp column mapping back
     * unchanged with identical type to the table's designated timestamp column.
     */
    private boolean canPeekScanOrigin(SampleByPlan sample) {
        if (!(input instanceof PhysicalScanInput scan) || !preparations.isEmpty()) {
            return false;
        }
        final int scanTsCol = scan.nativeTimestampOriginColumn();
        if (scanTsCol < 0) {
            return false;
        }
        final int sampledTsCol = BatchAggregatePlanner.timestampIndex(sample, metadata);
        if (sampledTsCol < 0 || metadata.getColumnType(sampledTsCol) != scan.getNativeTimestampType()) {
            return false;
        }
        int col = sampledTsCol;
        for (int i = stages.size() - 1; i >= 0; i--) {
            final BatchTraits traits = stages.getQuick(i).traits();
            if (traits.rows() != BatchTraits.Rows.SAME || !traits.isStream() || traits.hasEarlyEnd()) {
                return false;
            }
            col = traits.inputColumn(col);
            if (col < 0) {
                return false;
            }
        }
        return col == scanTsCol;
    }

    /**
     * The rows pass a gate of {@code predicate} from here on, which the plan proves has one value for the execution: the
     * start of the segment evaluates it, or a stage for rows whose stages the driver of a serial stage runs, see
     * {@link #isSerial}. Returns the description of what does, for the caller to show.
     */
    PhysicalNode<?> addGate(BoundExpression predicate) throws SqlException {
        final PhysicalGate gate = new PhysicalGate(predicate);
        if (isSerial()) {
            stages.add(new PhysicalBatchGate(gate, metadata.getColumnCount()));
            return stages.getLast();
        }
        preparations.addGate(gate, stepCount - 1, stages.size());
        return gate;
    }

    /**
     * Starts the stages of the next join step, and returns its number among the steps of the rows.
     */
    int addStep() {
        preparations.countProduct(null);
        return stepCount++;
    }

    /**
     * The segment that delivers the rows to the local sinks of its drivers, or as their consumer requires where an
     * execution chooses, see {@link DriverSegment#deliverLocally}. Takes the rows.
     */
    PhysicalSegment collect() {
        return segment(generator.deliveries.of(plan), true);
    }

    /**
     * The segment that always delivers the rows to the local sinks of its drivers, see {@link PipelineSink}. Takes the rows.
     */
    PhysicalSegment collectLocally() {
        return segment(BatchDelivery.LOCAL_SINKS, true);
    }

    /**
     * The segment whose drivers find {@code groups} in the rows, with the values they compute for them. Takes the rows,
     * unless it fails.
     */
    PhysicalSegment collect(PhysicalHashGroups groups) throws SqlException {
        if (drivers > 1) {
            groups.show(BatchPlanExplainer.partialGroups(output).workers(drivers));
        } else {
            // the only driver finds the groups whole
            groups.joinNext();
        }
        groups.getSpec().addProjection(stages, generator.state.scope());
        metadata = groups.getSpec().getRows();
        return segment(BatchDelivery.LOCAL_SINKS, true);
    }

    /**
     * The segment whose drivers push the rows that the kernel of {@code spec} reads into it. Takes the rows, unless it
     * fails.
     */
    PhysicalSegment collect(RoundsSpec spec) throws SqlException {
        metadata = spec.addInput(stages, generator.state.scope());
        return segment(BatchDelivery.LOCAL_SINKS, true);
    }

    /**
     * Adds any input conversion {@code spec} requires and hands over the underlying {@link PhysicalSegmentRows}
     * without wrapping them in a {@link PhysicalSegment}, for adaptive inputs that choose execution mode at open time.
     */
    PhysicalSegmentRows takeRowsFor(RoundsSpec spec) throws SqlException {
        metadata = spec.addInput(stages, generator.state.scope());
        return takeRows();
    }

    /**
     * Whether the count of the rows follows from those of the inputs, see {@link PhysicalSegmentRows#countsRows()}.
     */
    boolean countsRows() {
        return PhysicalSegmentRows.countsRows(input, preparations, ChainTraits.ofPhysical(stages));
    }

    /**
     * The rows for a consumer on one driver, which a gather delivers as the consumer requires, see
     * {@link BatchDelivery#toSerialConsumer}. Takes the rows.
     */
    PhysicalSource<?> gather() {
        return gather(generator.deliveries.of(plan).toSerialConsumer());
    }

    private PhysicalSource<?> gather(BatchDelivery delivery) {
        if (isFannedOut() && preparations.isEmpty() && (drivers == 1 || stages.size() == 0)) {
            // the consumer over the serial stage runs the stages of one driver itself, unless they need a build first
            final PhysicalFanOutInput fanOut = (PhysicalFanOutInput) input;
            final PhysicalPipeline inline = PhysicalPipeline.of(fanOut.getSource(), stages);
            fanOut.detachSource();
            input = null;
            stages = null;
            final PhysicalPreparations prep = preparations;
            preparations = null;
            Throwable cleanup = Misc.freeBestEffort(null, fanOut);
            cleanup = Misc.freeBestEffort(cleanup, prep);
            if (cleanup != null) {
                Misc.free(inline, cleanup);
                CairoException.rethrowCleanupFailure(cleanup);
            }
            return inline;
        }
        final PhysicalSegment gathered = segment(delivery, false);
        try {
            if (drivers > 1 && (isOrdered || stepCount > 0)) {
                gathered.show(BatchSegmentPlanner.gather(delivery, order, output));
            }
            return gathered;
        } catch (Throwable th) {
            Misc.free(gathered, th);
            throw th;
        }
    }

    /**
     * Has every execution cut the rows into the same morsels, whatever its drivers, see
     * {@link PhysicalSegmentInput#fixMorsels}; false for rows it cannot. The rows a join finds for a row stay in its
     * morsel, in the order in which the drivers built them, which a gather would keep as well.
     */
    boolean fixMorsels() {
        return hasFixedRows && input.fixMorsels();
    }

    /**
     * The rows are the product of those of a scan and of {@code build}, the build of their only step, which an execution
     * counts them from.
     */
    void countProduct(PhysicalJoinBuild build) {
        preparations.countProduct(build);
    }

    int getDrivers() {
        return drivers;
    }

    @Nullable String getOrder() {
        return isOrdered ? order : null;
    }

    /**
     * The turns that the drivers take at the memory of the query, in all of their stages that need a lot of it.
     */
    Handle<MemoryTurns> getMemoryTurns() {
        return memoryTurns;
    }

    /**
     * Whether each execution that cuts the input into the same morsels has the same rows in them.
     */
    boolean hasFixedRows() {
        return hasFixedRows;
    }

    /**
     * The stages of the drivers, to which the caller adds.
     */
    ObjList<PhysicalOperator<?>> getStages() {
        return stages;
    }

    /**
     * Whether each group of {@code aggregate} has its rows in one morsel, where one driver aggregates them.
     */
    boolean holdsGroups(AggregatePlan aggregate) {
        return partitioning != null && !aggregate.hasGroupingSets() && partitioning.isWithin(aggregate.getGroupingExpressions())
                && BatchAggregatePlanner.canRunInDrivers(aggregate) && !BatchAggregateCompiler.limitsTexts(aggregate.getAggregates());
    }

    /**
     * Whether each partition of {@code window} has its rows in one morsel, where one driver computes the results.
     */
    boolean holdsPartitions(WindowPlan window) {
        if (partitioning == null || !WindowSteps.isParallel(window)) {
            return false;
        }
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            if (!partitioning.isWithin(window.getSpecs().getQuick(i).getPartitionBy())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the rows are those of a scan, every one of them, without a stage.
     */
    boolean hasPartitioning() {
        return partitioning != null;
    }

    boolean isBareScan() {
        return stages.size() == 0 && preparations.isEmpty() && isScan();
    }

    /**
     * Whether the rows have an order, which a consumer may observe.
     */
    boolean isOrdered() {
        return isOrdered;
    }

    /**
     * Whether the drivers read the batches of a serial stage, which they share.
     */
    boolean isFannedOut() {
        return input instanceof PhysicalFanOutInput;
    }

    /**
     * Whether the drivers read a scan.
     */
    boolean isScan() {
        return input instanceof PhysicalScanInput;
    }

    /**
     * Whether the drivers read a shared result, whose producer may run their stages if they keep what these put out, see
     * {@link HandedOutRows}.
     */
    boolean isShared() {
        return input instanceof PhysicalSharedResult.Reader;
    }

    /**
     * Whether one driver puts the rows out over the batches of a serial stage.
     */
    boolean isSerial() {
        return drivers == 1 && isFannedOut();
    }

    /**
     * As {@link PhysicalSource#rowIdScan()}, for the rows of the drivers.
     */
    @Nullable PhysicalScanInput rowIdScan() {
        return ChainTraits.ofPhysical(stages).isKeepingRowIds() ? input.rowIdScan() : null;
    }

    /**
     * The rows are those of {@code plan} from here on, for the requirement of its consumer.
     */
    void setPlan(LogicalPlan plan) {
        this.plan = plan;
    }

    /**
     * The rows are the groups of {@code plan} from here on, which the last stage puts out as rows of {@code metadata}.
     */
    private void setGroups(RecordMetadata metadata, UnaryPlan plan) {
        setRows(metadata, plan.getOutput());
        this.plan = plan;
        // the driver that reads the last rows of a group puts it out
        hasFixedRows = false;
        preparations.countProduct(null);
    }

    /**
     * The rows are {@code groups} from here on, those of {@code sample}.
     */
    private void setSampleBy(SampleByPlan sample, RecordMetadata groups) {
        assert isOrdered : "a SAMPLE BY over rows without an order";
        stages.getLast().show(generator.explainer.explain(sample).workers(drivers));
        setGroups(groups, sample);
        partitioning = null;
    }

    /**
     * The stages now put out rows of {@code metadata}, whose columns {@code output} names in the plan.
     */
    void setRows(RecordMetadata metadata, OutputSchema output) {
        this.metadata = metadata;
        this.output = output;
    }
}
