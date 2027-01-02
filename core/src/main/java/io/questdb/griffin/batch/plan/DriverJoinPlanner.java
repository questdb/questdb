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
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PhysicalBatchGate;
import io.questdb.griffin.batch.PhysicalGate;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.join.JoinKeyColumns;
import io.questdb.griffin.batch.join.JoinSpec;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.join.PairColumns;
import io.questdb.griffin.batch.join.PhysicalJoinBuild;
import io.questdb.griffin.batch.join.PhysicalJoinProbe;
import io.questdb.griffin.batch.join.PhysicalJoinSides;
import io.questdb.griffin.batch.join.PhysicalSerialJoinSides;
import io.questdb.griffin.batch.join.PhysicalUnnest;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.join.JoinStepRules.KeySummary;
import io.questdb.griffin.batch.join.JoinStepRules.StepAlgorithm;
import io.questdb.griffin.batch.join.JoinStepRules.StepChoice;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.join.JoinStepRules.isParallelFilter;
import static io.questdb.griffin.batch.join.JoinStepRules.stepFilter;
import static io.questdb.griffin.batch.plan.PlanRules.uniqueName;

/**
 * Plans the steps of a join that run in drivers, any number of them, for {@link BatchJoinPlanner}: each adds its operator
 * to the stages of the rows it drives by, those of the steps before it or of its right input. A relational step probes a
 * build of the other of the two, see {@link DriverRows#addProbe}, which completes before the rows are read.
 */
final class DriverJoinPlanner {
    private static final RecordMetadata NO_COLUMNS = new GenericRecordMetadata();
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    DriverJoinPlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    private static boolean isOrderedScanInput(LogicalPlan plan) {
        LogicalPlan node = plan;
        while (true) {
            switch (node) {
                case FilterPlan filter -> node = filter.getChild();
                case ProjectPlan project -> node = project.getChild();
                case ScanPlan _ -> {
                    return true;
                }
                default -> {
                    return false;
                }
            }
        }
    }

    /**
     * Whether one driver puts out the rows that step {@code position} drives by, whatever the drivers of the step.
     */
    private boolean isDrivingSerial(ObjList<JoinInput> steps, int position) {
        final JoinInput step = steps.getQuick(position);
        final BoundExpression residual = stepFilter(step);
        // a residual whose rows others observe tests none that the consumer does not read, whose demand reaches no segment,
        // and the driver that evaluates a filter between a step and the OUTER CROSS step that gates it runs both steps
        return residual != null && SqlExecutionRequirements.isObserved(residual)
                || JoinStepRules.isGated(steps, position) && !isParallelFilter(step)
                || JoinStepRules.hasObservedDrivingStep(steps, position, state.observedDrivingPlans);
    }

    /**
     * Joins the sides of a relational step, by rows of {@code master} and {@code slave}, as {@code choice} says: the rows of
     * one probe a build of the other, or of the one that has fewer rows as an execution opens. {@code isCounting}: the
     * consumer reads nothing of the rows but their number. {@code numbers}: those that the rows get at a step of the join,
     * or null. Takes {@code master} and {@code slave}, on success or failure.
     */
    private PlanRows addProbe(PlanRows master, PlanRows slave, JoinPlan join, int position, StepChoice choice, boolean isCounting,
                              @Nullable BuildRowNumbers numbers) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final OutputSchema masterOutput = steps.getQuick(position - 1).getOutput();
        final OutputSchema slaveOutput = step.getInput().getOutput();
        // The time series steps after this one read its rows in order. The rows that a RIGHT or FULL step before it
        // NULL-extended have none.
        final boolean isPaired = step.getJoinType().isMasterNullExtensionRead();
        final BoundExpression residual = stepFilter(step);
        final boolean isObservedResidual = residual != null && SqlExecutionRequirements.isObserved(residual);
        final BatchDelivery joinDelivery = generator.deliveries.of(join);
        final boolean consumesTimestamp = LogicalPlans.consumesInputTimestamp(join, 0);
        final boolean isOrdered = !isPaired
                && (isObservedResidual || joinDelivery.mode() != BatchDelivery.Mode.UNORDERED || consumesTimestamp);
        // a build whose rows are only counted keeps none
        final boolean isCountingRows = isCounting && residual == null;
        final BuildRowNumbers.Build numbered = numbers != null ? numbers.getBuild(position) : null;
        final int drivers = choice.stage().workers();
        final BuildSide plannedSide = JoinStepRules.buildSide(steps, position, state.observedDrivingPlans);
        final PlanRows plannedBuild = plannedSide == BuildSide.MASTER ? master : slave;
        final PlanRows plannedProbe = plannedSide == BuildSide.MASTER ? slave : master;
        final LogicalPlan plannedBuildPlan = plannedSide == BuildSide.MASTER ? steps.getQuick(0).getInput() : step.getInput();
        final LogicalPlan plannedProbePlan = plannedSide == BuildSide.MASTER ? step.getInput() : steps.getQuick(0).getInput();
        // Order-sensitive joins must keep their probe side fixed: any residual with side effects,
        // designated-timestamp consumers, LEFT_OUTER whenever any order is observed, SEQUENCED or
        // non-positional ordered deliveries (e.g. first()/last(), Window, SAMPLE BY), limited
        // consumers (LIMIT without ORDER BY), or non-sort positional consumers unless the planned
        // build is an ordered scan-only DriverRows pipeline (unaffected by HASH_BUILD UNORDERED
        // delivery) and the planned probe is an ordered DriverRows over a strictly total-ordered
        // input. Unlimited positional INNER/RIGHT/FULL joins over ordered scans (RESULT, single-group
        // Group By) and joins under Sort/Top-K still allow open-time build-side rederivation.
        final boolean isOrderPinned = isObservedResidual
                || consumesTimestamp
                || (isOrdered && (step.getJoinType() == JoinKind.LEFT_OUTER
                || joinDelivery.mode() == BatchDelivery.Mode.SEQUENCED
                || !joinDelivery.isPositional()
                || joinDelivery.isLimited()
                || (!joinDelivery.isSortConsumer()
                && (!(plannedBuild instanceof DriverRows buildRows
                && buildRows.isScan()
                && buildRows.isOrdered()
                && isOrderedScanInput(plannedBuildPlan))
                || !(plannedProbe instanceof DriverRows probeRows
                && probeRows.isOrdered()
                && generator.deliveries.hasTotalOrder(plannedProbePlan))))));
        final boolean isRederivedBuildSide = !isOrderPinned
                && (drivers == 1 && state.parallelism().getDrivers() == 1
                || drivers == state.parallelism().getDrivers())
                && !feedsSharedProducer(join)
                && !isSharedInput(master)
                && !isSharedInput(slave)
                && !hasGateOnMaster(steps, position)
                && !hasGatePlan(step.getInput())
                && !isDrivingSerial(steps, position)
                && plannedSide != BuildSide.SMALLER
                && !(plannedProbe instanceof DriverRows probeRows && probeRows.hasPartitioning())
                && !(plannedProbe instanceof DriverRows probeRows && !probeRows.isBareScan()
                && plannedBuild instanceof DriverRows buildRows && buildRows.isBareScan())
                && JoinStepRules.canRederiveBuildSide(steps, position, state.observedDrivingPlans)
                && !wouldDowngradeSymbolKey(step, masterOutput, master.metadata(), slaveOutput, slave.metadata(), plannedSide);
        final BuildSide side = isRederivedBuildSide
                || !isOrdered && !isCountingRows && JoinStepRules.canBuildSmaller(steps, position, state.observedDrivingPlans)
                ? BuildSide.SMALLER
                : plannedSide;
        final boolean isMasterBuilt = side == BuildSide.MASTER;
        final boolean isExplainMasterBuilt = isRederivedBuildSide ? plannedSide == BuildSide.MASTER : isMasterBuilt;
        final KeySummary summary = JoinStepRules.keySummary(steps, position, state.observedDrivingPlans);
        Subplan built = null;
        DriverRows rows = null;
        Subplan serialResult = null;
        PhysicalSerialJoinSides serialSides = null;
        PhysicalJoinSides sides = null;
        PhysicalSegment segment = null;
        PhysicalJoinBuild build = null;
        PhysicalJoinProbe probe = null;
        try {
            final InputProjection masterValues = new InputProjection(masterOutput, master.metadata());
            final InputProjection slaveValues = new InputProjection(slaveOutput, slave.metadata());
            final JoinKeyColumns keys = JoinKeyColumns.of(step.getKeys(), masterOutput, masterValues, slaveOutput, slaveValues,
                    side != BuildSide.SLAVE, side != BuildSide.MASTER);
            final PairColumns pairs = residual != null
                    ? new PairColumns(residual, masterOutput, masterValues.getMetadata(), slaveOutput, slaveValues.getMetadata()) : null;
            final IntList columns = new IntList();
            final GenericRecordMetadata joined = isCountingRows ? new GenericRecordMetadata()
                    : withMarks(join, position, masterValues.getMetadata(), JoinStepLayout.joined(join, position, masterValues.getMetadata(), slaveValues.getMetadata(), columns), columns);
            if (numbers != null) {
                // those of the steps before, then its own
                final int first = joined.getColumnCount();
                for (int i = 0, n = numbers.getColumnCount(); i < n; i++) {
                    columns.add(numbers.getColumn() + i);
                }
                if (numbered != null && numbered.hasKeys()) {
                    columns.add(JoinSpec.ROW_NUMBER);
                }
                while (joined.getColumnCount() < columns.size()) {
                    joined.add(new TableColumnMetadata(uniqueName(joined, "number"), ColumnType.INT));
                }
                numbers.carry(join, first, joined.getColumnCount() - first);
            }
            final ExplainNode node = generator.joinSteps.explainStep(step, "", step.isKeyed(), isExplainMasterBuilt, summary, master.metadata(), slave.metadata());
            final ObjList<JoinSpec> specs = new ObjList<>(2);
            // the column of the marks is the one behind the output of the steps before
            specs.add(new JoinSpec(step.getJoinType(), step.getNullKeyMatch(), isMasterBuilt, masterValues.getMetadata(), slaveValues.getMetadata(), keys, pairs,
                    columns, numbered, isPaired ? masterOutput.getColumnCount() : -1, summary != null, isCountingRows, isOrdered));
            master = master.compute(masterValues, state.scope());
            slave = slave.compute(slaveValues, state.scope());
            Handle<? extends PhysicalJoinBuild.SideChoice> sidesHandle = null;
            if (side == BuildSide.SMALLER) {
                specs.add(specs.getQuick(0).reversed());
                if (drivers == 1 && state.parallelism().getDrivers() == 1 && !feedsSharedProducer(join)
                        && !JoinStepRules.isMarked(steps, position) && !JoinStepRules.isGated(steps, position)
                        && step.getJoinType() != JoinKind.OUTER_CROSS) {
                    final Subplan masterSubplan = master.serial();
                    master = masterSubplan;
                    final Subplan slaveSubplan = slave.serial();
                    slave = slaveSubplan;
                    serialSides = new PhysicalSerialJoinSides(masterSubplan.pipeline(), slaveSubplan.pipeline(), isExplainMasterBuilt);
                    master = slave = null;
                    sidesHandle = serialSides.getHandle();
                    built = new Subplan(PhysicalPipeline.of(serialSides.built(), new ObjList<>()), NO_COLUMNS, null);
                } else {
                    final DriverRows masterRows = DriverRows.ofInput(generator, master, steps.getQuick(0).getInput(), drivers);
                    master = masterRows;
                    final DriverRows slaveRows = DriverRows.ofInput(generator, slave, step.getInput(), drivers);
                    slave = slaveRows;
                    final PhysicalSegmentRows masterTaken = masterRows.takeRows();
                    final PhysicalSegmentRows slaveTaken;
                    try {
                        slaveTaken = slaveRows.takeRows();
                    } catch (Throwable th) {
                        Misc.free(masterTaken, th);
                        throw th;
                    }
                    try {
                        sides = new PhysicalJoinSides(masterTaken, slaveTaken, isExplainMasterBuilt);
                    } catch (Throwable th) {
                        Misc.free(slaveTaken, th);
                        Misc.free(masterTaken, th);
                        throw th;
                    }
                    master = slave = null;
                    sidesHandle = sides.getHandle();
                    final String probeOrder = isRederivedBuildSide
                            ? (isExplainMasterBuilt ? slaveRows.getOrder() : masterRows.getOrder())
                            : "restores probe order";
                    rows = new DriverRows(generator, sides, join, joined, drivers, probeOrder);
                    final PhysicalJoinSides sidesRef = sides;
                    sides = null;
                    segment = new PhysicalSegment(generator.configuration,
                            new PhysicalSegmentRows(sidesRef.built(), new PhysicalPreparations(), new ObjList<>(), drivers), NO_COLUMNS, BatchDelivery.LOCAL_SINKS, true);
                    built = new Subplan(PhysicalPipeline.of(segment, new ObjList<>()), NO_COLUMNS, segment);
                    segment = null;
                }
                if (!isRederivedBuildSide) {
                    node.note("builds the input that reports fewer rows when it executes and probes the other");
                }
            } else {
                final PlanRows building = isMasterBuilt ? master : slave;
                final PlanRows driving = isMasterBuilt ? slave : master;
                // each call takes its rows, on success or failure
                master = isMasterBuilt ? null : master;
                slave = isMasterBuilt ? slave : null;
                // the drivers of the plan find the keys of the rows of a serial stage and lay them out faster than its one, also
                // for a step that one driver probes
                final LogicalPlan buildPlan = !isMasterBuilt ? step.getInput() : position == 1 ? steps.getQuick(0).getInput() : join;
                built = Subplan.ofBuild(step.isKeyed() && state.parallelism().getDrivers() > 1
                        ? DriverRows.of(generator, building, buildPlan, state.parallelism().getDrivers())
                        : building);
                master = slave = null;
                if (drivers == 1 && state.parallelism().getDrivers() == 1
                        && (driving instanceof Subplan || driving instanceof DriverRows drivingRows && drivingRows.getDrivers() == 1 && !drivingRows.isShared())
                        && !feedsSharedProducer(join)
                        && !isDrivingSerial(steps, position) && step.getJoinType() != JoinKind.OUTER_CROSS
                        && !JoinStepRules.isMarked(steps, position) && !JoinStepRules.isGated(steps, position)) {
                    serialResult = driving.serial();
                } else {
                    rows = DriverRows.of(generator, isDrivingSerial(steps, position) ? driving.serial() : driving, join, drivers);
                }
            }
            final boolean isBareScan = rows != null && rows.isBareScan();
            final OutputSchema builtOutput = isExplainMasterBuilt ? masterOutput : slaveOutput;
            final boolean isConditionalRf = sidesHandle != null && !isRederivedBuildSide;
            final ObjList<RuntimeFilterSpec> producedRfs = state.runtimeFilters != null ? state.runtimeFilters.getProducedSpecs(step) : null;
            final String rfBuildDetail = state.runtimeFilters != null ? state.runtimeFilters.formatBuildDetail(producedRfs, isConditionalRf) : null;
            if (rfBuildDetail != null && isConditionalRf) {
                node.detail("dynamic filter build", rfBuildDetail);
            }
            final boolean isMasterBuildUnfiltered = position == 1 && isUnfilteredBuildPlan(steps.getQuick(0).getInput());
            final boolean isSlaveBuildUnfiltered = isUnfilteredBuildPlan(step.getInput());
            build = new PhysicalJoinBuild(
                    built,
                    sidesHandle,
                    specs,
                    step.getJoinType() == JoinKind.OUTER_CROSS,
                    producedRfs,
                    isExplainMasterBuilt,
                    isMasterBuildUnfiltered,
                    isSlaveBuildUnfiltered
            );
            built = null;
            if (serialSides != null) {
                if (isRederivedBuildSide) {
                    final ExplainNode buildNode = generator.joinSteps.explainBuild(step, builtOutput, isExplainMasterBuilt, summary, isCountingRows, 1);
                    if (rfBuildDetail != null) {
                        buildNode.detail("dynamic filter build", rfBuildDetail);
                    }
                    build.show(buildNode);
                }
                probe = new PhysicalJoinProbe(build, true);
                final PhysicalJoinBuild buildRef = build;
                build = null;
                probe.show(node.choice(choice.stage()));
                final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
                stages.add(probe);
                final PhysicalPipeline pipeline = PhysicalPipeline.of(serialSides, stages);
                serialSides = null;
                probe = null;
                final Subplan result = new Subplan(pipeline, joined);
                if (numbered != null) {
                    numbers.setBuild(numbered, buildRef, result, null);
                }
                return result;
            }
            if (serialResult != null) {
                final ExplainNode buildNode = generator.joinSteps.explainBuild(step, builtOutput, isMasterBuilt, summary, isCountingRows, 1);
                if (rfBuildDetail != null) {
                    buildNode.detail("dynamic filter build", rfBuildDetail);
                }
                build.show(buildNode);
                probe = new PhysicalJoinProbe(build, true);
                final PhysicalJoinBuild buildRef = build;
                build = null;
                probe.show(node.choice(choice.stage()));
                final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
                stages.add(probe);
                final Subplan chainedFrom = serialResult;
                final PhysicalPipeline pipeline = PhysicalPipeline.of(serialResult.pipeline(), stages);
                probe = null;
                final Subplan result = new Subplan(pipeline, joined);
                serialResult = null;
                if (numbered != null) {
                    numbers.setBuild(numbered, buildRef, result, chainedFrom);
                }
                return result;
            }
            if (numbered != null) {
                numbers.setBuild(numbered, build, rows, null);
            }
            if (sidesHandle == null || isRederivedBuildSide) {
                final int buildWorkers = sidesHandle != null ? drivers : (build.isParallel() ? state.parallelism().getDrivers() : 1);
                final ExplainNode buildNode = generator.joinSteps.explainBuild(step, builtOutput, isExplainMasterBuilt, summary, isCountingRows, buildWorkers);
                if (rfBuildDetail != null) {
                    buildNode.detail("dynamic filter build", rfBuildDetail);
                }
                build.show(buildNode);
                if (sidesHandle == null && step.getJoinType() == JoinKind.INNER) {
                    rows.addEqualColumns(step, builtOutput);
                }
            }
            final PhysicalJoinBuild buildRef = build;
            build = null;
            rows.addProbe(buildRef, joined, step.getOutput()).show(node.choice(choice.stage()));
            if (isBareScan && specs.getQuick(0).isCartesian() && step.getJoinedRowFilter() == null) {
                rows.countProduct(buildRef);
            }
            return rows;
        } catch (Throwable th) {
            Misc.free(probe, th);
            Misc.free(build, th);
            Misc.free(built, th);
            Misc.free(segment, th);
            Misc.free(sides, th);
            Misc.free(serialSides, th);
            Misc.free(rows, th);
            Misc.free(serialResult, th);
            Misc.free(slave, th);
            Misc.free(master, th);
            throw th;
        }
    }

    private void addUnnest(DriverRows rows, JoinPlan join, int position, StepChoice choice) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final UnnestSpec spec = step.getUnnest();
        final RecordMetadata master = rows.metadata();
        final InputProjection lists = new InputProjection(steps.getQuick(position - 1).getOutput(), master);
        final PhysicalUnnest unnest = new PhysicalUnnest(spec, lists, spec.isStandalone() ? 0 : master.getColumnCount(),
                generator.configuration.getJsonUnnestMaxValueSize(), rows.getMemoryTurns());
        rows.addStep();
        rows.compute(lists, state.scope());
        rows.getStages().add(unnest);
        unnest.show(generator.joinSteps.explainUnnest(step).choice(choice.stage()));
        rows.setRows(JoinStepLayout.unnested(join, position, master), step.getOutput());
    }

    /**
     * Whether {@code rows} reads a shared result directly (including through driver stages such as Filter or Projection),
     * so wrapping it in {@link PhysicalJoinSides} would mark {@link PhysicalSharedResult.Reader#addTo} as uncollected and
     * disable zero-copy {@link io.questdb.griffin.batch.HandedOutRows}.
     */
    private static boolean isSharedInput(PlanRows rows) {
        return rows instanceof DriverRows driven && driven.isShared();
    }

    private static boolean hasGateOnMaster(ObjList<JoinInput> steps, int position) {
        for (int i = 0; i < position; i++) {
            final JoinInput step = steps.getQuick(i);
            if (i > 0 && step.isAlgorithmDecided() && PlanRules.isGate(step.getFilterAlgorithm())
                    || hasGatePlan(step.getInput())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code plan} contains a runtime-constant gate filter that can short-circuit its join partner at open time.
     * Wrapping a gated input in {@link PhysicalJoinSides} / {@link PhysicalSerialJoinSides} opens both inputs before
     * choosing and hides the gate from enclosing segment preparations, defeating false-gate short-circuiting.
     */
    private static boolean hasGatePlan(@Nullable LogicalPlan plan) {
        if (plan == null) {
            return false;
        }
        return switch (plan) {
            case FilterPlan filter -> PlanRules.isGate(filter.getAlgorithm()) || hasGatePlan(filter.getChild());
            case ScanPlan scan -> scan.getResidual() != null && PlanRules.isGate(scan.getResidualAlgorithm());
            case JoinPlan join -> {
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                for (int i = 0, n = ordered.size(); i < n; i++) {
                    final JoinInput step = ordered.getQuick(i);
                    if (i > 0 && step.isAlgorithmDecided() && PlanRules.isGate(step.getFilterAlgorithm())
                            || hasGatePlan(step.getInput())) {
                        yield true;
                    }
                }
                yield false;
            }
            default -> {
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    if (hasGatePlan(plan.inputAt(i))) {
                        yield true;
                    }
                }
                yield false;
            }
        };
    }

    /**
     * Whether {@code join} itself or an enclosing unary stage in the current chain is a shared result producer,
     * which needs a {@link PhysicalSegment} so {@link PhysicalSharedResult#tryHandOut} can stream batches to
     * readers instead of materializing the full result into memory.
     */
    private boolean feedsSharedProducer(JoinPlan join) {
        if (generator.sharedResults.isProducer(join)) {
            return true;
        }
        for (int i = state.chain.size() - 1; i >= state.chainBase; i--) {
            if (generator.sharedResults.isProducer(state.chain.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The rows that the plan proves empty where {@code isEmptied}, of the plan that puts out {@code output}. Takes
     * {@code rows}, on success or failure.
     */
    private PlanRows emptied(PlanRows rows, OutputSchema output, boolean isEmptied) {
        return isEmptied ? generator.emptied(rows.serial(), output) : rows;
    }

    /**
     * The rows of the steps up to {@code step} after the filter of its joined rows, if any, which their drivers run, or one
     * that cannot run there on their consumer; none when the filter folds to false. Takes {@code rows}, on success or
     * failure.
     */
    private PlanRows filtered(PlanRows planRows, JoinPlan join, JoinInput step) throws SqlException {
        if (planRows instanceof Subplan subplan) {
            final BoundExpression filter = step.getJoinedRowFilter();
            if (step.getFilterAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE) {
                return generator.emptied(subplan, step.getOutput());
            }
            if (filter == null) {
                return subplan;
            }
            final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
            try {
                if (PlanRules.isGate(step.getFilterAlgorithm())) {
                    final PhysicalBatchGate gate = new PhysicalBatchGate(new PhysicalGate(filter), subplan.metadata().getColumnCount());
                    gate.show(generator.explainer.explainFilter(filter, step.getOutput()));
                    stages.add(gate);
                } else {
                    final PhysicalOperator<?> stage = generator.describeFilter(filter, null, step.getOutput(), subplan.metadata());
                    stage.show(generator.explainer.explainFilter(filter, step.getOutput()));
                    stages.add(stage);
                }
                return new Subplan(PhysicalPipeline.of(subplan.pipeline(), stages), subplan.metadata());
            } catch (Throwable th) {
                Misc.freeObjList(stages, th);
                Misc.free(subplan, th);
                throw th;
            }
        }
        final DriverRows rows = (DriverRows) planRows;
        rows.setPlan(join);
        final BoundExpression filter = step.getJoinedRowFilter();
        if (step.getFilterAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE) {
            return generator.emptied(rows.serial(), step.getOutput());
        }
        if (filter == null) {
            return rows;
        }
        if (PlanRules.isGate(step.getFilterAlgorithm())) {
            try {
                rows.addGate(filter).show(generator.explainer.explainFilter(filter, step.getOutput()));
                return rows;
            } catch (Throwable th) {
                Misc.free(rows, th);
                throw th;
            }
        }
        final RecordMetadata metadata = rows.metadata();
        final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
        try {
            // a filter that waits evaluates no row that its consumer does not read
            final PlanRules.SplitPredicate split = rows.isSerial() || isParallelFilter(step) ? new PlanRules.SplitPredicate(filter, null)
                    : SqlExecutionRequirements.requiresLiveWalProgress(filter) ? new PlanRules.SplitPredicate(null, filter)
                      : PlanRules.split(filter, true, generator.expressionRewriter);
            if (split.parallel() != null) {
                rows.addFilter(split.parallel());
            }
            if (split.serial() == null) {
                return rows;
            }
            stages.add(generator.describeFilter(split.serial(), null, step.getOutput(), metadata));
            stages.getLast().show(generator.explainer.explainFilter(split.serial(), step.getOutput())
                    .choice(state.parallelism().serial("applies a filter that cannot run in parallel")));
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(rows, th);
            throw th;
        }
        PhysicalSource<?> gathered = null;
        try {
            gathered = rows.gather();
            final PhysicalPipeline pipeline = PhysicalPipeline.of(gathered, stages);
            gathered = null;
            stages.clear();
            return new Subplan(pipeline, metadata);
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            if (gathered != null) {
                Misc.free(gathered, th);
            } else {
                Misc.free(rows, th);
            }
            throw th;
        }
    }

    /**
     * Returns whether {@code plan} is a raw unfiltered full table scan (ignoring projections and sorts).
     * Large unfiltered builds skip Bloom construction because they contain all keys of the table and cannot reject
     * foreign-key probe rows.
     */
    private static boolean isUnfilteredBuildPlan(LogicalPlan plan) {
        LogicalPlan current = plan;
        while (current != null) {
            if (current instanceof ScanPlan scan) {
                return scan.getResidual() == null
                        && scan.getFrameResidual() == null
                        && scan.getLimitLo() == null
                        && scan.getLimitHi() == null
                        && scan.getIntervalScan() == ScanPlan.IntervalScan.NONE
                        && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES;
            }
            if (current instanceof ProjectPlan project) {
                current = project.getChild();
                continue;
            }
            if (current instanceof SortPlan sort) {
                current = sort.getChild();
                continue;
            }
            return false;
        }
        return false;
    }

    /**
     * Adds the marks to {@code joined}, the rows of relational step {@code position}, and to {@code columns}, their places:
     * those of its own rows, see {@link JoinSpec#HAS_MASTER}, or those that rows of {@code master} have behind the output of
     * the steps before, which a later step reads.
     */
    private static GenericRecordMetadata withMarks(JoinPlan join, int position, RecordMetadata master, GenericRecordMetadata joined, IntList columns) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        if (JoinStepRules.isMarked(steps, position)) {
            columns.add(JoinSpec.HAS_MASTER);
        } else if (!steps.getQuick(position).getJoinType().isMasterNullExtensionRead() && JoinStepRules.readsMarks(steps, position)) {
            columns.add(steps.getQuick(position - 1).getOutput().getColumnCount());
            assert ColumnType.isBoolean(master.getColumnType(columns.getLast()));
        } else {
            return joined;
        }
        joined.add(new TableColumnMetadata(uniqueName(joined, "mark"), ColumnType.BOOLEAN));
        return joined;
    }

    /**
     * Joins step {@code position}, an ASOF or LT step or an UNNEST, to {@code rows}, which it drives by, in their drivers.
     * Takes {@code rows}, on success or failure.
     */
    PlanRows join(DriverRows rows, JoinPlan join, int position, StepChoice choice) throws SqlException {
        try {
            if (choice.algorithm() == StepAlgorithm.UNNEST) {
                addUnnest(rows, join, position, choice);
            } else {
                generator.timeSteps.addAsof(rows, join, position);
            }
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        return filtered(rows, join, join.getOrderedInputs().getQuick(position));
    }

    /**
     * Joins relational step {@code position} to {@code joined}, the rows of the steps before it, or to the first input of
     * the join when null. {@code isCounting}: the step is the last of the join, and its consumer reads nothing of its rows
     * but their number. {@code numbers}: those that the rows get at a step of the join, or null. Takes {@code joined}, on
     * success or failure.
     */
    PlanRows joinRelational(@Nullable PlanRows joined, JoinPlan join, int position, StepChoice choice, boolean isCounting, @Nullable BuildRowNumbers numbers)
            throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final boolean isRightDriven = JoinStepRules.isRightDriven(steps, position, state.observedDrivingPlans);
        final boolean isDrivenInDrivers = choice.stage().workers() > 1 && !isDrivingSerial(steps, position);
        PlanRows master = joined;
        final PlanRows slave;
        final int perBatchMark = pushUnionPerBatchSymbols(join, steps, position, choice);
        try {
            if (master == null) {
                final LogicalPlan first = steps.getQuick(0).getInput();
                master = isRightDriven ? generator.rowsInDrivers(first) : generator.drivingRows(first, isDrivenInDrivers);
            }
            // a keyed LEFT or RIGHT step whose ON residual is constant false matches no row of the input it NULL-extends, so it
            // opens none of that input
            master = emptied(master, steps.getQuick(position - 1).getOutput(), LogicalPlans.isMasterEmptied(step));
            final PlanRows input = isRightDriven ? generator.drivingRows(step.getInput(), isDrivenInDrivers) : generator.rowsInDrivers(step.getInput());
            slave = emptied(input, step.getInput().getOutput(), LogicalPlans.isSlaveEmptied(step));
        } catch (Throwable th) {
            Misc.free(master, th);
            throw th;
        } finally {
            generator.sets.popPerBatchSymbolColumns(perBatchMark);
        }
        return filtered(addProbe(master, slave, join, position, choice, isCounting, numbers), join, step);
    }

    /**
     * Registers UNION ALL SYMBOL columns that are consumed solely as equality join keys on {@code step}, so
     * {@link BatchSetPlanner} preserves each branch's native dictionary per batch instead of materializing a merged
     * {@link io.questdb.griffin.batch.expr.SharedDictionaries.Common} dictionary across all rows.
     */
    private int pushUnionPerBatchSymbols(JoinPlan join, ObjList<JoinInput> steps, int position, StepChoice choice) {
        final int mark = generator.sets.perBatchSymbolMark();
        final JoinInput step = steps.getQuick(position);
        final int drivers = choice.stage().workers();
        if (!step.isKeyed()
                || step.getNullKeyMatch() != null
                || drivers != state.parallelism().getDrivers()
                || feedsSharedProducer(join)
                || isDrivingSerial(steps, position)
                || JoinStepRules.isMarked(steps, position)
                || JoinStepRules.isGated(steps, position)
                || step.getJoinType() == JoinKind.OUTER_CROSS) {
            return mark;
        }
        if (position == 1 && steps.getQuick(0).getInput() instanceof SetOperationPlan masterUnion) {
            maybePushUnionSide(masterUnion, step, true, drivers);
        }
        if (step.getInput() instanceof SetOperationPlan slaveUnion) {
            maybePushUnionSide(slaveUnion, step, false, drivers);
        }
        return mark;
    }

    private void maybePushUnionSide(SetOperationPlan union, JoinInput step, boolean isMaster, int expectedDrivers) {
        if (union.isMerged()
                || !union.isSymbolRestorationRequired()
                || union.getSymbolColumns().size() == 0
                || generator.sharedResults.isShared(union)
                || (state.runtimeFilters != null && state.runtimeFilters.hasTargets(union))) {
            return;
        }
        final OutputSchema unionOutput = union.getOutput();
        final OutputSchema stepOutput = step.getOutput();
        final BoundExpression residual = stepFilter(step);
        final BoundExpression joinedFilter = step.getJoinedRowFilter();
        final ObjList<JoinKey> keys = step.getKeys();
        IntList cols = null;
        final IntList unionSymCols = union.getSymbolColumns();
        for (int i = 0, n = unionSymCols.size(); i < n; i++) {
            final int colIdx = unionSymCols.getQuick(i);
            final int colId = unionOutput.getColumnId(colIdx);
            // Column must not escape the join step or be read by residuals/post-join filters.
            if (stepOutput.getColumnIndexById(colId) >= 0) {
                continue;
            }
            if (residual != null && LogicalPlans.readsColumn(residual, colId)) {
                continue;
            }
            if (joinedFilter != null && LogicalPlans.readsColumn(joinedFilter, colId)) {
                continue;
            }
            boolean isJoinKey = false;
            for (int k = 0, kn = keys.size(); k < kn; k++) {
                final JoinKey key = keys.getQuick(k);
                if (key.getLookupKeyIndex() != -1) {
                    continue;
                }
                final int keyColId = isMaster ? key.getMasterColumnId() : key.getSlaveColumnId();
                if (keyColId == colId) {
                    isJoinKey = true;
                    break;
                }
            }
            if (!isJoinKey || !allBranchesEmitSymbol(union, colIdx)) {
                continue;
            }
            if (cols == null) {
                cols = new IntList(unionSymCols.size());
            }
            cols.add(colIdx);
        }
        if (cols != null) {
            generator.sets.pushPerBatchSymbolColumns(union, cols, expectedDrivers);
        }
    }

    private boolean allBranchesEmitSymbol(SetOperationPlan union, int colIdx) {
        for (int i = 0, n = union.inputCount(); i < n; i++) {
            final LogicalPlan child = union.inputAt(i);
            if (child instanceof SetOperationPlan nested
                    && !nested.isMerged()
                    && !nested.isSymbolRestorationRequired()
                    && !generator.sharedResults.isShared(nested)) {
                if (!allBranchesEmitSymbol(nested, colIdx)) {
                    return false;
                }
            } else if (colIdx >= child.getOutput().getColumnCount()
                    || !ColumnType.isSymbol(child.getOutput().getColumnType(colIdx))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns true when {@code plannedSide} builds a static-dictionary SYMBOL key against a non-static SYMBOL probe key
     * (such as a UNION ALL with per-branch dictionaries), so widening {@code plannedSide} to {@link BuildSide#SMALLER}
     * would force {@link JoinKeyColumns} to downgrade the key from SYMBOL to STRING and lose {@code BySymbol}.
     */
    private static boolean wouldDowngradeSymbolKey(
            JoinInput step,
            OutputSchema masterOutput,
            RecordMetadata masterMeta,
            OutputSchema slaveOutput,
            RecordMetadata slaveMeta,
            BuildSide plannedSide
    ) {
        final boolean isPlannedMasterBuilt = plannedSide == BuildSide.MASTER;
        final ObjList<JoinKey> keys = step.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getLookupKeyIndex() != -1) {
                continue;
            }
            final int masterCol = masterOutput.getColumnIndexById(key.getMasterColumnId());
            final int slaveCol = slaveOutput.getColumnIndexById(key.getSlaveColumnId());
            if (!ColumnType.isSymbol(masterMeta.getColumnType(masterCol))
                    || !ColumnType.isSymbol(slaveMeta.getColumnType(slaveCol))) {
                continue;
            }
            final boolean isMasterStatic = masterMeta.isSymbolTableStatic(masterCol);
            final boolean isSlaveStatic = slaveMeta.isSymbolTableStatic(slaveCol);
            if (isPlannedMasterBuilt ? (isMasterStatic && !isSlaveStatic) : (isSlaveStatic && !isMasterStatic)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Joins SPLICE step {@code position} of {@code join} over {@code joined} (or the first input when null) in drivers,
     * see {@link TimeStepPlanner#splice}. Takes {@code joined}, on success or failure.
     */
    PlanRows splice(@Nullable PlanRows joined, JoinPlan join, int position, StepChoice choice) throws SqlException {
        return filtered(generator.timeSteps.splice(joined, join, position, choice.stage()), join, join.getOrderedInputs().getQuick(position));
    }
}
