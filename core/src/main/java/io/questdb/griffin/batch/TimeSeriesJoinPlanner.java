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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.codegen.JoinFactoryGenerator;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.griffin.codegen.ProjectionFactoryGenerator;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchJoinPlanner.addJoinColumns;
import static io.questdb.griffin.batch.BatchRuntime.BATCH_ROW_COUNT;
import static io.questdb.griffin.batch.JoinStepRules.isAscendingProbeScan;
import static io.questdb.griffin.batch.JoinStepRules.waitsForWal;
import static io.questdb.griffin.batch.PlanRules.isEmpty;
import static io.questdb.griffin.batch.PlanRules.isSerial;

/**
 * Plans the HORIZON JOIN and the WINDOW JOIN, which read their inputs in timestamp order and are no steps of a join
 * chain, for {@link BatchPlanGenerator}.
 */
final class TimeSeriesJoinPlanner {
    private static final String HORIZON_SPAN_REASON = "sweeps offsets that span more master rows than a step of its drivers holds";
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    TimeSeriesJoinPlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    private static boolean isAscendingTable(ScanPlan scan) {
        return scan.getResidual() == null && scan.getOutput().getTimestampIndex() >= 0 && isAscendingProbeScan(scan);
    }

    private int horizonMetadata(HorizonJoinPlan horizon, RecordMetadata masterMetadata, GenericRecordMetadata metadata, ExplainNode node) {
        addJoinColumns(metadata, masterMetadata, horizon.getMasterAlias());
        final int masterTimestamp = masterMetadata.getTimestampIndex();
        final int timestampType = masterMetadata.getColumnType(masterTimestamp);
        final StringSink offsets = new StringSink();
        offsets.put('[');
        for (int i = 0, n = horizon.getOffsetValues().size(); i < n; i++) {
            if (i > 0) {
                offsets.put(", ");
            }
            final long offset = horizon.getOffsetValues().getQuick(i);
            offsets.put(offset == 0 ? "0s" : generator.explainer.toleranceText(offset, timestampType));
        }
        offsets.put(']');
        node.detail("offsets", offsets);
        metadata.add(new TableColumnMetadata(horizon.getHorizonAlias() + ".offset", ColumnType.LONG));
        metadata.add(new TableColumnMetadata(horizon.getHorizonAlias() + ".timestamp", timestampType));
        metadata.setTimestampIndex(masterTimestamp);
        return timestampType;
    }

    private boolean canParallelHorizon(HorizonJoinPlan horizon, ScanPlan left, int drivers) {
        if (drivers < 2 || !isAscendingTable(left) || generator.planTables.of(left).getRowCount() < (long) drivers * BATCH_ROW_COUNT) {
            return false;
        }
        for (int i = 0; i < horizon.getSlaves().size(); i++) {
            final HorizonJoinSlave step = horizon.getSlaves().getQuick(i);
            if (step.getKeyCheck() != null || !(step.getInput() instanceof ScanPlan right) || !isAscendingTable(right)
                    || right.getIntervalScan() != ScanPlan.IntervalScan.NONE) {
                return false;
            }
        }
        return true;
    }

    private Subplan parallelHorizon(HorizonJoinPlan horizon, ScanPlan left, int drivers, int base) throws SqlException {
        final ScanDescriptor master = generator.segments.segmentScan(left);
        final ObjList<JoinScan> scans = new ObjList<>();
        final ObjList<JoinKeys> keys = new ObjList<>();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final ObjList<OperatorDescriptor<?>> stages = new ObjList<>(1);
        final RecordMetadata masterMetadata = master.getMetadata();
        final ExplainNode node;
        final ExplainNode masterNode;
        final BatchDelivery delivery;
        try {
            masterNode = generator.explainer.explainScan(left, false, state.context().isOverriddenIntrinsics(left.getTableToken())).workers(drivers);
            final ExplainNode join = new ExplainNode("Horizon Join").workers(drivers).output(horizon.getOutput()).child(masterNode);
            final int timestampType = horizonMetadata(horizon, masterMetadata, metadata, join);
            for (int i = 0; i < horizon.getSlaves().size(); i++) {
                final HorizonJoinSlave step = horizon.getSlaves().getQuick(i);
                final ScanPlan right = (ScanPlan) step.getInput();
                final JoinScan scan = generator.segments.scan(right);
                scans.add(scan);
                final RecordMetadata slave = scan.getMetadata();
                addJoinColumns(metadata, slave, step.getAlias());
                join.child(generator.explainer.explainScan(right, false, state.context().isOverriddenIntrinsics(right.getTableToken())));
                if (step.getKeys().size() > 0) {
                    keys.add(new JoinKeys(JoinKeyLayout.of(left.getOutput(), right.getOutput(), step.getKeys(), masterMetadata, slave, false),
                            generator.configuration, generator.asm, masterMetadata, slave));
                    join.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
                } else {
                    keys.add(null);
                }
            }
            stages.add(new HorizonDriverDescriptor(generator.mapConfiguration, masterMetadata, timestampType, horizon.getOffsetValues(), scans, keys));
            // the drivers compute the horizon's rows, whose errors a serial execution raises in scan order
            delivery = generator.deliveries.of(horizon).toSerialConsumer(false);
            node = BatchSegmentPlanner.gather(delivery, drivers, "restores scan order", horizon.getOutput(), join);
        } catch (Throwable th) {
            // the descriptor of the drivers takes the scans
            if (stages.size() > 0) {
                Misc.freeObjList(stages, th);
            } else {
                Misc.freeObjList(scans, th);
            }
            Misc.free(master, th);
            throw th;
        }
        final SegmentDescriptor segment = scanSegment(master, masterNode, stages, metadata, delivery);
        return generator.pipeline(segment, metadata, node, base, state.chain.size() - 1, null, segment, new ObjList<>(), new ObjList<>());
    }

    /**
     * Adds the input of a slave of a serial horizon join that reads the rows of a table a filter selects, and builds
     * the input of the plan's first execution.
     */
    private void addFilteredHorizonInput(HorizonJoinPlan horizon, HorizonJoinSlave step, ScanPlan scan, @Nullable ProjectPlan projection,
                                         RecordMetadata masterMetadata, GenericRecordMetadata metadata, ExplainNode node,
                                         ObjList<HorizonJoinDescriptor.Input> inputs) throws SqlException {
        final BoundExpression expression = scan.getResidual();
        final JoinScan table = generator.segments.scan(scan);
        final HorizonJoinDescriptor.FilteredInput input;
        final RecordMetadata projected;
        try {
            final RecordMetadata source = table.getMetadata();
            final IntList mapping;
            if (projection != null) {
                final GenericRecordMetadata selection = new GenericRecordMetadata();
                mapping = new IntList();
                ProjectionFactoryGenerator.selectColumns(projection, source, selection, mapping);
                projected = selection;
            } else {
                mapping = null;
                projected = source;
            }
            final OutputSchema masterOutput = horizon.getMaster().getOutput();
            final JoinKeys keys = step.getKeys().size() > 0
                    ? new JoinKeys(JoinKeyLayout.of(masterOutput, step.getInput().getOutput(), step.getKeys(), masterMetadata, source, false, mapping),
                    generator.configuration, generator.asm, masterMetadata, source)
                    : null;
            if (keys != null) {
                node.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
            }
            input = new HorizonJoinDescriptor.FilteredInput(generator.mapConfiguration, table, scan.getOutput(), projected, mapping,
                    masterMetadata.getColumnType(masterMetadata.getTimestampIndex()), expression, step.getKeyCheck(), masterOutput, masterMetadata, keys);
        } catch (Throwable th) {
            Misc.free(table, th);
            throw th;
        }
        inputs.add(input);
        input.describe(state.scope());
        addJoinColumns(metadata, projected, step.getAlias());
        node.child(generator.subqueries.withSubqueries(generator.explainer.explainScan(scan, false, state.context().isOverriddenIntrinsics(scan.getTableToken()))
                .predicate("match filter", generator.printer.expressionText(expression)), step));
    }

    private WindowSlave windowSlave(LogicalPlan plan) throws SqlException {
        if (plan instanceof ScanPlan scan && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && !isEmpty(scan)
                && scan.getResidual() == null && scan.getScanDirection() != SortDirection.DESCENDING) {
            final JoinScan table = generator.segments.scan(scan);
            final ExplainNode node = generator.explainer.explainScan(scan, false, state.context().isOverriddenIntrinsics(scan.getTableToken()));
            return new WindowSlave(new WindowJoinDescriptor.FrameSlave(generator.configuration, table), table.getMetadata(), node);
        }
        final Subplan slave = generator.subplan(plan);
        return new WindowSlave(new WindowJoinDescriptor.MaterializedSlave(slave.pipeline(), slave.metadata()), slave.metadata(), slave.node());
    }

    /**
     * Adds the window join of step {@code i} of {@code plan} over rows of {@code metadata} to {@code operators}, and
     * builds the join of the first driver of the plan's first execution; returns the step's output metadata. Owns the
     * input of {@code slave}, on success or failure.
     */
    private RecordMetadata addWindowJoin(WindowJoinPlan plan, int i, RecordMetadata metadata, WindowSlave slave,
                                         ObjList<OperatorDescriptor<?>> operators, boolean isEmpty) throws SqlException {
        final WindowJoinStep step = plan.getSteps().getQuick(i);
        final WindowJoinDescriptor join;
        try {
            final GenericRecordMetadata joined = new GenericRecordMetadata();
            addJoinColumns(joined, metadata, i == 0 ? step.getMasterAlias() : null);
            addJoinColumns(joined, slave.metadata(), step.getSlaveAlias());
            joined.setTimestampIndex(metadata.getTimestampIndex());
            int keyMasterColumn = -1;
            int keySlaveColumn = -1;
            if (!isEmpty && step.getFilter() != null) {
                BoundExpression first = step.getFilter();
                while (first instanceof FunctionExpression call && call.isAnd()) {
                    first = call.argumentAt(0);
                }
                final int split = metadata.getColumnCount();
                final FunctionExpression equality = JoinFactoryGenerator.findWindowJoinSymbolEquality(first, step.getScope(), joined, split);
                if (equality != null) {
                    final int left = step.getScope().getColumnIndexById(((ColumnExpression) equality.argumentAt(0)).getColumnId());
                    final int right = step.getScope().getColumnIndexById(((ColumnExpression) equality.argumentAt(1)).getColumnId());
                    keyMasterColumn = Math.min(left, right);
                    keySlaveColumn = Math.max(left, right) - split;
                }
            }
            join = new WindowJoinDescriptor(generator.configuration, plan, i, metadata, joined, slave.input(), slave.metadata(), isEmpty, keyMasterColumn,
                    keySlaveColumn, waitsForWal(step));
        } catch (Throwable th) {
            Misc.free(slave.input(), th);
            throw th;
        }
        operators.add(join);
        join.describe(state.scope());
        return join.getMetadata();
    }

    private boolean canParallelWindowJoin(WindowJoinPlan plan, ScanPlan left, ScanPlan right, int drivers) {
        if (drivers < 2 || plan.isEmpty() || !isAscendingTable(left) || !isAscendingTable(right)
                || right.getIntervalScan() != ScanPlan.IntervalScan.NONE || generator.planTables.of(left).getRowCount() < (long) drivers * BATCH_ROW_COUNT) {
            return false;
        }
        final WindowJoinStep step = plan.getSteps().getQuick(0);
        if (step.getNullExtension() != WindowJoinStep.NullExtension.NONE || step.getFilter() != null && isSerial(step.getFilter())
                || step.getLoExpression() != null && isSerial(step.getLoExpression()) || step.getHiExpression() != null && isSerial(step.getHiExpression())) {
            return false;
        }
        for (int i = 0; i < step.getAggregates().size(); i++) {
            if (isSerial(step.getAggregates().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private Subplan parallelWindowJoin(WindowJoinPlan plan, ScanPlan left, ScanPlan right, int base, int drivers) throws SqlException {
        final ScanDescriptor master = generator.segments.segmentScan(left);
        final ObjList<OperatorDescriptor<?>> stages = new ObjList<>(1);
        final RecordMetadata result;
        final ExplainNode node;
        final ExplainNode masterNode;
        final BatchDelivery delivery;
        try {
            final JoinScan scan = generator.segments.scan(right);
            final ExplainNode slaveNode = generator.explainer.explainScan(right, false, state.context().isOverriddenIntrinsics(right.getTableToken()));
            final WindowSlave slave = new WindowSlave(new WindowJoinDescriptor.SharedFrameSlave(generator.configuration, scan), scan.getMetadata(), slaveNode);
            result = addWindowJoin(plan, 0, master.getMetadata(), slave, stages, false);
            final WindowJoinStep step = plan.getSteps().getQuick(0);
            masterNode = generator.explainer.explainScan(left, false, state.context().isOverriddenIntrinsics(left.getTableToken())).workers(drivers);
            final ExplainNode joined = generator.explainer.explainWindowJoin(plan, step, false, result, masterNode, slaveNode).workers(drivers);
            // the drivers aggregate each row's window, whose errors a serial execution raises in scan order
            delivery = generator.deliveries.of(plan).toSerialConsumer(false);
            node = BatchSegmentPlanner.gather(delivery, drivers, "restores scan order", plan.getOutput(), joined);
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(master, th);
            throw th;
        }
        final SegmentDescriptor segment = scanSegment(master, masterNode, stages, result, delivery);
        return generator.pipeline(segment, result, node, base, state.chain.size() - 1, null, segment, new ObjList<>(), new ObjList<>());
    }

    /** Takes ownership of the scan and its driver stages. */
    private SegmentDescriptor scanSegment(ScanDescriptor scan, ExplainNode scanNode, ObjList<OperatorDescriptor<?>> stages, RecordMetadata metadata,
                                          BatchDelivery delivery) {
        return new SegmentDescriptor(generator.configuration, scan, scanNode, stages, metadata, BATCH_ROW_COUNT, delivery, true, false, false, null,
                null, null, false);
    }

    /**
     * The serial or parallel plan of a HORIZON JOIN. The drivers of the master's scan look up the matches of their rows
     * where the shape allows it, see {@link #canParallelHorizon}, unless the offsets span more master rows than a step
     * holds at the master's mean density, see {@link HorizonStep#isSpanBeyondStep}: each step would then start the
     * lookups over, while the serial sweep keeps its window of slave rows, so the join sweeps on one driver and EXPLAIN
     * notes why.
     */
    Subplan horizonSubplan(HorizonJoinPlan horizon, int base) throws SqlException {
        StageChoice choice = null;
        if (horizon.getMaster() instanceof ScanPlan left) {
            final int drivers = state.parallelism().getDrivers();
            if (canParallelHorizon(horizon, left, drivers)) {
                final PlanTable table = generator.planTables.of(left);
                if (!HorizonStep.isSpanBeyondStep(horizon.getOffsetValues(), horizon.getSlaves().size(), table.getRowCount(),
                        table.getMinTimestamp(), table.getMaxTimestamp())) {
                    return parallelHorizon(horizon, left, drivers, base);
                }
                choice = state.parallelism().serial(HORIZON_SPAN_REASON);
            }
        }
        final Subplan master = generator.subplan(horizon.getMaster());
        final RecordMetadata masterMetadata = master.metadata();
        final ObjList<HorizonJoinDescriptor.Input> inputs = new ObjList<>(horizon.getSlaves().size());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final ExplainNode node = new ExplainNode("Horizon Join").output(horizon.getOutput()).child(master.node());
        if (choice != null) {
            node.choice(choice);
        }
        final HorizonJoinDescriptor source;
        try {
            final int timestampType = horizonMetadata(horizon, masterMetadata, metadata, node);
            for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
                final HorizonJoinSlave step = horizon.getSlaves().getQuick(i);
                final LogicalPlan slaveRows = PlanRules.joinInput(step.getInput());
                final ProjectPlan projection = slaveRows instanceof ProjectPlan project ? project : null;
                final LogicalPlan rows = projection == null ? slaveRows : PlanRules.joinInput(projection.getChild());
                if (rows instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan scan
                        && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && scan.getResidual() != null
                        && !scan.getTableToken().isLiveView() && !isEmpty(scan)
                        && (projection == null || LogicalPlans.preservesColumnNamesAndTimestamp(projection))) {
                    addFilteredHorizonInput(horizon, step, scan, projection, masterMetadata, metadata, node, inputs);
                    continue;
                }
                final Subplan slave = generator.subplan(step.getInput());
                final RecordMetadata slaveMetadata = slave.metadata();
                final HorizonJoinDescriptor.SlaveInput input;
                try {
                    final OutputSchema masterOutput = horizon.getMaster().getOutput();
                    JoinKeys keys = null;
                    if (step.getKeys().size() > 0) {
                        keys = new JoinKeys(JoinKeyLayout.of(masterOutput, step.getInput().getOutput(), step.getKeys(), masterMetadata, slaveMetadata, false),
                                generator.configuration, generator.asm, masterMetadata, slaveMetadata);
                        node.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
                    }
                    input = new HorizonJoinDescriptor.SlaveInput(generator.mapConfiguration, slave.pipeline(), slaveMetadata, timestampType, keys,
                            step.getKeyCheck(), masterOutput, masterMetadata);
                } catch (Throwable th) {
                    Misc.free(slave.pipeline(), th);
                    throw th;
                }
                inputs.add(input);
                // the inputs of the plan's first execution build in the order of the join's slaves
                input.describe(state.scope());
                generator.subqueries.withSubqueries(node, step);
                addJoinColumns(metadata, slaveMetadata, step.getAlias());
                node.child(slave.node());
            }
            source = new HorizonJoinDescriptor(master.pipeline(), masterMetadata, horizon.getOffsetValues(), inputs);
        } catch (Throwable th) {
            Misc.freeObjList(inputs, th);
            Misc.free(master.pipeline(), th);
            throw th;
        }
        try {
            source.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(source, th);
            throw th;
        }
        return generator.pipeline(source, metadata, node, base, state.chain.size() - 1, null, null, new ObjList<>(), new ObjList<>());
    }

    Subplan windowJoinSubplan(WindowJoinPlan plan, int base) throws SqlException {
        if (plan.getMaster() instanceof ScanPlan left && plan.getSteps().size() == 1 && plan.getSteps().getQuick(0).getSlave() instanceof ScanPlan right) {
            final int drivers = state.parallelism().getDrivers();
            if (canParallelWindowJoin(plan, left, right, drivers)) {
                return parallelWindowJoin(plan, left, right, base, drivers);
            }
        }
        final Subplan master = generator.subplan(plan.getMaster());
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>();
        RecordMetadata metadata = master.metadata();
        ExplainNode node = master.node();
        try {
            for (int i = 0, n = plan.getSteps().size(); i < n; i++) {
                final WindowJoinStep step = plan.getSteps().getQuick(i);
                final WindowSlave slave = windowSlave(step.getSlave());
                final boolean isEmpty = step.getNullExtension() != WindowJoinStep.NullExtension.NONE;
                metadata = addWindowJoin(plan, i, metadata, slave, operators, isEmpty);
                node = generator.explainer.explainWindowJoin(plan, step, isEmpty, metadata, node, slave.node());
            }
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(master.pipeline(), th);
            throw th;
        }
        if (plan.isEmpty()) {
            // the plan proves the window join empty, so it opens none of its inputs
            final Subplan joined = generator.emptied(new Subplan(PipelineDescriptor.of(master.pipeline(), operators), metadata, node), plan.getOutput());
            return generator.pipeline(joined.pipeline(), joined.metadata(), joined.node(), base, state.chain.size() - 1, null, null,
                    new ObjList<>(), new ObjList<>());
        }
        return generator.pipeline(master.pipeline(), metadata, node, base, state.chain.size() - 1, null, null, operators, new ObjList<>());
    }

    private record WindowSlave(WindowJoinDescriptor.Slave input, RecordMetadata metadata, ExplainNode node) {
    }
}
