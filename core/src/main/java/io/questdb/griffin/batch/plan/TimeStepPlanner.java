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

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.DecimalDigits;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.AggregateFilters;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.expr.PhysicalProjection;
import io.questdb.griffin.batch.join.AsofIndexSpec;
import io.questdb.griffin.batch.join.AsofSide;
import io.questdb.griffin.batch.join.JoinKeyColumns;
import io.questdb.griffin.batch.join.JoinScan;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.join.PairLayout;
import io.questdb.griffin.batch.join.PhysicalAsofJoin;
import io.questdb.griffin.batch.join.PhysicalAsofRangeInput;
import io.questdb.griffin.batch.join.PhysicalAsofSweep;
import io.questdb.griffin.batch.join.PhysicalHorizonJoin;
import io.questdb.griffin.batch.join.PhysicalMarkoutJoin;
import io.questdb.griffin.batch.join.PhysicalSpliceInput;
import io.questdb.griffin.batch.join.PhysicalSpliceJoin;
import io.questdb.griffin.batch.join.PhysicalTimeBuild;
import io.questdb.griffin.batch.join.PhysicalWindowJoin;
import io.questdb.griffin.batch.join.Reach;
import io.questdb.griffin.batch.join.SweepSide;
import io.questdb.griffin.batch.join.TimeRight;
import io.questdb.griffin.batch.join.TimeSide;
import io.questdb.griffin.batch.join.WindowJoinLayout;
import io.questdb.griffin.batch.join.WindowSide;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.window.PhysicalWindowStep;
import io.questdb.griffin.batch.window.WindowStep;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.batch.join.JoinStepRules.StepAlgorithm;
import io.questdb.griffin.codegen.ProjectionFactoryGenerator;
import io.questdb.griffin.engine.functions.date.GenerateSeriesLongDefaultFunctionFactory;
import io.questdb.griffin.engine.functions.date.GenerateSeriesLongFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.LongSequenceFunctionFactory;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PhysicalProperties.ScanDirection;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Plans the joins that match rows by time, ASOF, LT, SPLICE, MARKOUT, HORIZON and WINDOW: in the drivers of the left rows, each
 * right side a table that they search or a build of its rows, see {@link TimeSide}, or as a sweep on one driver.
 */
final class TimeStepPlanner {
    private static final ObjList<FunctionExpression> NO_CALLS = new ObjList<>(0);
    private static final ObjList<JoinKey> NO_KEYS = new ObjList<>(0);
    private final BatchPlanGenerator generator;

    TimeStepPlanner(BatchPlanGenerator generator) {
        this.generator = generator;
    }

    private static IntList all(RecordMetadata metadata) {
        final int count = metadata.getColumnCount();
        final IntList columns = new IntList(count);
        for (int i = 0; i < count; i++) {
            columns.add(i);
        }
        return columns;
    }

    private static AsofSide asof(JoinInput step, InputProjection left, int checkColumn) {
        return new AsofSide(left.getMetadata(), checkColumn, step.getJoinType() == JoinKind.LT, step.getToleranceInterval(), Reach.ZERO, null);
    }

    private static int checkColumn(@Nullable BoundExpression check, @Nullable InputProjection left) {
        return check != null && left != null ? left.add(check, ColumnType.BOOLEAN, "check") : -1;
    }

    /**
     * The last of the rows of {@code right} that can match, in time order, {@code lead} after the last row of a left side,
     * whose timestamp is column {@code timeColumnId} of {@code left}, the input that the drivers of {@code rows} read. Null
     * when any row can match, as no input tells the last left time or the right rows are in no order.
     */
    static @Nullable PhysicalTimeBuild.Bound bound(DriverRows rows, LogicalPlan left, int timeColumnId, LogicalPlan right, long lead) {
        final int timestampIndex = PhysicalProperties.timestampIndex(right);
        if (rows.isFannedOut() || rows.isShared()) {
            return null;
        }
        final int leftTimeType = boundedTimeType(left, timeColumnId);
        return leftTimeType >= 0 && PhysicalProperties.isOrdered(right, timestampIndex, ScanDirection.FORWARD, OrderProof.NONE)
                ? new PhysicalTimeBuild.Bound(lead, leftTimeType, right.getOutput().getColumnType(timestampIndex)) : null;
    }

    /**
     * The timestamp type of column {@code columnId} of {@code plan} when its open {@link SegmentInput#getMaxTimestamp()}
     * bounds all rows of that column in the same unit, or -1 when unknown.
     */
    private static int boundedTimeType(LogicalPlan plan, int columnId) {
        while (true) {
            switch (plan) {
                case FilterPlan filter -> plan = filter.getChild();
                case ProjectPlan project -> {
                    final ColumnExpression column = LogicalPlans.passedColumn(project, columnId);
                    if (column == null || column.isCast()) {
                        return -1;
                    }
                    plan = project.getChild();
                    columnId = column.getColumnId();
                }
                case ScanPlan scan -> {
                    final int timestampIndex = scan.getOutput().getTimestampIndex();
                    return timestampIndex >= 0 && scan.getOutput().getColumnId(timestampIndex) == columnId
                            && scan.getNativeTimestampColumnId() == columnId
                            ? scan.getOutput().getColumnType(timestampIndex) : -1;
                }
                case SetOperationPlan union when union.getOperation() == SetOperationKind.UNION_ALL && !union.isMerged() -> {
                    final int index = union.getOutput().getColumnIndexById(columnId);
                    if (index < 0) {
                        return -1;
                    }
                    final int leftType = boundedTimeType(union.getLeft(), union.getLeft().getOutput().getColumnId(index));
                    if (leftType < 0) {
                        return -1;
                    }
                    final int rightType = boundedTimeType(union.getRight(), union.getRight().getOutput().getColumnId(index));
                    return rightType == leftType ? leftType : -1;
                }
                default -> {
                    return -1;
                }
            }
        }
    }

    /**
     * Whether the left input of step {@code position} is bounded by a brief LIMIT (at most one batch of rows),
     * so streaming a sweep avoids materializing an entire right subquery for a handful of left rows.
     */
    private static boolean isBriefLeft(JoinPlan join, int position) {
        if (position != 1) {
            return false;
        }
        LogicalPlan plan = join.getOrderedInputs().getQuick(0).getInput();
        while (plan instanceof ProjectPlan || plan instanceof FilterPlan) {
            plan = plan.inputAt(0);
        }
        return plan instanceof LimitPlan limit && BatchOperatorLowering.readsFewRows(limit);
    }

    /**
     * Whether the right input of an ASOF/LT join is a single-stream ordered plan (non-brief LIMIT or window function)
     * whose open-time row counts decide between parallel {@code Ordered Build} and 1-driver streaming sweep.
     */
    static boolean isSingleStreamOrderedRight(LogicalPlan plan) {
        while (plan instanceof ProjectPlan || plan instanceof FilterPlan) {
            plan = plan.inputAt(0);
        }
        if (plan instanceof LimitPlan limit) {
            return !BatchOperatorLowering.readsFewRows(limit);
        }
        return plan instanceof WindowPlan;
    }

    /**
     * Whether {@code project} selects columns and keeps the timestamp of its input.
     */
    private static boolean isSelection(ProjectPlan project) {
        final int timestampIndex = PhysicalProperties.timestampIndex(project);
        final int inputTimestampIndex = PhysicalProperties.timestampIndex(project.getChild());
        return timestampIndex >= 0 && inputTimestampIndex >= 0 && !LogicalPlans.isComputedProjection(project)
                && project.getExpressions().getQuick(timestampIndex) instanceof ColumnExpression column
                && column.getColumnId() == project.getChild().getOutput().getColumnId(inputTimestampIndex);
    }

    /**
     * The keys that step {@code position} matches rows by, none when it does by their times alone.
     */
    private static ObjList<JoinKey> keys(JoinPlan join, int position, RecordMetadata masterMetadata) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final boolean isKeyed = step.getJoinType() == JoinKind.SPLICE || step.isMarkout() ? step.isKeyed()
                : LogicalPlans.isKeyedTemporalJoin(step, join.getOrderedInputs().getQuick(position - 1).getOutput(), masterMetadata.getTimestampIndex(),
                PhysicalProperties.timestampIndex(step.getInput()));
        return isKeyed ? step.getKeys() : NO_KEYS;
    }

    /**
     * Keeps the scan of {@code rows}, of which a sweep keeps the latest row of each key, on the mapped frames of its table
     * when they have values of variable size, which then stay where they are.
     */
    private static void keepInPlace(Subplan rows) {
        if (rows.pipeline().getSource() instanceof PhysicalSegment segment && segment.getReadPath() != null
                && BatchCopier.forValues(rows.metadata()).fixedRowBytes() < 0) {
            segment.getReadPath().require(ReadPathPolicy.Reason.JOIN_FRAMES);
        }
    }

    private static InputProjection left(JoinPlan join, int position, RecordMetadata masterMetadata) {
        return new InputProjection(join.getOrderedInputs().getQuick(position - 1).getOutput(), masterMetadata);
    }

    /**
     * The elements of {@code columns} at {@code places}.
     */
    private static IntList pick(IntList columns, IntList places) {
        final int count = places.size();
        final IntList picked = new IntList(count);
        for (int i = 0; i < count; i++) {
            picked.add(columns.getQuick(places.getQuick(i)));
        }
        return picked;
    }

    /**
     * The columns of the slave of {@code step} that the step reads of a row that prevails in a window: the timestamp, and
     * those of its filter and its aggregates.
     */
    private static IntList prevailingColumns(WindowJoinStep step) {
        final OutputSchema slave = step.getSlave().getOutput();
        final IntList ids = new IntList();
        if (step.getResidualFilter() != null) {
            LogicalPlans.collectInputColumnIds(step.getResidualFilter(), slave, ids);
        }
        for (int i = 0, n = step.getAggregates().size(); i < n; i++) {
            LogicalPlans.collectInputColumnIds(step.getAggregates().getQuick(i), slave, ids);
        }
        final int timestampIndex = PhysicalProperties.timestampIndex(step.getSlave());
        final IntList columns = new IntList();
        for (int i = 0, n = slave.getColumnCount(); i < n; i++) {
            if (i == timestampIndex || ids.contains(slave.getColumnId(i))) {
                columns.add(i);
            }
        }
        return columns;
    }

    /**
     * What the rows of the master of {@code step} have with those that prevail in their windows, of which the join keeps
     * {@code prevailingColumns}.
     */
    private static OutputSchema prevailingScope(WindowJoinStep step, IntList prevailingColumns) {
        final OutputSchema scope = new OutputSchema();
        scope.addColumnsFrom(step.getMasterScope());
        for (int i = 0, n = prevailingColumns.size(); i < n; i++) {
            scope.addColumnFrom(step.getSlave().getOutput(), prevailingColumns.getQuick(i));
        }
        // the executions of the plan read the schema concurrently
        scope.freeze();
        return scope;
    }

    /**
     * The projection that selects the columns of {@code input} from those of its {@link #searchedTable table}, or null when
     * these are the same.
     */
    private static @Nullable ProjectPlan selection(LogicalPlan input) {
        return PlanRules.joinInput(input) instanceof ProjectPlan project && isSelection(project) ? project : null;
    }

    /**
     * The slave of a WINDOW JOIN as the kernels read it, rows of {@code right}, which match by {@code keys}.
     */
    private static TimeRight windowRight(InputProjection right, JoinKeyColumns keys, WindowJoinLayout layout) {
        final PairLayout pairs = layout.getPairs();
        return TimeRight.ofWindows(right.getMetadata(), keys, pairs != null ? pairs.getColumns().getSlaveColumns() : layout.getDenseColumns());
    }

    /**
     * The columns of {@link WindowJoinStep#getScope()}, those of {@code master} and then those of {@code slave}, or of the
     * latter {@code slaveColumns} alone unless null.
     */
    private static RecordMetadata windowScope(WindowJoinStep step, int index, RecordMetadata master, RecordMetadata slave, @Nullable IntList slaveColumns) {
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        JoinStepLayout.addColumns(joined, master, index == 0 ? step.getMasterAlias() : null);
        if (slaveColumns != null) {
            JoinStepLayout.addColumns(joined, slave, slaveColumns, step.getSlaveAlias());
        } else {
            JoinStepLayout.addColumns(joined, slave, step.getSlaveAlias());
        }
        joined.setTimestampIndex(master.getTimestampIndex());
        return joined;
    }

    /**
     * Adds ASOF or LT step {@code position} to {@code rows}.
     */
    void addAsof(DriverRows rows, JoinPlan join, int position) throws SqlException {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final RecordMetadata masterMetadata = rows.metadata();
        final InputProjection left = left(join, position, masterMetadata);
        final OutputSchema masterOutput = join.getOrderedInputs().getQuick(position - 1).getOutput();
        final IntList masterColumns = JoinStepLayout.outputColumns(masterOutput, step.getOutput());
        final IntList slaveColumns = JoinStepLayout.outputColumns(step.getInput().getOutput(), step.getOutput());
        final ObjList<JoinKey> joinKeys = keys(join, position, masterMetadata);
        final ScanPlan slaveScan = searchedTable(step.getInput());
        if (slaveScan == null) {
            final ProjectedTable projected = projectedTable(step.getInput(), step.getKeys());
            if (projected != null) {
                addProjectedAsof(rows, join, position, step, masterMetadata, left, masterOutput, masterColumns, slaveColumns, joinKeys, projected);
                return;
            }
        }
        final PhysicalTimeBuild.Bound bound = JoinStepRules.isLeftDriven(join.getOrderedInputs(), position, generator.state.observedDrivingPlans)
                ? bound(rows, join.getOrderedInputs().getQuick(0).getInput(), masterOutput.getColumnId(masterMetadata.getTimestampIndex()), step.getInput(), 0)
                : null;
        TimeSide ownedSlave = addSlave(rows, step.getInput(), slaveColumns, joinKeys, step.getKeyCheck(), left, masterOutput, bound);
        AsofIndexSpec ownedIndexSpec = null;
        PhysicalAsofJoin stage = null;
        try {
            final RecordMetadata slaveMetadata = ownedSlave.getMetadata();
            if (slaveScan != null && ownedSlave instanceof TimeSide.Table tableSide) {
                ownedIndexSpec = tryBuildAsofIndexSpec(step, slaveScan, tableSide, left);
                if (ownedIndexSpec != null) {
                    tableSide.requirePrivateReader();
                }
            }
            final String algorithm = ownedIndexSpec != null
                    ? " Frame Lookup (Indexed)"
                    : ownedSlave instanceof TimeSide.Table ? " Frame Lookup" : "";
            final ExplainNode explain = explainStep(join, position, algorithm, masterMetadata, slaveMetadata);
            if (ownedIndexSpec != null && ownedIndexSpec.isCoveringIndex()) {
                explain.detail("covering index", ownedIndexSpec.rightKeyColumnName());
            }
            final TimeSide slave = ownedSlave;
            final AsofIndexSpec indexSpec = ownedIndexSpec;
            ownedSlave = null;
            ownedIndexSpec = null;
            stage = PhysicalAsofJoin.of(asof(step, left, slave.getRight().checkColumn()), masterColumns, slave, indexSpec, generator.state.scope());
            stage.show(explain);
            final PhysicalAsofJoin ownedStage = stage;
            stage = null;
            addStage(rows, left, ownedStage);
            rows.setRows(JoinStepLayout.joined(join, position, masterMetadata, masterColumns, slaveMetadata, slaveColumns), step.getOutput());
        } catch (Throwable th) {
            Misc.free(stage, th);
            Misc.free(ownedSlave, th);
            throw th;
        }
    }

    /**
     * Adds {@code horizon} to {@code rows}, those of its master. {@code node}: the label of the join.
     */
    void addHorizon(DriverRows rows, HorizonJoinPlan horizon, GenericRecordMetadata metadata, ExplainNode node) throws SqlException {
        final RecordMetadata masterMetadata = rows.metadata();
        final OutputSchema masterOutput = horizon.getMaster().getOutput();
        final InputProjection left = new InputProjection(masterOutput, masterMetadata);
        final int slaveCount = horizon.getSlaves().size();
        final ObjList<TimeSide> slaves = new ObjList<>(slaveCount);
        final int timeColumnId = masterOutput.getColumnId(masterMetadata.getTimestampIndex());
        final PhysicalHorizonJoin stage;
        try {
            for (int i = 0; i < slaveCount; i++) {
                final HorizonJoinSlave step = horizon.getSlaves().getQuick(i);
                final PhysicalTimeBuild.Bound bound = bound(rows, horizon.getMaster(), timeColumnId, step.getInput(), horizon.getOffsetValues().getLast());
                final IntList columns = JoinStepLayout.outputColumns(step.getInput().getOutput(), horizon.getOutput());
                final TimeSide slave = addSlave(rows, step.getInput(), columns, step.getKeys(), step.getKeyCheck(), left, masterOutput, bound);
                slaves.add(slave);
                JoinStepLayout.addColumns(metadata, slave.getMetadata(), columns, step.getAlias());
                if (step.getKeys().size() > 0) {
                    node.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
                }
                generator.subqueries.withSubqueries(node, step);
            }
            stage = new PhysicalHorizonJoin(left.getMetadata(), masterMetadata.getColumnCount(), horizon.getOffsetValues(), slaves);
        } catch (Throwable th) {
            Misc.freeObjList(slaves, th);
            throw th;
        }
        addStage(rows, left, stage);
        stage.show(node);
        rows.setRows(metadata, horizon.getOutput());
    }

    /**
     * Adds step {@code index} of {@code join} to {@code rows}, those of its master or of the step before it.
     */
    void addWindow(DriverRows rows, WindowJoinPlan join, int index) throws SqlException {
        final int number = rows.addStep();
        final WindowJoinStep step = join.getSteps().getQuick(index);
        final ScanPlan scan = slicedTable(join, step);
        if (scan != null) {
            addSlices(rows, join, index, scan);
            return;
        }
        final OutputSchema slaveOutput = step.getSlave().getOutput();
        final RecordMetadata masterMetadata = rows.metadata();
        final InputProjection left = new InputProjection(step.getMasterScope(), masterMetadata);
        final DriverRows slave = shared(generator.rowsInDrivers(step.getSlave()), step.getSlave());
        final InputProjection right;
        final JoinKeyColumns keys;
        final WindowJoinLayout layout;
        try {
            right = new InputProjection(slaveOutput, slave.metadata());
            keys = JoinKeyColumns.ofTime(step, left, right.getMetadata(), null);
            layout = new WindowJoinLayout(step, left, right, windowScope(step, index, masterMetadata, slave.metadata(), null), null);
        } catch (Throwable th) {
            Misc.free(slave, th);
            throw th;
        }
        final Subplan collected = Subplan.ofBuild(over(
                layout.isEmptied() ? shared(generator.emptied(slave.serial(), slaveOutput), step.getSlave()) : slave, right, step.getSlave()));
        final PhysicalTimeBuild build;
        try {
            final Reach after = layout.getAfter();
            build = new PhysicalTimeBuild(collected, windowRight(right, keys, layout), layout, after.column() >= 0 ? null
                    : bound(rows, join.getMaster(), join.getMaster().getOutput().getTimestampColumnId(), step.getSlave(), Math.max(after.length(), 0)));
        } catch (Throwable th) {
            Misc.free(collected, th);
            throw th;
        }
        rows.addBuild(number, build);
        showBuild(build, slaveOutput);
        addWindow(rows, join, index, left, layout, new WindowSide.Build(build));
    }

    private static boolean canExpressionFail(LogicalPlan input, @Nullable BoundExpression expression) {
        return expression != null && BatchFallibility.canFail(input, expression);
    }

    static boolean canKeysCastFail(OutputSchema leftOutput, OutputSchema rightOutput, ObjList<JoinKey> keys) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final int leftIdx = leftOutput.getColumnIndexById(key.getMasterColumnId());
            final int rightIdx = rightOutput.getColumnIndexById(key.getSlaveColumnId());
            if (leftIdx < 0 || rightIdx < 0) {
                return true;
            }
            final int leftType = leftOutput.getColumnType(leftIdx);
            final int rightType = rightOutput.getColumnType(rightIdx);
            if (leftType != rightType) {
                return true;
            }
        }
        return false;
    }

    boolean canFunctionSourceFail(FunctionSourcePlan source) {
        return canFunctionSourceFail(source, generator.functionSources);
    }

    static boolean canFunctionSourceFail(FunctionSourcePlan source, @Nullable TableFunctionSources functionSources) {
        if (functionSources == null) {
            return true;
        }
        final FunctionExpression call = functionSources.getCall(source);
        if (call == null) {
            return true;
        }
        final FunctionFactory impl = call.getOverload().getImplementation();
        final boolean isKnownInfallible = switch (impl) {
            case LongSequenceFunctionFactory _, GenerateSeriesLongDefaultFunctionFactory _ -> true;
            case GenerateSeriesLongFunctionFactory _ ->
                    call.getArgumentCount() == 3
                            && call.argumentAt(2) instanceof ConstantExpression step
                            && !step.isNull()
                            && BatchRuntime.isIntegral(step.getDataType())
                            && step.getLong() != 0L
                            && step.getLong() != Numbers.LONG_NULL;
            default -> false;
        };
        if (!isKnownInfallible) {
            return true;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            if (!(arg instanceof ConstantExpression) || !Fallibility.isArgumentInfallible(call, i)) {
                return true;
            }
        }
        return false;
    }

    private static boolean canPlanFail(LogicalPlan plan, @Nullable TableFunctionSources functionSources) {
        return switch (plan) {
            case ScanPlan scan -> canExpressionFail(scan, scan.getResidual())
                    || canExpressionFail(scan, scan.getFrameResidual())
                    || canUnnestFail(scan, scan.getCountedUnnest());
            case FunctionSourcePlan source -> canFunctionSourceFail(source, functionSources);
            case FilterPlan filter ->
                    BatchFallibility.canFail(filter.getChild(), filter.getPredicate()) || canPlanFail(filter.getChild(), functionSources);
            case ProjectPlan project -> BatchPlanGenerator.canProjectFail(project) || canPlanFail(project.getChild(), functionSources);
            case ReadPlan read -> canPlanFail(read.getTarget(), functionSources);
            case LimitPlan limit -> canExpressionFail(limit.getChild(), limit.getLo())
                    || canExpressionFail(limit.getChild(), limit.getHi())
                    || (limit.getHi() != null && BatchOperatorLowering.constantBounds(limit) == null)
                    || canPlanFail(limit.getChild(), functionSources);
            case SetOperationPlan setOp -> setOp.isCastRequired()
                    || canPlanFail(setOp.getLeft(), functionSources) || canPlanFail(setOp.getRight(), functionSources);
            case GuardedReadPlan guarded -> canExpressionFail(guarded.getOpen(), guarded.getGuard())
                    || canPlanFail(guarded.getFiltered(), functionSources) || canPlanFail(guarded.getOpen(), functionSources);
            case JoinPlan inner -> canStepsFail(inner, inner.getOrderedInputs().size(), functionSources);
            default -> true;
        };
    }

    private static boolean canSpliceStepLeftFail(JoinPlan join, int position) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        return canExpressionFail(join, step.getKeyCheck())
                || canKeysCastFail(steps.getQuick(position - 1).getOutput(), step.getSourceOutput(), step.getKeys());
    }

    boolean canStepsFail(JoinPlan join, int uptoExclusive) {
        return canStepsFail(join, uptoExclusive, generator.functionSources);
    }

    static boolean canStepsFail(JoinPlan join, int uptoExclusive, @Nullable TableFunctionSources functionSources) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 0; i < uptoExclusive; i++) {
            final JoinInput step = steps.getQuick(i);
            final LogicalPlan input = step.getInput();
            if ((input != null && canPlanFail(input, functionSources)) || canUnnestFail(input != null ? input : join, step.getUnnest())) {
                return true;
            }
            if (i > 0) {
                if (canExpressionFail(join, step.getKeyCheck())
                        || canExpressionFail(join, step.getKeyFilter())
                        || canExpressionFail(join, step.getMatchFilter())
                        || canExpressionFail(join, step.getNullKeyCheck())
                        || canExpressionFail(join, step.getNullKeyGate())
                        || canExpressionFail(join, step.getSlaveFilter())
                        || canExpressionFail(join, step.getSlaveNullKeyCheck())
                        || canExpressionFail(join, step.getJoinedRowFilter())
                        || canExpressionFail(join, JoinStepRules.stepFilter(step))
                        || canExpressionFail(join, step.getOnResidual())
                        || canExpressionFail(join, step.getPostJoinFilter())
                        || canKeysCastFail(steps.getQuick(i - 1).getOutput(), step.getSourceOutput(), step.getKeys())) {
                    return true;
                }
            }
        }
        return false;
    }

    static boolean canUnnestFail(LogicalPlan input, @Nullable UnnestSpec unnest) {
        if (unnest == null) {
            return false;
        }
        final ObjList<BoundExpression> expressions = unnest.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (BatchFallibility.canFail(input, expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private static IntList keyColumns(JoinKeyColumns keys, boolean isRight) {
        final int count = keys.size();
        final IntList cols = new IntList(count);
        for (int i = 0; i < count; i++) {
            cols.add(isRight ? keys.getRightColumn(i) : keys.getLeftColumn(i));
        }
        return cols;
    }

    /**
     * Conservative per-row memory estimate for materializing {@code schema} into {@code TimeBuild},
     * used to decide whether an in-order join should fall back to streaming {@code BatchAsofSweep}
     * under a tight query memory limit.
     */
    static long estimateBuildRowBytes(OutputSchema schema) {
        // 24 bytes accounts for TimeRows timestamp + slot/index overhead per row;
        // variable-size columns estimate 128 bytes per row.
        long bytes = 24;
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            final int type = schema.getColumnType(i);
            final int size = ColumnType.sizeOf(type);
            bytes += size > 0 ? size : (type == ColumnType.NULL ? 0 : 128);
        }
        return bytes;
    }

    /**
     * Whether {@code TimeBuild} for step {@code position} of {@code join} has an open-time upper-time cutoff
     * derived from {@code rows}, the driving left input.
     */
    boolean hasUpperBound(DriverRows rows, JoinPlan join, int position) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final OutputSchema masterOutput = join.getOrderedInputs().getQuick(position - 1).getOutput();
        final int tsIndex = rows.metadata().getTimestampIndex();
        return tsIndex >= 0
                && JoinStepRules.isLeftDriven(join.getOrderedInputs(), position, generator.state.observedDrivingPlans)
                && bound(rows, join.getOrderedInputs().getQuick(0).getInput(), masterOutput.getColumnId(tsIndex), step.getInput(), 0) != null;
    }

    /**
     * How ASOF or LT step {@code position} of {@code join} runs, or a SPLICE step that several drivers can share, or null for
     * another step. {@code isChainSerial}: every step of the join runs on one driver, see {@link JoinStepRules#chainReason}.
     */
    @Nullable StepAlgorithm algorithm(JoinPlan join, int position, boolean isChainSerial, BatchDelivery delivery) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        if (step.getJoinType() == JoinKind.SPLICE) {
            if (isChainSerial || !generator.state.parallelism().isParallel()) {
                return null;
            }
            if (JoinStepRules.hasObservedDrivingStep(join.getOrderedInputs(), position, generator.state.observedDrivingPlans)
                    || JoinStepRules.hasObservedDrivingPlan(step.getInput(), generator.state.observedDrivingPlans)) {
                return null;
            }
            final boolean isLeftTable = position == 1 && searchedTable(join.getOrderedInputs().getQuick(0).getInput()) != null;
            final boolean isRightTable = searchedTable(step.getInput()) != null;
            if (isLeftTable && isRightTable) {
                return StepAlgorithm.TIME_RANGES;
            }
            // Non-table or multi-step SPLICE materializes non-table side(s) into SpliceStore; keep small LIMIT
            // (isBrief, LIMIT <= 2048) and positive LIMIT over fallible non-table inputs on direct streaming
            // BatchSpliceJoin to avoid materializing large inputs or evaluating errors past the limit.
            if (delivery.isBrief()) {
                return null;
            }
            if (delivery.isLimited() && (
                    (!isLeftTable && (canStepsFail(join, position) || canSpliceStepLeftFail(join, position)))
                            || (!isRightTable && canPlanFail(step.getInput(), generator.functionSources))
            )) {
                return null;
            }
            return StepAlgorithm.TIME_RANGES;
        }
        if (step.isMarkout() || step.getJoinType() != JoinKind.ASOF && step.getJoinType() != JoinKind.LT) {
            return null;
        }
        final ScanPlan directScan = searchedTable(step.getInput());
        final ProjectedTable projected = directScan == null ? projectedTable(step.getInput(), step.getKeys()) : null;
        final ScanPlan tableScan = directScan != null ? directScan : projected != null ? projected.scan() : null;
        if (isAsofTimeRangesEligible(join, position, step, directScan, projected, isChainSerial, delivery)) {
            return StepAlgorithm.TIME_RANGES;
        }
        if (tableScan != null && (!isChainSerial || isAsofIndexEligible(join, position, step, tableScan, projected))) {
            return StepAlgorithm.FRAME_LOOKUP;
        }
        // One driver sweeps both sides in time order without materializing the right side when running serially,
        // under an observed driving or right path, or under a small LIMIT. Single-stream ordered right plans (non-brief
        // LIMIT or window) stay on ORDERED_BUILD and decide at open time in AdaptiveAsofSource using actual row bounds.
        final boolean isSerialOrBrief = isChainSerial
                || !generator.state.parallelism().isParallel()
                || delivery.isBrief()
                || isBriefLeft(join, position)
                || JoinStepRules.hasObservedDrivingStep(join.getOrderedInputs(), position, generator.state.observedDrivingPlans)
                || JoinStepRules.hasObservedDrivingPlan(step.getInput(), generator.state.observedDrivingPlans);
        return isSerialOrBrief && PhysicalProperties.isInTimeOrder(join, position)
                ? StepAlgorithm.SERIAL : StepAlgorithm.ORDERED_BUILD;
    }

    /**
     * Joins SPLICE step {@code position} of {@code join} over {@code joined} (or the first input when null) across
     * parallel time ranges as {@code stage} says, see {@code SpliceInput}. Table sides slice frames in place with zero
     * materialization; non-table or multi-step sides collect into {@code SpliceStore} (with open-time streaming fallback
     * on 1 active driver or tight memory limits). The filter of the joined rows is the caller's. Takes {@code joined},
     * on success or failure.
     */
    DriverRows splice(@Nullable PlanRows joined, JoinPlan join, int position, StageChoice stage) throws SqlException {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        if (step.getJoinType() != JoinKind.SPLICE) {
            return asofRanges(joined, join, position, stage);
        }
        final LogicalPlan masterPlan = join.getOrderedInputs().getQuick(0).getInput();
        final LogicalPlan slavePlan = step.getInput();
        final OutputSchema masterOutput = join.getOrderedInputs().getQuick(position - 1).getOutput();
        final OutputSchema slaveOutput = slavePlan.getOutput();
        final IntList masterColumns = JoinStepLayout.outputColumns(masterOutput, step.getOutput());
        final IntList slaveColumns = JoinStepLayout.outputColumns(slaveOutput, step.getOutput());
        final boolean isOrdered = position + 1 < join.getOrderedInputs().size()
                || generator.deliveries.of(join).mode() != BatchDelivery.Mode.UNORDERED;
        // the join itself says what it puts out
        final IntList noColumns = new IntList(0);
        final ScanPlan masterScan = position == 1 && joined == null ? searchedTable(masterPlan) : null;
        final ScanPlan slaveScan = searchedTable(slavePlan);
        final boolean isBothTables = masterScan != null && slaveScan != null;

        ObjList<PhysicalOperator<?>> masterStages = new ObjList<>();
        ObjList<PhysicalOperator<?>> slaveStages = new ObjList<>();
        TimeSide.Table masterTable = null;
        TimeSide.Table slaveTable = null;
        PlanRows masterRows = joined;
        PlanRows slaveRows = null;
        PhysicalSpliceInput.Side leftSideDesc = null;
        PhysicalSpliceInput.Side rightSideDesc = null;
        PhysicalSpliceInput input = null;
        final GenericRecordMetadata metadata;
        try {
            final RecordMetadata masterMetadata;
            if (masterScan != null) {
                masterTable = table(masterScan, masterPlan, noColumns, true, (_, _) -> JoinKeyColumns.NONE);
                masterMetadata = masterTable.getMetadata();
            } else {
                if (masterRows == null) {
                    masterRows = generator.rowsInDrivers(masterPlan);
                }
                masterMetadata = masterRows.metadata();
            }
            final InputProjection left = left(join, position, masterMetadata);
            final ObjList<JoinKey> keys = keys(join, position, masterMetadata);

            final RecordMetadata slaveMetadata;
            if (slaveScan != null) {
                slaveTable = isBothTables
                        ? table(slaveScan, slavePlan, noColumns, true,
                        (frames, places) -> JoinKeyColumns.ofTime(keys, masterOutput, left, slaveOutput, frames, places))
                        : table(slaveScan, slavePlan, noColumns, true, (_, _) -> JoinKeyColumns.NONE);
                slaveMetadata = slaveTable.getMetadata();
            } else {
                slaveRows = generator.rowsInDrivers(slavePlan);
                slaveMetadata = slaveRows.metadata();
            }

            final JoinKeyColumns timeKeys = JoinKeyColumns.ofTime(keys, masterOutput, left, slaveOutput, slaveMetadata, null);
            final SweepSide leftSweep = new SweepSide(left.getMetadata(), masterMetadata.getTimestampIndex(), masterColumns);
            final SweepSide rightSweep = new SweepSide(slaveMetadata, slaveMetadata.getTimestampIndex(), slaveColumns);

            if (masterTable != null) {
                addTableStages(masterPlan, masterTable, masterStages);
                left.addTo(masterStages, generator.state.scope());
                leftSideDesc = new PhysicalSpliceInput.TableSide(masterTable, masterStages, leftSweep);
                masterTable = null;
                masterStages = null;
            } else {
                masterRows = masterRows.compute(left, generator.state.scope());
                final PlanRows masterBuilt = masterRows;
                masterRows = null;
                leftSideDesc = toBuildSide(masterBuilt, masterOutput, leftSweep, keyColumns(timeKeys, false));
            }

            if (slaveTable != null) {
                addTableStages(slavePlan, slaveTable, slaveStages);
                rightSideDesc = new PhysicalSpliceInput.TableSide(slaveTable, slaveStages, rightSweep);
                slaveTable = null;
                slaveStages = null;
            } else {
                final PlanRows slaveBuilt = slaveRows;
                slaveRows = null;
                rightSideDesc = toBuildSide(slaveBuilt, slaveOutput, rightSweep, keyColumns(timeKeys, true));
            }

            input = new PhysicalSpliceInput(leftSideDesc, rightSideDesc, timeKeys, isOrdered, stage.workers());
            leftSideDesc = rightSideDesc = null;
            metadata = JoinStepLayout.joined(join, position, masterMetadata, masterColumns, slaveMetadata, slaveColumns);
            final ExplainNode explain = explainStep(join, position, "", masterMetadata, slaveMetadata).choice(stage);
            if (!isBothTables && stage.workers() > 1) {
                explain.appendNote("joins time ranges in parallel");
            }
            input.show(explain);
            final DriverRows rows = new DriverRows(generator, input, join, metadata, stage.workers(), "restores the order of time");
            input = null;
            rows.setRows(metadata, step.getOutput());
            return rows;
        } catch (Throwable th) {
            Misc.free(input, th);
            Misc.free(rightSideDesc, th);
            Misc.free(leftSideDesc, th);
            Misc.free(slaveRows, th);
            Misc.free(masterRows, th);
            Misc.freeObjList(slaveStages, th);
            Misc.freeObjList(masterStages, th);
            Misc.free(slaveTable, th);
            Misc.free(masterTable, th);
            throw th;
        }
    }

    private boolean isAsofTimeRangesEligible(
            JoinPlan join,
            int position,
            JoinInput step,
            @Nullable ScanPlan directScan,
            @Nullable ProjectedTable projected,
            boolean isChainSerial,
            BatchDelivery delivery
    ) {
        if (position != 1
                || isChainSerial
                || !generator.state.parallelism().isParallel()
                || delivery.isBrief()
                || isBriefLeft(join, position)) {
            return false;
        }
        if (JoinStepRules.hasObservedDrivingStep(join.getOrderedInputs(), position, generator.state.observedDrivingPlans)
                || JoinStepRules.hasObservedDrivingPlan(step.getInput(), generator.state.observedDrivingPlans)) {
            return false;
        }
        final LogicalPlan leftPlan = join.getOrderedInputs().getQuick(0).getInput();
        final ScanPlan leftScan = searchedTable(leftPlan);
        if (leftScan == null || leftScan.getResidual() != null) {
            return false;
        }
        final OutputSchema leftOutput = join.getOrderedInputs().getQuick(0).getOutput();
        final int leftTsIdx = PhysicalProperties.timestampIndex(leftPlan);
        final int rightTsIdx = PhysicalProperties.timestampIndex(step.getInput());
        if (leftTsIdx < 0 || rightTsIdx < 0 || !LogicalPlans.isKeyedTemporalJoin(step, leftOutput, leftTsIdx, rightTsIdx)) {
            return false;
        }
        final ObjList<JoinKey> stepKeys = step.getKeys();
        if (stepKeys.size() == 0) {
            return false;
        }
        final OutputSchema rightOutput = step.getInput().getOutput();
        for (int i = 0, n = stepKeys.size(); i < n; i++) {
            final JoinKey key = stepKeys.getQuick(i);
            final int mIdx = leftOutput.getColumnIndexById(key.getMasterColumnId());
            final int sIdx = rightOutput.getColumnIndexById(key.getSlaveColumnId());
            if ((mIdx >= 0 && ColumnType.isArray(leftOutput.getColumnType(mIdx)))
                    || (sIdx >= 0 && ColumnType.isArray(rightOutput.getColumnType(sIdx)))) {
                return false;
            }
        }
        if (directScan != null) {
            return directScan.getResidual() == null && !isAsofIndexEligible(join, position, step, directScan, null);
        }
        if (projected != null) {
            return false;
        }
        return isSingleStreamOrderedRight(step.getInput())
                && PhysicalProperties.isInTimeOrder(join, position)
                && (!delivery.isLimited() || !canPlanFail(step.getInput(), generator.functionSources));
    }

    private DriverRows asofRanges(@Nullable PlanRows joined, JoinPlan join, int position, StageChoice stage) throws SqlException {
        assert joined == null : "asofRanges only plans step 1";
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final LogicalPlan masterPlan = join.getOrderedInputs().getQuick(0).getInput();
        final LogicalPlan slavePlan = step.getInput();
        final OutputSchema masterOutput = join.getOrderedInputs().getQuick(position - 1).getOutput();
        final OutputSchema slaveOutput = slavePlan.getOutput();
        final IntList masterColumns = JoinStepLayout.outputColumns(masterOutput, step.getOutput());
        final IntList slaveColumns = JoinStepLayout.outputColumns(slaveOutput, step.getOutput());
        final boolean isOrdered = position + 1 < join.getOrderedInputs().size()
                || generator.deliveries.of(join).mode() != BatchDelivery.Mode.UNORDERED;
        final IntList noColumns = new IntList(0);
        final ScanPlan masterScan = searchedTable(masterPlan);
        final ScanPlan slaveScan = searchedTable(slavePlan);
        assert masterScan != null;

        ObjList<PhysicalOperator<?>> masterStages = new ObjList<>();
        TimeSide.Table masterTable = null;
        TimeSide.Table slaveTable = null;
        PlanRows slaveRows = null;
        PhysicalSpliceInput.TableSide leftSideDesc = null;
        PhysicalSpliceInput.Side rightSideDesc = null;
        PhysicalAsofRangeInput input = null;
        try {
            masterTable = table(masterScan, masterPlan, noColumns, true, (_, _) -> JoinKeyColumns.NONE);
            final RecordMetadata masterMetadata = masterTable.getMetadata();
            final InputProjection left = left(join, position, masterMetadata);
            final ObjList<JoinKey> keys = keys(join, position, masterMetadata);

            final RecordMetadata slaveMetadata;
            final JoinKeyColumns timeKeys;
            final TimeRight rightSpec;
            final int checkCol;
            if (slaveScan != null) {
                slaveTable = table(
                        slaveScan,
                        slavePlan,
                        slaveColumns,
                        step.getKeyCheck(),
                        left,
                        (frames, places) -> JoinKeyColumns.ofTime(keys, masterOutput, left, slaveOutput, frames, places)
                );
                slaveMetadata = slaveTable.getMetadata();
                rightSpec = slaveTable.getRight();
                timeKeys = rightSpec.keys();
                checkCol = rightSpec.checkColumn();
            } else {
                slaveRows = generator.rowsInDrivers(slavePlan);
                slaveMetadata = slaveRows.metadata();
                timeKeys = JoinKeyColumns.ofTime(keys, masterOutput, left, slaveOutput, slaveMetadata, null);
                checkCol = checkColumn(step.getKeyCheck(), left);
                rightSpec = TimeRight.of(slaveMetadata, timeKeys, checkCol, slaveColumns);
            }

            final SweepSide leftSweep = new SweepSide(left.getMetadata(), masterMetadata.getTimestampIndex(), masterColumns);
            final SweepSide rightSweep = new SweepSide(slaveMetadata, slaveMetadata.getTimestampIndex(), slaveColumns);

            addTableStages(masterPlan, masterTable, masterStages);
            left.addTo(masterStages, generator.state.scope());
            leftSideDesc = new PhysicalSpliceInput.TableSide(masterTable, masterStages, leftSweep);
            masterTable = null;
            masterStages = null;

            if (slaveTable != null) {
                rightSideDesc = new PhysicalSpliceInput.TableSide(slaveTable, new ObjList<>(0), rightSweep);
                slaveTable = null;
            } else {
                final PlanRows slaveBuilt = slaveRows;
                slaveRows = null;
                rightSideDesc = toBuildSide(slaveBuilt, slaveOutput, rightSweep, keyColumns(timeKeys, true), "Ordered Build");
            }

            input = new PhysicalAsofRangeInput(
                    leftSideDesc,
                    rightSideDesc,
                    timeKeys,
                    asof(step, left, checkCol),
                    masterColumns,
                    rightSpec,
                    isOrdered,
                    stage.workers()
            );
            leftSideDesc = null;
            rightSideDesc = null;
            final GenericRecordMetadata metadata = JoinStepLayout.joined(join, position, masterMetadata, masterColumns, slaveMetadata, slaveColumns);
            final String algorithm = slaveScan != null ? " Frame Lookup" : "";
            final ExplainNode explain = explainStep(join, position, algorithm, masterMetadata, slaveMetadata).choice(stage);
            input.show(explain);
            final DriverRows rows = new DriverRows(generator, input, join, metadata, stage.workers(), "restores the order of time");
            input = null;
            rows.setRows(metadata, step.getOutput());
            return rows;
        } catch (Throwable th) {
            Misc.free(input, th);
            Misc.free(rightSideDesc, th);
            Misc.free(leftSideDesc, th);
            Misc.free(slaveRows, th);
            Misc.freeObjList(masterStages, th);
            Misc.free(slaveTable, th);
            Misc.free(masterTable, th);
            throw th;
        }
    }

    private PhysicalSpliceInput.BuildSide toBuildSide(PlanRows rows, OutputSchema output, SweepSide sweep, IntList keyColumns) {
        return toBuildSide(rows, output, sweep, keyColumns, "Splice Build");
    }

    private PhysicalSpliceInput.BuildSide toBuildSide(PlanRows rows, OutputSchema output, SweepSide sweep, IntList keyColumns, String label) {
        if (rows instanceof DriverRows driven && !driven.isSerial()) {
            final RecordMetadata meta = driven.metadata();
            final int buildDrivers = driven.getDrivers();
            final PhysicalSegmentRows taken;
            try {
                taken = driven.takeRows();
            } catch (Throwable th) {
                Misc.free(driven, th);
                throw th;
            }
            try {
                return PhysicalSpliceInput.BuildSide.ofParallel(
                        generator.configuration,
                        taken,
                        meta,
                        output,
                        sweep,
                        keyColumns,
                        buildDrivers,
                        label
                );
            } catch (Throwable th) {
                Misc.free(taken, th);
                throw th;
            }
        }
        final Subplan serial = rows.serial();
        try {
            return PhysicalSpliceInput.BuildSide.ofSerial(
                    generator.configuration,
                    serial.pipeline(),
                    serial.metadata(),
                    output,
                    sweep,
                    keyColumns,
                    label
            );
        } catch (Throwable th) {
            Misc.free(serial, th);
            throw th;
        }
    }

    /**
     * Joins step {@code position} to {@code master}, the rows of the steps before it, on one driver, as {@code stage} says,
     * and filters the joined rows as the step does. Takes {@code master}, on success or failure.
     */
    Subplan sweep(JoinPlan join, int position, Subplan master, StageChoice stage) throws SqlException {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final RecordMetadata masterMetadata = master.metadata();
        final Subplan slave;
        try {
            slave = generator.subplan(step.getInput());
        } catch (Throwable th) {
            Misc.free(master, th);
            throw th;
        }
        if (!step.isMarkout()) {
            keepInPlace(slave);
            if (step.getJoinType() == JoinKind.SPLICE) {
                keepInPlace(master);
            }
        }
        final RecordMetadata slaveMetadata = slave.metadata();
        final OutputSchema masterOutput = join.getOrderedInputs().getQuick(position - 1).getOutput();
        final OutputSchema slaveOutput = step.getInput().getOutput();
        final IntList masterColumns = JoinStepLayout.outputColumns(masterOutput, step.getOutput());
        final IntList slaveColumns = JoinStepLayout.outputColumns(slaveOutput, step.getOutput());
        final GenericRecordMetadata metadata = JoinStepLayout.joined(join, position, masterMetadata, masterColumns, slaveMetadata, slaveColumns);
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        PhysicalPipeline masterInput = master.pipeline();
        PhysicalPipeline slaveInput = slave.pipeline();
        PhysicalSource<?> source = null;
        try {
            final PhysicalNode<?> owner;
            if (step.isMarkout()) {
                metadata.setTimestampIndex(-1);
                final InputProjection right = new InputProjection(slaveOutput, slaveMetadata);
                int offset = slaveOutput.getColumnIndexById(step.getMarkoutSequenceColumnId());
                if (slaveMetadata.getColumnType(offset) != ColumnType.LONG) {
                    final ColumnExpression column = new ColumnExpression().of(step.getMarkoutSequenceColumnId(), slaveMetadata.getColumnType(offset), -1);
                    offset = right.add(column, ColumnType.LONG, "offset");
                }
                slaveInput = over(slaveInput, right);
                final PhysicalMarkoutJoin markout = new PhysicalMarkoutJoin(slaveInput,
                        new SweepSide(masterMetadata, masterOutput.getColumnIndexById(step.getMarkoutTimestampColumnId()), masterColumns),
                        new SweepSide(right.getMetadata(), offset, slaveColumns));
                slaveInput = null;
                operators.add(markout);
                owner = markout;
                source = masterInput;
                masterInput = null;
            } else {
                // a time series join matches by keys alone, and its other conditions filter the joined rows
                assert JoinStepRules.stepFilter(step) == null && step.getNullKeyCheck() == null;
                final InputProjection left = left(join, position, masterMetadata);
                final JoinKeyColumns keys = JoinKeyColumns.ofTime(keys(join, position, masterMetadata), masterOutput, left, slaveOutput, slaveMetadata, null);
                final int checkColumn = checkColumn(step.getKeyCheck(), left);
                masterInput = over(masterInput, left);
                final SweepSide leftSide = new SweepSide(left.getMetadata(), masterMetadata.getTimestampIndex(), masterColumns);
                final SweepSide rightSide = new SweepSide(slaveMetadata, slaveMetadata.getTimestampIndex(), slaveColumns);
                source = step.getJoinType() == JoinKind.SPLICE ? new PhysicalSpliceJoin(masterInput, slaveInput, leftSide, rightSide, keys)
                        : new PhysicalAsofSweep(masterInput, slaveInput, leftSide, rightSide, keys, asof(step, left, checkColumn),
                        JoinStepRules.hasObservedDrivingPlan(step.getInput(), generator.state.observedDrivingPlans));
                masterInput = slaveInput = null;
                owner = source;
            }
            final boolean isAsof = step.getJoinType() == JoinKind.ASOF || step.getJoinType() == JoinKind.LT;
            owner.show(explainStep(join, position, isAsof ? " Sweep" : "", masterMetadata, slaveMetadata).choice(stage));
            final BoundExpression filter = step.getJoinedRowFilter();
            if (filter != null) {
                operators.add(generator.describeFilter(filter, step.getFilterAlgorithm(), step.getOutput(), metadata));
                operators.getLast().show(generator.explainer.explainFilter(filter, step.getOutput()));
            }
            final Subplan joined = new Subplan(PhysicalPipeline.of(source, operators), metadata);
            source = null;
            operators.clear();
            // a filter that folds to false empties the join so far, as in legacy
            return step.getFilterAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE ? generator.emptied(joined, step.getOutput()) : joined;
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            Misc.free(masterInput, th);
            Misc.free(slaveInput, th);
            throw th;
        }
    }

    /**
     * Adds step {@code index} of {@code join}, whose drivers read slices of the table of {@code scan}, see
     * {@link #slicedTable}. An ASOF JOIN ahead of the step looks for the rows that prevail, which may lie far before the
     * windows.
     */
    private void addSlices(DriverRows rows, WindowJoinPlan join, int index, ScanPlan scan) throws SqlException {
        final WindowJoinStep step = join.getSteps().getQuick(index);
        final boolean hasPrevailing = step.isIncludePrevailing();
        final RecordMetadata masterMetadata = rows.metadata();
        final OutputSchema slaveOutput = step.getSlave().getOutput();
        final ObjList<PhysicalOperator<?>> stages = new ObjList<>();
        // what the first operator that looks for rows of the table reads of the master, the search for those that prevail if any
        final InputProjection searching = new InputProjection(step.getMasterScope(), masterMetadata);
        final IntList prevailing = hasPrevailing ? prevailingColumns(step) : null;
        final TimeSide.Table table = table(scan, step.getSlave(), hasPrevailing ? prevailing : new IntList(0), !hasPrevailing,
                (metadata, places) -> JoinKeyColumns.ofTime(step, searching, metadata, places));
        final InputProjection left;
        final WindowJoinLayout layout;
        final WindowSide slave;
        try {
            final InputProjection right = new InputProjection(slaveOutput, table.getMetadata());
            left = hasPrevailing ? new InputProjection(prevailingScope(step, prevailing), windowScope(step, index, masterMetadata, table.getMetadata(), prevailing))
                    : searching;
            final JoinKeyColumns keys = JoinKeyColumns.ofTime(step, left, right.getMetadata(), null);
            layout = new WindowJoinLayout(step, left, right, windowScope(step, index, masterMetadata, table.getMetadata(), null), prevailing);
            addTableStages(step.getSlave(), table, stages);
            right.addTo(stages, generator.state.scope());
            slave = new WindowSide.Slices(table, stages, windowRight(right, keys, layout), layout);
            if (hasPrevailing) {
                final Reach before = WindowJoinLayout.before(step, searching);
                final AsofSide asof = new AsofSide(searching.getMetadata(), -1, true, Numbers.LONG_NULL, before, prevailingFilter(step, scan, masterMetadata, table));
                addStage(rows, searching, PhysicalAsofJoin.of(asof, all(masterMetadata), table, generator.state.scope()));
            }
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(table, th);
            throw th;
        }
        addWindow(rows, join, index, left, layout, slave);
    }

    /**
     * Adds step {@code index} of {@code join} with the windows of the rows of {@code slave}, which it takes, on success or
     * failure, to {@code rows}, to which {@code left} adds what {@code layout} reads of them.
     */
    private void addWindow(DriverRows rows, WindowJoinPlan join, int index, InputProjection left, WindowJoinLayout layout, WindowSide slave) throws SqlException {
        final WindowJoinStep step = join.getSteps().getQuick(index);
        final PhysicalWindowJoin stage;
        try {
            stage = PhysicalWindowJoin.of(join, index, rows.metadata(), layout, slave, generator.state.scope());
        } catch (Throwable th) {
            Misc.free(slave, th);
            throw th;
        }
        addStage(rows, left, stage);
        stage.show(generator.explainer.explainWindowJoin(join, step, stage.getMetadata()));
        if (!layout.isEmptied()) {
            IntList textLimits = null;
            final ObjList<FunctionExpression> calls = layout.getCalls();
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                if (BatchAggregateCompiler.limitsTexts(call)) {
                    if (textLimits == null) {
                        textLimits = new IntList(2);
                    }
                    textLimits.add(layout.getMasterColumnCount() + i);
                    textLimits.add(call.argumentAt(0).getPosition());
                }
            }
            if (textLimits != null) {
                final WindowStep limit = WindowStep.ofTextLimits(stage.getMetadata(), textLimits);
                rows.getStages().add(rows.isSerial() ? new PhysicalWindowStep(limit, null) : PhysicalWindowStep.inDrivers(limit, rows.getDrivers() > 1));
            }
        }
        final boolean isLast = index == join.getSteps().size() - 1;
        rows.setRows(stage.getMetadata(), isLast ? join.getOutput() : join.getSteps().getQuick(index + 1).getMasterScope());
    }

    /**
     * Adds to {@code stages} what makes the rows of {@code input} of those of {@code table}, its {@link #searchedTable table}:
     * its filter, and the projection that selects its columns.
     */
    private void addTableStages(LogicalPlan input, TimeSide.Table table, ObjList<PhysicalOperator<?>> stages) throws SqlException {
        final ScanPlan scan = searchedTable(input);
        final RecordMetadata metadata = table.getRight().metadata();
        if (scan.getResidual() != null) {
            stages.add(generator.describeFilter(scan.getResidual(), null, scan.getOutput(), metadata));
        }
        final ProjectPlan selection = selection(input);
        if (selection != null) {
            generator.segments.driverStage(selection, metadata, stages);
        }
    }

    private void addStage(DriverRows rows, InputProjection left, PhysicalOperator<?> stage) throws SqlException {
        try {
            left.addTo(rows.getStages(), generator.state.scope());
        } catch (Throwable th) {
            Misc.free(stage, th);
            throw th;
        }
        rows.getStages().add(stage);
    }

    /**
     * Makes the right side of a join by time in the drivers of {@code rows}, the rows of {@code input}, which match by
     * {@code keys} and {@code check}, see {@link JoinInput#getKeyCheck}: the table that they are of, or a build that
     * {@code rows} own from now on. {@code left}: what the join reads of the rows of {@code leftOutput}. {@code bound}: the
     * last row of the side that can match, or null when any can. The join puts out {@code outputColumns} of the input. The
     * caller owns the side.
     */
    TimeSide addSlave(DriverRows rows, LogicalPlan input, IntList outputColumns, ObjList<JoinKey> keys, @Nullable BoundExpression check, InputProjection left,
                      OutputSchema leftOutput, @Nullable PhysicalTimeBuild.Bound bound) throws SqlException {
        final int step = rows.addStep();
        final ScanPlan scan = searchedTable(input);
        if (scan != null) {
            return table(scan, input, outputColumns, check, left,
                    (metadata, places) -> JoinKeyColumns.ofTime(keys, leftOutput, left, input.getOutput(), metadata, places));
        }
        final Subplan collected = Subplan.ofBuild(shared(generator.rowsInDrivers(input), input));
        final TimeRight right;
        final PhysicalTimeBuild build;
        try {
            final RecordMetadata metadata = collected.metadata();
            final JoinKeyColumns resolved = JoinKeyColumns.ofTime(keys, leftOutput, left, input.getOutput(), metadata, null);
            right = TimeRight.of(metadata, resolved, checkColumn(check, left), outputColumns);
            build = new PhysicalTimeBuild(collected, right, null, bound);
        } catch (Throwable th) {
            Misc.free(collected, th);
            throw th;
        }
        rows.addBuild(step, build);
        showBuild(build, input.getOutput());
        return new TimeSide.Build(build, right);
    }

    private ExplainNode explainStep(JoinPlan join, int position, String algorithm, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) throws SqlException {
        return generator.joinSteps.explainStep(join.getOrderedInputs().getQuick(position), algorithm, keys(join, position, masterMetadata).size() > 0, false, null,
                masterMetadata, slaveMetadata);
    }

    /**
     * The filter that a row of {@code table}, the slave of {@code step}, has to pass to prevail in the window of a row of
     * {@code master}: that of the step and that of {@code scan}, over the columns of the scan. Null for a step without one.
     */
    private @Nullable PairLayout prevailingFilter(WindowJoinStep step, ScanPlan scan, RecordMetadata master, TimeSide.Table table) throws SqlException {
        final BoundExpression residual = step.getResidualFilter();
        if (residual == null) {
            return null;
        }
        final BoundExpression filter = generator.expressionRewriter.combineConjunction(scan.getResidual(), residual, residual.getPosition());
        final int masterColumnCount = master.getColumnCount();
        // the filter of the step names the columns that the slave puts out, and that of the scan its own
        final OutputSchema scope = new OutputSchema();
        scope.addColumnsFrom(step.getScope());
        scope.addMissingColumnsFrom(scan.getOutput());
        final IntList places = new IntList();
        for (int i = masterColumnCount, n = step.getScope().getColumnCount(); i < n; i++) {
            places.add(table.getScanColumn(i - masterColumnCount));
        }
        for (int i = step.getScope().getColumnCount(), n = scope.getColumnCount(); i < n; i++) {
            places.add(scan.getOutput().getColumnIndexById(scope.getColumnId(i)));
        }
        return new PairLayout(scope, masterColumnCount, filter, NO_CALLS, master, table.getRight().metadata(), places);
    }

    private void addProjectedAsof(
            DriverRows rows,
            JoinPlan join,
            int position,
            JoinInput step,
            RecordMetadata masterMetadata,
            InputProjection left,
            OutputSchema masterOutput,
            IntList masterColumns,
            IntList slaveColumns,
            ObjList<JoinKey> joinKeys,
            ProjectedTable projected
    ) throws SqlException {
        rows.addStep();
        final LogicalPlan input = step.getInput();
        final ProjectPlan project = projected.project();
        final ScanPlan scan = projected.scan();
        final OutputSchema scanOutput = scan.getOutput();
        final ObjList<BoundExpression> expressions = project.getExpressions();
        JoinScan joinScan = generator.segments.scan(scan);
        TimeSide.Table slave = null;
        AsofIndexSpec ownedIndexSpec = null;
        PhysicalAsofJoin stage = null;
        PhysicalProjection matched = null;
        try {
            final RecordMetadata scanned = joinScan.getMetadata();
            final IntList projToScan = new IntList(expressions.size());
            final GenericRecordMetadata slaveMetadata = BatchOperatorLowering.projectionLayout(project, scanned, projToScan);
            int computedCount = 0;
            for (int j = 0, n = slaveColumns.size(); j < n; j++) {
                if (projToScan.getQuick(slaveColumns.getQuick(j)) < 0) {
                    computedCount++;
                }
            }
            final IntList scanOutputColumns = new IntList();
            final IntList slavePassColumns = computedCount > 0 ? new IntList(slaveColumns.size()) : null;
            final ObjList<BoundExpression> computedExprs = computedCount > 0 ? new ObjList<>(computedCount) : null;
            final int masterCount = masterColumns.size();
            final int scanTsCol = scanOutput.getTimestampIndex();
            if (computedCount == 0) {
                for (int j = 0, n = slaveColumns.size(); j < n; j++) {
                    scanOutputColumns.add(projToScan.getQuick(slaveColumns.getQuick(j)));
                }
            } else {
                // Slot 0 of scanOutputColumns is always the scan's designated timestamp column (non-NULL iff matched)
                scanOutputColumns.add(scanTsCol);
                final IntIntHashMap scanColToLocal = new IntIntHashMap();
                scanColToLocal.put(scanTsCol, 0);
                final IntList tmpIds = new IntList();
                for (int j = 0, n = slaveColumns.size(); j < n; j++) {
                    final int projCol = slaveColumns.getQuick(j);
                    final int scanCol = projToScan.getQuick(projCol);
                    if (scanCol >= 0) {
                        int localIdx = scanColToLocal.get(scanCol);
                        if (localIdx < 0) {
                            localIdx = scanOutputColumns.size();
                            scanOutputColumns.add(scanCol);
                            scanColToLocal.put(scanCol, localIdx);
                        }
                        slavePassColumns.add(masterCount + localIdx);
                    } else {
                        final BoundExpression expr = expressions.getQuick(projCol);
                        tmpIds.clear();
                        LogicalPlans.collectInputColumnIds(expr, scanOutput, tmpIds);
                        for (int k = 0, m = tmpIds.size(); k < m; k++) {
                            final int refCol = scanOutput.getColumnIndexById(tmpIds.getQuick(k));
                            assert refCol >= 0;
                            if (scanColToLocal.get(refCol) < 0) {
                                scanColToLocal.put(refCol, scanOutputColumns.size());
                                scanOutputColumns.add(refCol);
                            }
                        }
                        slavePassColumns.add(-1);
                        computedExprs.add(expr);
                    }
                }
            }
            final JoinKeyColumns timeKeys = JoinKeyColumns.ofTime(joinKeys, masterOutput, left, input.getOutput(), scanned, projToScan);
            final int checkColumn = checkColumn(step.getKeyCheck(), left);
            final TimeRight right = TimeRight.of(scanned, timeKeys, checkColumn, scanOutputColumns);
            final ExplainNode scanNode = joinScan.show(generator.explainer.explainScan(
                    scan, scan.getResidual(), generator.state.context().isOverriddenIntrinsics(scan.getTableToken())));
            slave = TimeSide.Table.of(generator.configuration, joinScan, scan.getResidual(), scanOutput, right, slaveMetadata, projToScan, generator.state.scope());
            joinScan = null;
            if (slave.getDictionaryConjuncts().size() > 0) {
                scanNode.predicate("dictionary filter", generator.printer.conjunctionText(slave.getDictionaryConjuncts()));
            }
            ownedIndexSpec = tryBuildAsofIndexSpec(step, scan, slave, left);
            if (ownedIndexSpec != null) {
                slave.requirePrivateReader();
            }
            final boolean isIndexed = ownedIndexSpec != null;
            final boolean isCovering = isIndexed && ownedIndexSpec.isCoveringIndex();
            final String coveringKeyName = isCovering ? ownedIndexSpec.rightKeyColumnName() : null;
            final TimeSide.Table ownedSlave = slave;
            final AsofIndexSpec indexSpec = ownedIndexSpec;
            slave = null;
            ownedIndexSpec = null;
            stage = PhysicalAsofJoin.of(asof(step, left, checkColumn), masterColumns, ownedSlave, indexSpec, generator.state.scope());
            final RecordMetadata joinedMetadata = JoinStepLayout.joined(join, position, masterMetadata, masterColumns, slaveMetadata, slaveColumns);
            if (computedCount > 0) {
                int maxScanId = 0;
                for (int i = 0, n = scanOutputColumns.size(); i < n; i++) {
                    maxScanId = Math.max(maxScanId, scanOutput.getColumnId(scanOutputColumns.getQuick(i)));
                }
                final OutputSchema inputSchema = new OutputSchema();
                for (int i = 0; i < masterCount; i++) {
                    final int col = masterColumns.getQuick(i);
                    inputSchema.add(maxScanId + 1 + i, "m_" + i, masterMetadata.getColumnType(col), true);
                    inputSchema.setSymbolTableStatic(i, masterMetadata.isSymbolTableStatic(col));
                }
                for (int i = 0, n = scanOutputColumns.size(); i < n; i++) {
                    inputSchema.addColumnFrom(scanOutput, scanOutputColumns.getQuick(i));
                }
                inputSchema.freeze();
                final ColumnExpression rightTs = new ColumnExpression().of(
                        scanOutput.getColumnId(scanTsCol),
                        scanOutput.getColumnType(scanTsCol),
                        0
                );
                final FunctionExpression isMatched = AggregateFilters.isTimestampNotNull(rightTs, 0);
                final int outCount = masterCount + slaveColumns.size();
                final ObjList<BoundExpression> projExprs = new ObjList<>(outCount);
                final IntList projInputIndexes = new IntList(outCount);
                for (int i = 0; i < masterCount; i++) {
                    projExprs.add(null);
                    projInputIndexes.add(i);
                }
                int computedIdx = 0;
                for (int j = 0, n = slaveColumns.size(); j < n; j++) {
                    final int passCol = slavePassColumns.getQuick(j);
                    if (passCol >= 0) {
                        projExprs.add(null);
                        projInputIndexes.add(passCol);
                    } else {
                        final BoundExpression expr = computedExprs.getQuick(computedIdx++);
                        final int type = joinedMetadata.getColumnType(masterCount + j);
                        final BoundExpression guarded;
                        if (ColumnType.isNull(type)) {
                            guarded = expr;
                        } else if (ColumnType.isSymbol(type)) {
                            guarded = AggregateFilters.whereSymbol(isMatched, expr, expr.getPosition());
                        } else {
                            guarded = AggregateFilters.where(isMatched, expr, expr.getPosition());
                        }
                        projExprs.add(guarded);
                        projInputIndexes.add(-1);
                    }
                }
                matched = PhysicalProjection.of(projExprs, inputSchema, joinedMetadata, projInputIndexes, false, generator.state.scope());
            }
            final PhysicalAsofJoin ownedStage = stage;
            stage = null;
            addStage(rows, left, ownedStage);
            final ExplainNode explain = explainStep(join, position, isIndexed ? " Frame Lookup (Indexed)" : " Frame Lookup", masterMetadata, slaveMetadata);
            if (isCovering) {
                explain.detail("covering index", coveringKeyName);
            }
            if (computedCount > 0) {
                explain.detail("right expressions", generator.printer.expressionsText(computedExprs));
            }
            ownedStage.show(explain);
            if (matched != null) {
                rows.getStages().add(matched);
                matched = null;
            }
            rows.setRows(joinedMetadata, step.getOutput());
        } catch (Throwable th) {
            Misc.free(matched, th);
            Misc.free(stage, th);
            Misc.free(slave, th);
            Misc.free(joinScan, th);
            throw th;
        }
    }

    private static int[] buildRequiredIncludes(int[] mapping, int tsCoverInclude) {
        if (tsCoverInclude < 0) {
            return CoveringIndexRecordCursorFactory.buildRequiredIncludeIndices(mapping);
        }
        final int[] combined = new int[mapping.length + 1];
        System.arraycopy(mapping, 0, combined, 0, mapping.length);
        combined[mapping.length] = tsCoverInclude;
        return CoveringIndexRecordCursorFactory.buildRequiredIncludeIndices(combined);
    }

    private static boolean isAsofIndexHinted(JoinInput step) {
        final int hints = step.getHints();
        return (hints & JoinInput.HINT_ASOF_INDEX) != 0
                && (hints & (JoinInput.HINT_ASOF_LINEAR | JoinInput.HINT_ASOF_DENSE)) == 0;
    }

    private boolean isAsofIndexEligible(JoinPlan join, int position, JoinInput step, ScanPlan scan, @Nullable ProjectedTable projected) {
        if (!isAsofIndexHinted(step)) {
            return false;
        }
        final OutputSchema masterOutput = join.getOrderedInputs().getQuick(position - 1).getOutput();
        final OutputSchema inputOutput = step.getInput().getOutput();
        if (!LogicalPlans.isKeyedTemporalJoin(step, masterOutput, masterOutput.getTimestampIndex(), PhysicalProperties.timestampIndex(step.getInput()))) {
            return false;
        }
        final ObjList<JoinKey> stepKeys = step.getKeys();
        JoinKey singleKey = null;
        for (int i = 0, n = stepKeys.size(); i < n; i++) {
            final JoinKey key = stepKeys.getQuick(i);
            if (key.getLookupKeyIndex() != -1) {
                continue;
            }
            if (singleKey != null) {
                return false;
            }
            singleKey = key;
        }
        if (singleKey == null) {
            return false;
        }
        final int masterKeyIdx = masterOutput.getColumnIndexById(singleKey.getMasterColumnId());
        if (masterKeyIdx < 0 || !ColumnType.isSymbolOrStringOrVarchar(masterOutput.getColumnType(masterKeyIdx))) {
            return false;
        }
        final OutputSchema scanOutput = scan.getOutput();
        final int scanTsIdx = scanOutput.getTimestampIndex();
        final IntList sourceCols = scan.getSourceColumnIndexes();
        if (scanTsIdx < 0 || scanTsIdx >= sourceCols.size() || scan.getNativeTimestampColumnId() != scanOutput.getColumnId(scanTsIdx)) {
            return false;
        }
        final int rightScanCol;
        if (projected != null) {
            final int projKeyIdx = inputOutput.getColumnIndexById(singleKey.getSlaveColumnId());
            if (projKeyIdx < 0 || !(projected.project().getExpressions().getQuick(projKeyIdx) instanceof ColumnExpression col)) {
                return false;
            }
            rightScanCol = scanOutput.getColumnIndexById(col.getColumnId());
        } else {
            final ProjectPlan sel = selection(step.getInput());
            if (sel != null) {
                final int selKeyIdx = inputOutput.getColumnIndexById(singleKey.getSlaveColumnId());
                if (selKeyIdx < 0 || !(sel.getExpressions().getQuick(selKeyIdx) instanceof ColumnExpression col)) {
                    return false;
                }
                rightScanCol = scanOutput.getColumnIndexById(col.getColumnId());
            } else {
                rightScanCol = scanOutput.getColumnIndexById(singleKey.getSlaveColumnId());
            }
        }
        if (rightScanCol < 0 || rightScanCol >= sourceCols.size()) {
            return false;
        }
        final PlanTable planTable = generator.planTables.of(scan);
        final int rightKeyTableCol = sourceCols.getQuick(rightScanCol);
        return ColumnType.isSymbol(planTable.getColumnType(rightKeyTableCol))
                && IndexType.isIndexed(planTable.getIndexType(rightKeyTableCol))
                && planTable.isSymbolTableStatic(rightKeyTableCol);
    }

    private @Nullable AsofIndexSpec tryBuildAsofIndexSpec(JoinInput step, ScanPlan scan, TimeSide.Table slave, InputProjection left) {
        if (!isAsofIndexHinted(step)) {
            return null;
        }
        final TimeRight right = slave.getRight();
        final JoinKeyColumns keys = right.keys();
        if (keys.size() != 1) {
            return null;
        }
        final int rightKeyScanCol = keys.getRightColumn(0);
        final int leftKeyCol = keys.getLeftColumn(0);
        final RecordMetadata scanned = right.metadata();
        final int rightTimeCol = scanned.getTimestampIndex();
        final int leftTimeCol = left.getMetadata().getTimestampIndex();
        if (rightTimeCol < 0 || leftTimeCol < 0
                || !ColumnType.isSymbol(scanned.getColumnType(rightKeyScanCol))
                || !ColumnType.isSymbol(left.getMetadata().getColumnType(leftKeyCol))) {
            return null;
        }
        final OutputSchema scanOutput = scan.getOutput();
        if (scan.getNativeTimestampColumnId() != scanOutput.getColumnId(rightTimeCol)) {
            return null;
        }
        final IntList sourceCols = scan.getSourceColumnIndexes();
        if (rightKeyScanCol < 0 || rightKeyScanCol >= sourceCols.size() || rightTimeCol >= sourceCols.size()) {
            return null;
        }
        final PlanTable planTable = generator.planTables.of(scan);
        final int rightKeyTableCol = sourceCols.getQuick(rightKeyScanCol);
        final int rightTimeTableCol = sourceCols.getQuick(rightTimeCol);
        final byte indexType = planTable.getIndexType(rightKeyTableCol);
        if (!IndexType.isIndexed(indexType) || !planTable.isSymbolTableStatic(rightKeyTableCol)) {
            return null;
        }

        boolean isCoveringIndex = false;
        int[] outputCoveringMapping = null;
        int tsCoverInclude = -1;
        int[] requiredIncludes = null;
        if (scan.getResidual() == null && !scan.hasHint(ScanPlan.HINT_NO_COVERING) && IndexType.isPosting(indexType)) {
            final IntList outCols = right.outputColumns();
            final int outCount = outCols.size();
            final int[] mapping = new int[outCount];
            boolean isAllCovered = true;
            for (int i = 0; i < outCount; i++) {
                final int scanCol = outCols.getQuick(i);
                final int tableCol = sourceCols.getQuick(scanCol);
                if (tableCol == rightKeyTableCol) {
                    mapping[i] = -1;
                } else {
                    final int pos = planTable.getCoveredPosition(rightKeyTableCol, tableCol);
                    if (pos < 0) {
                        isAllCovered = false;
                        break;
                    }
                    mapping[i] = pos;
                }
            }
            if (isAllCovered) {
                outputCoveringMapping = mapping;
                tsCoverInclude = planTable.getCoveredPosition(rightKeyTableCol, rightTimeTableCol);
                requiredIncludes = buildRequiredIncludes(mapping, tsCoverInclude);
                isCoveringIndex = planTable.hasCoveringIndex(rightKeyTableCol) && requiredIncludes.length > 0;
            }
        }

        return AsofIndexSpec.of(
                rightKeyTableCol,
                rightKeyScanCol,
                planTable.getColumnName(rightKeyTableCol),
                rightTimeCol,
                scanned.getColumnType(rightTimeCol),
                leftKeyCol,
                leftTimeCol,
                left.getMetadata().getColumnType(leftTimeCol),
                right.checkColumn(),
                step.getJoinType() == JoinKind.LT,
                step.getToleranceInterval(),
                scanned,
                right.outputColumns(),
                isCoveringIndex,
                outputCoveringMapping,
                tsCoverInclude,
                requiredIncludes,
                scan.getResidual() != null
        );
    }

    /**
     * When {@code input} is a computed projection over a designated-timestamp {@link #searchedTable(LogicalPlan) table}
     * whose timestamp and all join key columns pass through unchanged and whose expressions are parallel, deterministic,
     * non-observed, non-fallible, and side-effect free, returns the projection and scan so an ASOF or LT join can use
     * {@code FRAME_LOOKUP} and evaluate right expressions only on matched rows.
     */
    private @Nullable ProjectedTable projectedTable(LogicalPlan input, ObjList<JoinKey> keys) {
        if (!(PlanRules.joinInput(input) instanceof ProjectPlan project) || !LogicalPlans.isComputedProjection(project)) {
            return null;
        }
        if (project.hasUpdateConversions() || BatchOperatorLowering.isReferencing(project) || !PlanRules.runsInDrivers(project)) {
            return null;
        }
        final LogicalPlan child = project.getChild();
        final ScanPlan scan = JoinStepRules.scanUnderFilter(child);
        if (scan == null || !JoinStepRules.isAscendingProbeScan(scan)) {
            return null;
        }
        final OutputSchema scanOutput = scan.getOutput();
        final int scanTsIdx = scanOutput.getTimestampIndex();
        if (scanTsIdx < 0 || scan.getNativeTimestampColumnId() != scanOutput.getColumnId(scanTsIdx)) {
            return null;
        }
        if (!JoinStepRules.isReplayableExpression(scan.getResidual())
                || generator.planTables.of(scan).hasParquetConvertedColumns()
                || generator.sharedResults.isSharedUpTo(input, scan)
                || hasRuntimeFilterTargetsUpTo(input, scan)) {
            return null;
        }
        final int projTsIdx = PhysicalProperties.timestampIndex(project);
        final ObjList<BoundExpression> expressions = project.getExpressions();
        if (projTsIdx < 0 || !(expressions.getQuick(projTsIdx) instanceof ColumnExpression tsCol)
                || tsCol.isCast() || tsCol.getColumnId() != scanOutput.getColumnId(scanTsIdx)) {
            return null;
        }
        final OutputSchema inputOutput = input.getOutput();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getLookupKeyIndex() != -1) {
                continue;
            }
            final int keyIdx = inputOutput.getColumnIndexById(key.getSlaveColumnId());
            if (keyIdx < 0 || !(expressions.getQuick(keyIdx) instanceof ColumnExpression keyCol)
                    || keyCol.isCast() || scanOutput.getColumnIndexById(keyCol.getColumnId()) < 0) {
                return null;
            }
        }
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expr = expressions.getQuick(i);
            if (PlanRules.isSerial(expr)
                    || SqlExecutionRequirements.isObserved(expr)
                    || expr.isVolatile()
                    || PlanRules.readsSubquery(expr)
                    || BatchOpen.canSuspend(expr, null)
                    || canProjectedExprFail(child, expr)) {
                return null;
            }
        }
        return new ProjectedTable(project, scan);
    }

    /**
     * Whether {@code value}, evaluated in its own declared output type over a table scan {@code input},
     * can fail on a column value. Unlike {@link BatchFallibility#canFail}, this allows non-fallible calls
     * returning variable-width or non-primitive types (VARCHAR, STRING, BINARY, SYMBOL, ARRAY, UUID, etc.)
     * because the CASE-guarded projection stores the result directly without further type conversion.
     */
    private static boolean canProjectedExprFail(LogicalPlan input, BoundExpression value) {
        return canProjectedExprFail(input, value, false);
    }

    private static boolean canProjectedExprFail(LogicalPlan input, BoundExpression value, boolean isConditional) {
        return switch (value) {
            case ConstantExpression _, BindVariableExpression _, TypeExpression _ -> false;
            case ColumnExpression column -> column.isCast();
            case CursorExpression _ -> true;
            case FunctionExpression call when DecimalDigits.isExact(input, call) -> {
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    if (canProjectedExprFail(input, call.argumentAt(i), isConditional || isConditionalOperand(call, i))) {
                        yield true;
                    }
                }
                yield false;
            }
            case FunctionExpression call -> {
                final boolean isCast = call.getOverload().getScalarLowering() == ScalarLowering.Operation.CAST;
                if (ColumnType.isDecimal(call.getDataType()) || !isCast && BatchFallibility.canCallFail(call)) {
                    yield true;
                }
                if (isCast) {
                    if (call.getArgumentCount() == 0) {
                        yield true;
                    }
                    final BoundExpression arg = call.argumentAt(0);
                    final int srcType = arg.getDataType();
                    final int dstType = call.getDataType();
                    // A bind-variable cast inside a conditional branch (CASE / SWITCH / COALESCE / AND / OR)
                    // executes only for matched rows that take that branch, so the CASE-guarded projection defers
                    // its cell error without swallowing unconditional constant/bind cast failures on 0 matches.
                    final boolean isConditionalBindCast = isConditional && arg instanceof BindVariableExpression;
                    if (!isConditionalBindCast
                            && srcType != dstType
                            && srcType != ColumnType.NULL
                            && !BatchFallibility.convertsWithoutFailure(srcType)
                            && !((ColumnType.isVarcharOrString(dstType) || ColumnType.isSymbol(dstType))
                            && (ColumnType.isVarcharOrString(srcType) || ColumnType.isSymbol(srcType) || srcType == ColumnType.CHAR))) {
                        yield true;
                    }
                }
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    final BoundExpression operand = call.argumentAt(i);
                    if ((operand.getFunctionFlags() & BoundExpression.CONSTANT) == 0
                            && !BatchFallibility.readsWithoutConversion(call, i)
                            && !readsVariadicWithoutConversion(call, i, operand)
                            && !BatchFallibility.convertsWithoutFailure(operand.getDataType())) {
                        yield true;
                    }
                    if (canProjectedExprFail(input, operand, isConditional || isConditionalOperand(call, i))) {
                        yield true;
                    }
                }
                yield false;
            }
            default -> true;
        };
    }

    private static boolean isConditionalOperand(FunctionExpression call, int index) {
        if (index == 0) {
            return false;
        }
        if (call.isAnd() || call.isOr()) {
            return true;
        }
        final ScalarLowering.Operation op = call.getOverload().getScalarLowering();
        if (op == ScalarLowering.Operation.SWITCH) {
            // In SWITCH(selector, k1, v1, ..., [else]), odd-indexed WHEN keys are evaluated unconditionally
            // to build the lookup table; only result arms (even indexes >= 2 and trailing ELSE) are conditional.
            return (index & 1) == 0 || index + 1 == call.getArgumentCount();
        }
        return op == ScalarLowering.Operation.CASE || op == ScalarLowering.Operation.COALESCE;
    }

    private static boolean readsVariadicWithoutConversion(FunctionExpression call, int index, BoundExpression operand) {
        final int opType = operand.getDataType();
        if (opType == ColumnType.NULL) {
            return true;
        }
        final ScalarLowering.Operation op = call.getOverload().getScalarLowering();
        if (op == null) {
            return false;
        }
        return switch (op) {
            case CONCAT -> true;
            case COALESCE -> readsTextOrSame(call.getDataType(), opType);
            case CASE -> (index & 1) == 0 && index + 1 < call.getArgumentCount()
                    ? opType == ColumnType.BOOLEAN
                    : readsTextOrSame(call.getDataType(), opType);
            case SWITCH -> index == 0 || ((index & 1) == 1 && index + 1 < call.getArgumentCount())
                    ? readsTextOrSame(call.argumentAt(0).getDataType(), opType)
                    : readsTextOrSame(call.getDataType(), opType);
            default -> false;
        };
    }

    private static boolean readsTextOrSame(int targetType, int opType) {
        return targetType == opType
                || ColumnType.isVarcharOrString(targetType) && (ColumnType.isVarcharOrString(opType) || ColumnType.isSymbol(opType))
                || ColumnType.isSymbol(targetType) && ColumnType.isVarcharOrString(opType);
    }

    /**
     * The table that a join by time searches in place for the rows of {@code input}, its right side, or null when it
     * collects them: a scan in timestamp order, with or without a filter that reads the same rows again and a projection
     * that selects columns, which no other part of the plan reads.
     */
    @Nullable ScanPlan searchedTable(LogicalPlan input) {
        final ProjectPlan selection = selection(input);
        final ScanPlan scan = JoinStepRules.scanUnderFilter(PlanRules.joinInput(selection != null ? selection.getChild() : input));
        return scan != null && JoinStepRules.isAscendingProbeScan(scan) && scan.getOutput().getTimestampIndex() >= 0
                && JoinStepRules.isReplayableExpression(scan.getResidual()) && !generator.planTables.of(scan).hasParquetConvertedColumns()
                && !generator.sharedResults.isSharedUpTo(input, scan)
                && !hasRuntimeFilterTargetsUpTo(input, scan) ? scan : null;
    }

    private boolean hasRuntimeFilterTargetsUpTo(LogicalPlan top, ScanPlan scan) {
        final RuntimeFilterRegistry rfs = generator.state.runtimeFilters;
        if (rfs == null) {
            return false;
        }
        LogicalPlan cur = top;
        while (true) {
            if (rfs.hasTargets(cur)) {
                return true;
            }
            if (cur == scan || cur.inputCount() != 1) {
                return false;
            }
            cur = cur.inputAt(0);
        }
    }

    /**
     * The table of the slave of WINDOW JOIN step {@code step} when its drivers read the rows of their windows in place, or
     * null when the join collects them. The rows of a driver rise in time, and so do the slices of the table that it reads.
     */
    private @Nullable ScanPlan slicedTable(WindowJoinPlan join, WindowJoinStep step) {
        final LogicalPlan master = join.getMaster();
        return step.getNullExtension() == WindowJoinStep.NullExtension.NONE
                && PhysicalProperties.isOrdered(master, PhysicalProperties.timestampIndex(master), ScanDirection.FORWARD, OrderProof.NONE)
                && (!step.isIncludePrevailing() || WindowJoinLayout.canPrevailAhead(step)) ? searchedTable(step.getSlave()) : null;
    }

    /**
     * The side of {@code scan}, the {@link #searchedTable table} of {@code input}, of which the join puts out
     * {@code outputColumns}. The caller owns the side.
     */
    private TimeSide.Table table(ScanPlan scan, LogicalPlan input, IntList outputColumns, boolean isDictionariesOnly, KeyPlan keys) throws SqlException {
        return table(scan, input, outputColumns, null, null, isDictionariesOnly, keys);
    }

    private TimeSide.Table table(
            ScanPlan scan,
            LogicalPlan input,
            IntList outputColumns,
            @Nullable BoundExpression check,
            @Nullable InputProjection left,
            KeyPlan keys
    ) throws SqlException {
        return table(scan, input, outputColumns, check, left, false, keys);
    }

    private TimeSide.Table table(
            ScanPlan scan,
            LogicalPlan input,
            IntList outputColumns,
            @Nullable BoundExpression check,
            @Nullable InputProjection left,
            boolean isDictionariesOnly,
            KeyPlan keys
    ) throws SqlException {
        final JoinScan table = generator.segments.scan(scan);
        TimeSide.Table side = null;
        try {
            final RecordMetadata scanned = table.getMetadata();
            final ProjectPlan selection = selection(input);
            final GenericRecordMetadata selected = selection != null ? new GenericRecordMetadata() : null;
            final IntList columns = selection != null ? new IntList() : null;
            if (selection != null) {
                ProjectionFactoryGenerator.selectColumns(selection, scanned, selected, columns);
            }
            final RecordMetadata metadata = selection != null ? selected : scanned;
            final JoinKeyColumns resolved = keys.of(scanned, columns);
            final TimeRight right = TimeRight.of(scanned, resolved, checkColumn(check, left), columns != null ? pick(columns, outputColumns) : outputColumns);
            final ExplainNode node = table.show(generator.explainer.explainScan(scan, scan.getResidual(), generator.state.context().isOverriddenIntrinsics(scan.getTableToken())));
            side = isDictionariesOnly
                    ? TimeSide.Table.ofDictionariesOnly(generator.configuration, table, scan.getResidual(), scan.getOutput(), right, metadata, columns, generator.state.scope())
                    : TimeSide.Table.of(generator.configuration, table, scan.getResidual(), scan.getOutput(), right, metadata, columns, generator.state.scope());
            if (side.getDictionaryConjuncts().size() > 0) {
                node.predicate("dictionary filter", generator.printer.conjunctionText(side.getDictionaryConjuncts()));
            }
            return side;
        } catch (Throwable th) {
            if (side != null) {
                Misc.free(side, th);
            } else {
                Misc.free(table, th);
            }
            throw th;
        }
    }

    /**
     * {@code projection} over {@code input}, rows of {@code plan}: in the drivers of the input, unless one thread computes
     * the projection. Takes the input, on success or failure.
     */
    private DriverRows over(DriverRows input, InputProjection projection, LogicalPlan plan) throws SqlException {
        if (!projection.isSerial()) {
            try {
                projection.addTo(input.getStages(), generator.state.scope());
            } catch (Throwable th) {
                Misc.free(input, th);
                throw th;
            }
            input.setRows(projection.getMetadata(), plan.getOutput());
            return input;
        }
        final Subplan serial = input.serial();
        try {
            return shared(new Subplan(over(serial.pipeline(), projection), projection.getMetadata()), plan);
        } catch (Throwable th) {
            Misc.free(serial, th);
            throw th;
        }
    }

    /**
     * {@code projection} over {@code input}, which it takes, unless it fails.
     */
    private PhysicalPipeline over(PhysicalPipeline input, InputProjection projection) throws SqlException {
        if (projection.isEmpty()) {
            return input;
        }
        final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
        try {
            projection.addTo(stages, generator.state.scope());
            return PhysicalPipeline.of(input, stages);
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            throw th;
        }
    }

    /**
     * The rows of {@code input}, those of {@code plan}, the right side of a join, on the drivers of the plan, which collect
     * them faster than the one that may put them out. Takes the input, on success or failure.
     */
    private DriverRows shared(PlanRows input, LogicalPlan plan) {
        return DriverRows.of(generator, input, plan, generator.state.parallelism().getDrivers());
    }

    private void showBuild(PhysicalTimeBuild build, OutputSchema output) {
        build.show(new ExplainNode("Ordered Build").workers(build.isParallel() ? generator.state.parallelism().getDrivers() : 1).output(output));
    }

    /**
     * A computed projection over a designated-timestamp table scan that ASOF/LT frame lookup can fuse.
     */
    private record ProjectedTable(ProjectPlan project, ScanPlan scan) {
    }

    /**
     * The keys of a join with a table.
     */
    @FunctionalInterface
    private interface KeyPlan {

        /**
         * The keys, which read rows of {@code frames}. {@code places}: the columns there of those of the right side, or null
         * when they are the same.
         */
        JoinKeyColumns of(RecordMetadata frames, @Nullable IntList places);
    }
}
