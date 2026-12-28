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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.griffin.batch.agg.AggregateFilters;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.join.FusedHorizonGroups;
import io.questdb.griffin.batch.join.JoinKeyColumns;
import io.questdb.griffin.batch.join.JoinScan;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.join.PhysicalFusedHorizonAggregate;
import io.questdb.griffin.batch.join.PhysicalTimeBuild;
import io.questdb.griffin.batch.join.TimeRight;
import io.questdb.griffin.batch.join.TimeSide;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.codegen.ProjectionFactoryGenerator;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.BitSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Plans the HORIZON JOIN and the WINDOW JOIN, which read their inputs in timestamp order and are no steps of a join
 * chain, for {@link BatchPlanGenerator}.
 */
final class TimeSeriesJoinPlanner {
    // Conservative per-morsel row-count floor for parallel order-token overflow checks:
    // 1M rows for bounded native page frames and 16M rows for Parquet / non-table masters whose
    // row groups can exceed sqlPageFrameMaxRows. Single-driver execution uses flat 64-bit tokens.
    private static final long PARALLEL_TOKEN_NATIVE_FLOOR = 1_000_000L;
    private static final long PARALLEL_TOKEN_UNBOUNDED_FLOOR = 16_777_216L;
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    TimeSeriesJoinPlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * The rows of a HORIZON JOIN, in the drivers of its master, fusing directly into a directly
     * enclosing GROUP BY when eligible.
     */
    PlanRows horizonRows(HorizonJoinPlan horizon, int base) throws SqlException {
        final PlanRows fused = tryFusedHorizonAggregate(horizon, base);
        if (fused != null) {
            return fused;
        }
        final LogicalPlan master = horizon.getMaster();
        final BoundExpression filter = JoinStepRules.inputFilter(master);
        final boolean isSerial = filter != null && generator.segments.isConsumerDemanded(filter, state.demandBase, state.chain.size())
                || JoinStepRules.hasObservedDrivingPlan(master, state.observedDrivingPlans);
        final PlanRows driving = generator.drivingRows(master, !isSerial);
        final DriverRows rows = isSerial ? DriverRows.ofConsumer(generator, driving, master)
                : DriverRows.of(generator, driving, master, state.parallelism().getDrivers());
        try {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            final ExplainNode node = new ExplainNode("Horizon Join").output(horizon.getOutput());
            horizonMetadata(horizon, rows.metadata(), metadata, node);
            generator.timeSteps.addHorizon(rows, horizon, metadata, node);
            generator.attachLevel4RuntimeFilters(rows, horizon);
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        return generator.driven(rows, base, state.chain.size() - 1);
    }

    /**
     * The rows of a WINDOW JOIN, in the drivers of its master.
     */
    PlanRows windowJoinRows(WindowJoinPlan join, int base) throws SqlException {
        final LogicalPlan master = join.getMaster();
        // drivers would read ahead of the demand that reaches the filter of the master, see JoinStepRules#chainReason
        final BoundExpression filter = JoinStepRules.inputFilter(master);
        final boolean isSerial = isSerial(join)
                || filter != null && generator.segments.isConsumerDemanded(filter, state.demandBase, state.chain.size())
                || generator.deliveries.of(join).isLimited() && JoinStepRules.hasObservedDrivingPlan(master, state.observedDrivingPlans);
        final PlanRows driving = generator.drivingRows(master, !isSerial);
        final DriverRows rows = isSerial ? DriverRows.ofConsumer(generator, driving, master)
                : DriverRows.of(generator, driving, master, state.parallelism().getDrivers());
        try {
            for (int i = 0, n = join.getSteps().size(); i < n; i++) {
                generator.timeSteps.addWindow(rows, join, i);
            }
            if (!join.isEmpty()) {
                generator.attachLevel4RuntimeFilters(rows, join);
            }
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        if (join.isEmpty()) {
            // the plan proves the join empty, so it opens none of its inputs
            final Subplan joined = generator.emptied(rows.serial(), join.getOutput());
            return generator.pipeline(joined.pipeline(), joined.metadata(), base, state.chain.size() - 1, null, new ObjList<>());
        }
        return generator.driven(rows, base, state.chain.size() - 1);
    }

    private static @Nullable PhysicalTimeBuild.Bound bound(DriverRows rows, LogicalPlan left, int timeColumnId, LogicalPlan right, long lead) {
        final int timestampIndex = PhysicalProperties.timestampIndex(right);
        if (rows.isFannedOut() || rows.isShared()) {
            return null;
        }
        final int leftTimeType = boundedTimeType(left, timeColumnId);
        return leftTimeType >= 0 && PhysicalProperties.isOrdered(right, timestampIndex, PhysicalProperties.ScanDirection.FORWARD, OrderProof.NONE)
                ? new PhysicalTimeBuild.Bound(lead, leftTimeType, right.getOutput().getColumnType(timestampIndex)) : null;
    }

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

    private static int checkColumn(@Nullable BoundExpression check, @Nullable InputProjection left) {
        return check != null && left != null ? left.add(check, ColumnType.BOOLEAN, "check") : -1;
    }

    private static boolean guardsFilter(@Nullable BoundExpression condition, FunctionExpression call, int argumentCount) {
        if (condition != null) {
            for (int i = 0; i < argumentCount; i++) {
                if (!(call.argumentAt(i) instanceof ColumnExpression col && !col.isCast())) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isFusableExpression(BoundExpression expr) {
        return !PlanRules.isSerial(expr)
                && !SqlExecutionRequirements.isObserved(expr)
                && !SqlExecutionRequirements.requiresLiveWalProgress(expr)
                && !BatchOpen.canSuspend(expr, null)
                && !expr.isVolatile()
                && !PlanRules.readsSubquery(expr);
    }

    private static boolean isFusableExpressions(ObjList<BoundExpression> exprs) {
        for (int i = 0, n = exprs.size(); i < n; i++) {
            if (!isFusableExpression(exprs.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSafeComputedSymbol(BoundExpression expr, int targetType) {
        if (!ColumnType.isSymbol(targetType)) {
            return true;
        }
        // Only allow computed SYMBOLs backed by SharedDictionaries (i.e. CAST from a non-SYMBOL type).
        return expr instanceof FunctionExpression fn
                && fn.getOverload().getScalarLowering() == ScalarLowering.Operation.CAST
                && fn.getArgumentCount() > 0
                && !ColumnType.isSymbol(fn.argumentAt(0).getDataType());
    }

    private static boolean isSelection(ProjectPlan project) {
        final int timestampIndex = PhysicalProperties.timestampIndex(project);
        final int inputTimestampIndex = PhysicalProperties.timestampIndex(project.getChild());
        return timestampIndex >= 0 && inputTimestampIndex >= 0 && !LogicalPlans.isComputedProjection(project)
                && project.getExpressions().getQuick(timestampIndex) instanceof ColumnExpression column
                && column.getColumnId() == project.getChild().getOutput().getColumnId(inputTimestampIndex);
    }

    /**
     * Whether the consumer of the rows of {@code join} joins them: a filter, a bound or an argument of an aggregate runs
     * on one thread, or waits.
     */
    private static boolean isSerial(WindowJoinPlan join) {
        for (int i = 0, n = join.getSteps().size(); i < n; i++) {
            final WindowJoinStep step = join.getSteps().getQuick(i);
            if (JoinStepRules.waitsForWal(step) || step.getFilter() != null && PlanRules.isSerial(step.getFilter())
                    || step.getLoExpression() != null && PlanRules.isSerial(step.getLoExpression())
                    || step.getHiExpression() != null && PlanRules.isSerial(step.getHiExpression())) {
                return true;
            }
            for (int j = 0, m = step.getAggregates().size(); j < m; j++) {
                // whether the Java function of the call runs in parallel says nothing of its kernel
                if (PlanRules.isSerial(step.getAggregates().getQuick(j).getArguments())) {
                    return true;
                }
            }
        }
        return false;
    }

    private static IntList pick(IntList columns, IntList places) {
        final int count = places.size();
        final IntList picked = new IntList(count);
        for (int i = 0; i < count; i++) {
            picked.add(columns.getQuick(places.getQuick(i)));
        }
        return picked;
    }

    private static @Nullable ProjectPlan selection(LogicalPlan input) {
        return PlanRules.joinInput(input) instanceof ProjectPlan project && isSelection(project) ? project : null;
    }

    private static boolean tracesToHorizonOffset(HorizonJoinPlan horizon, ObjList<LogicalPlan> intermediates, BoundExpression key) {
        if (!(key instanceof ColumnExpression col) || col.isCast() || ColumnType.tagOf(key.getDataType()) != ColumnType.LONG) {
            return false;
        }
        int colId = col.getColumnId();
        for (int i = intermediates.size() - 1; i >= 0; i--) {
            final LogicalPlan step = intermediates.getQuick(i);
            if (step instanceof ProjectPlan project) {
                final ColumnExpression passed = LogicalPlans.passedColumn(project, colId);
                if (passed == null || passed.isCast()) {
                    return false;
                }
                colId = passed.getColumnId();
            }
        }
        final int offsetColumnId = horizon.getOutput().getColumnId(horizon.getMaster().getOutput().getColumnCount());
        return colId == offsetColumnId;
    }

    private TimeSide addSlave(DriverRows rows, LogicalPlan input, IntList outputColumns, ObjList<JoinKey> keys, @Nullable BoundExpression check,
                              InputProjection left, OutputSchema leftOutput, @Nullable PhysicalTimeBuild.Bound bound) throws SqlException {
        final int step = rows.addStep();
        final ScanPlan scan = searchedTable(input);
        if (scan != null) {
            return tableSlave(scan, input, outputColumns, check, left, leftOutput, keys);
        }
        final DriverRows slaveRows = DriverRows.of(generator, generator.rowsInDrivers(input), input, state.parallelism().getDrivers());
        final Subplan collected = Subplan.ofBuild(slaveRows);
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
        build.show(new ExplainNode("Ordered Build")
                .workers(build.isParallel() ? state.parallelism().getDrivers() : 1)
                .output(input.getOutput()));
        return new TimeSide.Build(build, right);
    }

    private boolean hasRuntimeFilterTargetsUpTo(LogicalPlan top, ScanPlan scan) {
        final RuntimeFilterRegistry rfs = state.runtimeFilters;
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

    private void horizonMetadata(HorizonJoinPlan horizon, RecordMetadata masterMetadata, GenericRecordMetadata metadata, ExplainNode node) {
        JoinStepLayout.addColumns(metadata, masterMetadata, horizon.getMasterAlias());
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
    }

    private @Nullable ScanPlan searchedTable(LogicalPlan input) {
        final ProjectPlan selection = selection(input);
        final ScanPlan scan = JoinStepRules.scanUnderFilter(PlanRules.joinInput(selection != null ? selection.getChild() : input));
        return scan != null && JoinStepRules.isAscendingProbeScan(scan) && scan.getOutput().getTimestampIndex() >= 0
                && JoinStepRules.isReplayableExpression(scan.getResidual()) && !generator.planTables.of(scan).hasParquetConvertedColumns()
                && !generator.sharedResults.isSharedUpTo(input, scan)
                && !hasRuntimeFilterTargetsUpTo(input, scan) ? scan : null;
    }

    private TimeSide.Table tableSlave(
            ScanPlan scan,
            LogicalPlan input,
            IntList outputColumns,
            @Nullable BoundExpression check,
            InputProjection left,
            OutputSchema leftOutput,
            ObjList<JoinKey> keys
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
            final JoinKeyColumns resolved = JoinKeyColumns.ofTime(keys, leftOutput, left, input.getOutput(), scanned, columns);
            final TimeRight right = TimeRight.of(scanned, resolved, checkColumn(check, left), columns != null ? pick(columns, outputColumns) : outputColumns);
            final ExplainNode node = table.show(generator.explainer.explainScan(scan, scan.getResidual(), state.context().isOverriddenIntrinsics(scan.getTableToken())));
            side = TimeSide.Table.of(generator.configuration, table, scan.getResidual(), scan.getOutput(), right, metadata, columns, state.scope());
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
     * Attempts to fuse {@code horizon} with an enclosing {@link AggregatePlan} (plus any intervening
     * self-contained native {@link FilterPlan}/{@link ProjectPlan}/no-op {@link SortPlan} stages)
     * into a single {@link PhysicalFusedHorizonAggregate}. Returns {@code null} when any
     * precondition fails, leaving the caller to emit the unfused horizon join cleanly.
     */
    private @Nullable PlanRows tryFusedHorizonAggregate(HorizonJoinPlan horizon, int base) throws SqlException {
        if (BatchPlannerTestHooks.isHorizonAggFusionDisabled()) {
            return null;
        }
        final int offsetCount = horizon.getOffsetValues().size();
        if (offsetCount <= 0 || state.hasLevel4RuntimeFilters(horizon) || generator.sharedResults.isProducer(horizon)) {
            return null;
        }
        // 1. Scan chain[top..base] for [Filter | Project | no-op Sort]* -> AggregatePlan.
        final int top = state.chain.size() - 1;
        int aggIdx = -1;
        final ObjList<LogicalPlan> intermediates = new ObjList<>();
        for (int i = top; i >= base; i--) {
            final LogicalPlan stage = state.chain.getQuick(i);
            if (stage instanceof AggregatePlan) {
                aggIdx = i;
                break;
            }
            if (state.hasLevel4RuntimeFilters(stage) || generator.sharedResults.isProducer(stage)) {
                return null;
            }
            if (stage instanceof FilterPlan filter) {
                if (PlanRules.isGate(filter.getAlgorithm()) || PlanRules.isEmptiedFilter(filter) || !isFusableExpression(filter.getPredicate())) {
                    return null;
                }
                intermediates.add(filter);
            } else if (stage instanceof ProjectPlan project) {
                if (project.hasUpdateConversions()
                        || BatchOperatorLowering.isReferencing(project)
                        || PlanRules.isByRow(project)
                        || PlanRules.hasWalWait(project)
                        || PlanRules.firstUnstable(project.getExpressions()) != null
                        || PlanRules.hasUnstableStage(project)
                        || !isFusableExpressions(project.getExpressions())) {
                    return null;
                }
                intermediates.add(project);
            } else if (stage instanceof SortPlan sort) {
                if (sort.requiresSort()) {
                    return null;
                }
                intermediates.add(sort);
            } else {
                return null;
            }
        }
        if (aggIdx < 0) {
            return null;
        }

        // 2. Validate AggregatePlan eligibility and select sink mode.
        final AggregatePlan aggregate = (AggregatePlan) state.chain.getQuick(aggIdx);
        if (aggregate.hasGroupingSets()
                || aggregate.getStreamKeyIndex() >= 0
                || BatchAggregatePlanner.canStream(aggregate)
                || generator.lowering.groupLimit(aggregate) != null
                || !BatchAggregatePlanner.canRunInDrivers(aggregate)) {
            return null;
        }
        final ObjList<BoundExpression> groupingExprs = aggregate.getGroupingExpressions();
        for (int i = 0, n = groupingExprs.size(); i < n; i++) {
            final BoundExpression key = groupingExprs.getQuick(i);
            if (ColumnType.isNull(key.getDataType()) || !isFusableExpression(key)) {
                return null;
            }
        }
        final ObjList<FunctionExpression> rawAggregates = aggregate.getAggregates();
        boolean hasMergesInOrder = false;
        for (int i = 0, n = rawAggregates.size(); i < n; i++) {
            final FunctionExpression call = rawAggregates.getQuick(i);
            final FunctionExpression baseCall = call.withoutAggregateFilters();
            final AggregateLowering.Family family = baseCall.getOverload().getAggregateLowering();
            if (family == null || family == AggregateLowering.Family.GROUPING) {
                return null;
            }
            if (!isFusableExpressions(call.getArguments())) {
                return null;
            }
            hasMergesInOrder |= BatchAggregateCompiler.mergesInOrder(call);
        }
        final boolean readsTokens = BatchAggregateCompiler.readsTokens(rawAggregates);
        final LogicalPlan master = horizon.getMaster();
        final BoundExpression masterFilter = JoinStepRules.inputFilter(master);
        final boolean isSerial = masterFilter != null && generator.segments.isConsumerDemanded(masterFilter, state.demandBase, state.chain.size())
                || JoinStepRules.hasObservedDrivingPlan(master, state.observedDrivingPlans);
        final int targetDrivers = isSerial ? 1 : state.parallelism().getDrivers();
        if (readsTokens && targetDrivers > 1 && offsetCount > maxParallelTokenOffsets(master)) {
            return null;
        }
        final int sinkMode;
        if (groupingExprs.size() == 0) {
            sinkMode = NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_SINGLE;
        } else if (hasMergesInOrder) {
            return null;
        } else if (groupingExprs.size() == 1 && tracesToHorizonOffset(horizon, intermediates, groupingExprs.getQuick(0))) {
            sinkMode = NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_OFFSET;
        } else {
            sinkMode = NativeTimeJoins.HORIZON_AGG_MODE_KEYED_HASH;
        }

        // 3. Build and validate all post-horizon native expression stages on OutputSchema BEFORE
        //    materializing master/slave inputs so non-self-contained expressions fall back cheaply.
        final ExpressionPlanData planData = new ExpressionPlanData();
        final StageBuilder stageBuilder;
        try {
            stageBuilder = buildStages(horizon, intermediates, aggregate, planData, state.scope());
            if (stageBuilder == null) {
                Misc.free(planData);
                return null;
            }
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }

        // 4. Plan master input and check morsel-ordering requirement for Mode A0.
        final boolean isMorselOrdered = GroupSpec.isMorselOrdered(aggregate);
        final PlanRows driving;
        try {
            driving = generator.drivingRows(master, !isSerial);
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
        final DriverRows rows = isSerial ? DriverRows.ofConsumer(generator, driving, master)
                : DriverRows.of(generator, driving, master, targetDrivers);

        // SegmentRows forbids any operator whose traits declare hasEarlyEnd() (including
        // PhysicalTimeBuildStage inserted by DriverRows.addBuild when rows.isSerial()).
        if (rows.isSerial()) {
            boolean hasEarlyEnd = false;
            final ObjList<PhysicalOperator<?>> existingStages = rows.getStages();
            for (int i = 0, n = existingStages.size(); i < n; i++) {
                if (existingStages.getQuick(i).traits().hasEarlyEnd()) {
                    hasEarlyEnd = true;
                    break;
                }
            }
            if (!hasEarlyEnd) {
                for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
                    if (searchedTable(horizon.getSlaves().getQuick(i).getInput()) == null) {
                        hasEarlyEnd = true;
                        break;
                    }
                }
            }
            if (hasEarlyEnd) {
                Misc.free(planData);
                return finishFallbackHorizon(rows, horizon, base);
            }
        }
        if (isMorselOrdered) {
            final boolean needsFixed = rows.getDrivers() > 1 || rows.isShared() || generator.sharedResults.isProducer(aggregate);
            if (needsFixed && !rows.fixMorsels()) {
                // Master cannot fix morsel boundaries for parallel morsel-ordered Mode A0; fall back.
                Misc.free(planData);
                return finishFallbackHorizon(rows, horizon, base);
            }
            if (!needsFixed && GroupSpec.isMorselRounded(aggregate)) {
                rows.fixMorsels();
            }
        }

        final ObjList<TimeSide> slaves = new ObjList<>(horizon.getSlaves().size());
        PhysicalFusedHorizonAggregate fusedStage = null;
        PhysicalSegment segment = null;
        try {
            final RecordMetadata masterMetadata = rows.metadata();
            final OutputSchema masterOutput = horizon.getMaster().getOutput();
            final InputProjection left = new InputProjection(masterOutput, masterMetadata);
            final GenericRecordMetadata horizonMeta = new GenericRecordMetadata();
            final ExplainNode innerNode = new ExplainNode("FusedHorizonAggregate").output(horizon.getOutput());
            innerNode.detail("mode", modeName(sinkMode));
            horizonMetadata(horizon, masterMetadata, horizonMeta, innerNode);
            final int timeColumnId = masterOutput.getColumnId(masterMetadata.getTimestampIndex());
            final IntList slaveColumnCounts = new IntList(horizon.getSlaves().size());
            for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
                final HorizonJoinSlave step = horizon.getSlaves().getQuick(i);
                final PhysicalTimeBuild.Bound bound = bound(rows, horizon.getMaster(), timeColumnId, step.getInput(), horizon.getOffsetValues().getLast());
                final IntList columns = JoinStepLayout.outputColumns(step.getInput().getOutput(), horizon.getOutput());
                final TimeSide slave = addSlave(rows, step.getInput(), columns, step.getKeys(), step.getKeyCheck(), left, masterOutput, bound);
                slaves.add(slave);
                slaveColumnCounts.add(columns.size());
                JoinStepLayout.addColumns(horizonMeta, slave.getMetadata(), columns, step.getAlias());
                if (step.getKeys().size() > 0) {
                    innerNode.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
                }
                generator.subqueries.withSubqueries(innerNode, step);
            }
            for (int i = 0, n = intermediates.size(); i < n; i++) {
                if (intermediates.getQuick(i) instanceof FilterPlan f) {
                    innerNode.predicate("filter", generator.printer.expressionText(f.getPredicate()));
                }
            }
            innerNode.note("fuses Horizon Join into Group By");

            final FusedHorizonGroups.FusedHorizonSpec spec = stageBuilder.finish(
                    sinkMode,
                    masterMetadata.getColumnCount(),
                    offsetCount,
                    horizonMeta,
                    slaveColumnCounts,
                    aggregate,
                    isMorselOrdered,
                    readsTokens
            );

            fusedStage = new PhysicalFusedHorizonAggregate(planData, left.getMetadata(), horizon.getOffsetValues(), slaves, spec);
            // Ownership of planData and slaves has transferred to fusedStage.
            try {
                left.addTo(rows.getStages(), state.scope());
            } catch (Throwable th) {
                Misc.free(fusedStage, th);
                throw th;
            }
            rows.getStages().add(fusedStage);
            fusedStage.show(innerNode);
            rows.setRows(spec.getOutputMetadata(), aggregate.getOutput());
            // Always route through LOCAL_SINKS (1T runs zero-fiber isAloneOpen directly on consumer thread).
            segment = rows.collectLocally();
        } catch (Throwable th) {
            if (fusedStage == null) {
                Misc.freeObjList(slaves, th);
                Misc.free(planData, th);
            }
            Misc.free(rows, th);
            throw th;
        }

        // 5. Wire outer Group By consumer (1T / DirectSingle -> PhysicalReader; NT / shared -> PhysicalInput).
        final int outDrivers = state.parallelism().getDrivers();
        final RecordMetadata outputMeta = fusedStage.getSpec().getOutputMetadata();
        final ExplainNode outerLabel = generator.explainer.explainFusedHorizonGroupBy(
                aggregate,
                fusedStage.getSpec().modeName(),
                isMorselOrdered,
                outDrivers
        );
        final int remainingTop = aggIdx - 1;
        if (!aggregate.isSingleGroup()
                && (outDrivers > 1 || generator.sharedResults.isProducer(aggregate) || generator.feedsSharedProducer(base, remainingTop))) {
            outerLabel.workers(outDrivers);
            FusedHorizonGroups.PhysicalInput input = null;
            DriverRows result = null;
            try {
                input = fusedStage.newPhysicalInput(segment);
                segment = null;
                input.show(outerLabel);
                result = new DriverRows(generator, input, aggregate, outputMeta, outDrivers, null);
                input = null;
                generator.attachLevel4RuntimeFilters(result, aggregate);
            } catch (Throwable th) {
                if (result != null) {
                    Misc.free(result, th);
                } else if (input != null) {
                    Misc.free(input, th);
                } else {
                    Misc.free(segment, th);
                }
                throw th;
            }
            return generator.aggregates.needsSort(aggregate, false)
                    ? generator.sorted(result, aggregate, base, remainingTop)
                    : generator.driven(result, base, remainingTop);
        }

        outerLabel.workers(1);
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        try {
            final FusedHorizonGroups.PhysicalReader reader = fusedStage.newPhysicalReader(segment.getHandle());
            reader.show(outerLabel);
            operators.add(reader);
            if (generator.aggregates.needsSort(aggregate, false)) {
                operators.add(generator.aggregates.streamSort(aggregate, outputMeta));
            }
            generator.attachLevel4RuntimeFilters(operators, outputMeta, aggregate);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        return generator.pipeline(segment, outputMeta, base, remainingTop, null, operators);
    }

    /**
     * Completes an unfused HORIZON JOIN on already-constructed master {@code rows} when a late
     * {@code fixMorsels()} check declines fusion.
     */
    private PlanRows finishFallbackHorizon(DriverRows rows, HorizonJoinPlan horizon, int base) throws SqlException {
        try {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            final ExplainNode node = new ExplainNode("Horizon Join").output(horizon.getOutput());
            horizonMetadata(horizon, rows.metadata(), metadata, node);
            generator.timeSteps.addHorizon(rows, horizon, metadata, node);
            generator.attachLevel4RuntimeFilters(rows, horizon);
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        return generator.driven(rows, base, state.chain.size() - 1);
    }

    private long maxParallelTokenOffsets(LogicalPlan master) {
        final long pageMax = Math.max(generator.configuration.getSqlPageFrameMaxRows(), PARALLEL_TOKEN_NATIVE_FLOOR);
        final ScanPlan scan = JoinStepRules.scanUnderFilter(PlanRules.joinInput(master));
        final boolean isBoundedNative = scan != null && !generator.planTables.of(scan).hasParquetPartitions();
        final long perMorsel = isBoundedNative ? pageMax : Math.max(pageMax, PARALLEL_TOKEN_UNBOUNDED_FLOOR);
        return (1L << 32) / perMorsel;
    }

    private static String modeName(int sinkMode) {
        return switch (sinkMode) {
            case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_SINGLE -> "direct-single";
            case NativeTimeJoins.HORIZON_AGG_MODE_DIRECT_OFFSET -> "direct-offset";
            default -> "hash";
        };
    }

    /**
     * Builds the ordered post-horizon native expression stages (intervening Filter/Project plans +
     * AggregatePlan guard conditions and input projections) and verifies every stage compiles to a
     * self-contained {@link NativeExpression}. Returns {@code null} if any stage is not
     * self-contained or computes an unshared SYMBOL dictionary.
     */
    private static @Nullable StageBuilder buildStages(
            HorizonJoinPlan horizon,
            ObjList<LogicalPlan> intermediates,
            AggregatePlan aggregate,
            ExpressionPlanData planData,
            ExecutionScope scope
    ) throws SqlException {
        final ObjList<FusedHorizonGroups.StageSpec> stages = new ObjList<>();
        OutputSchema currentSchema = horizon.getOutput();
        int nextStateSlot = 0;

        // Track symbolic origin through stages as indices into an origin table built once real metadata is known.
        // We store stage definitions now and replay metadata/symbol origins in StageBuilder.finish().
        for (int i = 0, n = intermediates.size(); i < n; i++) {
            final LogicalPlan step = intermediates.getQuick(i);
            if (step instanceof FilterPlan filter) {
                final FusedHorizonGroups.StageSpec stage = FusedHorizonGroups.StageSpec.filter(nextStateSlot, currentSchema, filter.getPredicate());
                final NativeExpression program = scope.planProgram(planData, stage.expressions, stage.types, null, currentSchema);
                if (!program.isSelfContained()) {
                    return null;
                }
                stages.add(stage);
                nextStateSlot++;
            } else if (step instanceof ProjectPlan project) {
                final ObjList<BoundExpression> exprs = project.getExpressions();
                final OutputSchema out = project.getOutput();
                final ObjList<BoundExpression> computed = new ObjList<>();
                final IntList computedTypes = new IntList();
                final IntList columns = new IntList(exprs.size());
                for (int c = 0, m = exprs.size(); c < m; c++) {
                    final BoundExpression expr = exprs.getQuick(c);
                    final int outType = out.getColumnType(c);
                    final int idx = expr instanceof ColumnExpression col
                            ? currentSchema.getColumnIndexById(col.getColumnId()) : -1;
                    if (idx >= 0 && currentSchema.getColumnType(idx) == outType) {
                        columns.add(idx);
                    } else {
                        if (!isSafeComputedSymbol(expr, outType)) {
                            return null;
                        }
                        columns.add(~computed.size());
                        computed.add(expr);
                        computedTypes.add(outType);
                    }
                }
                final int slot;
                if (computed.size() > 0) {
                    final NativeExpression program = scope.planProgram(planData, computed, computedTypes, null, currentSchema);
                    if (!program.isSelfContained()) {
                        return null;
                    }
                    slot = nextStateSlot++;
                } else {
                    slot = -1;
                }
                stages.add(FusedHorizonGroups.StageSpec.project(
                        slot,
                        currentSchema,
                        computed.size() > 0 ? computed : null,
                        computed.size() > 0 ? computedTypes : null,
                        null,
                        columns
                ));
                currentSchema = out;
            }
        }

        // AggregatePlan guard conditions (for FILTERs guarding non-column argument expressions).
        final ObjList<FunctionExpression> filteredCalls = aggregate.getAggregates();
        final IntList guardCols = new IntList(filteredCalls.size());
        final ObjList<BoundExpression> guardExprs = new ObjList<>();
        final IntList guardTypes = new IntList();
        final OutputSchema preCondSchema = currentSchema;
        final int preCondColCount = preCondSchema.getColumnCount();
        for (int i = 0, n = filteredCalls.size(); i < n; i++) {
            final FunctionExpression call = filteredCalls.getQuick(i);
            final int argCount = call.withoutAggregateFilters().getArgumentCount();
            final BoundExpression condition = AggregateFilters.condition(call, argCount);
            if (guardsFilter(condition, call, argCount)) {
                int existing = -1;
                for (int j = 0, m = guardExprs.size(); j < m; j++) {
                    if (LogicalPlans.isSameExpression(guardExprs.getQuick(j), condition)) {
                        existing = preCondColCount + j;
                        break;
                    }
                }
                if (existing >= 0) {
                    guardCols.add(existing);
                } else {
                    guardCols.add(preCondColCount + guardExprs.size());
                    guardExprs.add(condition);
                    guardTypes.add(ColumnType.BOOLEAN);
                }
            } else {
                guardCols.add(-1);
            }
        }
        OutputSchema condSchema = preCondSchema;
        if (guardExprs.size() > 0) {
            final NativeExpression program = scope.planProgram(planData, guardExprs, guardTypes, null, preCondSchema);
            if (!program.isSelfContained()) {
                return null;
            }
            final IntList cols = new IntList(preCondColCount + guardExprs.size());
            for (int c = 0; c < preCondColCount; c++) {
                cols.add(c);
            }
            for (int c = 0, m = guardExprs.size(); c < m; c++) {
                cols.add(~c);
            }
            stages.add(FusedHorizonGroups.StageSpec.project(nextStateSlot++, preCondSchema, guardExprs, guardTypes, null, cols));
            final OutputSchema next = new OutputSchema();
            next.copyFrom(preCondSchema);
            int syntheticId = nextSyntheticId(preCondSchema);
            for (int c = 0, m = guardExprs.size(); c < m; c++) {
                next.add(syntheticId++, "filter_" + c, ColumnType.BOOLEAN, false);
            }
            next.freeze();
            condSchema = next;
        }

        // AggregatePlan input projection (keys + FILTER conditions + aggregate arguments).
        final int condColCount = condSchema.getColumnCount();
        final ObjList<BoundExpression> aggExprs = new ObjList<>();
        final IntList aggTypes = new IntList();
        final IntList keyColumns = new IntList(aggregate.getGroupingExpressions().size());
        final ObjList<FunctionExpression> calls = new ObjList<>(filteredCalls.size());
        final ObjList<AggregateLowering.Family> families = new ObjList<>(filteredCalls.size());
        final IntList argumentCounts = new IntList(filteredCalls.size());
        final IntList argumentColumns = new IntList();
        final IntList conditionColumns = new IntList(filteredCalls.size());
        final IntHashSet costlyColumns = new IntHashSet();

        final ObjList<BoundExpression> groupingExprs = aggregate.getGroupingExpressions();
        for (int i = 0, n = groupingExprs.size(); i < n; i++) {
            final BoundExpression key = groupingExprs.getQuick(i);
            final int keyType = key.getDataType();
            final int col = addInputColumn(condSchema, condColCount, key, keyType, aggExprs, aggTypes);
            if (col < 0) {
                return null;
            }
            keyColumns.add(col);
        }

        BitSet compactCandidates = null;
        BitSet nonCompactColumns = null;
        for (int i = 0, n = filteredCalls.size(); i < n; i++) {
            final FunctionExpression raw = filteredCalls.getQuick(i);
            final FunctionExpression call = BatchAggregateCompiler.withKernel(raw);
            BoundExpression condition = AggregateFilters.condition(raw, call.getArgumentCount());
            if (guardCols.getQuick(i) >= 0) {
                final int guardCol = guardCols.getQuick(i);
                condition = new ColumnExpression().of(condSchema.getColumnId(guardCol), ColumnType.BOOLEAN, condition.getPosition());
            }
            final int condCol;
            if (condition != null) {
                condCol = addInputColumn(condSchema, condColCount, condition, ColumnType.BOOLEAN, aggExprs, aggTypes);
                if (condCol < 0) {
                    return null;
                }
            } else {
                condCol = -1;
            }
            conditionColumns.add(condCol);

            final IntList types = BatchAggregateCompiler.argumentTypes(call, aggregate.getChild());
            final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
            final boolean isCompactReader = family == AggregateLowering.Family.SUM
                    || family == AggregateLowering.Family.AVG
                    || family == AggregateLowering.Family.AVG_RESCALE;
            argumentCounts.add(types.size());
            for (int j = 0, m = types.size(); j < m; j++) {
                final BoundExpression argument = call.argumentAt(j);
                int argumentType = AggregateArguments.valueType(types.getQuick(j), argument);
                final int inputSymbolCol = ColumnType.isSymbol(argumentType) && argument instanceof ColumnExpression col
                        ? condSchema.getColumnIndexById(col.getColumnId()) : -1;
                final int col;
                if (inputSymbolCol >= 0 && ColumnType.isSymbol(condSchema.getColumnType(inputSymbolCol))) {
                    col = inputSymbolCol;
                } else if (condition == null || argument instanceof ColumnExpression colExpr && !colExpr.isCast()) {
                    col = addInputColumn(condSchema, condColCount, argument, argumentType, aggExprs, aggTypes);
                } else if (ColumnType.isSymbol(argumentType)
                        && (family == AggregateLowering.Family.COUNT_DISTINCT || family == AggregateLowering.Family.STRING_DISTINCT_AGG)) {
                    argumentType = ColumnType.STRING;
                    col = addInputColumn(condSchema, condColCount, AggregateFilters.where(condition, argument, argument.getPosition()), argumentType, aggExprs, aggTypes);
                } else if (ColumnType.isSymbol(argumentType)) {
                    // Unfused handles filtered non-column SYMBOL via whereSymbol().
                    return null;
                } else {
                    col = addInputColumn(condSchema, condColCount, AggregateFilters.where(condition, argument, argument.getPosition()), argumentType, aggExprs, aggTypes);
                }
                if (col < 0) {
                    return null;
                }
                argumentColumns.add(col);
                if (col >= condColCount && ColumnType.isDecimal(argumentType) && ColumnType.sizeOf(argumentType) > Long.BYTES) {
                    if (isCompactReader) {
                        if (compactCandidates == null) {
                            compactCandidates = new BitSet();
                        }
                        compactCandidates.set(col - condColCount);
                    } else {
                        if (nonCompactColumns == null) {
                            nonCompactColumns = new BitSet();
                        }
                        nonCompactColumns.set(col - condColCount);
                    }
                }
            }
            calls.add(call);
            families.add(family);
            if (BatchAggregateCompiler.readsAllValues(call)) {
                costlyColumns.add(groupingExprs.size() + i);
            }
        }

        BitSet compactRoots = null;
        if (compactCandidates != null) {
            for (int i = 0, n = keyColumns.size(); i < n; i++) {
                final int col = keyColumns.getQuick(i);
                if (col >= condColCount) {
                    compactCandidates.unset(col - condColCount);
                }
            }
            if (nonCompactColumns != null) {
                for (int r = 0, m = aggExprs.size(); r < m; r++) {
                    if (nonCompactColumns.get(r)) {
                        compactCandidates.unset(r);
                    }
                }
            }
            for (int r = 0, m = aggExprs.size(); r < m; r++) {
                if (compactCandidates.get(r)) {
                    if (compactRoots == null) {
                        compactRoots = new BitSet(m);
                    }
                    compactRoots.set(r);
                }
            }
        }

        if (aggExprs.size() > 0) {
            final NativeExpression program = scope.planProgram(planData, aggExprs, aggTypes, compactRoots, condSchema);
            if (!program.isSelfContained()) {
                return null;
            }
            final IntList cols = new IntList(condColCount + aggExprs.size());
            for (int c = 0; c < condColCount; c++) {
                cols.add(c);
            }
            for (int c = 0, m = aggExprs.size(); c < m; c++) {
                cols.add(~c);
            }
            stages.add(FusedHorizonGroups.StageSpec.project(nextStateSlot++, condSchema, aggExprs, aggTypes, compactRoots, cols));
        }

        return new StageBuilder(
                stages,
                nextStateSlot,
                guardExprs.size(),
                aggTypes,
                keyColumns,
                calls,
                families,
                argumentCounts,
                argumentColumns,
                conditionColumns,
                costlyColumns
        );
    }

    private static int addInputColumn(
            OutputSchema schema,
            int baseCount,
            BoundExpression expr,
            int targetType,
            ObjList<BoundExpression> computed,
            IntList computedTypes
    ) {
        if (expr instanceof ColumnExpression col) {
            final int idx = schema.getColumnIndexById(col.getColumnId());
            if (idx >= 0 && schema.getColumnType(idx) == targetType) {
                return idx;
            }
        }
        if (!isSafeComputedSymbol(expr, targetType)) {
            return -1;
        }
        final int idx = baseCount + computed.size();
        computed.add(expr);
        computedTypes.add(targetType);
        return idx;
    }

    private static int nextSyntheticId(OutputSchema schema) {
        int max = 0;
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            max = Math.max(max, schema.getColumnId(i));
        }
        return max + 1;
    }

    /**
     * Holds pre-validated post-horizon stages and completes real metadata and symbol provenance once
     * master and slave schemas are resolved.
     */
    private static final class StageBuilder {
        private final IntList aggTypes;
        private final IntList argumentColumns;
        private final IntList argumentCounts;
        private final ObjList<FunctionExpression> calls;
        private final IntList conditionColumns;
        private final IntHashSet costlyColumns;
        private final ObjList<AggregateLowering.Family> families;
        private final int guardCount;
        private final IntList keyColumns;
        private final ObjList<FusedHorizonGroups.StageSpec> stages;
        private final int stateCount;

        private StageBuilder(
                ObjList<FusedHorizonGroups.StageSpec> stages,
                int stateCount,
                int guardCount,
                IntList aggTypes,
                IntList keyColumns,
                ObjList<FunctionExpression> calls,
                ObjList<AggregateLowering.Family> families,
                IntList argumentCounts,
                IntList argumentColumns,
                IntList conditionColumns,
                IntHashSet costlyColumns
        ) {
            this.stages = stages;
            this.stateCount = stateCount;
            this.guardCount = guardCount;
            this.aggTypes = aggTypes;
            this.keyColumns = keyColumns;
            this.calls = calls;
            this.families = families;
            this.argumentCounts = argumentCounts;
            this.argumentColumns = argumentColumns;
            this.conditionColumns = conditionColumns;
            this.costlyColumns = costlyColumns;
        }

        private FusedHorizonGroups.FusedHorizonSpec finish(
                int sinkMode,
                int masterOutputCols,
                int offsetCount,
                RecordMetadata horizonMeta,
                IntList slaveColumnCounts,
                AggregatePlan aggregate,
                boolean isMorselOrdered,
                boolean readsTokens
        ) {
            // Replay column metadata and symbol provenance through all Project stages.
            RecordMetadata curMeta = horizonMeta;
            IntList symKind = new IntList(horizonMeta.getColumnCount());
            IntList symA = new IntList(horizonMeta.getColumnCount());
            IntList symB = new IntList(horizonMeta.getColumnCount());
            for (int c = 0; c < masterOutputCols; c++) {
                symKind.add(ColumnType.isSymbol(horizonMeta.getColumnType(c))
                        ? FusedHorizonGroups.SYMBOL_ORIGIN_MASTER : FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                symA.add(c);
                symB.add(0);
            }
            for (int i = 0; i < HorizonJoinPlan.HORIZON_COLUMN_COUNT; i++) {
                symKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                symA.add(0);
                symB.add(0);
            }
            int colCursor = masterOutputCols + HorizonJoinPlan.HORIZON_COLUMN_COUNT;
            for (int s = 0, ns = slaveColumnCounts.size(); s < ns; s++) {
                final int count = slaveColumnCounts.getQuick(s);
                for (int k = 0; k < count; k++) {
                    symKind.add(ColumnType.isSymbol(horizonMeta.getColumnType(colCursor))
                            ? FusedHorizonGroups.SYMBOL_ORIGIN_SLAVE : FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                    symA.add(s);
                    symB.add(k);
                    colCursor++;
                }
            }

            final int aggStageCount = (guardCount > 0 ? 1 : 0) + (aggTypes.size() > 0 ? 1 : 0);
            final int preAggStages = stages.size() - aggStageCount;
            for (int i = 0; i < preAggStages; i++) {
                final FusedHorizonGroups.StageSpec stage = stages.getQuick(i);
                if (stage.kind != NativeTimeJoins.HORIZON_AGG_STAGE_PROJECT) {
                    continue;
                }
                final IntList cols = stage.columns;
                final GenericRecordMetadata nextMeta = new GenericRecordMetadata();
                final IntList nextKind = new IntList(cols.size());
                final IntList nextA = new IntList(cols.size());
                final IntList nextB = new IntList(cols.size());
                for (int c = 0, m = cols.size(); c < m; c++) {
                    final int src = cols.getQuick(c);
                    if (src >= 0) {
                        nextMeta.add(TableColumnMetadata.copyOf(curMeta, src, PlanRules.uniqueName(nextMeta, curMeta.getColumnName(src))));
                        nextKind.add(symKind.getQuick(src));
                        nextA.add(symA.getQuick(src));
                        nextB.add(symB.getQuick(src));
                    } else {
                        final int root = ~src;
                        final int ty = stage.types.getQuick(root);
                        nextMeta.add(new TableColumnMetadata(PlanRules.uniqueName(nextMeta, "expr_" + c), ty, IndexType.NONE, 0, false, null));
                        if (ColumnType.isSymbol(ty)) {
                            nextKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_COMPUTED);
                            nextA.add(stage.stateSlot);
                            nextB.add(root);
                        } else {
                            nextKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                            nextA.add(0);
                            nextB.add(0);
                        }
                    }
                }
                curMeta = nextMeta;
                symKind = nextKind;
                symA = nextA;
                symB = nextB;
            }

            // Append guard columns and aggregate input columns to build rowsMetadata.
            final RecordMetadata preAggInputMeta = curMeta;
            final GenericRecordMetadata rowsMeta = GenericRecordMetadata.copyOfNew(curMeta);
            final int guardStageSlot = guardCount > 0 ? stages.getQuick(preAggStages).stateSlot : -1;
            for (int i = 0; i < guardCount; i++) {
                rowsMeta.add(new TableColumnMetadata(PlanRules.uniqueName(rowsMeta, "filter_" + i), ColumnType.BOOLEAN));
                symKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                symA.add(guardStageSlot);
                symB.add(i);
            }
            final int aggStageSlot = aggTypes.size() > 0 ? stages.getLast().stateSlot : -1;
            for (int i = 0, m = aggTypes.size(); i < m; i++) {
                final int ty = aggTypes.getQuick(i);
                rowsMeta.add(new TableColumnMetadata(PlanRules.uniqueName(rowsMeta, "arg_" + i), ty, IndexType.NONE, 0, false, null));
                if (ColumnType.isSymbol(ty)) {
                    symKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_COMPUTED);
                    symA.add(aggStageSlot);
                    symB.add(i);
                } else {
                    symKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                    symA.add(0);
                    symB.add(0);
                }
            }

            // Build AggregatePlan output metadata and per-output-column symbol origin.
            final OutputSchema aggOut = aggregate.getOutput();
            final GenericRecordMetadata outputMeta = new GenericRecordMetadata();
            final IntList outSymKind = new IntList(aggOut.getColumnCount());
            final IntList outSymA = new IntList(aggOut.getColumnCount());
            final IntList outSymB = new IntList(aggOut.getColumnCount());
            final int keyCount = keyColumns.size();
            for (int i = 0; i < keyCount; i++) {
                final int col = keyColumns.getQuick(i);
                final int type = aggOut.getColumnType(i);
                final String name = PlanRules.uniqueName(outputMeta, aggOut.getColumnName(i));
                if (col < preAggInputMeta.getColumnCount()) {
                    outputMeta.add(TableColumnMetadata.copyOf(preAggInputMeta, col, name));
                } else {
                    outputMeta.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, aggOut.isSymbolTableStatic(i),
                            PlanMetadata.computedFields(type, aggOut, i)));
                }
                if (ColumnType.isSymbol(type)) {
                    outSymKind.add(symKind.getQuick(col));
                    outSymA.add(symA.getQuick(col));
                    outSymB.add(symB.getQuick(col));
                } else {
                    outSymKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                    outSymA.add(0);
                    outSymB.add(0);
                }
            }

            final IntList modeIsComputedSymbol = new IntList(calls.size());
            int argCursor = 0;
            for (int i = 0, n = calls.size(); i < n; i++) {
                final int argCount = argumentCounts.getQuick(i);
                final int firstArgCol = argCount > 0 ? argumentColumns.getQuick(argCursor) : -1;
                argCursor += argCount;
                final int outType = aggOut.getColumnType(keyCount + i);
                final String name = PlanRules.uniqueName(outputMeta, aggOut.getColumnName(keyCount + i));
                final boolean isStaticSym = ColumnType.isSymbol(outType)
                        && firstArgCol >= 0
                        && firstArgCol < preAggInputMeta.getColumnCount()
                        && preAggInputMeta.isSymbolTableStatic(firstArgCol);
                outputMeta.add(new TableColumnMetadata(name, outType, IndexType.NONE, 0, isStaticSym, null));
                if (ColumnType.isSymbol(outType) && firstArgCol >= 0) {
                    outSymKind.add(symKind.getQuick(firstArgCol));
                    outSymA.add(symA.getQuick(firstArgCol));
                    outSymB.add(symB.getQuick(firstArgCol));
                } else {
                    outSymKind.add(FusedHorizonGroups.SYMBOL_ORIGIN_NONE);
                    outSymA.add(0);
                    outSymB.add(0);
                }
                final boolean isSymbolMode = families.getQuick(i) == AggregateLowering.Family.MODE
                        && argCount == 1
                        && firstArgCol >= 0
                        && ColumnType.isSymbol(rowsMeta.getColumnType(firstArgCol));
                final int modeComputed = isSymbolMode
                        && !(firstArgCol < preAggInputMeta.getColumnCount() && preAggInputMeta.isSymbolTableStatic(firstArgCol))
                        ? 1 : 0;
                modeIsComputedSymbol.add(modeComputed);
            }
            outputMeta.setTimestampIndex(PhysicalProperties.timestampIndex(aggregate));

            return new FusedHorizonGroups.FusedHorizonSpec(
                    sinkMode,
                    masterOutputCols,
                    offsetCount,
                    outputMeta,
                    rowsMeta,
                    preAggInputMeta,
                    aggregate.getChild().getOutput(),
                    aggregate.getChild(),
                    calls,
                    families,
                    argumentCounts,
                    argumentColumns,
                    conditionColumns,
                    keyColumns,
                    modeIsComputedSymbol,
                    outSymKind,
                    outSymA,
                    outSymB,
                    stages,
                    stateCount,
                    isMorselOrdered,
                    readsTokens,
                    costlyColumns
            );
        }
    }
}
