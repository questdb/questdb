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
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.join.PhysicalAdaptiveAsofSource;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.join.JoinStepRules.StepAlgorithm;
import io.questdb.griffin.batch.join.JoinStepRules.StepChoice;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

import static io.questdb.griffin.batch.plan.PlanRules.runsInDrivers;

/**
 * Plans the steps of a join for {@link BatchPlanGenerator}: each step runs as {@link JoinStepRules#choose} decides, in
 * the drivers of the rows it reads, see {@link DriverJoinPlanner}, or as a serial stage of a time series join, which this
 * planner builds.
 */
final class BatchJoinPlanner {
    private final AdaptiveGuardVisitor adaptiveGuardVisitor = new AdaptiveGuardVisitor();
    private final DriverJoinPlanner driverJoins;
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    BatchJoinPlanner(BatchPlanGenerator generator) {
        this.driverJoins = new DriverJoinPlanner(generator);
        this.generator = generator;
        this.state = generator.state;
    }

    private static boolean benefitsFromFanOut(ProjectPlan project) {
        boolean expensive = false;
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0; i < expressions.size(); i++) {
            final BoundExpression expression = expressions.getQuick(i);
            if (expression instanceof FunctionExpression call && (call.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) == 0) {
                expensive |= ColumnType.isVarSize(call.getDataType());
                for (int j = 0; j < call.getArgumentCount(); j++) {
                    final BoundExpression argument = call.argumentAt(j);
                    expensive |= argument instanceof FunctionExpression || ColumnType.isVarSize(argument.getDataType());
                }
            }
        }
        return expensive;
    }

    /**
     * {@code rows}, those of the steps before one that joins by time on one driver, in their order, whatever the consumer
     * of the join requires. Takes {@code rows}, on success or failure.
     */
    private static Subplan inOrder(PlanRows rows) {
        return rows instanceof DriverRows driven ? driven.serial(BatchDelivery.ordered("Join")) : rows.serial();
    }

    /**
     * Whether the plan above the join, at {@code top} of a chain down to {@code base}, is a global {@code count()} of its
     * rows, which the probes of a last step without a filter count.
     */
    private boolean isCounted(JoinPlan join, int base, int top) {
        final JoinInput last = join.getOrderedInputs().getLast();
        return top >= base && state.chain.getQuick(top) instanceof AggregatePlan plan && LogicalPlans.isCount(plan) && last.getJoinedRowFilter() == null
                && !last.getJoinType().isFiltering();
    }

    /**
     * Whether drivers can run the projections directly above the join, from {@code top} down to {@code base}, and one of
     * them computes enough to spread the batches of a serial stage over drivers.
     */
    private boolean benefitsFromDrivers(int base, int top) {
        for (int i = top; i >= base && state.chain.getQuick(i) instanceof ProjectPlan project && runsInDrivers(project); i--) {
            if (benefitsFromFanOut(project)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The rows of the first input of the join, by which the steps before the first relational step drive, for a step that
     * runs as {@code choice} says.
     */
    private DriverRows drivingRows(LogicalPlan input, StepChoice choice) throws SqlException {
        LogicalPlan driving = input;
        if (choice.algorithm() == StepAlgorithm.FRAME_LOOKUP) {
            driving = PlanRules.joinInput(input);
            if (generator.sharedResults.isSharedUpTo(input, driving)) {
                driving = input;
            }
        }
        return DriverRows.of(generator, generator.drivingRows(driving, choice.stage().workers() > 1), driving, choice.stage().workers());
    }

    /**
     * Whether {@code join} or any stage in {@code state.chain[base..top]} contains a shared CTE producer/read,
     * a live-view scan, a table-writer result, a subquery, or a WAL-waiting expression, any of which cannot be
     * lowered twice into independent adaptive fallback branches.
     */
    private boolean isChainDisqualifiedForAdaptive(JoinPlan join, int base, int top) {
        if (generator.isTableWriterResult || isDisqualifiedForAdaptive(join)) {
            return true;
        }
        for (int i = base; i <= top; i++) {
            final LogicalPlan stage = state.chain.getQuick(i);
            if (isNodeDisqualifiedForAdaptive(stage)) {
                return true;
            }
        }
        return false;
    }

    private boolean isDisqualifiedForAdaptive(LogicalPlan node) {
        if (isNodeDisqualifiedForAdaptive(node)) {
            return true;
        }
        for (int i = 0, n = node.inputCount(); i < n; i++) {
            final LogicalPlan input = node.inputAt(i);
            if (input != null && isDisqualifiedForAdaptive(input)) {
                return true;
            }
        }
        return false;
    }

    private boolean isNodeDisqualifiedForAdaptive(LogicalPlan node) {
        if (generator.sharedResults.isShared(node)
                || (state.runtimeFilters != null && (state.runtimeFilters.hasTargets(node)
                        || node instanceof JoinPlan jp && state.runtimeFilters.hasProducedFilters(jp)))
                || node instanceof ScanPlan scan && scan.getTableToken() != null && scan.getTableToken().isLiveView()) {
            return true;
        }
        adaptiveGuardVisitor.reset();
        node.visitReads(adaptiveGuardVisitor);
        return adaptiveGuardVisitor.isDisqualified();
    }

    /**
     * Generates the steps of a join in plan order, each over the rows of the steps before it, and the chain above the
     * last step. Each step takes an algorithm from the properties of its inputs, once, see {@link JoinStepRules#choose}:
     * a step that runs in drivers joins the stages of the drivers of the rows it drives by, and a time series step that runs
     * on one driver takes the rows of the steps before it through a gather.
     */
    PlanRows joinRows(JoinPlan join, int base) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final int n = steps.size();
        final int drivers = state.parallelism().getDrivers();
        final BoundExpression drivenFilter = JoinStepRules.drivenFilter(steps, state.observedDrivingPlans);
        final String chainReason = JoinStepRules.chainReason(state.parallelism(),
                drivenFilter != null && generator.segments.isConsumerDemanded(drivenFilter, state.demandBase, state.chain.size()));
        final int top = state.chain.size() - 1;
        final boolean isCounted = isCounted(join, base, top);
        final BuildRowNumbers numbers = BuildRowNumbers.of(
                join,
                state.chain,
                base,
                top,
                generator.expressionRewriter,
                state.observedDrivingPlans,
                state.runtimeFilters != null ? state.runtimeFilters.getCatalog() : null
        );
        PlanRows joined = null;
        boolean hasMemoryFallback = false;
        boolean isAdaptiveSingleStreamRight = false;
        final BatchDelivery joinDelivery = generator.deliveries.of(join);
        final boolean isLimited = joinDelivery.isLimited();
        final boolean isBrief = joinDelivery.isBrief();
        try {
            for (int position = 1; position < n; position++) {
                final StepChoice choice = JoinStepRules.choose(steps, position, state.parallelism(), chainReason,
                        generator.timeSteps.algorithm(join, position, chainReason != null, joinDelivery),
                        isLimited, isBrief, state.observedDrivingPlans);
                final PlanRows previous = joined;
                joined = null;
                // each step takes the rows of the steps before it, on success or failure
                joined = switch (choice.algorithm()) {
                    case RELATIONAL ->
                            driverJoins.joinRelational(previous, join, position, choice, isCounted && position == n - 1, numbers);
                    case SERIAL ->
                            generator.timeSteps.sweep(join, position, previous != null ? inOrder(previous) : generator.subplan(steps.getQuick(0).getInput()), choice.stage());
                    case TIME_RANGES -> driverJoins.splice(previous, join, position, choice);
                    case FRAME_LOOKUP, ORDERED_BUILD, UNNEST -> {
                        final DriverRows rows = previous != null ? DriverRows.of(generator, previous, join, choice.stage().workers())
                                : drivingRows(steps.getQuick(0).getInput(), choice);
                        try {
                            final boolean isSingleStreamRight = n == 2
                                    && TimeStepPlanner.isSingleStreamOrderedRight(steps.getQuick(1).getInput());
                            if (n == 2 && choice.algorithm() == StepAlgorithm.ORDERED_BUILD
                                    && choice.stage().workers() > 1 && drivers > 1 && chainReason == null
                                    && numbers == null && PhysicalProperties.isInTimeOrder(join, 1)
                                    && (isSingleStreamRight || !generator.timeSteps.hasUpperBound(rows, join, 1))
                                    && !isChainDisqualifiedForAdaptive(join, base, top)) {
                                hasMemoryFallback = true;
                                isAdaptiveSingleStreamRight = isSingleStreamRight;
                            }
                        } catch (Throwable th) {
                            Misc.free(rows, th);
                            throw th;
                        }
                        yield driverJoins.join(rows, join, position, choice);
                    }
                };
            }
            if (numbers != null) {
                numbers.addTo(state.rowNumbers);
            }
            if (hasMemoryFallback && joined instanceof DriverRows rows) {
                joined = null;
                return adaptiveOrderedBuild(join, rows, base, top, isAdaptiveSingleStreamRight);
            }
            if (joined instanceof DriverRows rows) {
                joined = null;
                try {
                    generator.attachLevel4RuntimeFilters(rows, join);
                } catch (Throwable th) {
                    Misc.free(rows, th);
                    throw th;
                }
                return generator.driven(rows, base, top);
            }
            final PlanRows remaining = joined;
            joined = null;
            Subplan serial = remaining != null ? remaining.serial() : generator.subplan(steps.getQuick(0).getInput());
            serial = generator.attachLevel4RuntimeFilters(serial, join);
            final boolean isParallelProj;
            try {
                isParallelProj = !serial.pipeline().hasDeferredProjection() && drivers > 1 && chainReason == null && benefitsFromDrivers(base, top);
            } catch (Throwable th) {
                Misc.free(serial, th);
                throw th;
            }
            if (isParallelProj) {
                return generator.segments.parallelProjection(serial, join, base, top, drivers);
            }
            return generator.pipeline(serial.pipeline(), serial.metadata(), base, top, null, new ObjList<>());
        } catch (Throwable th) {
            Misc.free(joined, th);
            throw th;
        }
    }

    /**
     * Wraps a parallel in-order {@code ORDERED_BUILD} ASOF/LT join with an open-time tight-memory streaming
     * {@code BatchAsofSweep} fallback so queries over fanned-out or unbounded left subqueries stay parallel
     * under normal memory budgets while streaming cleanly in O(distinct keys) memory under tight limits.
     */
    private Subplan adaptiveOrderedBuild(JoinPlan join, DriverRows rows, int base, int top, boolean isSingleStreamOrderedRight) throws SqlException {
        DriverRows ownedRows = rows;
        Subplan primarySerial = null;
        Subplan swept = null;
        Subplan fallbackSerial = null;
        PhysicalAdaptiveAsofSource adaptiveSource = null;
        try {
            final ObjList<LogicalPlan> savedChain = top >= base ? new ObjList<>(top - base + 1) : null;
            final ObjList<FilterPlan> savedSerialFilters = top >= base ? new ObjList<>(top - base + 1) : null;
            if (savedChain != null) {
                for (int i = base; i <= top; i++) {
                    final LogicalPlan stage = state.chain.getQuick(i);
                    savedChain.add(stage);
                    savedSerialFilters.add(state.serialFilters.get(stage));
                }
            }
            generator.attachLevel4RuntimeFilters(ownedRows, join);
            final DriverRows takenRows = ownedRows;
            ownedRows = null;
            primarySerial = generator.driven(takenRows, base, top).serial();
            if (primarySerial.pipeline().hasDeferredProjection()) {
                final Subplan result = primarySerial;
                primarySerial = null;
                return result;
            }
            if (savedChain != null) {
                for (int i = base; i <= top; i++) {
                    final LogicalPlan stage = savedChain.getQuick(i - base);
                    state.chain.setQuick(i, stage);
                    final FilterPlan prev = savedSerialFilters.getQuick(i - base);
                    if (prev != null) {
                        state.serialFilters.put(stage, prev);
                    } else {
                        state.serialFilters.remove(stage);
                    }
                }
            }
            final int adaptiveIndexMark = state.adaptiveIndexes.size();
            final ReadPathPolicy savedReadPaths = generator.readPaths;
            final ReadPathPolicy fallbackReadPaths = new ReadPathPolicy(
                    generator.configuration,
                    state.context().isPageFrameRead(),
                    state.context().isPartitionFormatChangeTolerated(),
                    generator.planHints
            );
            generator.readPaths = fallbackReadPaths;
            try {
                final Subplan sweepMaster = generator.subplan(join.getOrderedInputs().getQuick(0).getInput());
                swept = generator.timeSteps.sweep(join, 1, sweepMaster, StageChoice.SERIAL);
                swept = generator.attachLevel4RuntimeFilters(swept, join);
                final Subplan takenSwept = swept;
                swept = null;
                fallbackSerial = generator.pipelineSerial(takenSwept.pipeline(), takenSwept.metadata(), base, top);
            } finally {
                generator.readPaths = savedReadPaths;
                // PhysicalAdaptiveAsofSource.explain() only describes primary, never fallback, so fallback scan handles
                // must not remain in state.adaptiveIndexes (and would dangle if fallbackSerial is discarded).
                if (state.adaptiveIndexes.size() > adaptiveIndexMark) {
                    state.adaptiveIndexes.set(adaptiveIndexMark, state.adaptiveIndexes.size(), null);
                    state.adaptiveIndexes.setPos(adaptiveIndexMark);
                }
            }
            if (fallbackSerial.pipeline().hasDeferredProjection()) {
                Misc.free(fallbackSerial);
                fallbackSerial = null;
                final Subplan result = primarySerial;
                primarySerial = null;
                return result;
            }
            fallbackReadPaths.finalizeOutcomes();
            final long estimatedRightRowBytes = TimeStepPlanner.estimateBuildRowBytes(join.getOrderedInputs().getQuick(1).getInput().getOutput());
            adaptiveSource = new PhysicalAdaptiveAsofSource(
                    primarySerial.pipeline(),
                    fallbackSerial.pipeline(),
                    estimatedRightRowBytes,
                    isSingleStreamOrderedRight
            );
            final RecordMetadata metadata = primarySerial.metadata();
            primarySerial = null;
            fallbackSerial = null;
            final Subplan adaptive = new Subplan(PhysicalPipeline.of(adaptiveSource, new ObjList<>()), metadata);
            adaptiveSource = null;
            return adaptive;
        } catch (Throwable th) {
            Misc.free(adaptiveSource, th);
            Misc.free(fallbackSerial, th);
            Misc.free(swept, th);
            Misc.free(primarySerial, th);
            Misc.free(ownedRows, th);
            throw th;
        }
    }

    private static final class AdaptiveGuardVisitor implements PlanExpressionVisitor {
        private boolean isDisqualified;

        boolean isDisqualified() {
            return isDisqualified;
        }

        void reset() {
            isDisqualified = false;
        }

        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            if (!isDisqualified && (PlanRules.readsSubquery(expression) || BatchOpen.canSuspend(expression, null))) {
                isDisqualified = true;
            }
            return expression;
        }
    }
}
