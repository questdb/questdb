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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.expr.NativeExecutionLowering;
import io.questdb.griffin.batch.plan.Parallelism;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.griffin.batch.plan.StageChoice;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.PlanRules.isEmpty;
import static io.questdb.griffin.batch.plan.PlanRules.isGate;
import static io.questdb.griffin.batch.plan.PlanRules.isSerial;

/**
 * The rules that decide how each step of a join runs, which the join planner and the requirement pass read: the
 * algorithm of each step and why a step runs on one driver, see {@link #choose}, and the input each relational step
 * builds, see {@link #buildSide}. Static and pure: they read the logical plan and the facts the caller passes.
 */
public final class JoinStepRules {
    private JoinStepRules() {
    }

    /**
     * Whether an execution may tell how many rows {@code plan} has before it reads any, see
     * {@link BatchSource#reportedSize()}: those of a source that no filter, aggregate or relational join selects from.
     * With {@code isBound}, whether it may tell how many there are at most, see {@link BatchSource#rowBound()}, which a
     * filter or an aggregate only makes fewer.
     */
    public static boolean canReportRows(LogicalPlan plan, boolean isBound) {
        LogicalPlan node = plan;
        while (true) {
            switch (node) {
                case ProjectPlan _, SortPlan _, WindowPlan _, LimitPlan _ -> node = node.inputAt(0);
                // the scan holds what its intervals and keys leave of the predicate
                case FilterPlan filter when isBound || PlanRules.predicateScan(filter) != null ->
                        node = filter.getChild();
                case AggregatePlan aggregate when isBound -> {
                    if (aggregate.isSingleGroup()) {
                        return true;
                    }
                    node = aggregate.getChild();
                }
                case JoinPlan join -> {
                    final ObjList<JoinInput> steps = join.getOrderedInputs();
                    for (int i = 1, n = steps.size(); i < n; i++) {
                        final JoinInput step = steps.getQuick(i);
                        final JoinKind kind = step.getJoinType();
                        if (!kind.isTemporal()
                                || !isBound && (kind == JoinKind.SPLICE || step.getJoinedRowFilter() != null)) {
                            return false;
                        }
                        if (isBound && kind == JoinKind.SPLICE && !canReportRows(step.getInput(), true)) {
                            return false;
                        }
                    }
                    node = steps.getQuick(0).getInput();
                }
                case ScanPlan scan -> {
                    return isBound || scan.getResidual() == null
                            && !PlanRules.isIndexRead(scan.getAccessPath())
                            && scan.getAccessPath() != ScanPlan.AccessPath.POSTING_DISTINCT;
                }
                case FunctionSourcePlan _ -> {
                    return true;
                }
                case GuardedReadPlan guarded -> {
                    return canReportRows(guarded.getFiltered(), isBound) || canReportRows(guarded.getOpen(), isBound);
                }
                case SetOperationPlan setOp -> {
                    return canReportRows(setOp.getLeft(), isBound) && canReportRows(setOp.getRight(), isBound);
                }
                case WindowJoinPlan window -> node = window.getMaster();
                default -> {
                    return false;
                }
            }
        }
    }

    /**
     * Why relational step {@code index} runs on one driver, or null when it can run in several: it reads no row of the
     * input that its rows come from, or its ON residual cannot run in parallel. A RIGHT or FULL step and the OUTER CROSS
     * step that reads its marks run in the same drivers, as the first reads no master row while the second has none.
     */
    private static @Nullable String relationalReason(ObjList<JoinInput> steps, int index, boolean isLimited, ObjIntHashMap<LogicalPlan> observedCache) {
        final String reason = stepReason(steps.getQuick(index));
        if (reason != null) {
            return reason;
        }
        final String paired = steps.getQuick(index).getJoinType() == JoinKind.OUTER_CROSS
                ? pairReason(steps, index - 1, index)
                : isGated(steps, index) ? pairReason(steps, index, index + 1) : null;
        if (paired != null) {
            return paired;
        }
        return isLimited && hasObservedDrivingStep(steps, index, observedCache) ? "passes its consumer's demand to an earlier step that cannot run in parallel" : null;
    }

    /**
     * Why the RIGHT or FULL step {@code outer} and the OUTER CROSS step {@code cross} after it run on one driver, or null.
     */
    private static @Nullable String pairReason(ObjList<JoinInput> steps, int outer, int cross) {
        return stepReason(steps.getQuick(outer)) != null || !isParallelFilter(steps.getQuick(outer)) || stepReason(steps.getQuick(cross)) != null
                ? "shares the rows of a step that runs on one" : null;
    }

    private static @Nullable String stepReason(JoinInput step) {
        if (LogicalPlans.isMasterEmptied(step)) {
            return "reads no row of the input it NULL-extends";
        }
        return canProbeInParallel(stepFilter(step)) ? null : "evaluates an ON condition that cannot run in parallel";
    }

    private static boolean canProbeInParallel(@Nullable BoundExpression predicate) {
        return predicate == null || !isSerial(predicate) && !SqlExecutionRequirements.isObserved(predicate);
    }

    public static boolean isReplayableExpression(@Nullable BoundExpression expression) {
        return expression == null || canProbeInParallel(expression)
                && (expression.getFunctionFlags() & BoundExpression.NON_DETERMINISTIC) == 0
                && !NativeExecutionLowering.callsNonReadAheadServer(expression);
    }

    /**
     * Why UNNEST step {@code index} runs on one driver, or null when each driver can expand the rows it reads: the step
     * expands rows of its input, whose symbol tables each driver can take its own of, by expressions that run in
     * parallel.
     */
    private static @Nullable String unnestReason(ObjList<JoinInput> steps, int index, boolean isLimited, ObjIntHashMap<LogicalPlan> observedCache) {
        final UnnestSpec spec = steps.getQuick(index).getUnnest();
        if (spec.isStandalone()) {
            return "expands values of no input row";
        }
        final ObjList<BoundExpression> expressions = spec.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            if (isSerial(expression) || SqlExecutionRequirements.isObserved(expression)) {
                return "evaluates an expression that cannot run in parallel";
            }
        }
        return isLimited && hasObservedDrivingStep(steps, index, observedCache) ? "passes its consumer's demand to an earlier step that cannot run in parallel" : null;
    }

    private static boolean hasObservedStep(JoinInput step) {
        final BoundExpression stepFilter = stepFilter(step);
        final BoundExpression joinedFilter = step.getJoinedRowFilter();
        if (stepFilter != null && SqlExecutionRequirements.isObserved(stepFilter)
                || joinedFilter != null && SqlExecutionRequirements.isObserved(joinedFilter)) {
            return true;
        }
        final UnnestSpec unnest = step.getUnnest();
        if (unnest != null) {
            final ObjList<BoundExpression> expressions = unnest.getExpressions();
            for (int j = 0, n = expressions.size(); j < n; j++) {
                if (SqlExecutionRequirements.isObserved(expressions.getQuick(j))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether {@code plan} evaluates an observed projection, filter, scan residual, UNNEST, or driving join step on its
     * streaming path, so fanning its rows out into parallel drivers would evaluate rows ahead of the consumer's demand.
     * Memoized in {@code observedCache} so repeated checks across deep alternating joins and unions stay O(V + E).
     */
    public static boolean hasObservedDrivingPlan(LogicalPlan plan, ObjIntHashMap<LogicalPlan> observedCache) {
        final int cached = observedCache.get(plan);
        if (cached >= 0) {
            return cached != 0;
        }
        final boolean result = computeObservedDrivingPlan(plan, observedCache);
        observedCache.put(plan, result ? 1 : 0);
        return result;
    }

    private static boolean computeObservedDrivingPlan(LogicalPlan plan, ObjIntHashMap<LogicalPlan> observedCache) {
        return switch (plan) {
            case ProjectPlan project -> {
                final ObjList<BoundExpression> expressions = project.getExpressions();
                for (int i = 0, n = expressions.size(); i < n; i++) {
                    if (SqlExecutionRequirements.isObserved(expressions.getQuick(i))) {
                        yield true;
                    }
                }
                yield hasObservedDrivingPlan(project.getChild(), observedCache);
            }
            case FilterPlan filter -> SqlExecutionRequirements.isObserved(filter.getPredicate())
                    || hasObservedDrivingPlan(filter.getChild(), observedCache);
            case ScanPlan scan -> scan.getResidual() != null && SqlExecutionRequirements.isObserved(scan.getResidual());
            case ReadPlan read -> hasObservedDrivingPlan(read.getTarget(), observedCache);
            case JoinPlan join -> {
                final ObjList<JoinInput> inner = join.getOrderedInputs();
                if (inner.size() < 2) {
                    yield inner.size() == 1 && hasObservedDrivingPlan(inner.getQuick(0).getInput(), observedCache);
                }
                final int last = inner.size() - 1;
                yield hasObservedStep(inner.getQuick(last)) || hasObservedDrivingStep(inner, last, observedCache);
            }
            case LimitPlan limit -> hasObservedDrivingPlan(limit.getChild(), observedCache);
            case SortPlan sort when !sort.requiresSort() -> hasObservedDrivingPlan(sort.getChild(), observedCache);
            case DistinctPlan distinct -> hasObservedDrivingPlan(distinct.getChild(), observedCache);
            case FillPlan fill -> hasObservedDrivingPlan(fill.getChild(), observedCache);
            case SampleByPlan sample -> hasObservedDrivingPlan(sample.getChild(), observedCache);
            case SetOperationPlan setOp when setOp.getOperation() == SetOperationKind.UNION_ALL ->
                    hasObservedDrivingPlan(setOp.getLeft(), observedCache) || hasObservedDrivingPlan(setOp.getRight(), observedCache);
            case GuardedReadPlan guarded ->
                    hasObservedDrivingPlan(guarded.getFiltered(), observedCache) || hasObservedDrivingPlan(guarded.getOpen(), observedCache);
            default -> false;
        };
    }

    /**
     * Whether an earlier step or driving child plan of step {@code position} evaluates an observed ON residual,
     * post-join filter, UNNEST expression, filter, or projection, so fanning out its rows into parallel drivers
     * would evaluate rows ahead of the consumer's demand.
     */
    public static boolean hasObservedDrivingStep(ObjList<JoinInput> steps, int position, ObjIntHashMap<LogicalPlan> observedCache) {
        for (int i = position; i >= 2; i--) {
            if (isRightDriven(steps, i, observedCache)) {
                return hasObservedDrivingPlan(steps.getQuick(i).getInput(), observedCache);
            }
            if (hasObservedStep(steps.getQuick(i - 1))) {
                return true;
            }
        }
        if (position >= 1) {
            final int driving = isRightDriven(steps, 1, observedCache) ? 1 : 0;
            return hasObservedDrivingPlan(steps.getQuick(driving).getInput(), observedCache);
        }
        return false;
    }

    public static boolean isAscendingProbeScan(ScanPlan scan) {
        return scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && !isEmpty(scan)
                && (scan.getResidual() == null || !isGate(scan.getResidualAlgorithm()) && canProbeInParallel(scan.getResidual()))
                && !scan.isUpdate() && !scan.getTableToken().isLiveView() && scan.getScanDirection() != SortDirection.DESCENDING;
    }

    public static ScanPlan scanUnderFilter(LogicalPlan plan) {
        return plan instanceof ScanPlan scan ? scan : plan instanceof FilterPlan filter ? PlanRules.predicateScan(filter) : null;
    }

    /**
     * The input that relational step {@code index} builds, whose rows its probes keep nothing of the order of: the plan's
     * choice, which follows a hint, or the slave where the plan has none; without a hint, the master of a RIGHT step without
     * keys, whose rows follow the slave's order. A step the plan leaves to the input that reports fewer rows as the
     * execution opens, see {@link BuildSide#SMALLER}, falls back to the slave when the master reports none (as behind a
     * filter, GROUP BY, or earlier step), when the slave is an unordered or aggregated source rather than an ordered scan
     * or row-reporting input, or when its residual waits, which only the driver of the step's consumer evaluates; when the
     * master reports its count and the slave is a filtered ordered scan, {@link JoinSides} builds the master if it is small.
     * A step that marks its rows for a later one builds its slave, whose unmatched rows are those without a master row.
     */
    public static BuildSide buildSide(ObjList<JoinInput> steps, int index, ObjIntHashMap<LogicalPlan> observedCache) {
        final JoinInput step = steps.getQuick(index);
        if (isMarked(steps, index)) {
            return BuildSide.SLAVE;
        }
        if (step.getJoinType() == JoinKind.RIGHT_OUTER && step.getHintedBuildSide() == null && !step.isKeyed()) {
            return BuildSide.MASTER;
        }
        if (step.getBuildSide() == BuildSide.SMALLER) {
            final LogicalPlan master = steps.getQuick(0).getInput();
            final LogicalPlan slave = step.getInput();
            // only the first step reads its master from an input, which reports its rows; JoinSides handles
            // the master knowing its count when the slave is a filtered scan, while an unordered GROUP BY slave
            // or a filtered master against an unfiltered slave builds the slave directly in the plan and lets
            // open-time rederivation choose when eligible
            return index == 1
                    && canReportRows(master, false)
                    && (canReportRows(slave, false) || isOrderedBoundSource(slave))
                    && canProbeInParallel(stepFilter(step))
                    && !hasObservedDrivingPlan(master, observedCache)
                    && !hasObservedDrivingPlan(slave, observedCache)
                    ? BuildSide.SMALLER : BuildSide.SLAVE;
        }
        return step.getBuildSide() == BuildSide.MASTER ? BuildSide.MASTER : BuildSide.SLAVE;
    }

    /**
     * Whether an unpinned first-step light-hash keyed INNER, FULL, RIGHT, or LEFT join can re-derive its
     * build side at execution open time from reported sizes and row bounds (including across cached-plan
     * reuses and filtered inputs). Callers must still enforce order preservation for LEFT_OUTER and
     * order-observing consumers.
     */
    public static boolean canRederiveBuildSide(ObjList<JoinInput> steps, int index, ObjIntHashMap<LogicalPlan> observedCache) {
        final JoinInput step = steps.getQuick(index);
        if (index != 1
                || !step.isKeyed()
                || step.getAlgorithm() != JoinInput.Algorithm.LIGHT_HASH
                || step.getHintedBuildSide() != null
                || step.getBuildSide() == BuildSide.FIXED_MASTER
                || isMarked(steps, index)
                || isGated(steps, index)) {
            return false;
        }
        final boolean isEligibleKind = switch (step.getJoinType()) {
            case INNER, FULL_OUTER, RIGHT_OUTER, LEFT_OUTER -> true;
            default -> false;
        };
        if (!isEligibleKind) {
            return false;
        }
        final LogicalPlan master = steps.getQuick(0).getInput();
        final LogicalPlan slave = step.getInput();
        return canReportRows(master, true)
                && canReportRows(slave, true)
                && canProbeInParallel(stepFilter(step))
                && !hasObservedDrivingPlan(master, observedCache)
                && !hasObservedDrivingPlan(slave, observedCache);
    }

    /**
     * Whether an execution chooses the input that step {@code index} builds although {@link #buildSide} fixes one, see
     * {@link JoinSides}: a step without keys, which compares the same pairs whichever input it builds, where no hint names
     * the input, no later step reads the marks of its rows, the slave may have more than a row and the master may tell how
     * many it has at most. The rows then have no order.
     */
    public static boolean canBuildSmaller(ObjList<JoinInput> steps, int index, ObjIntHashMap<LogicalPlan> observedCache) {
        final JoinInput step = steps.getQuick(index);
        return index == 1 && !step.isKeyed() && step.getHintedBuildSide() == null && !isMarked(steps, index) && !isGated(steps, index)
                && !LogicalPlans.isAtMostOneRow(step.getInput())
                && !hasObservedDrivingPlan(steps.getQuick(0).getInput(), observedCache)
                && !hasObservedDrivingPlan(step.getInput(), observedCache)
                && switch (step.getJoinType()) {
            case CROSS, FULL_OUTER, INNER, LEFT_OUTER, RIGHT_OUTER ->
                    canReportRows(steps.getQuick(0).getInput(), true) && canProbeInParallel(stepFilter(step));
            default -> false;
        };
    }

    /**
     * Whether an OUTER CROSS step follows RIGHT or FULL step {@code index}, which then reads no master row while the input
     * of that step is empty, see {@link JoinKind#OUTER_CROSS}.
     */
    public static boolean isGated(ObjList<JoinInput> steps, int index) {
        return index + 1 < steps.size() && steps.getQuick(index + 1).getJoinType() == JoinKind.OUTER_CROSS;
    }

    /**
     * Whether RIGHT or FULL step {@code index} marks its rows that have a master row, for a later OUTER CROSS or OUTER
     * LEFT step.
     */
    public static boolean isMarked(ObjList<JoinInput> steps, int index) {
        return markConsumer(steps, index, index) >= 0;
    }

    /**
     * Whether the rows of the steps before step {@code index} have marks that this step or a later one reads.
     */
    public static boolean readsMarks(ObjList<JoinInput> steps, int index) {
        return markConsumer(steps, 1, index - 1) >= 0;
    }

    /**
     * The first step after {@code last} that reads the marks of a step from {@code first} to {@code last}, or -1.
     */
    private static int markConsumer(ObjList<JoinInput> steps, int first, int last) {
        for (int i = last + 1, n = steps.size(); i < n; i++) {
            if (steps.getQuick(i).getJoinType().isMasterNullExtensionRead()) {
                final int outer = LogicalPlans.masterNullingPosition(steps, i);
                if (outer >= first && outer <= last) {
                    return i;
                }
            }
        }
        return -1;
    }

    /**
     * Whether the filter of the step's joined rows, if any, can run in the step's drivers, or before them as a gate.
     */
    public static boolean isParallelFilter(JoinInput step) {
        final BoundExpression filter = step.getJoinedRowFilter();
        return filter == null || isGate(step.getFilterAlgorithm()) || canProbeInParallel(filter);
    }

    /**
     * Whether the rows of the first input drive every step before step {@code index}.
     */
    public static boolean isLeftDriven(ObjList<JoinInput> steps, int index, ObjIntHashMap<LogicalPlan> observedCache) {
        for (int i = 1; i < index; i++) {
            if (buildSide(steps, i, observedCache) != BuildSide.SLAVE) {
                return false;
            }
        }
        return true;
    }

    /**
     * The filter the join step evaluates while matching rows: the match filter of an outer step, or the leading
     * slave-only conjuncts of an INNER light hash join step, or null.
     */
    public static @Nullable BoundExpression stepFilter(JoinInput step) {
        return step.getMatchFilter() != null ? step.getMatchFilter() : step.getSlaveFilter();
    }

    /**
     * Whether a relational step drives by its right input, whatever the inputs hold, and probes a build of the left one: a
     * step that builds its master by plan, and a RIGHT step without keys, whose rows follow the right input's order.
     */
    public static boolean isRightDriven(ObjList<JoinInput> steps, int index, ObjIntHashMap<LogicalPlan> observedCache) {
        return buildSide(steps, index, observedCache) == BuildSide.MASTER;
    }

    public static boolean waitsForWal(WindowJoinStep step) {
        return BatchOpen.canSuspend(step.getFilter(), null)
                || BatchOpen.canSuspend(step.getLoExpression(), step.getHiExpression())
                || BatchOpen.canSuspend(step.getAggregates());
    }

    /**
     * Why every step of the join runs on one driver, or null: a WAL transaction applies in one thread, see
     * {@link Parallelism#getWalReason}, or the consumer's demand reaches the input the first step drives by, whose
     * filter waits for WAL, see {@link #drivenFilter}. In the latter, every plan above the join passes the demand on, see
     * {@code BatchSegmentPlanner#isConsumerDemanded}, as each serial step passes it to the rows it drives by, so the
     * filter evaluates no row the consumer does not read, while drivers, and a fan-out to them, would read ahead of the
     * demand. {@code isDrivenFilterDemanded}: the consumer's demand reaches that filter.
     */
    public static @Nullable String chainReason(Parallelism parallelism, boolean isDrivenFilterDemanded) {
        final String walReason = parallelism.getWalReason();
        if (walReason != null) {
            return walReason;
        }
        return isDrivenFilterDemanded ? "passes its consumer's demand to a filter that waits for WAL" : null;
    }

    /**
     * The filter of the input the first step of the join drives by, or null.
     */
    public static @Nullable BoundExpression drivenFilter(ObjList<JoinInput> steps, ObjIntHashMap<LogicalPlan> observedCache) {
        return steps.size() < 2 ? null : inputFilter(steps.getQuick(isRightDriven(steps, 1, observedCache) ? 1 : 0).getInput());
    }

    /**
     * The filter of {@code input}, an input that a join drives by, or null.
     */
    public static @Nullable BoundExpression inputFilter(LogicalPlan input) {
        final LogicalPlan driven = PlanRules.joinInput(input);
        final ScanPlan scan = scanUnderFilter(driven);
        return scan != null ? scan.getResidual() : driven instanceof FilterPlan plan ? plan.getPredicate() : null;
    }

    /**
     * How join step {@code index} runs, and what EXPLAIN notes of it: in drivers, of which a step that cannot run in
     * several takes one and notes why where the context offers more, see {@link Parallelism#serial}, or as a serial stage
     * of a time series join. An ASOF or LT step that sweeps its inputs notes why whatever the drivers.
     * {@code chainReason}: why every step runs on one driver, see {@link #chainReason}, or null. {@code timeAlgorithm}: see
     * {@code TimeStepPlanner#algorithm}.
     */
    public static StepChoice choose(ObjList<JoinInput> steps, int index, Parallelism parallelism, @Nullable String chainReason,
                                    @Nullable StepAlgorithm timeAlgorithm, boolean isLimited, boolean isBrief, ObjIntHashMap<LogicalPlan> observedCache) {
        final JoinInput step = steps.getQuick(index);
        final JoinKind kind = step.getJoinType();
        final boolean isTimeSeries = kind.isTemporal() || step.isMarkout();
        // a filter of the joined rows that folds to false empties the join so far, an empty scan
        if (isTimeSeries && step.getFilterAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE) {
            return StepChoice.SERIAL;
        }
        if (timeAlgorithm != null) {
            final String reason = chainReason != null ? chainReason
                    : hasObservedDrivingStep(steps, index, observedCache)
                    || hasObservedDrivingPlan(step.getInput(), observedCache)
                      ? "passes its consumer's demand to an earlier step that cannot run in parallel"
                      : timeAlgorithm == StepAlgorithm.SERIAL
                        ? (isBrief ? "streams rows for a small LIMIT" : "sweeps ordered inputs without materializing the right side")
                        : null;
            return new StepChoice(timeAlgorithm, reason != null ? parallelism.serial(reason) : parallelism.parallel(null));
        }
        final StepAlgorithm algorithm = isTimeSeries ? StepAlgorithm.SERIAL
                : kind == JoinKind.UNNEST ? StepAlgorithm.UNNEST : StepAlgorithm.RELATIONAL;
        if (chainReason == null && !parallelism.isParallel()) {
            return new StepChoice(algorithm, StageChoice.SERIAL);
        }
        final String reason;
        if (chainReason != null) {
            reason = chainReason;
        } else if (step.isMarkout()) {
            reason = "merges the offsets of its rows in timestamp order";
        } else {
            reason = switch (kind) {
                case SPLICE -> "advances both inputs in timestamp order";
                case UNNEST -> unnestReason(steps, index, isLimited, observedCache);
                default -> relationalReason(steps, index, isLimited, observedCache);
            };
        }
        return new StepChoice(algorithm, reason != null ? parallelism.serial(reason) : parallelism.parallel(null));
    }

    /**
     * What the least and the greatest value of a column of the build decide per key: the residual of a SEMI or ANTI step
     * with keys that compares it with a column of the probing rows, other than for equality, which the keys hold; null for
     * another step. A step that builds its master keeps every row of it.
     */
    public static @Nullable KeySummary keySummary(ObjList<JoinInput> steps, int index, ObjIntHashMap<LogicalPlan> observedCache) {
        final JoinInput step = steps.getQuick(index);
        if (!step.getJoinType().isFiltering() || !step.isKeyed() || buildSide(steps, index, observedCache) != BuildSide.SLAVE
                || !(stepFilter(step) instanceof FunctionExpression comparison) || comparison.getArgumentCount() != 2) {
            return null;
        }
        final ComparisonOperator operator = comparison.getComparisonOperator();
        if (operator == null || operator == ComparisonOperator.EQUAL
                || !(comparison.argumentAt(0) instanceof ColumnExpression left) || !(comparison.argumentAt(1) instanceof ColumnExpression right)
                || left.getDataType() != right.getDataType() || !hasExtremes(left.getDataType())) {
            return null;
        }
        final OutputSchema master = steps.getQuick(index - 1).getOutput();
        final OutputSchema slave = step.getInput().getOutput();
        if (isColumn(slave, left) && isColumn(master, right)) {
            return new KeySummary(operator, left);
        }
        return isColumn(slave, right) && isColumn(master, left) ? new KeySummary(operator.mirror(), right) : null;
    }

    /**
     * Whether the kernel keeps the extremes of a column of {@code type}: a number or a time, whose comparisons are those
     * of its value. CHAR and IPv4 compare unsigned, and a SYMBOL compares its text.
     */
    private static boolean hasExtremes(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.DATE,
                 ColumnType.TIMESTAMP, ColumnType.FLOAT,
                 ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    private static boolean isColumn(OutputSchema rows, ColumnExpression column) {
        final int index = rows.getColumnIndexById(column.getColumnId());
        return index >= 0 && rows.getColumnType(index) == column.getDataType();
    }

    /**
     * Whether {@code plan} reads from ordered scan/table-function source(s) (possibly filtered, projected, sorted,
     * limited, or unioned) without passing through an unordered aggregate or relational join.
     */
    private static boolean isOrderedBoundSource(LogicalPlan plan) {
        LogicalPlan node = plan;
        while (true) {
            switch (node) {
                case ProjectPlan _, FilterPlan _, SortPlan _, WindowPlan _, LimitPlan _ -> node = node.inputAt(0);
                case ScanPlan _, FunctionSourcePlan _ -> {
                    return true;
                }
                case GuardedReadPlan guarded -> {
                    return isOrderedBoundSource(guarded.getFiltered()) && isOrderedBoundSource(guarded.getOpen());
                }
                case SetOperationPlan setOp -> {
                    return isOrderedBoundSource(setOp.getLeft()) && isOrderedBoundSource(setOp.getRight());
                }
                default -> {
                    return false;
                }
            }
        }
    }

    /**
     * The residual {@code value operator column}, of a column of the build and one of the probing rows, see
     * {@link #keySummary}.
     */
    public record KeySummary(ComparisonOperator operator, ColumnExpression value) {
    }

    public enum StepAlgorithm {
        // a probe of a build of one of the step's inputs, see JoinProbe
        RELATIONAL,
        // an ASOF or LT lookup in the time frames of the step's table
        FRAME_LOOKUP,
        // an ASOF or LT lookup in a build of the step's input, each key's rows in time order
        ORDERED_BUILD,
        // a SPLICE of two tables, of which each driver joins a range of time
        TIME_RANGES,
        // the expansion of each row by the step's expressions
        UNNEST,
        // a serial stage on one driver
        SERIAL
    }

    /**
     * How a join step runs, and what EXPLAIN notes of it, see {@link #choose}, which both the planning of the step and
     * its EXPLAIN read: the algorithm, and the drivers the step runs on with the note of that choice.
     */
    public record StepChoice(StepAlgorithm algorithm, StageChoice stage) {
        private static final StepChoice SERIAL = new StepChoice(StepAlgorithm.SERIAL, StageChoice.SERIAL);
    }
}
