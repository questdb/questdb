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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.engine.functions.rnd.LongSequenceFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.PlanRules.hasDynamicSymbol;
import static io.questdb.griffin.batch.PlanRules.isEmpty;
import static io.questdb.griffin.batch.PlanRules.isGate;
import static io.questdb.griffin.batch.PlanRules.isSerial;

/**
 * The rules that decide how each step of a join runs, which the join planner and the requirement pass read: the
 * algorithm of each step and why a step runs on one driver, see {@link #choose}, and the input each hash join step
 * builds, see {@link #buildSide}. Static and pure: they read the logical plan and the facts the caller passes.
 */
final class JoinStepRules {
    private static final String DYNAMIC_SYMBOL_REASON = "reads symbols whose dictionary its input builds";
    private static final String NULL_EXTENSION_REASON = "decides the rows it NULL-extends by its ON condition";
    private static final String RESIDUAL_REASON = "evaluates an ON condition that cannot run in parallel";

    private JoinStepRules() {
    }

    /**
     * Why block join step {@code index}, a relational step without keys, runs on one driver, or null when its drivers
     * share one copy of the input it does not drive by: it reads no OUTER CROSS marks of the step before it, its ON
     * residual runs in parallel, its copied input waits for nothing, each driver can take its own of the symbol tables
     * of the rows it reads, and no OUTER CROSS step reads its marks. A RIGHT step drives by its right input and copies
     * the rows of the steps before it. Operator planning gives a step without keys, which a nested loop joins, no key
     * check, which only an ASOF or LT step has, no NULL key checks, which read keys, and no build side, which only a
     * hash join has.
     */
    private static @Nullable String blockReason(ObjList<JoinInput> steps, int index) {
        final JoinInput step = steps.getQuick(index);
        assert step.getKeyCheck() == null && step.getNullKeyCheck() == null && step.getSlaveNullKeyCheck() == null && step.getBuildSide() == null;
        final JoinKind kind = step.getJoinType();
        if (kind.isMasterNullExtensionRead()) {
            return "reads the marks of the step before it";
        }
        if (!canProbeInParallel(stepFilter(step))) {
            return RESIDUAL_REASON;
        }
        final boolean isMirrored = kind == JoinKind.RIGHT_OUTER;
        if (isMirrored ? waitsForWal(steps, index) : SqlExecutionRequirements.requiresLiveWalProgress(step.getInput())) {
            return "copies an input that waits for WAL";
        }
        if (index > 1 && hasDynamicSymbol(steps.getQuick(index - 1).getOutput()) || isMirrored && hasDynamicSymbol(step.getInput().getOutput())) {
            return DYNAMIC_SYMBOL_REASON;
        }
        return marksReason(steps, index);
    }

    /**
     * Why RIGHT or FULL step {@code index} runs on one driver, or null when no OUTER CROSS step follows it: that step
     * reads the marks the serial step sets behind its rows, see {@link BatchJoinPlanner#joinStep}.
     */
    private static @Nullable String marksReason(ObjList<JoinInput> steps, int index) {
        for (int i = index + 1, n = steps.size(); i < n; i++) {
            final JoinKind kind = steps.getQuick(i).getJoinType();
            if (kind.isMasterNullExtensionRead()) {
                final int outer = LogicalPlans.masterNullingPosition(steps, i);
                if (outer == index) {
                    return kind == JoinKind.OUTER_CROSS ? "marks its rows for the OUTER CROSS step after it"
                            : "marks its rows for the OUTER LEFT step after it";
                }
                if (outer < index) {
                    return "carries the marks for the OUTER LEFT step after it";
                }
            }
        }
        return null;
    }

    /**
     * Whether the rows of the steps before step {@code index} wait for WAL: an input, an ON residual or a filter of
     * the joined rows of one of them.
     */
    private static boolean waitsForWal(ObjList<JoinInput> steps, int index) {
        for (int i = 0; i < index; i++) {
            final JoinInput step = steps.getQuick(i);
            if (SqlExecutionRequirements.requiresLiveWalProgress(step.getInput())
                    || i > 0 && BatchOpen.canSuspend(stepFilter(step), step.getJoinedRowFilter())) {
                return true;
            }
        }
        return false;
    }

    private static boolean canProbeInParallel(@Nullable BoundExpression predicate) {
        return predicate == null || !isSerial(predicate) && !SqlExecutionRequirements.requiresLiveWalProgress(predicate);
    }

    private static boolean isReplayableExpression(@Nullable BoundExpression expression) {
        return expression == null || canProbeInParallel(expression) && (expression.getFunctionFlags() & BoundExpression.NON_DETERMINISTIC) == 0;
    }

    /**
     * Why join step {@code index}, a keyed INNER, LEFT, RIGHT or FULL step, runs on one driver, or null when it can
     * probe in parallel drivers: it reads both inputs, its ON residual and filter can run in parallel, its NULL extension follows its keys,
     * no OUTER CROSS step reads its marks, and each driver can take its own of its inputs' symbol tables. Operator
     * planning gives a relational step no key check, which only an ASOF or LT step has.
     */
    private static @Nullable String hashProbeReason(ObjList<JoinInput> steps, int index) {
        final JoinInput step = steps.getQuick(index);
        assert step.getKeyCheck() == null;
        if (isInputEmptied(step)) {
            return "reads no row of the input it NULL-extends";
        }
        if (step.getNullKeyCheck() != null || step.getSlaveNullKeyCheck() != null || step.getNullKeyMatch() != null) {
            return NULL_EXTENSION_REASON;
        }
        if (!canProbeInParallel(stepFilter(step))) {
            return RESIDUAL_REASON;
        }
        if (!isParallelFilter(step)) {
            return "applies a filter that cannot run in parallel";
        }
        if (hasDynamicSymbol(steps.getQuick(index - 1).getOutput()) || hasDynamicSymbol(step.getInput().getOutput())) {
            return DYNAMIC_SYMBOL_REASON;
        }
        return marksReason(steps, index);
    }

    /**
     * Why UNNEST step {@code index} runs on one driver, or null when each driver can expand the rows it reads: the step
     * expands rows of its input, whose symbol tables each driver can take its own of, by expressions that run in
     * parallel.
     */
    private static @Nullable String unnestReason(ObjList<JoinInput> steps, int index) {
        final UnnestSpec spec = steps.getQuick(index).getUnnest();
        if (spec.isStandalone()) {
            return "expands values of no input row";
        }
        if (hasDynamicSymbol(steps.getQuick(index - 1).getOutput())) {
            return DYNAMIC_SYMBOL_REASON;
        }
        final ObjList<BoundExpression> expressions = spec.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            if (isSerial(expression) || SqlExecutionRequirements.requiresLiveWalProgress(expression)) {
                return "evaluates an expression that cannot run in parallel";
            }
        }
        return null;
    }

    /**
     * Whether the step reads no row of one of its inputs, see {@link LogicalPlans#isMasterEmptied} and
     * {@link LogicalPlans#isSlaveEmptied}.
     */
    private static boolean isInputEmptied(JoinInput step) {
        return LogicalPlans.isMasterEmptied(step) || LogicalPlans.isSlaveEmptied(step);
    }

    /**
     * Why ASOF or LT step {@code index} sweeps its inputs on one driver, or null when each driver can look up the
     * matches of the rows it reads by time frame of the step's table: the step's input is a table scan, with or without
     * a filter that reads the same rows again, in timestamp order and without converted columns, each driver can take
     * its own of the left rows' symbol tables, and no {@code chainReason} keeps every step on one driver. The left rows
     * ascend by their designated timestamp, as the planner requires of a time series join's left side, and each
     * driver reads them in that order: the morsels of a table scan in scan order, or the batches of a fan-out in the
     * order of its serial stage, through steps that keep the order of the rows they drive by. {@code tables}: the
     * tables of the plan.
     */
    private static @Nullable String sweepReason(ObjList<JoinInput> steps, int index, @Nullable String chainReason, PlanTables tables,
                                                boolean isRightShared) {
        if (isRightShared) {
            return "the right input is shared";
        }
        final JoinInput step = steps.getQuick(index);
        final ScanPlan right = scanUnderFilter(PlanRules.joinInput(step.getInput()));
        if (right == null) {
            return "the right input is a derived stream";
        }
        if (chainReason != null) {
            return "it " + chainReason;
        }
        if (step.getKeyCheck() != null) {
            return "two of its keys read one right column";
        }
        if (step.getJoinedRowFilter() != null) {
            return "it filters the joined rows";
        }
        if (hasDynamicSymbol(steps.getQuick(index - 1).getOutput())) {
            return "the left rows hold symbols whose dictionary they build";
        }
        return isBlockScan(right) && right.getOutput().getTimestampIndex() >= 0 && isReplayableExpression(right.getResidual())
                && !tables.of(right).hasParquetConvertedColumns() ? null : "the right table cannot be searched by time frame";
    }

    private static boolean isLongSequence(FunctionSourcePlan function, TableFunctionSources functionSources) {
        final FunctionExpression call = functionSources.getCall(function);
        return call != null && call.getOverload().getFactory() instanceof LongSequenceFunctionFactory;
    }

    static boolean isReplayableBlockInput(LogicalPlan plan, RecordMetadata metadata, TableFunctionSources functionSources) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                return false;
            }
        }
        return plan.walkTopDown(node -> {
            final boolean replayable = switch (node) {
                case ScanPlan scan -> isBlockScan(scan) && isReplayableExpression(scan.getResidual());
                case FilterPlan filter -> isReplayableExpression(filter.getPredicate());
                case ProjectPlan project -> {
                    final ObjList<BoundExpression> expressions = project.getExpressions();
                    boolean stable = true;
                    for (int i = 0; stable && i < expressions.size(); i++) {
                        stable = isReplayableExpression(expressions.getQuick(i));
                    }
                    yield stable;
                }
                case LimitPlan limit -> isReplayableExpression(limit.getLo()) && isReplayableExpression(limit.getHi());
                case FunctionSourcePlan function -> function.isDeterministic() && isLongSequence(function, functionSources);
                default -> false;
            };
            return replayable ? TreeWalk.CONTINUE : TreeWalk.STOP;
        });
    }

    static boolean isBlockScan(ScanPlan scan) {
        return scan.getIntervalScan() == ScanPlan.IntervalScan.NONE && isAscendingProbeScan(scan);
    }

    static boolean isAscendingProbeScan(ScanPlan scan) {
        return scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && !isEmpty(scan)
                && (scan.getResidual() == null || !isGate(scan.getResidualAlgorithm()) && canProbeInParallel(scan.getResidual()))
                && !scan.isUpdate() && !scan.getTableToken().isLiveView() && scan.getScanDirection() != SortDirection.DESCENDING;
    }

    static ScanPlan scanUnderFilter(LogicalPlan plan) {
        return plan instanceof ScanPlan scan ? scan : plan instanceof FilterPlan filter ? PlanRules.predicateScan(filter) : null;
    }

    /**
     * The input a hash join step builds: the plan's choice for an INNER or FULL step, which decides whose order the
     * output follows; the slave of a keyed RIGHT step and the master of a RIGHT step without keys, whose output follows
     * the slave's order with each slave row's master rows in order; the slave otherwise.
     */
    static BuildSide buildSide(JoinInput step) {
        return switch (step.getJoinType()) {
            case INNER, FULL_OUTER -> step.getBuildSide() == BuildSide.MASTER || step.getBuildSide() == BuildSide.SMALLER
                    ? step.getBuildSide() : BuildSide.SLAVE;
            case RIGHT_OUTER -> step.isKeyed() ? BuildSide.SLAVE : BuildSide.MASTER;
            default -> BuildSide.SLAVE;
        };
    }

    /**
     * Whether a scan, with its filter, can be the master whose rows the probe drivers of a join read.
     */
    static boolean canDriveProbeScan(LogicalPlan input) {
        final ScanPlan master = scanUnderFilter(input);
        return master != null && master.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && !isEmpty(master) && !master.isUpdate()
                && !master.getTableToken().isLiveView()
                && (master.getResidual() == null || !isGate(master.getResidualAlgorithm()) && canDriveFilter(master.getResidual()));
    }

    /**
     * Whether the drivers of a scan run {@code residual}, its filter, ahead of the probes: it runs in parallel, also by
     * sharing the values of the scalar sub-queries it reads, for which no driver waits.
     */
    private static boolean canDriveFilter(BoundExpression residual) {
        return !isSerial(residual) || PlanRules.isParallelScalarPredicate(residual) && !SqlExecutionRequirements.requiresLiveWalProgress(residual);
    }

    /**
     * The filter the join step evaluates while matching rows: the match filter of an outer step, or the leading
     * slave-only conjuncts of an INNER light hash join step, or null.
     */
    static @Nullable BoundExpression stepFilter(JoinInput step) {
        return step.getMatchFilter() != null ? step.getMatchFilter() : step.getSlaveFilter();
    }

    /**
     * Whether the filter of the step's joined rows, if any, can run in the step's drivers: a gate ends its input, which
     * a driver's pipeline never does.
     */
    static boolean isParallelFilter(JoinInput step) {
        final BoundExpression filter = step.getJoinedRowFilter();
        return filter == null || !isGate(step.getFilterAlgorithm()) && canProbeInParallel(filter);
    }

    /**
     * The master the drivers of the first step of the join may read, see {@link BatchSegmentPlanner#drivingScan}, or null
     * when the step runs over the batches of a serial stage or builds its master. A RIGHT block join starts a segment of
     * its own, see {@link BatchJoinPlanner#rightBlockSegment}.
     */
    static @Nullable LogicalPlan drivingInput(ObjList<JoinInput> steps, StepAlgorithm algorithm) {
        final LogicalPlan master = steps.getQuick(0).getInput();
        return switch (algorithm) {
            case HASH_PROBE -> buildSide(steps.getQuick(1)) == BuildSide.SLAVE ? master : null;
            case BLOCK, FRAME_LOOKUP -> PlanRules.joinInput(master);
            case UNNEST -> master;
            case SERIAL -> null;
        };
    }

    /**
     * Whether a step that runs as a block join drives by its right input: a RIGHT step, whose rows follow the right
     * input's order with each right row's master rows in their order.
     */
    static boolean isRightBlockJoin(JoinInput step, StepAlgorithm algorithm) {
        return algorithm == StepAlgorithm.BLOCK && step.getJoinType() == JoinKind.RIGHT_OUTER;
    }

    static boolean emitsUnmatchedBuildRows(JoinInput step) {
        return step.getJoinType() == JoinKind.RIGHT_OUTER || step.getJoinType() == JoinKind.FULL_OUTER;
    }

    /**
     * Whether a hash join step builds its slave whatever the inputs hold: by plan, or by the smaller input when the
     * slave filters its scan, as a filter reports no row count.
     */
    static boolean isSlaveBuilt(JoinInput step) {
        final BuildSide side = buildSide(step);
        if (side == BuildSide.SMALLER) {
            final ScanPlan scan = scanUnderFilter(LogicalPlans.unwrapColumnProjections(step.getInput()));
            return scan != null && scan.getResidual() != null;
        }
        return side == BuildSide.SLAVE;
    }

    /**
     * Whether a hash join step builds the input that reports fewer rows when the execution opens, which then decides
     * which input it builds: one that the plan does not fix and whose slave does not filter its scan.
     */
    static boolean isBuildSideChosen(JoinInput step) {
        return buildSide(step) == BuildSide.SMALLER && !isSlaveBuilt(step);
    }

    /**
     * Whether a hash join step can build its master: by plan, or as the input that reports fewer rows when the
     * execution opens.
     */
    static boolean isMasterBuildable(JoinInput step) {
        return buildSide(step) == BuildSide.MASTER || isBuildSideChosen(step);
    }

    static boolean waitsForWal(WindowJoinStep step) {
        return BatchOpen.canSuspend(step.getFilter(), null)
                || BatchOpen.canSuspend(step.getLoExpression(), step.getHiExpression())
                || BatchOpen.canSuspend(step.getAggregates());
    }

    /**
     * Whether every step of the join is a hash join that builds its slave as the plan fixes it, see {@link #buildSide}, so
     * the rows of the first input probe every build in their order. A step whose side the plan leaves to the smaller input
     * does not count, even one that {@link #isSlaveBuilt} as it filters its slave, so the requirement pass gives its inputs
     * their consumer's delivery.
     */
    static boolean buildsEverySlave(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            final JoinKind kind = step.getJoinType();
            if (!step.isKeyed() || kind != JoinKind.INNER && !kind.isOuter() && !kind.isFiltering() || buildSide(step) != BuildSide.SLAVE) {
                return false;
            }
        }
        return true;
    }

    /**
     * Why every step of the join runs on one driver, or null: a WAL transaction applies in one thread, see
     * {@link Parallelism#getWalReason}, or the consumer's demand reaches the input the first step drives by, whose
     * filter waits for WAL, see {@link #drivenFilter}. In the latter, every plan above the join passes the demand on, see
     * {@link BatchSegmentPlanner#isConsumerDemanded}, as each serial step passes it to the rows it drives by, so the
     * filter evaluates no row the consumer does not read, while drivers, and a fan-out to them, would read ahead of the
     * demand. {@code isDrivenFilterDemanded}: the consumer's demand reaches that filter.
     */
    static @Nullable String chainReason(Parallelism parallelism, boolean isDrivenFilterDemanded) {
        final String walReason = parallelism.getWalReason();
        if (walReason != null) {
            return walReason;
        }
        return isDrivenFilterDemanded ? "passes its consumer's demand to a filter that waits for WAL" : null;
    }

    /**
     * The filter of the input the first step of the join drives by, or null.
     */
    static @Nullable BoundExpression drivenFilter(ObjList<JoinInput> steps) {
        if (steps.size() < 2) {
            return null;
        }
        // a RIGHT step without keys drives by its right input, and every other first step by the join's first input
        final JoinInput first = steps.getQuick(1);
        final LogicalPlan driven = PlanRules.joinInput(steps.getQuick(first.getJoinType() == JoinKind.RIGHT_OUTER && !first.isKeyed() ? 1 : 0).getInput());
        final ScanPlan scan = scanUnderFilter(driven);
        return scan != null ? scan.getResidual() : driven instanceof FilterPlan plan ? plan.getPredicate() : null;
    }

    /**
     * How join step {@code index} runs, and what EXPLAIN notes of it: in the drivers of a segment, which the steps
     * before and after it can share, or as a serial stage, which notes why. A step runs in drivers when the properties
     * of its inputs allow it: whether each driver can take its own symbol tables, and whether its expressions and its
     * input's open can run in parallel. Over one driver only a time-frame lookup runs as an operator of the steps'
     * pipeline. An ASOF or LT step that sweeps its inputs notes why whatever the drivers, and another serial step why it
     * runs on one driver where the context offers several, see {@link Parallelism#serial}. {@code chainReason}: why every
     * step runs on one driver, see {@link #chainReason}, or null. {@code tables}: the tables of the plan.
     */
    static StepChoice choose(ObjList<JoinInput> steps, int index, Parallelism parallelism, @Nullable String chainReason, PlanTables tables,
                             boolean isInputShared) {
        final JoinInput step = steps.getQuick(index);
        // a filter of the joined rows that folds to false empties the join so far, an empty scan, see BatchJoinPlanner#filtered
        if (step.getFilterAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE) {
            return StepChoice.SERIAL;
        }
        final JoinKind kind = step.getJoinType();
        if (!step.isMarkout() && (kind == JoinKind.ASOF || kind == JoinKind.LT)) {
            final String reason = sweepReason(steps, index, chainReason, tables, isInputShared);
            return reason == null ? new StepChoice(StepAlgorithm.FRAME_LOOKUP, parallelism.parallel(null))
                    : new StepChoice(StepAlgorithm.SERIAL, new StageChoice(1, "uses the sweep because " + reason));
        }
        if (chainReason == null && !parallelism.isParallel()) {
            return StepChoice.SERIAL;
        }
        final String reason;
        if (chainReason != null) {
            reason = chainReason;
        } else if (step.isMarkout()) {
            reason = "merges the offsets of its rows in timestamp order";
        } else {
            reason = switch (kind) {
                case SPLICE -> "advances both inputs in timestamp order";
                case UNNEST -> unnestReason(steps, index);
                default -> isHashProbed(step) ? hashProbeReason(steps, index) : blockReason(steps, index);
            };
        }
        if (reason != null) {
            return new StepChoice(StepAlgorithm.SERIAL, parallelism.serial(reason));
        }
        return new StepChoice(kind == JoinKind.UNNEST ? StepAlgorithm.UNNEST : isHashProbed(step) ? StepAlgorithm.HASH_PROBE : StepAlgorithm.BLOCK,
                parallelism.parallel(null));
    }

    /**
     * Whether the drivers of relational step {@code step} probe a hash build of its input: a step with keys, and a SEMI
     * or ANTI step without, which stops at the first build row that passes its ON residual.
     */
    static boolean isHashProbed(JoinInput step) {
        return step.isKeyed() || step.getJoinType().isFiltering();
    }

    /**
     * What the hash build of relational step {@code step} keeps in a key set of qdbr's key-set kernel, see
     * {@link KeySetBuild}, or null when it keeps a key table: a SEMI or ANTI step with keys builds a key set, of the keys
     * alone without ON residual, of a summary of one build column when the residual compares it with a probing column
     * of the same integer type, else of its rows. {@code masterOutput} and {@code masterMetadata}: the rows the step
     * probes with; {@code slaveMetadata}: the rows it builds, of the step's input.
     */
    static @Nullable KeySetBuild keySetBuild(JoinInput step, OutputSchema masterOutput, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        if (!step.getJoinType().isFiltering() || !step.isKeyed()) {
            return null;
        }
        final BoundExpression filter = stepFilter(step);
        if (filter == null) {
            return KeySetBuild.KEYS;
        }
        if (filter instanceof FunctionExpression comparison && comparison.getArgumentCount() == 2) {
            final ComparisonOperator operator = comparison.getComparisonOperator();
            if (operator != null && operator != ComparisonOperator.EQUAL
                    && comparison.argumentAt(0) instanceof ColumnExpression left && comparison.argumentAt(1) instanceof ColumnExpression right) {
                final OutputSchema slaveOutput = step.getInput().getOutput();
                final KeySetBuild summary = summary(operator, left, right, slaveOutput, masterOutput, masterMetadata, slaveMetadata);
                if (summary != null) {
                    return summary;
                }
                final KeySetBuild mirrored = summary(operator.mirror(), right, left, slaveOutput, masterOutput, masterMetadata, slaveMetadata);
                if (mirrored != null) {
                    return mirrored;
                }
            }
        }
        return KeySetBuild.ROWS;
    }

    /**
     * The name EXPLAIN gives the build column whose values {@code keySet}, the key set build of step {@code step} over
     * rows of {@code slaveMetadata}, summarizes: qualified by the step's alias, when it has one.
     */
    static String buildValueName(JoinInput step, RecordMetadata slaveMetadata, KeySetBuild keySet) {
        final CharSequence name = slaveMetadata.getColumnName(keySet.getBuildValueColumn());
        final CharSequence alias = step.getBindingAlias();
        return alias != null ? alias + "." + name : name.toString();
    }

    /**
     * The summary of build column {@code build} for the residual {@code build operator probe}, or null when
     * {@code build} is not a column of the build, {@code probe} not one of the probing rows, or they are not of one type
     * a summary compares, see {@link KeySetBuild#isSummaryValueType}.
     */
    private static @Nullable KeySetBuild summary(ComparisonOperator operator, ColumnExpression build, ColumnExpression probe, OutputSchema slaveOutput,
                                                 OutputSchema masterOutput, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        final int buildColumn = slaveOutput.getColumnIndexById(build.getColumnId());
        final int probeColumn = masterOutput.getColumnIndexById(probe.getColumnId());
        if (buildColumn < 0 || probeColumn < 0) {
            return null;
        }
        final int type = slaveMetadata.getColumnType(buildColumn);
        return KeySetBuild.isSummaryValueType(type) && masterMetadata.getColumnType(probeColumn) == type
                && build.getDataType() == type && probe.getDataType() == type
                ? KeySetBuild.summary(operator, buildColumn, probeColumn, type) : null;
    }

    enum StepAlgorithm {
        // a probe of a hash build of the step's input
        HASH_PROBE,
        // a block join over a copy of the input the step does not drive by, which its drivers share
        BLOCK,
        // an ASOF or LT lookup in the time frames of the step's table
        FRAME_LOOKUP,
        // the expansion of each row by the step's expressions
        UNNEST,
        // a serial stage on one driver
        SERIAL
    }

    /**
     * How a join step runs, and what EXPLAIN notes of it, see {@link #choose}, which both the planning of the step and
     * its EXPLAIN read: the algorithm, and the drivers the step runs on with the note of that choice.
     */
    record StepChoice(StepAlgorithm algorithm, StageChoice stage) {
        private static final StepChoice SERIAL = new StepChoice(StepAlgorithm.SERIAL, StageChoice.SERIAL);
    }
}
