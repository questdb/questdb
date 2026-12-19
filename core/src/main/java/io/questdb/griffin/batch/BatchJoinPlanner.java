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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.BatchAggregatePlanner.Fusion;
import io.questdb.griffin.batch.BatchAggregatePlanner.FusionInput;
import io.questdb.griffin.batch.JoinStepRules.StepAlgorithm;
import io.questdb.griffin.batch.JoinStepRules.StepChoice;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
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
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchOperatorLowering.isReferencing;
import static io.questdb.griffin.batch.JoinStepRules.buildSide;
import static io.questdb.griffin.batch.JoinStepRules.canDriveProbeScan;
import static io.questdb.griffin.batch.JoinStepRules.drivingScan;
import static io.questdb.griffin.batch.JoinStepRules.emitsUnmatchedBuildRows;
import static io.questdb.griffin.batch.JoinStepRules.isMasterBuildable;
import static io.questdb.griffin.batch.JoinStepRules.isRightBlockJoin;
import static io.questdb.griffin.batch.JoinStepRules.isSlaveBuilt;
import static io.questdb.griffin.batch.JoinStepRules.scanUnderFilter;
import static io.questdb.griffin.batch.JoinStepRules.stepFilter;
import static io.questdb.griffin.batch.PlanRules.hasDynamicSymbol;
import static io.questdb.griffin.batch.PlanRules.hasWalWait;
import static io.questdb.griffin.batch.PlanRules.isSerial;
import static io.questdb.griffin.batch.PlanRules.uniqueName;

/**
 * Plans the steps of a join for {@link BatchPlanGenerator}: each step runs as {@link JoinStepRules#choose} decides, in
 * the drivers of a {@link ProbeSegmentPlanner}, or as a serial step that this planner builds.
 */
final class BatchJoinPlanner {
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    BatchJoinPlanner(BatchPlanGenerator generator) {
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
     * The aggregate over the join that the drivers of its last segment can compute when that segment is a table scan's
     * and ends with a hash probe: a global aggregate in a partial state per driver that the owner merges, a keyed one in
     * partitions, and over a RIGHT or FULL last step only a global {@code count()}, which adds the build rows nothing
     * matched once.
     */
    private @Nullable Fusion drivenAggregate(JoinPlan join, int base) {
        final JoinInput last = join.getOrderedInputs().getLast();
        return base < state.chain.size() && state.chain.getLast() instanceof AggregatePlan plan
                && (!emitsUnmatchedBuildRows(last) || LogicalPlans.isCount(plan) && last.getJoinedRowFilter() == null)
                ? Fusion.choose(plan, FusionInput.JOIN_PROBES) : null;
    }

    /**
     * The first plan of the projections directly above the join, from {@code top} down to {@code base}, that the
     * drivers can run and some of which compute enough to spread, or {@code top + 1} for none.
     */
    private int parallelProjections(int base, int top) {
        int first = top + 1;
        for (int i = top; i >= base && state.chain.getQuick(i) instanceof ProjectPlan project; i--) {
            if (isSerial(project.getExpressions()) || hasWalWait(project) || isReferencing(project) || hasDynamicSymbol(project.getOutput())) {
                break;
            }
            if (benefitsFromFanOut(project)) {
                first = i;
            }
        }
        return first;
    }

    /**
     * The segment that RIGHT block join step {@code position} starts: its drivers read the step's right input, by its
     * table scan, or behind a fan-out of a right input that runs on one driver, and join each right row to the step's
     * copy of {@code master}, the rows of the steps before it, or of the join's first input when null. Owns
     * {@code master}, on success or failure.
     */
    private ProbeSegmentPlanner rightBlockSegment(JoinPlan join, int position, @Nullable Subplan master, int drivers) throws SqlException {
        final LogicalPlan input = join.getOrderedInputs().getQuick(position).getInput();
        final LogicalPlan right = PlanRules.joinInput(input);
        final ScanPlan rightScan = canDriveProbeScan(right) ? scanUnderFilter(right) : null;
        final ProbeSegmentPlanner segment;
        try {
            segment = rightScan != null && !generator.sharedResults.isSharedUpTo(input, rightScan)
                    ? new ProbeSegmentPlanner(generator, join, rightScan, drivers)
                    : new ProbeSegmentPlanner(generator, join, generator.subplan(input), drivers);
        } catch (Throwable th) {
            if (master != null) {
                Misc.free(master.pipeline(), th);
            }
            throw th;
        }
        try {
            segment.addRightBlockJoin(position, master);
        } catch (Throwable th) {
            Misc.free(segment, th);
            throw th;
        }
        return segment;
    }

    private static int markConsumerOf(ObjList<JoinInput> steps, int position) {
        for (int i = position + 1, n = steps.size(); i < n; i++) {
            if (steps.getQuick(i).getJoinType().isMasterNullExtensionRead()
                    && LogicalPlans.masterNullingPosition(steps, i) == position) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Joins the step at {@code position} of the join's ordered inputs to {@code master}, the subplan of the steps
     * before it, on one driver, and filters the joined rows as the step does. Owns the pipeline of {@code master}, on
     * success or failure. {@code isMasterMarked}: this RIGHT or FULL step appends a trailing BOOLEAN mark column for a
     * later OUTER CROSS or OUTER LEFT step. {@code isCarryingMark}: this INNER step carries that trailing mark column
     * across to an OUTER LEFT step after it. {@code gate}: for an OUTER CROSS step and the RIGHT or FULL step before
     * it, names the gate of that step's master, null otherwise. {@code stage}: how the step runs, which EXPLAIN shows,
     * see {@link JoinStepRules#choose}.
     */
    private Subplan joinStep(JoinPlan join, int position, Subplan input, boolean isMasterMarked, boolean isCarryingMark,
                             @Nullable Handle<HashJoinStep.BuildRowsGate> gate, StageChoice stage) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        if (step.getJoinType() == JoinKind.UNNEST) {
            return filtered(step, unnestStep(join, position, input, stage));
        }
        final JoinKind kind = step.getJoinType();
        final boolean isConsumingMark = kind.isMasterNullExtensionRead();
        final boolean isOuterCross = kind == JoinKind.OUTER_CROSS;
        assert (!isMasterMarked || !isCarryingMark && !isConsumingMark) && (!isCarryingMark || !isConsumingMark && kind == JoinKind.INNER);
        // a keyed LEFT or RIGHT step whose ON residual is constant false matches no row of the input it NULL-extends,
        // so it opens none of that input
        final Subplan master = LogicalPlans.isMasterEmptied(step)
                ? generator.emptied(input, steps.getQuick(position - 1).getOutput()) : input;
        final boolean isSlaveEmptied = LogicalPlans.isSlaveEmptied(step);
        // a keyed hash step that builds its slave whatever the inputs hold has the drivers of a parallel scan of it
        // feed the build directly, as a step of the probe drivers does
        final boolean isBuildFed = !kind.isTemporal() && !step.isMarkout() && !isConsumingMark && step.isKeyed()
                && state.parallelism().isParallel() && isSlaveBuilt(step) && !isSlaveEmptied;
        final Subplan slave;
        try {
            final Subplan generated = kind.isTemporal() ? generator.deferredInput(step.getInput(), false)
                    : generator.subplan(step.getInput(), null, isBuildFed);
            slave = isSlaveEmptied ? generator.emptied(generated, step.getInput().getOutput()) : generated;
        } catch (Throwable th) {
            Misc.free(master.pipeline(), th);
            throw th;
        }
        final SegmentDescriptor localBuild = slave.localBuild();
        final OutputSchema masterOutput = steps.getQuick(position - 1).getOutput();
        final OutputSchema slaveOutput = step.getInput().getOutput();
        final RecordMetadata masterMetadata = master.metadata();
        final RecordMetadata slaveMetadata = slave.metadata();
        final boolean isMarkout = step.isMarkout();
        final boolean isAsof = kind == JoinKind.ASOF || kind == JoinKind.LT;
        final boolean isKeyed = isAsof ? LogicalPlans.isKeyedTemporalJoin(step, masterOutput, masterMetadata.getTimestampIndex(),
                slaveMetadata.getTimestampIndex()) : step.isKeyed();
        // the join evaluates the match or slave filter on each pair it finds, and the filter after it filters the joined rows
        final BoundExpression stepFilter = stepFilter(step);
        final BoundExpression filter = step.getJoinedRowFilter();
        final RecordMetadata logicalMasterMetadata;
        if (isConsumingMark || isCarryingMark) {
            final int logicalMasterCount = masterMetadata.getColumnCount() - 1;
            final GenericRecordMetadata stripped = new GenericRecordMetadata();
            for (int i = 0; i < logicalMasterCount; i++) {
                stripped.add(TableColumnMetadata.copyOf(masterMetadata, i, masterMetadata.getColumnName(i)));
            }
            stripped.setTimestampIndex(masterMetadata.getTimestampIndex() < logicalMasterCount ? masterMetadata.getTimestampIndex() : -1);
            logicalMasterMetadata = stripped;
        } else {
            logicalMasterMetadata = masterMetadata;
        }
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final GenericRecordMetadata probeMetadata;
        final ExecutionScope scope = state.scope();
        ExplainNode masterNode = master.node();
        PipelineDescriptor masterInput = master.pipeline();
        final ExplainNode slaveNode = slave.node();
        PipelineDescriptor slaveInput = slave.pipeline();
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>();
        SourceDescriptor<?> source = null;
        try {
            if (isMasterMarked && gate != null) {
                final ObjList<OperatorDescriptor<?>> gating = new ObjList<>(1);
                final RowsGateDescriptor rowsGate = new RowsGateDescriptor(gate, masterMetadata);
                gating.add(rowsGate);
                masterInput = PipelineDescriptor.of(masterInput, gating);
                rowsGate.describe(scope);
                final CharSequence alias = steps.getQuick(position + 1).getBindingAlias();
                masterNode = new ExplainNode("Filter").predicate("filter", "exists(" + alias + ")").output(masterOutput).child(masterNode);
            }
            addJoinColumns(metadata, logicalMasterMetadata, position == 1 ? steps.getQuick(0).getBindingAlias() : null);
            addJoinColumns(metadata, slaveMetadata, step.getBindingAlias());
            metadata.setTimestampIndex(!isMarkout && LogicalPlans.isMasterTimestampKept(join, position) ? logicalMasterMetadata.getTimestampIndex() : -1);
            if (isCarryingMark) {
                probeMetadata = new GenericRecordMetadata();
                addJoinColumns(probeMetadata, masterMetadata, null);
                addJoinColumns(probeMetadata, slaveMetadata, step.getBindingAlias());
                probeMetadata.setTimestampIndex(metadata.getTimestampIndex());
            } else {
                probeMetadata = metadata;
            }
            JoinKeys keys = null;
            if (isKeyed) {
                final ScanPlan left = position == 1 ? scanUnderFilter(steps.getQuick(0).getInput()) : null;
                final ScanPlan right = scanUnderFilter(step.getInput());
                final boolean sameTable = left != null && right != null && left.getTableToken().equals(right.getTableToken());
                keys = new JoinKeys(JoinKeyLayout.of(masterOutput, slaveOutput, step.getKeys(), masterMetadata, slaveMetadata, sameTable),
                        generator.configuration, generator.asm, masterMetadata, slaveMetadata);
            }
            if (isMarkout) {
                final MarkoutJoinDescriptor markout = new MarkoutJoinDescriptor(slaveInput, masterMetadata, slaveMetadata,
                        masterOutput.getColumnIndexById(step.getMarkoutTimestampColumnId()), slaveOutput.getColumnIndexById(step.getMarkoutSequenceColumnId()));
                slaveInput = null;
                operators.add(markout);
                markout.describe(scope);
                source = masterInput;
                masterInput = null;
            } else if (kind.isTemporal()) {
                // a time series join matches by keys alone, and its other conditions filter the joined rows
                assert stepFilter == null && step.getNullKeyCheck() == null;
                if (isAsof) {
                    final AsofJoinDescriptor asof = new AsofJoinDescriptor(generator.mapConfiguration, masterInput, slaveInput, masterMetadata, masterOutput,
                            slaveMetadata, kind == JoinKind.LT, keys, step.getKeyCheck(), step.getToleranceInterval());
                    masterInput = slaveInput = null;
                    source = asof;
                    asof.describe(scope);
                } else {
                    final SpliceJoinDescriptor splice = new SpliceJoinDescriptor(generator.mapConfiguration, masterInput, slaveInput, masterMetadata,
                            slaveMetadata, keys);
                    masterInput = slaveInput = null;
                    source = splice;
                    splice.describe(scope);
                }
            } else {
                final RecordMetadata buildMasterMetadata = isConsumingMark ? logicalMasterMetadata : masterMetadata;
                final BoundExpression probeFilter = isCarryingMark ? null : stepFilter;
                final HashBuildDescriptor build = new HashBuildDescriptor(generator.mapConfiguration, slaveInput, buildMasterMetadata, slaveMetadata, kind,
                        buildSide(step), keys, joinValueTypes(), step.visitsNewestMatchFirst(), false, false, step.getNullKeyMatch(),
                        isMasterMarked, null, localBuild != null ? localBuild.getHandle() : null, null);
                slaveInput = null;
                final HashJoinDescriptor hashStep;
                try {
                    hashStep = new HashJoinDescriptor(masterInput, build, kind, buildSide(step), probeFilter != null, isOuterCross ? gate : null);
                } catch (Throwable th) {
                    Misc.free(build, th);
                    throw th;
                }
                masterInput = null;
                source = hashStep;
                hashStep.describe(scope);
                // the mark behind the columns of the RIGHT or FULL step (or carried past intervening INNER steps),
                // whose rows without a master row join the NULL row without evaluating the residual
                final int markColumn = isConsumingMark ? logicalMasterMetadata.getColumnCount() : -1;
                final HashProbeDescriptor probe = new HashProbeDescriptor(build.getHandle(), build.canReadAhead(), false, probeMetadata, probeFilter,
                        step.getOutput(), markColumn, step.getNullKeyCheck(), masterOutput, buildMasterMetadata, step.getSlaveNullKeyCheck(), slaveOutput,
                        slaveMetadata, keys, null);
                operators.add(probe);
                probe.describe(scope);
            }
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            Misc.free(masterInput, th);
            Misc.free(slaveInput, th);
            throw th;
        }
        String operation = isMarkout ? "Markout Horizon Join" : joinOperation(kind, isKeyed);
        if (isAsof && !isMarkout) {
            operation += " Sweep";
        }
        ExplainNode node = generator.subqueries.withJoinSubqueries(new ExplainNode(operation).output(step.getOutput()), step).choice(stage);
        if (isKeyed) {
            node.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
        }
        if (step.getToleranceInterval() != Numbers.LONG_NULL) {
            node.predicate("tolerance", generator.explainer.toleranceText(step.getToleranceInterval(), ColumnType.getHigherPrecisionTimestampType(
                    masterMetadata.getColumnType(masterMetadata.getTimestampIndex()), slaveMetadata.getColumnType(slaveMetadata.getTimestampIndex()))));
        }
        if (stepFilter != null) {
            node.predicate("filter", generator.printer.expressionText(stepFilter));
        }
        // the drivers of a local build are those of the scan the build reads, which run as the query's workers
        node.child(masterNode).child(localBuild != null
                ? new ExplainNode("Hash Build").workers(state.parallelism().getDrivers()).output(slaveOutput).child(slaveNode) : slaveNode);
        RecordMetadata rowMetadata = metadata;
        try {
            if (isMasterMarked) {
                final GenericRecordMetadata marked = GenericRecordMetadata.copyOfNew(metadata);
                marked.add(new TableColumnMetadata(uniqueName(metadata, "mark"), ColumnType.BOOLEAN));
                rowMetadata = marked;
            } else if (isCarryingMark) {
                final int markIndex = masterMetadata.getColumnCount() - 1;
                final GenericRecordMetadata reordered = GenericRecordMetadata.copyOfNew(metadata);
                reordered.add(TableColumnMetadata.copyOf(probeMetadata, markIndex, uniqueName(metadata, "mark")));
                final IntList inputIndexes = new IntList(probeMetadata.getColumnCount());
                for (int i = 0, n = probeMetadata.getColumnCount(); i < n; i++) {
                    if (i != markIndex) {
                        inputIndexes.add(i);
                    }
                }
                inputIndexes.add(markIndex);
                final ColumnSelectionDescriptor carry = new ColumnSelectionDescriptor(reordered, inputIndexes);
                operators.add(carry);
                carry.describe(state.scope());
                rowMetadata = reordered;
                if (stepFilter != null) {
                    operators.add(generator.describeFilter(stepFilter, FilterPlan.Algorithm.SERIAL, step.getOutput(), metadata, rowMetadata, null, null, null));
                }
            }
            if (filter != null) {
                operators.add(generator.describeFilter(filter, step.getFilterAlgorithm(), step.getOutput(),
                        isMasterMarked || isCarryingMark ? metadata : rowMetadata, rowMetadata, null, null, null));
                node = generator.subqueries.withSubqueries(new ExplainNode("Filter").predicate("filter", generator.printer.expressionText(filter)).output(step.getOutput()), filter).child(node);
            }
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            throw th;
        }
        return filtered(step, new Subplan(PipelineDescriptor.of(source, operators), rowMetadata, node));
    }

    /**
     * The joined rows of the join's steps up to {@code step}, or none when the filter of the step's joined rows folds to
     * false, as legacy empties the join so far.
     */
    private Subplan filtered(JoinInput step, Subplan joined) {
        return step.getFilterAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE ? generator.emptied(joined, step.getOutput()) : joined;
    }

    private Subplan unnestStep(JoinPlan join, int position, Subplan master, StageChoice stage) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final UnnestSpec spec = step.getUnnest();
        final OutputSchema masterOutput = steps.getQuick(position - 1).getOutput();
        final RecordMetadata masterMetadata = master.metadata();
        final ObjList<BoundExpression> expressions = spec.getExpressions();
        final OutputSchema elements = spec.getOutput();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final GenericRecordMetadata elementMetadata = new GenericRecordMetadata();
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>();
        try {
            if (!spec.isStandalone()) {
                addJoinColumns(metadata, masterMetadata, position == 1 ? steps.getQuick(0).getBindingAlias() : null);
                metadata.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position) ? masterMetadata.getTimestampIndex() : -1);
            }
            final CharSequence alias = step.getBindingAlias();
            for (int i = 0, n = elements.getColumnCount(); i < n; i++) {
                final String name = SqlUtil.toColumnName(elements.getColumnName(i));
                elementMetadata.add(new TableColumnMetadata(name, elements.getColumnType(i)));
                metadata.add(new TableColumnMetadata(uniqueName(metadata, alias != null ? alias + "." + name : name), elements.getColumnType(i)));
            }
            final UnnestDescriptor unnest = new UnnestDescriptor(spec, masterOutput, masterMetadata, elementMetadata,
                    spec.isStandalone() ? 0 : masterMetadata.getColumnCount(), generator.configuration.getJsonUnnestMaxValueSize());
            operators.add(unnest);
            unnest.describe(state.scope());
            ExplainNode node = generator.subqueries.withSubqueries(new ExplainNode("Unnest")
                    .detail("expressions", generator.printer.expressionsText(expressions))
                    .detail("columns", generator.printer.outputNamesText(elements)), spec);
            if (spec.hasOrdinality()) {
                node.detail("ordinality", "true");
            }
            node.choice(stage).output(step.getOutput()).child(master.node());
            final BoundExpression filter = step.getJoinedRowFilter();
            if (filter != null) {
                operators.add(generator.describeFilter(filter, step.getFilterAlgorithm(), step.getOutput(), metadata, metadata, null, null, null));
                node = generator.subqueries.withSubqueries(new ExplainNode("Filter").predicate("filter", generator.printer.expressionText(filter)).output(step.getOutput()), filter).child(node);
            }
            return new Subplan(PipelineDescriptor.of(master.pipeline(), operators), metadata, node);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(master.pipeline(), th);
            throw th;
        }
    }

    /**
     * Adds the columns of an input of a join step, named as legacy's join metadata names them.
     */
    static void addJoinColumns(GenericRecordMetadata metadata, RecordMetadata input, @Nullable CharSequence alias) {
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            final String name = input.getColumnName(i);
            metadata.add(TableColumnMetadata.copyOf(input, i, alias != null ? alias + "." + name : name));
        }
    }

    static String joinOperation(JoinKind kind, boolean isKeyed) {
        return switch (kind) {
            case ASOF -> "Asof Join";
            case LT -> "Lt Join";
            case SPLICE -> "Splice Join";
            case LEFT_OUTER -> isKeyed ? "Hash Left Join" : "Nested Loop Left Join";
            case RIGHT_OUTER -> isKeyed ? "Hash Right Join" : "Nested Loop Right Join";
            case FULL_OUTER -> isKeyed ? "Hash Full Join" : "Nested Loop Full Join";
            case OUTER_CROSS -> "Outer Cross Join";
            case OUTER_LEFT -> "Outer Left Join";
            default -> isKeyed ? "Hash Join" : "Cross Join";
        };
    }

    /**
     * The value of a key of a build: the first build row of the chain of the key.
     */
    static ArrayColumnTypes joinValueTypes() {
        final ArrayColumnTypes types = new ArrayColumnTypes();
        types.add(ColumnType.INT);
        return types;
    }

    /**
     * Generates the steps of a join in plan order, each over the rows of the steps before it, and the chain above the
     * last step. Each step takes an algorithm from the properties of its inputs, once, see
     * {@link JoinStepRules#choose}: the steps that run in drivers share the drivers of one segment until a step that
     * ends the segment, which the drivers of a table scan of the first step start, and a step that runs on one driver
     * takes the rows of the steps before it through an ordered gather; the next step that runs in drivers fans the
     * serial stage's batches out to drivers again. A RIGHT block join starts a segment of its own, which drives by its
     * right input, see {@link #rightBlockSegment}.
     */
    Subplan joinSubplan(JoinPlan join, int base) throws SqlException {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final int n = steps.size();
        final int drivers = state.parallelism().getDrivers();
        final BoundExpression drivenFilter = JoinStepRules.drivenFilter(steps);
        final String chainReason = JoinStepRules.chainReason(state.parallelism(),
                drivenFilter != null && generator.segments.isConsumerDemanded(drivenFilter, base, state.chain.size()));
        final ObjList<StepChoice> choices = new ObjList<>(n);
        // the join's first input is no step
        choices.add(null);
        for (int position = 1; position < n; position++) {
            final LogicalPlan stepInput = steps.getQuick(position).getInput();
            final ScanPlan rightScan = stepInput != null ? scanUnderFilter(PlanRules.joinInput(stepInput)) : null;
            final boolean isRightShared = rightScan != null && generator.sharedResults.isSharedUpTo(stepInput, rightScan);
            choices.add(JoinStepRules.choose(steps, position, state.parallelism(), chainReason, generator.planTables, isRightShared));
        }
        final Fusion aggregate = drivenAggregate(join, base);
        final int top = state.chain.size() - 1;
        // the projections above the join worth running in parallel: in the drivers of the join's last segment, where
        // every row reaches them, else on the owner, and behind a fan-out of a serial stage that ends the join, unless
        // the demand those plans pass on bounds a waiting filter of the join
        final int projections = drivers > 1 && chainReason == null ? parallelProjections(base, top) : top + 1;
        ProbeSegmentPlanner segment = null;
        Subplan joined = null;
        try {
            final StepAlgorithm firstAlgorithm = n > 1 ? choices.getQuick(1).algorithm() : StepAlgorithm.SERIAL;
            final boolean isFirstRightBlockJoin = n > 1 && isRightBlockJoin(steps.getQuick(1), firstAlgorithm);
            final ScanPlan candidateDriving = n > 1 && !isFirstRightBlockJoin ? drivingScan(steps, firstAlgorithm) : null;
            final ScanPlan driving = candidateDriving != null
                    && !generator.sharedResults.isSharedUpTo(steps.getQuick(0).getInput(), candidateDriving)
                    ? candidateDriving : null;
            if (driving != null) {
                segment = new ProbeSegmentPlanner(generator, join, driving, choices.getQuick(1).stage().workers());
            } else if (n > 1 && steps.getQuick(1).getJoinType() == JoinKind.SPLICE) {
                joined = generator.deferredInput(steps.getQuick(0).getInput(), false);
            } else if (!isFirstRightBlockJoin) {
                // the scan of a master the first step may build collects it in its drivers when the execution builds it
                joined = generator.subplan(steps.getQuick(0).getInput(), null,
                        firstAlgorithm == StepAlgorithm.HASH_PROBE && isMasterBuildable(steps.getQuick(1)));
            }
            boolean hasActiveMark = false;
            Handle<HashJoinStep.BuildRowsGate> activeGate = null;
            for (int position = 1; position < n; position++) {
                final JoinInput step = steps.getQuick(position);
                final StepChoice choice = choices.getQuick(position);
                final StepAlgorithm algorithm = choice.algorithm();
                if (algorithm == StepAlgorithm.SERIAL) {
                    if (segment != null) {
                        final ProbeSegmentPlanner probes = segment;
                        segment = null;
                        joined = probes.finish(null, base, top + 1);
                    }
                    final Subplan master = joined;
                    joined = null;
                    final int markConsumer = markConsumerOf(steps, position);
                    if (markConsumer >= 0) {
                        assert !hasActiveMark && activeGate == null;
                        final boolean isCross = steps.getQuick(markConsumer).getJoinType() == JoinKind.OUTER_CROSS;
                        activeGate = isCross ? new Handle<>("build rows gate") : null;
                        hasActiveMark = true;
                        joined = joinStep(join, position, master, true, false, activeGate, choice.stage());
                    } else if (step.getJoinType().isMasterNullExtensionRead()) {
                        assert hasActiveMark;
                        final Handle<HashJoinStep.BuildRowsGate> gate = activeGate;
                        activeGate = null;
                        hasActiveMark = false;
                        joined = joinStep(join, position, master, false, false, gate, choice.stage());
                    } else {
                        joined = joinStep(join, position, master, false, hasActiveMark, null, choice.stage());
                    }
                } else if (isRightBlockJoin(step, algorithm)) {
                    assert !hasActiveMark;
                    if (segment != null) {
                        final ProbeSegmentPlanner probes = segment;
                        segment = null;
                        joined = probes.finish(null, base, top + 1);
                    }
                    final Subplan master = joined;
                    joined = null;
                    segment = rightBlockSegment(join, position, master, choice.stage().workers());
                } else {
                    if (segment == null) {
                        final Subplan master = joined;
                        joined = null;
                        segment = new ProbeSegmentPlanner(generator, join, master, choice.stage().workers());
                    }
                    // the drivers of the scan count the rows the last probe would join for a global count() over the join
                    segment.add(algorithm, position, aggregate != null && !aggregate.isPartitioned() && LogicalPlans.isCount(aggregate.plan())
                            && step.getJoinedRowFilter() == null && position == n - 1 && segment.canCount() && algorithm == StepAlgorithm.HASH_PROBE);
                    // the last segment finishes below, where its drivers may aggregate
                    if (segment.isEnded() && position < n - 1) {
                        final ProbeSegmentPlanner probes = segment;
                        segment = null;
                        joined = probes.finish(null, base, top + 1);
                    }
                }
            }
            if (segment != null) {
                final ProbeSegmentPlanner probes = segment;
                segment = null;
                if (aggregate != null && probes.isAggregating()) {
                    return probes.finish(aggregate, base, top + 1);
                }
                final int lowered = probes.canProject() ? projections : top + 1;
                // the pipeline owns the finished segment, on success or failure
                final Subplan finished = probes.finish(null, base, lowered);
                return generator.pipeline(finished.pipeline(), finished.metadata(), finished.node(), base, lowered - 1, null, null,
                        new ObjList<>(), new ObjList<>(), true);
            }
        } catch (Throwable th) {
            // the subplan of the steps so far passes to the next step or segment before anything can fail
            assert joined == null;
            Misc.free(segment, th);
            throw th;
        }
        final boolean distribute = !joined.pipeline().hasDeferredProjection();
        if (distribute && projections <= top) {
            return generator.segments.parallelProjection(joined, base, top, projections, drivers);
        }
        return generator.pipeline(joined.pipeline(), joined.metadata(), joined.node(), base, top, null, null,
                new ObjList<>(), new ObjList<>(), distribute);
    }
}
