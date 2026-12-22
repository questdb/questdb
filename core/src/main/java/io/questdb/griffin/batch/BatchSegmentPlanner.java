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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.lv.LiveViewInMemoryBuffer;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.IntervalModelTemplate;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.BatchAggregatePlanner.Fusion;
import io.questdb.griffin.batch.BatchAggregatePlanner.FusionInput;
import io.questdb.griffin.batch.BatchSetPlanner.SetScan;
import io.questdb.griffin.codegen.ScanFactoryGenerator;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchFallibility.canFail;
import static io.questdb.griffin.batch.BatchOperatorLowering.isScanResidual;
import static io.questdb.griffin.batch.BatchRuntime.BATCH_ROW_COUNT;
import static io.questdb.griffin.batch.PlanRules.hasUnstableStage;
import static io.questdb.griffin.batch.PlanRules.isDriverStage;
import static io.questdb.griffin.batch.PlanRules.isGate;
import static io.questdb.griffin.batch.PlanRules.isIndexRead;
import static io.questdb.griffin.batch.PlanRules.isIndexedLatestBy;
import static io.questdb.griffin.batch.PlanRules.isParallelScalarPredicate;
import static io.questdb.griffin.batch.PlanRules.isSerial;

/**
 * Plans the scans and the driver segments that read them, and the table function sources, for {@link BatchPlanGenerator}.
 */
final class BatchSegmentPlanner {
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    BatchSegmentPlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    private static GenericRecordMetadata functionMetadata(FunctionSourcePlan plan, RecordMetadata source) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        if (plan.getRecordName() != null) {
            metadata.add(new TableColumnMetadata(SqlUtil.toColumnName(plan.getRecordName()), ColumnType.RECORD, source));
        } else {
            final IntList indexes = plan.getSourceColumnIndexes();
            for (int i = 0; i < indexes.size(); i++) {
                metadata.add(source.getColumnMetadata(indexes.getQuick(i)));
            }
            metadata.setTimestampIndex(PhysicalProperties.timestampIndex(plan));
        }
        return metadata;
    }

    /**
     * The arguments of a table function call as written; the parser stores more than two in reverse.
     */
    private static ObjList<CharSequence> callArguments(@Nullable ExpressionNode call) {
        final ObjList<CharSequence> arguments = new ObjList<>();
        if (call != null) {
            for (int i = 0, n = call.paramCount; i < n; i++) {
                final ExpressionNode argument = n == 1 ? call.rhs : n == 2 ? (i == 0 ? call.lhs : call.rhs) : call.args.getQuick(n - 1 - i);
                final StringSink text = new StringSink();
                if (argument.paramCount == 1 && Chars.equals(argument.token, "-") && argument.rhs.type == ExpressionNode.CONSTANT) {
                    // a negative literal, which the parse tree holds as a minus over the constant
                    text.put('-');
                    argument.rhs.toSink(text);
                } else {
                    argument.toSink(text);
                }
                arguments.add(text);
            }
        }
        return arguments;
    }

    private static @Nullable IntHashSet lateFilterColumns(BoundExpression predicate, OutputSchema input) {
        final IntHashSet columns = new IntHashSet();
        predicate.walk(expression -> {
            if (expression instanceof ColumnExpression column) {
                columns.add(input.getColumnIndexById(column.getColumnId()));
            }
            return TreeWalk.CONTINUE;
        });
        return columns.size() > 0 && columns.size() < input.getColumnCount() && !columns.contains(-1) ? columns : null;
    }

    private static boolean canSampleIndex(ScanPlan scan) {
        if (scan.getIndexRead() == ScanPlan.IndexRead.COVERING || scan.getIndexOrder() == IndexOrder.KEY
                || scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME) {
            return false;
        }
        if (scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_PATTERN) {
            final FunctionExpression pattern = scan.getKeyPattern();
            final FunctionExpression positive = pattern.getArgumentCount() == 1 ? (FunctionExpression) pattern.argumentAt(0) : pattern;
            return positive.argumentAt(0) instanceof ColumnExpression && isSampleKey(positive.argumentAt(1));
        }
        final ObjList<BoundExpression> values = switch (scan.getAccessPath()) {
            case SYMBOL_INDEX -> scan.getIndexKeys();
            case EXCLUDED_SYMBOL_INDEX -> scan.getExcludedKeys();
            default -> null;
        };
        if (values == null) {
            return false;
        }
        for (int i = 0, n = values.size(); i < n; i++) {
            final BoundExpression value = values.getQuick(i);
            if (!isSampleKey(value)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSampleKey(BoundExpression value) {
        return value instanceof BindVariableExpression
                || value instanceof ConstantExpression literal && literal.isLiteral() && literal.getSource() == null;
    }

    private static GenericRecordMetadata scanMetadata(ScanPlan scan, PlanTable table) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = scan.getOutput().getColumnCount(); i < n; i++) {
            final int sourceIndex = scan.getSourceColumnIndexes().getQuick(i);
            metadata.add(table.newColumnMetadata(sourceIndex, table.getColumnName(sourceIndex)));
        }
        metadata.setTimestampIndex(PhysicalProperties.timestampIndex(scan));
        return metadata;
    }

    /**
     * The explain node of the source of {@code factory}, which is freed on failure.
     */
    private static ExplainNode explain(RecordCursorFactory factory, ObjList<CharSequence> arguments, SqlExecutionContext executionContext) {
        try {
            return CursorBatchSource.explain(factory, arguments, executionContext);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
    }

    /**
     * Generates the driver segment over the scan and the chain above it: {@code residual}, when it can run in parallel,
     * and the filters and projections next to the scan run in parallel drivers. The scan is {@code described}, which
     * the segment takes on success or failure. {@code candidatePredicate} is the residual a latest read through the index
     * evaluates in each driver's source. {@code leaf} is the plan the scan reads: a table, or a table function, which
     * {@code sourceNode} describes. With {@code isBuildInput}, a segment that runs every stage of the chain in its
     * drivers delivers to the local sinks of the hash build that reads it, which takes it as {@link Subplan#localBuild()}.
     */
    private Subplan segmentSubplan(TableScanDescriptor described, LogicalPlan leaf, @Nullable ExplainNode sourceNode,
                                   OutputSchema output, @Nullable BoundExpression gate, @Nullable BoundExpression residual,
                                   @Nullable BoundExpression candidatePredicate, int base, @Nullable SetScan set,
                                   boolean isBuildInput) throws SqlException {
        final ScanPlan scan = leaf instanceof ScanPlan table ? table : null;
        final RecordMetadata scanMetadata = described.getMetadata();
        final boolean isIndexed = described.isIndexed();
        final boolean isUpdate = described.isUpdate();
        final boolean sharedScalar = residual != null && isParallelScalarPredicate(residual);
        final boolean fetchIndexRows = scan != null && isIndexed && scan.getIndexOrder() == IndexOrder.KEY && !isUpdate;
        final boolean isResidualParallel = !fetchIndexRows && (residual == null || (!isSerial(residual) || sharedScalar)
                && !isConsumerDemanded(residual, base, state.chain.size()));
        boolean preservesScanSize = residual == null && gate == null && !isIndexed;
        boolean sharesScalars = sharedScalar && isResidualParallel;
        int consumerTop = state.chain.size() - 1;
        while (isResidualParallel && consumerTop >= base && (isDriverStage(state.chain.getQuick(consumerTop))
                || isSharedScalarFilter(state.chain.getQuick(consumerTop)))
                && !(state.chain.getQuick(consumerTop) instanceof FilterPlan filter && isConsumerDemanded(filter.getPredicate(), base, consumerTop))) {
            preservesScanSize &= state.chain.getQuick(consumerTop) instanceof ProjectPlan;
            sharesScalars |= isSharedScalarFilter(state.chain.getQuick(consumerTop));
            consumerTop--;
        }
        final OutputSchema segmentOutput = consumerTop < state.chain.size() - 1 ? state.chain.getQuick(consumerTop + 1).getOutput() : output;
        final boolean countFromScan = set == null && preservesScanSize && consumerTop >= base
                && state.chain.getQuick(consumerTop) instanceof AggregatePlan aggregate && LogicalPlans.isCount(aggregate);
        final Parallelism parallelism = state.parallelism();
        final String serialReason = countFromScan ? "counts the rows the scan reports"
                : parallelism.getWalReason() != null ? parallelism.getWalReason()
                : candidatePredicate != null && isSerial(candidatePredicate) ? "evaluates the latest by predicate in scan order" : null;
        final StageChoice choice = serialReason != null ? parallelism.serial(serialReason) : parallelism.parallel(null);
        final int driverCount = choice.workers();
        final int batchRows = scanBatchRows(scan);
        final BoundExpression consumerResidual = gate != null ? gate : isResidualParallel ? null : residual;
        final boolean isFrameFilter = consumerResidual != null && batchRows == Integer.MAX_VALUE && consumerResidual.isVolatile()
                && !SqlExecutionRequirements.requiresLiveWalProgress(consumerResidual);
        final LogicalPlan boundary = consumerTop < state.chain.size() - 1 ? state.chain.getQuick(consumerTop + 1) : leaf;
        final ObjList<OperatorDescriptor<?>> driverStages = new ObjList<>();
        final BatchLatestPredicate.Descriptor predicate = candidatePredicate != null
                ? new BatchLatestPredicate.Descriptor(candidatePredicate, output, scanMetadata) : null;
        SegmentDescriptor segment = null;
        final BoundExpression firstPredicate = scan == null && consumerTop < state.chain.size() - 1 && state.chain.getLast() instanceof FilterPlan filter
                ? filter.getPredicate() : residual;
        final IntHashSet filterColumns = firstPredicate != null && isResidualParallel && batchRows == BATCH_ROW_COUNT
                && !isIndexed && !isUpdate ? lateFilterColumns(firstPredicate, output) : null;
        RecordMetadata metadata;
        final ScanConsumer consumer;
        ObjList<OperatorDescriptor<?>> preparation = null;
        try {
            final BoundExpression driverResidual = isResidualParallel ? residual : null;
            if (sharesScalars) {
                if (sharedScalar) {
                    generator.subqueries.prepareShared(residual);
                }
                // the filter of the scan's residual reads the sub-queries of the residual
                for (int i = state.chain.size() - 1; i > consumerTop; i--) {
                    if (isSharedScalarFilter(state.chain.getQuick(i)) && !isScanResidual((FilterPlan) state.chain.getQuick(i), scan)) {
                        generator.subqueries.prepareShared(((FilterPlan) state.chain.getQuick(i)).getPredicate());
                    }
                }
            }
            metadata = scanStages(scan, scanMetadata, output, driverResidual, consumerTop, driverCount > 1, driverCount > 1, filterColumns, driverStages, true);
            consumer = scanConsumer(described, scan, segmentOutput, metadata, driverStages, boundary, base, consumerTop, set, batchRows,
                    serialReason == null && gate == null && isResidualParallel, driverCount > 1, !sharesScalars,
                    isBuildInput && gate == null && !fetchIndexRows && isResidualParallel && consumerTop < base);
            final RecordMetadata driverOutput = consumer.addStage(metadata, driverStages);
            final SampleConsumer sample = consumer instanceof SampleConsumer buckets ? buckets : null;
            if (sample != null && sample.plan.getOffset() == null) {
                // A second copy on the same snapshot finds the first observation that anchors all drivers' buckets.
                preparation = new ObjList<>();
                metadata = scanStages(scan, scanMetadata, output, driverResidual, consumerTop, false, false, null, preparation, false);
            }
            final ExplainNode scanNode = described.show(scan == null ? sourceNode : generator.explainer.explainScan(scan, residual != null
                    && isResidualParallel || candidatePredicate != null, state.context().isOverriddenIntrinsics(scan.getTableToken())));
            if (candidatePredicate != null) {
                generator.subqueries.withSubqueries(scanNode, candidatePredicate);
            }
            final ExplainNode consumerNode = consumer.explain(segmentOutput);
            if (consumerNode != null) {
                driverStages.getLast().show(consumerNode);
            }
            // the owner evaluates the residual its drivers do not over the rows in the order they reach it
            final BatchDelivery delivery = consumer.delivery != null ? consumer.delivery
                    : generator.deliveries.of(boundary).toSerialConsumer(consumerResidual == null || !canFail(leaf, consumerResidual));
            segment = new SegmentDescriptor(generator.configuration, described, driverStages, driverOutput, batchRows,
                    delivery, choice, consumer.destination.isLocal(), consumer.tracksRows(), preparation,
                    sample != null ? sample.buckets : null, predicate, set != null && set.aggregate().kind.isUnion());
            if (driverCount > 1 && !consumer.destination.isLocal()) {
                segment.show(gather(delivery, driverCount, consumer.gatherNote(), segmentOutput));
            }
            if (scan != null && !state.context().isOverriddenIntrinsics(scan.getTableToken()) && canSampleIndex(scan)) {
                state.adaptiveIndexes.add(segment.sampleIndex());
            }
            if (set != null && !set.building()) {
                set.aggregate().addLanes(segment.getHandle(), driverCount);
            }
        } catch (Throwable th) {
            if (segment != null) {
                Misc.free(segment, th);
            } else {
                Misc.free(described, th);
                Misc.freeObjList(preparation, th);
                Misc.freeObjList(driverStages, th);
            }
            throw th;
        }
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>();
        if (fetchIndexRows) {
            operators.add(new IndexFetchDescriptor(segment.getTableScanHandle(), scan.getOutput().getColumnIndexById(scan.getIndexColumnId())));
        }
        if (consumerResidual != null) {
            assert scan != null;
            try {
                if (isFrameFilter) {
                    segment.getReadPath().require(ReadPathPolicy.Reason.SCAN_FRAMES);
                    final FrameFilterDescriptor filter = new FrameFilterDescriptor(consumerResidual, segmentOutput, metadata);
                    operators.add(filter);
                } else {
                    operators.add(generator.describeFilter(consumerResidual, gate != null ? scan.getResidualAlgorithm() : null, segmentOutput, metadata));
                }
            } catch (Throwable th) {
                Misc.freeObjList(operators, th);
                Misc.free(segment, th);
                throw th;
            }
            operators.getLast().show(generator.subqueries.withSubqueries(new ExplainNode("Filter").predicate("filter",
                    generator.printer.expressionText(consumerResidual)).output(segmentOutput), consumerResidual));
        }
        try {
            metadata = consumer.finish(segment, metadata, operators, driverCount);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        final Subplan subplan = generator.pipeline(segment, metadata, base, consumer.remainingTop, scan, segment, operators,
                consumer.destination == ScanDestination.GROUP_PARTITIONS);
        return consumer.destination == ScanDestination.HASH_BUILD ? subplan.withLocalBuild(segment) : subplan;
    }

    /**
     * Describes the filters and projections common to the scan drivers and a SAMPLE BY preparation, which EXPLAIN shows
     * with {@code isShown}. {@code sharesKeys}: the filters of the drivers share the symbol keys the first one matches;
     * {@code sharesScalars}: they share the values of the scalar sub-queries the first one reads.
     */
    private RecordMetadata scanStages(@Nullable ScanPlan scan, RecordMetadata metadata, OutputSchema output, @Nullable BoundExpression residual,
                                      int top, boolean sharesKeys, boolean sharesScalars, @Nullable IntHashSet lateColumns,
                                      ObjList<OperatorDescriptor<?>> stages, boolean isShown) throws SqlException {
        if (residual != null) {
            addFilter(residual, null, output, metadata, stages, sharesKeys, sharesScalars, lateColumns);
        }
        for (int i = state.chain.size() - 1; i > top; i--) {
            final LogicalPlan stage = state.chain.getQuick(i);
            if (stage instanceof FilterPlan filter && !isScanResidual(filter, scan)) {
                addFilter(filter.getPredicate(), filter.getAlgorithm(), filter.getChild().getOutput(), metadata, stages, sharesKeys, sharesScalars,
                        lateColumns);
                if (isShown) {
                    generator.lowering.explain(filter, null, stages.getLast());
                }
            } else {
                metadata = generator.lowering.lower(stage, scan, null, metadata, stages, isShown);
            }
        }
        return metadata;
    }

    /** Binds the consumer before adding its stages. Its eligibility can depend on the physical projections above the scan. */
    private ScanConsumer scanConsumer(TableScanDescriptor described, @Nullable ScanPlan scan, OutputSchema output, RecordMetadata metadata,
                                      ObjList<OperatorDescriptor<?>> stages, LogicalPlan boundary, int base, int top, @Nullable SetScan set,
                                      int batchRows, boolean canFuse, boolean isParallel, boolean canPrepare, boolean localBuild) {
        if (set != null) {
            return new SetLaneConsumer(top, set, generator.deliveries.of(set.aggregate().aggregate.plan().getChild()));
        }
        if (canFuse && top >= base) {
            final LogicalPlan next = state.chain.getQuick(top);
            // the scan of a table by its page frames, or of a table function whose provider serves page frames, which
            // the scan reads in its order and gives its rows the ids of their frames, see MorselSource#setRowIds
            if (scan == null || scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES) {
                final Fusion fusion = Fusion.choose(next, described.isRowBackward() ? FusionInput.BACKWARD_SCAN : FusionInput.FORWARD_SCAN);
                // A keyless floating reduction fixes the same morsels at every driver count.
                if (fusion != null && (isParallel || fusion.fixesMorsels())) {
                    if (fusion.isPartitioned()) {
                        // Each partition must receive its rows in order even if a later stage sorts the result.
                        return new ScanConsumer(top, ScanDestination.GROUP_PARTITIONS, BatchDelivery.ordered("Group By"));
                    }
                    if (fusion.fixesMorsels()) {
                        described.fixFrames();
                    }
                    return new GroupConsumer(top, fusion, generator.deliveries.of(boundary));
                }
                if (isParallel && !described.isRowBackward() && next instanceof AggregatePlan aggregate) {
                    final BatchTokenCandidates.Descriptor candidates = BatchTokenCandidates.describe(aggregate);
                    if (candidates != null) {
                        return new TokenCandidatesConsumer(top, candidates);
                    }
                }
                if (isParallel && next instanceof SampleByPlan sample && canPrepare && described.supportsFilteredRewind() && !described.isRowBackward()
                        && generator.aggregates.canMergeSample(sample, base, top, output)
                        && canPrepareSample(sample, output, metadata, stages, described.getMetadata().getTimestampIndex())) {
                    return new SampleConsumer(top, sample);
                }
            }
            if (isParallel && next instanceof SortPlan sort && batchRows == BATCH_ROW_COUNT && !generator.lowering.indexOrdersLeadingKey(sort, scan)
                    && generator.lowering.supportsTopKCandidates(sort)) {
                return new TopKConsumer(top, sort, scan);
            }
        }
        return localBuild ? new ScanConsumer(top, ScanDestination.HASH_BUILD, generator.deliveries.of(boundary))
                : new ScanConsumer(top, ScanDestination.OWNER, null);
    }

    /** Follows the bucket timestamp through the described stages to the designated timestamp of the scan. */
    private static boolean canPrepareSample(SampleByPlan sample, OutputSchema output, RecordMetadata metadata,
                                            ObjList<OperatorDescriptor<?>> stages, int scanTimestamp) {
        int column = sample.isTimestampRequired() ? metadata.getTimestampIndex() : output.getColumnIndexById(sample.getTimestampColumnId());
        for (int i = stages.size() - 1; i >= 0 && column >= 0; i--) {
            final BatchTraits traits = stages.getQuick(i).traits();
            column = traits.isStream() && traits.canReadAhead() ? traits.inputColumn(column) : -1;
        }
        return column >= 0 && column == scanTimestamp;
    }

    /**
     * Whether a predicate that waits, under the chain's plans {@code [top, below)}, runs where its consumer's demand
     * reaches it, so that it evaluates no row the consumer does not read, see {@link BatchOperator#demand}: the stage of
     * every plan above it passes the demand on, see {@link BatchStageRule#passesDemand}.
     */
    boolean isConsumerDemanded(BoundExpression predicate, int top, int below) {
        if (!SqlExecutionRequirements.requiresLiveWalProgress(predicate)) {
            return false;
        }
        for (int i = top; i < below; i++) {
            if (!(state.chain.getQuick(i) instanceof UnaryPlan stage) || !BatchStageRule.of(stage).passesDemand(stage)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The label of the gather that delivers the output of {@code drivers} drivers to a consumer on the segment's owner:
     * an ordered gather that {@code order} names, or one that hands over ready batches.
     */
    static ExplainNode gather(BatchDelivery delivery, int drivers, String order, OutputSchema output) {
        final String name = delivery.mode() == BatchDelivery.Mode.ORDERED ? "Ordered Gather" : "Gather";
        return new ExplainNode(name).workers(drivers).note(delivery.gatherNote(order)).output(output);
    }

    private int scanBatchRows(@Nullable ScanPlan scan) {
        int stages = state.hasUnstableUpdateSet() ? 1 : 0;
        if (scan != null && hasUnstableStage(scan)) {
            stages++;
        }
        for (int i = state.chain.size() - 1; stages < 2 && i >= 0; i--) {
            if (hasUnstableStage(state.chain.getQuick(i))) {
                stages++;
            }
        }
        if (stages < 2) {
            return BATCH_ROW_COUNT;
        }
        return scan != null && !scan.isUpdate() && hasUnstableStage(scan) && state.context().isParallelFilterEnabled()
                && (scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES || scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_PATTERN
                || scan.getIndexRead() == ScanPlan.IndexRead.COVERING) ? Integer.MAX_VALUE : 1;
    }

    /**
     * The runtime intervals of the scan, which values of the execution bound, such as bind variables, {@code now()} or
     * the range of a materialized view refresh: the planner extracts them only to record their template, from which
     * every execution builds its own, see {@link ScanDescriptor#frames}, and frees the functions the extraction built,
     * whose sub-queries stand in, see {@link FunctionInstantiator#beginSubqueryStandIns}: the scan claims the plans of
     * those sub-queries, which its executions read, see {@link SubqueryCatalog#claim}. The extraction neither shares
     * the value of a scalar sub-query bound with the consumers of that sub-query nor parks a declined bound for them,
     * since no consumer builds as the plan is described: each execution shares its own.
     */
    private RuntimeIntervals runtimeIntervals(ScanPlan scan, PlanTable table) throws SqlException {
        assert scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME;
        final FunctionInstantiator instantiator = generator.functionInstantiator;
        final int sharedBoundMark = instantiator.getSharedBoundMark();
        // the bounds an earlier extraction built belong to another scan
        generator.intervalBounds.takeSuspendable();
        generator.intervalBounds.beginTemplate();
        RuntimeIntrinsicIntervalModel model = null;
        Throwable failure = null;
        instantiator.beginSubqueryStandIns(generator.subqueries.claims());
        try {
            model = generator.extractIntervals(scan, table.getPartitionedBy(), state.context());
            final boolean isWaiting = generator.intervalBounds.takeSuspendable();
            final IntervalModelTemplate template = generator.intervalBounds.takeTemplate(model, table.getPartitionedBy(), isWaiting);
            return new RuntimeIntervals(state.context().getCairoEngine().getBatchTestHooks().isIntervalTemplateDeclined() ? null : template, isWaiting);
        } catch (Throwable th) {
            if (model == null) {
                generator.intervalBounds.takeTemplate(null, table.getPartitionedBy(), false);
            }
            failure = th;
            throw th;
        } finally {
            instantiator.endSubqueryStandIns();
            final Throwable primary = failure;
            failure = Misc.freeBestEffort(failure, model);
            failure = instantiator.releaseParkedSubqueries(failure, scan.getOutput());
            instantiator.releaseSharedBounds(sharedBoundMark);
            if (primary == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * The description of the index read of {@code scan}, over rows of {@code metadata}, or null for a scan of frames.
     */
    private @Nullable ScanDescriptor.Index describeIndex(ScanPlan scan, PlanTable table) {
        if (!isIndexRead(scan.getAccessPath()) && !isIndexedLatestBy(scan)) {
            return null;
        }
        final OutputSchema output = scan.getOutput();
        final int keyColumnIndex = output.getColumnIndexById(scan.getIndexColumnId());
        assert keyColumnIndex >= 0 : "the scan reads its key column";
        final boolean isKeyOrder = scan.getIndexOrder() == IndexOrder.KEY;
        final boolean isRankDescending = isKeyOrder && scan.getRequestedOrder().getDirections().getQuick(0) == SortDirection.DESCENDING;
        final int[] coveringMapping = scan.getIndexRead() == ScanPlan.IndexRead.COVERING
                ? ScanFactoryGenerator.buildCoveringMapping(table, scan.getSourceColumnIndexes().getQuick(keyColumnIndex), scan.getSourceColumnIndexes())
                : null;
        final int kind;
        ObjList<BoundExpression> values = new ObjList<>(0);
        FunctionExpression pattern = null;
        switch (scan.getAccessPath()) {
            case SORTED_SYMBOL_INDEX, LATEST_BY_ALL_INDEXED -> kind = IndexScan.KEYS_ALL;
            case SYMBOL_INDEX, LATEST_BY_VALUE, LATEST_BY_VALUES -> {
                kind = IndexScan.KEYS_VALUES;
                values = scan.getIndexKeys();
            }
            case EXCLUDED_SYMBOL_INDEX -> {
                kind = IndexScan.KEYS_EXCLUDED;
                values = scan.getExcludedKeys();
            }
            case SYMBOL_SUBQUERY, LATEST_BY_SUBQUERY -> kind = IndexScan.KEYS_SUBQUERY;
            default -> {
                kind = IndexScan.KEYS_PATTERN;
                pattern = scan.getKeyPattern();
            }
        }
        final boolean isLatest = isIndexedLatestBy(scan);
        boolean backward = isLatest || scan.getIndexDirection() == SortDirection.DESCENDING;
        if (!isLatest && scan.getScanDirection() != scan.getIndexDirection()) {
            for (int i = state.chainBase; i < state.chain.size(); i++) {
                if (state.chain.getQuick(i) instanceof SortPlan sort && generator.lowering.indexOrdersLeadingKey(sort, scan)) {
                    backward = scan.getScanDirection() == SortDirection.DESCENDING;
                    break;
                }
            }
        }
        final boolean isCoveringForced = scan.getIndexRead() == ScanPlan.IndexRead.COVERING && scan.hasHint(ScanPlan.HINT_FORCE_USE_COVERING);
        return new ScanDescriptor.Index(kind, keyColumnIndex, isCoveringForced, coveringMapping, values, pattern,
                pattern != null && MatchSymbolFunctionFactory.isNegatedPattern(pattern), isKeyOrder, isRankDescending, backward, isLatest);
    }

    /**
     * The description of the scan, with the facts of its table that planning read, and the template of its runtime
     * intervals, which the planner extracts here.
     */
    private ScanDescriptor describeScan(ScanPlan scan) throws SqlException {
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        assert accessPath != ScanPlan.AccessPath.EMPTY && accessPath != ScanPlan.AccessPath.POSTING_DISTINCT
                && accessPath != ScanPlan.AccessPath.UPDATE_STUB : accessPath;
        final PlanTable table = generator.planTables.of(scan);
        final RuntimeIntervals intervals = scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME ? runtimeIntervals(scan, table) : null;
        final int columnCount = scan.getOutput().getColumnCount();
        final IntList indexes = new IntList(columnCount);
        final IntList shifts = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            final int sourceIndex = scan.getSourceColumnIndexes().getQuick(i);
            indexes.add(sourceIndex);
            shifts.add(Numbers.msb(ColumnType.sizeOf(table.getColumnType(sourceIndex))));
        }
        final ScanDescriptor described = new ScanDescriptor(generator.readPaths, generator.configuration, scan, table.getTableDescriptor(),
                table.getPartitionedBy(), table.hasParquetPartitions(), table.getPartitionTableVersion(), scanMetadata(scan, table), indexes, shifts,
                describeIndex(scan, table), isTierRead(scan) ? scan.getTableToken() : null, scan.isUpdate() || scan == state.requiredRowIdScan,
                intervals != null ? intervals.template() : null, intervals != null && intervals.isWaiting());
        final CursorExpression keys = described.getKeySubquery();
        if (keys != null) {
            // the keys of an index read: the build generates the sub-query under the execution's context, as rows
            generator.subqueries.claim(keys.getSubquery(), false);
        }
        return described;
    }

    /**
     * Whether the scan reads a live view through its in-memory tier as well as its table: a scan of the view's rows in
     * scan order, as legacy routes, whose columns the tier stores. A LATEST ON over the view reads its table alone.
     */
    static boolean isTierRead(ScanPlan scan) {
        if (!scan.getTableToken().isLiveView() || scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES) {
            return false;
        }
        final OutputSchema output = scan.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!LiveViewInMemoryBuffer.isColumnTypeSupported(output.getColumnType(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Generates a table function source and the chain above it on one thread, as a source has no morsels to divide,
     * unless its rows come in page frames, which drivers read in parallel as they read a table's and, with
     * {@code isBuildInput}, collect into the hash build that reads them, see {@link BatchPlanGenerator#subplan}.
     */
    Subplan functionSourceSubplan(FunctionSourcePlan plan, int base, boolean isBuildInput) throws SqlException {
        state.hasExternalDataSource |= plan.hasExternalDataSource();
        final ExpressionNode call = generator.functionSources.getExpression(plan);
        // the sources keep the factory, which the source of the plan's first execution builds over
        final RecordCursorFactory factory = generator.functionSources.peekSourceFactory(plan, state.context());
        final RecordMetadata sourceMetadata = CursorBatchSource.metadataOf(factory, state.context());
        // a filter that folds to false over the source empties it instead, see BatchPlanGenerator#emptied
        if (state.chain.size() > base && state.chain.getLast() instanceof FilterPlan filter && filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE) {
            state.chain.setPos(state.chain.size() - 1);
        }
        final ObjList<CharSequence> arguments = callArguments(call);
        if (plan.getRecordName() != null) {
            if (factory instanceof BatchScanProvider provider) {
                final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
                final Subplan fields = segmentSubplan(new ProviderScanDescriptor(generator.readPaths, plan, sourceMetadata, null), plan, provider.explain(arguments),
                        plan.getRecordSchema(), null, null, null, state.chain.size(), null, false);
                final RecordSourceDescriptor records = new RecordSourceDescriptor(fields.pipeline(), sourceMetadata);
                records.show(new ExplainNode("Record Projection").output(metadata));
                return generator.pipeline(records, metadata, base, state.chain.size() - 1, null, null, new ObjList<>());
            }
            final IntList indexes = new IntList(sourceMetadata.getColumnCount());
            for (int i = 0, n = sourceMetadata.getColumnCount(); i < n; i++) {
                indexes.add(i);
            }
            final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
            final FunctionSourceDescriptor records = new FunctionSourceDescriptor(plan, indexes, true);
            // the source, under the projection of its records
            records.show(explain(factory, arguments, state.context()));
            records.show(new ExplainNode("Record Projection").output(metadata));
            return generator.pipeline(records, metadata, base, state.chain.size() - 1, null, null, new ObjList<>());
        }
        final IntList columnIndexes = plan.getSourceColumnIndexes();
        final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
        if (factory instanceof BatchScanProvider provider) {
            final int top = state.chain.size() - 1;
            // the drivers filter the rows, so the row groups that statistics prove hold no row can go unread
            final ProviderScanDescriptor described = new ProviderScanDescriptor(generator.readPaths, plan, metadata, top >= base
                    && state.chain.getQuick(top) instanceof FilterPlan filter && isDriverFilter(filter) && state.context().isParquetRowGroupPruningEnabled()
                    ? filter.getPredicate() : null);
            return segmentSubplan(described, plan, provider.explain(arguments).output(plan.getOutput()), plan.getOutput(), null, null, null,
                    base, null, isBuildInput);
        }
        final FunctionSourceDescriptor source = new FunctionSourceDescriptor(plan, columnIndexes, false);
        source.show(explain(factory, arguments, state.context()).output(plan.getOutput()));
        return generator.pipeline(source, metadata, base, state.chain.size() - 1, null, null, new ObjList<>());
    }

    /**
     * The projections of the chain from {@code top} down to {@code last} over the batches of {@code input}, a serial
     * stage, which a fan-out hands to the drivers that compute them, as many as each execution runs. Takes the
     * pipeline of {@code input}, on success or failure.
     */
    Subplan parallelProjection(Subplan input, int base, int top, int last, int drivers) throws SqlException {
        final ObjList<OperatorDescriptor<?>> stages = new ObjList<>();
        final FanOutSegmentDescriptor segment;
        RecordMetadata metadata = input.metadata();
        try {
            final ProjectPlan first = (ProjectPlan) state.chain.getQuick(top);
            final OutputSchema inputSchema = first.getChild().getOutput();
            final IntHashSet read = new IntHashSet();
            for (int i = 0; i < first.getExpressions().size(); i++) {
                first.getExpressions().getQuick(i).walk(expression -> {
                    if (expression instanceof ColumnExpression column) {
                        read.add(inputSchema.getColumnIndexById(column.getColumnId()));
                    }
                    return TreeWalk.CONTINUE;
                });
            }
            final int[] columns = new int[read.size()];
            for (int i = 0; i < columns.length; i++) {
                columns[i] = read.get(i);
            }
            for (int stage = top; stage >= last; stage--) {
                metadata = generator.lowering.lower(state.chain.getQuick(stage), null, null, metadata, stages, true);
            }
            // the lanes compute values, whose errors a serial execution raises in input order
            final BatchDelivery delivery = generator.deliveries.of(state.chain.getQuick(last)).toSerialConsumer(false);
            segment = new FanOutSegmentDescriptor(generator.configuration, input.pipeline(), input.metadata(), columns, stages, metadata, delivery, false,
                    drivers);
            segment.showLanes(new ExplainNode("Round Robin").workers(drivers).output(inputSchema));
            segment.show(gather(delivery, drivers, "restores input order", state.chain.getQuick(last).getOutput()));
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(input.pipeline(), th);
            throw th;
        }
        return generator.pipeline(segment, metadata, base, last - 1, null, null, new ObjList<>(), true);
    }

    Subplan scanSubplan(ScanPlan scan, int base, @Nullable SetScan set, boolean isBuildInput) throws SqlException {
        final BoundExpression gate = scan.getResidual() != null && isGate(scan.getResidualAlgorithm()) ? scan.getResidual() : null;
        final boolean isIndexedLatestBy = isIndexedLatestBy(scan);
        // a latest read through the index evaluates the residual itself, on the candidates of each key newest first
        final BoundExpression candidatePredicate = gate == null && isIndexedLatestBy ? scan.getResidual() : null;
        final BoundExpression residual = gate == null && !isIndexedLatestBy ? scan.getResidual() : null;
        return segmentSubplan(describeScan(scan), scan, null, scan.getOutput(), gate, residual, candidatePredicate, base, set, isBuildInput);
    }

    /**
     * Generates the read of a table that the plan proves empty, and the chain above it.
     */
    Subplan emptyScanSubplan(ScanPlan scan, int base) throws SqlException {
        final PlanTable table = generator.planTables.of(scan);
        final RecordMetadata metadata = scanMetadata(scan, table);
        final EmptyScanDescriptor empty = new EmptyScanDescriptor(scan, table.getTableDescriptor());
        empty.show(new ExplainNode("Empty Scan").table(scan.getTableToken().getTableName()).output(scan.getOutput()));
        return generator.pipeline(empty, metadata, base, state.chain.size() - 1, scan, null, new ObjList<>());
    }

    /**
     * Generates the scan of the target of a sequenced UPDATE, which reads no row, and the chain above it: each execution
     * builds its frames over the write metadata the statement validates against, as planning read it.
     */
    Subplan updateStubSubplan(ScanPlan scan, int base) throws SqlException {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final TableDescriptor table;
        try (TableRecordMetadata tableMetadata = state.context().getMetadataForWrite(scan.getTableToken(), scan.getMetadataVersion())) {
            table = ScanFactoryGenerator.updateStubTable(scan, tableMetadata, metadata);
        }
        final EmptyScanDescriptor empty = new EmptyScanDescriptor(scan, table);
        empty.show(new ExplainNode("Empty Scan").table(scan.getTableToken().getTableName()).output(scan.getOutput()));
        return generator.pipeline(empty, metadata, base, state.chain.size() - 1, scan, null, new ObjList<>());
    }

    /**
     * The scan of the distinct values of the key of the aggregate over {@code scan}, which lists the keys its posting
     * index holds in the scan's intervals, and the chain above the aggregate.
     */
    Subplan distinctKeysSubplan(ScanPlan scan, int base) throws SqlException {
        assert !scan.getTableToken().isLiveView() : "the columns of a live view have no index";
        int aggregateIndex = state.chain.size() - 1;
        // a filter between the aggregate and the scan holds only the intervals
        while (!(state.chain.getQuick(aggregateIndex) instanceof AggregatePlan)) {
            aggregateIndex--;
        }
        final AggregatePlan aggregate = (AggregatePlan) state.chain.getQuick(aggregateIndex);
        assert LogicalPlans.postingDistinctScan(aggregate) == scan;
        final PlanTable table = generator.planTables.of(scan);
        final OutputSchema output = scan.getOutput();
        final int keyIndex = scan.getSourceColumnIndexes().getQuick(output.getColumnIndexById(scan.getIndexColumnId()));
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(table.newColumnMetadata(keyIndex, Chars.toString(aggregate.getOutput().getColumnName(0))));
        final int workers = state.parallelism().getDrivers();
        final ExplainNode node = new ExplainNode("Distinct Index Scan").table(scan.getTableToken().getTableName()).workers(workers)
                .detail("keys", generator.printer.groupingKeysText(aggregate));
        generator.explainer.intervalDetails(node, scan, state.context().isOverriddenIntrinsics(scan.getTableToken()));
        node.output(aggregate.getOutput());
        final RuntimeIntervals intervals = scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME ? runtimeIntervals(scan, table) : null;
        final IndexDistinctDescriptor described = new IndexDistinctDescriptor(scan, table.getTableDescriptor(), table.getPartitionedBy(),
                intervals != null ? intervals.template() : null, keyIndex, new IntList(scan.getSourceColumnIndexes()), workers > 1);
        described.show(generator.subqueries.withSubqueries(node, scan));
        return generator.pipeline(described, metadata, base, aggregateIndex - 1, null, null, new ObjList<>());
    }

    /**
     * The scan whose drivers read {@code input}, the first input of a join, and probe the join's first step with its
     * rows, or null where none can: a table scan by its page frames with its filter, see
     * {@link JoinStepRules#canDriveProbeScan}, or a scan of a table by its page frames or of a table function whose
     * provider serves page frames under the filters and the projections of the input that the drivers can run over its
     * batches, see {@link #isDrivingStage}, which they run ahead of the probes, as a segment's drivers run them over a
     * scan. A filter right over a table function's scan lets the scan skip the frames that statistics prove hold no row,
     * as it does in the scan's segment, see {@link #functionSourceSubplan}.
     */
    @Nullable DrivingScan drivingScan(LogicalPlan input, int drivers) throws SqlException {
        final int base = state.chain.size();
        LogicalPlan leaf = input;
        while (!JoinStepRules.canDriveProbeScan(leaf) && leaf instanceof UnaryPlan stage && isDrivingStage(stage) && !generator.sharedResults.isShared(stage)) {
            state.chain.add(stage);
            leaf = stage.getChild();
        }
        final int enclosingBase = state.chainBase;
        state.chainBase = base;
        try {
            final ScanPlan scan = JoinStepRules.canDriveProbeScan(leaf) ? JoinStepRules.scanUnderFilter(leaf) : null;
            final BoundExpression residual = scan != null ? scan.getResidual() : null;
            // the join looks for a filter that waits for WAL progress, whose demand its consumer bounds, under no stage,
            // see JoinStepRules#drivenFilter
            if (generator.sharedResults.isSharedUpTo(leaf, scan != null ? scan : leaf)
                    || residual != null && state.chain.size() > base && SqlExecutionRequirements.requiresLiveWalProgress(residual)) {
                return null;
            }
            final TableScanDescriptor described;
            final ExplainNode sourceNode;
            if (scan != null) {
                if (residual != null && isParallelScalarPredicate(residual)) {
                    generator.subqueries.prepareShared(residual);
                }
                described = segmentScan(scan);
                sourceNode = generator.explainer.explainScan(scan, residual != null, state.context().isOverriddenIntrinsics(scan.getTableToken()));
            } else if (leaf instanceof FunctionSourcePlan source && source.getRecordName() == null
                    && generator.functionSources.peekSourceFactory(source, state.context()) instanceof BatchScanProvider provider) {
                state.hasExternalDataSource |= source.hasExternalDataSource();
                final RecordMetadata metadata = functionMetadata(source,
                        CursorBatchSource.metadataOf(generator.functionSources.peekSourceFactory(source, state.context()), state.context()));
                described = new ProviderScanDescriptor(generator.readPaths, source, metadata, state.chain.size() > base
                        && state.chain.getLast() instanceof FilterPlan filter && state.context().isParquetRowGroupPruningEnabled() ? filter.getPredicate() : null);
                sourceNode = provider.explain(callArguments(generator.functionSources.getExpression(source))).output(source.getOutput());
            } else {
                return null;
            }
            final JoinScan joinScan = new JoinScan(described);
            final ObjList<OperatorDescriptor<?>> stages = new ObjList<>();
            try {
                joinScan.show(sourceNode.workers(drivers));
                // EXPLAIN shows the stages over the scan on the drivers of the join's segment, see JoinSegmentDescriptor#explain
                final RecordMetadata metadata = scanStages(scan, joinScan.getMetadata(), scan != null ? scan.getOutput() : leaf.getOutput(), residual,
                        base - 1, false, drivers > 1, null, stages, true);
                return new DrivingScan(joinScan, stages, metadata, stages.size() > 0);
            } catch (Throwable th) {
                Misc.freeObjList(stages, th);
                Misc.free(joinScan, th);
                throw th;
            }
        } finally {
            state.chain.setPos(base);
            state.chainBase = enclosingBase;
        }
    }

    /**
     * The scan that a join reads directly, see {@link JoinScan}.
     */
    JoinScan scan(ScanPlan scan) throws SqlException {
        return new JoinScan(segmentScan(scan));
    }

    /**
     * The description of the scan that the driver segment of a join reads, see
     * {@link TimeSeriesJoinPlanner#scanSegment}, as {@link #scan} describes it.
     */
    ScanDescriptor segmentScan(ScanPlan scan) throws SqlException {
        return describeScan(scan);
    }

    /**
     * Whether the drivers of a join's first step can run {@code stage} of its first input over the batches of their
     * scan ahead of the probes: a filter that runs in a scan's drivers and does not wait for WAL progress, whose demand
     * the consumer bounds in a segment of its own, see {@link #isConsumerDemanded}, or a projection that the drivers of
     * a join can run, see {@link PlanRules#runsInDrivers}.
     */
    private static boolean isDrivingStage(UnaryPlan stage) {
        return switch (stage) {
            case FilterPlan filter -> isDriverFilter(filter) && !SqlExecutionRequirements.requiresLiveWalProgress(filter.getPredicate());
            case ProjectPlan project -> PlanRules.runsInDrivers(project);
            default -> false;
        };
    }

    /** Whether the drivers of a scan can run {@code filter}, sharing the values of the scalar sub-queries it reads. */
    private static boolean isDriverFilter(FilterPlan filter) {
        return isDriverStage(filter) || isSharedScalarFilter(filter);
    }

    /**
     * Whether {@code stage} filters rows by a predicate that the drivers of a scan evaluate in parallel, as they share
     * the values of the scalar sub-queries it reads, see {@link PlanRules#isParallelScalarPredicate}.
     */
    private static boolean isSharedScalarFilter(LogicalPlan stage) {
        return stage instanceof FilterPlan filter && !isGate(filter.getAlgorithm()) && isParallelScalarPredicate(filter.getPredicate());
    }

    private enum ScanDestination {
        OWNER, LOCAL, HASH_BUILD, GROUP_PARTITIONS;

        boolean isLocal() {
            return this == LOCAL || this == HASH_BUILD;
        }
    }

    /** Plans the terminal stage of the drivers, their delivery, and the matching stage on the owner. */
    private static class ScanConsumer {
        static final String GROUP_ORDER = "delivers first occurrences of group keys in scan order";
        final @Nullable BatchDelivery delivery;
        final ScanDestination destination;
        // The next logical plan the owner must lower. Only a consumer that implements the plan at top advances it.
        final int remainingTop;

        ScanConsumer(int remainingTop, ScanDestination destination, @Nullable BatchDelivery delivery) {
            this.remainingTop = remainingTop;
            this.destination = destination;
            this.delivery = delivery;
        }

        RecordMetadata addStage(RecordMetadata input, ObjList<OperatorDescriptor<?>> stages) throws SqlException {
            return input;
        }

        /**
         * The label of the consumer's stage in the drivers, which shows it in EXPLAIN on the segment's drivers, or null
         * where EXPLAIN shows the stage as part of the drivers' others.
         */
        @Nullable ExplainNode explain(OutputSchema output) {
            return null;
        }

        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators, int drivers)
                throws SqlException {
            return input;
        }

        String gatherNote() {
            return "restores scan order";
        }

        boolean tracksRows() {
            return false;
        }
    }

    private abstract static class MergedConsumer extends ScanConsumer {
        MergedConsumer(int top, ScanDestination destination, @Nullable BatchDelivery delivery) {
            super(top - 1, destination, delivery);
        }

        @Override
        abstract RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators, int drivers)
                throws SqlException;
    }

    private final class GroupConsumer extends MergedConsumer {
        private final Fusion fusion;
        private final Handle<ObjList<BatchPartialAggregate>> partials = new Handle<>("partial aggregates");

        GroupConsumer(int top, Fusion fusion, BatchDelivery delivery) {
            super(top, fusion.plan().isSingleGroup() || delivery.mode() != BatchDelivery.Mode.ORDERED
                    ? ScanDestination.LOCAL : ScanDestination.OWNER, delivery);
            this.fusion = fusion;
        }

        @Override
        RecordMetadata addStage(RecordMetadata input, ObjList<OperatorDescriptor<?>> stages) throws SqlException {
            fusion.addPartial(generator.aggregates, input, stages, partials, !destination.isLocal(), false);
            return input;
        }

        @Override
        ExplainNode explain(OutputSchema output) {
            return Fusion.partialNode(output);
        }

        @Override
        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators, int drivers)
                throws SqlException {
            return fusion.finish(generator.aggregates, input, operators, partials, drivers, !destination.isLocal());
        }

        @Override
        String gatherNote() {
            return GROUP_ORDER;
        }

        @Override
        boolean tracksRows() {
            return BatchAggregateCompiler.comparesRowOrder(fusion.plan().getAggregates());
        }
    }

    private final class SampleConsumer extends MergedConsumer {
        private final Handle<ObjList<BatchSampleByBucket>> buckets = new Handle<>("sample by buckets");
        private final Handle<ObjList<BatchPartialAggregate>> partials = new Handle<>("partial aggregates");
        private final SampleByPlan plan;

        SampleConsumer(int top, SampleByPlan plan) {
            super(top, ScanDestination.OWNER, null);
            this.plan = plan;
        }

        @Override
        RecordMetadata addStage(RecordMetadata input, ObjList<OperatorDescriptor<?>> stages) throws SqlException {
            return generator.aggregates.partialSampleBy(plan, input, stages, partials, buckets);
        }

        @Override
        ExplainNode explain(OutputSchema output) {
            final ExplainNode node = new ExplainNode("Partial Sample By").output(output);
            if (plan.getOffset() == null) {
                node.note("preparation reads the first observation on the same scan snapshot");
            }
            return node;
        }

        @Override
        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators, int drivers)
                throws SqlException {
            final RecordMetadata result = generator.aggregates.mergeSampleBy(plan, input, operators, partials);
            generator.lowering.explain(plan, BatchAggregatePlanner.MERGED_SAMPLE_BY, operators.getLast());
            return result;
        }

        @Override
        String gatherNote() {
            return GROUP_ORDER;
        }

        @Override
        boolean tracksRows() {
            return BatchAggregateCompiler.comparesRowOrder(plan.getAggregates());
        }
    }

    private static final class SetLaneConsumer extends ScanConsumer {
        private final SetScan set;

        SetLaneConsumer(int top, SetScan set, BatchDelivery delivery) {
            super(top, set.aggregate().kind != SetOperationKind.UNION_ALL || set.aggregate().aggregate.plan().isSingleGroup()
                    || delivery.mode() != BatchDelivery.Mode.ORDERED ? ScanDestination.LOCAL : ScanDestination.OWNER, delivery);
            this.set = set;
        }

        @Override
        RecordMetadata addStage(RecordMetadata input, ObjList<OperatorDescriptor<?>> stages) throws SqlException {
            set.aggregate().addLane(input, stages, set.building());
            return input;
        }

        @Override
        @Nullable ExplainNode explain(OutputSchema output) {
            return set.aggregate().kind == SetOperationKind.UNION_ALL ? Fusion.partialNode(output) : null;
        }

        @Override
        String gatherNote() {
            return GROUP_ORDER;
        }
    }

    private static final class TokenCandidatesConsumer extends ScanConsumer {
        private final BatchTokenCandidates.Descriptor candidates;

        TokenCandidatesConsumer(int top, BatchTokenCandidates.Descriptor candidates) {
            super(top, ScanDestination.OWNER, BatchDelivery.ordered("Group By"));
            this.candidates = candidates;
        }

        @Override
        RecordMetadata addStage(RecordMetadata input, ObjList<OperatorDescriptor<?>> stages) {
            stages.add(candidates);
            return input;
        }

        @Override
        ExplainNode explain(OutputSchema output) {
            return new ExplainNode("Group By Candidates").output(output);
        }
    }

    private final class TopKConsumer extends MergedConsumer {
        private final Handle<ObjList<BatchTopKCandidates>> candidates = new Handle<>("top-k candidates of the drivers");
        private final @Nullable ScanPlan scan;
        private final SortPlan sort;

        TopKConsumer(int top, SortPlan sort, @Nullable ScanPlan scan) {
            super(top, ScanDestination.OWNER, null);
            this.scan = scan;
            this.sort = sort;
        }

        @Override
        RecordMetadata addStage(RecordMetadata input, ObjList<OperatorDescriptor<?>> stages) {
            final int column = BatchOperatorLowering.sortInputColumn(sort, 0);
            stages.add(new TopKCandidatesDescriptor(candidates, input.getColumnCount(), column, input.getColumnType(column),
                    sort.getDirections().getQuick(0) == SortDirection.DESCENDING));
            return input;
        }

        @Override
        ExplainNode explain(OutputSchema output) {
            return new ExplainNode("Top K Candidates").detail("keys", generator.printer.sortKeysText(sort)).output(output);
        }

        @Override
        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators, int drivers)
                throws SqlException {
            final RecordMetadata result = generator.lowering.sort(sort, scan, segment, input, operators, candidates);
            generator.lowering.explain(sort, null, operators.getLast());
            return result;
        }
    }

    private void addFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata,
                           ObjList<OperatorDescriptor<?>> operators, boolean sharesKeys, boolean sharesScalars,
                           @Nullable IntHashSet lateColumns) throws SqlException {
        final Handle<ObjList<BatchFilter>> keys = sharesKeys ? new Handle<>("filters of the drivers that share the first one's symbol keys") : null;
        final Handle<ExpressionPlanData.ScalarResults> scalars = sharesScalars && isParallelScalarPredicate(predicate)
                ? new Handle<>("scalar results of the filters of the drivers") : null;
        operators.add(generator.describeFilter(predicate, algorithm, input, metadata, metadata,
                new FilterDescriptor.DriverReads(keys, scalars, operators.size() == 0 ? lateColumns : null)));
    }

    /**
     * The template of the runtime intervals of a scan, from which each execution builds them, or null where none can, see
     * {@link ScanDescriptor#frames}, and whether they can wait for WAL progress.
     */
    private record RuntimeIntervals(@Nullable IntervalModelTemplate template, boolean isWaiting) {
    }
}
