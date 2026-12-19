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
import io.questdb.cairo.lv.LiveViewInMemoryBuffer;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.FunctionFactory;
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
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchOperatorLowering.isScanResidual;
import static io.questdb.griffin.batch.BatchRuntime.BATCH_ROW_COUNT;
import static io.questdb.griffin.batch.PlanRules.hasUnstableStage;
import static io.questdb.griffin.batch.PlanRules.isDriverStage;
import static io.questdb.griffin.batch.PlanRules.isGate;
import static io.questdb.griffin.batch.PlanRules.isIndexRead;
import static io.questdb.griffin.batch.PlanRules.isIndexedLatestBy;
import static io.questdb.griffin.batch.PlanRules.isParallelScalarPredicate;
import static io.questdb.griffin.batch.PlanRules.isSerial;
import static io.questdb.griffin.batch.PlanRules.selectsColumns;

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

    private static int frameOrder(ScanPlan scan) {
        return scan.getScanDirection() == SortDirection.DESCENDING ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC;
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
        int consumerTop = state.chain.size() - 1;
        while (isResidualParallel && consumerTop >= base && isDriverStage(state.chain.getQuick(consumerTop))
                && !(state.chain.getQuick(consumerTop) instanceof FilterPlan filter && isConsumerDemanded(filter.getPredicate(), base, consumerTop))) {
            preservesScanSize &= state.chain.getQuick(consumerTop) instanceof ProjectPlan;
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
        final ExecutionScope scope = state.scope();
        final LogicalPlan boundary = consumerTop < state.chain.size() - 1 ? state.chain.getQuick(consumerTop + 1) : leaf;
        final ObjList<OperatorDescriptor<?>> driverStages = new ObjList<>();
        final BatchLatestPredicate.Descriptor predicate = candidatePredicate != null
                ? new BatchLatestPredicate.Descriptor(candidatePredicate, output, scanMetadata) : null;
        final ObjList<ExplainNode> explained = new ObjList<>();
        SegmentDescriptor segment = null;
        final BoundExpression firstPredicate = scan == null && consumerTop < state.chain.size() - 1 && state.chain.getLast() instanceof FilterPlan filter
                ? filter.getPredicate() : residual;
        final IntHashSet filterColumns = firstPredicate != null && isResidualParallel && batchRows == BATCH_ROW_COUNT
                && !isIndexed && !isUpdate ? lateFilterColumns(firstPredicate, output) : null;
        ExplainNode node;
        RecordMetadata metadata;
        final ScanConsumer consumer;
        ObjList<OperatorDescriptor<?>> preparation = null;
        try {
            final BoundExpression driverResidual = isResidualParallel ? residual : null;
            if (sharedScalar && isResidualParallel) {
                final CursorExpression cursor = (CursorExpression) ((FunctionExpression) residual).argumentAt(1);
                generator.subqueries.prepareDrivers(cursor, driverCount);
            }
            metadata = scanStages(scan, scanMetadata, output, driverResidual, consumerTop, driverCount > 1, filterColumns, driverStages, explained);
            consumer = scanConsumer(described, scan, segmentOutput, metadata, driverStages, boundary, base, consumerTop, set, batchRows,
                    serialReason == null && gate == null && isResidualParallel, driverCount > 1, !sharedScalar,
                    isBuildInput && gate == null && !fetchIndexRows && isResidualParallel && consumerTop < base);
            final RecordMetadata driverOutput = consumer.addStage(metadata, driverStages);
            final SampleConsumer sample = consumer instanceof SampleConsumer buckets ? buckets : null;
            if (sample != null && sample.plan.getOffset() == null) {
                // A second copy on the same snapshot finds the first observation that anchors all drivers' buckets.
                preparation = new ObjList<>();
                metadata = scanStages(scan, scanMetadata, output, driverResidual, consumerTop, false, null, preparation, null);
            }
            node = (scan == null ? sourceNode : generator.explainer.explainScan(scan, residual != null && isResidualParallel || candidatePredicate != null,
                    state.context().isOverriddenIntrinsics(scan.getTableToken()))).choice(choice);
            if (candidatePredicate != null) {
                generator.subqueries.withSubqueries(node, candidatePredicate);
            }
            final ExplainNode scanNode = node;
            for (int i = 0, n = explained.size(); i < n; i++) {
                node = explained.getQuick(i).workers(driverCount).child(node);
            }
            node = consumer.explain(driverCount, segmentOutput, node);
            final BatchDelivery delivery = consumer.delivery != null ? consumer.delivery
                    : serialDelivery(generator.deliveries.of(boundary), base, consumerTop, driverStages,
                    fetchIndexRows || gate != null || residual != null || candidatePredicate != null);
            if (driverCount > 1 && !consumer.destination.isLocal()) {
                node = gather(delivery, driverCount, consumer.gatherNote(), segmentOutput, node);
            }
            segment = new SegmentDescriptor(generator.configuration, described, scanNode, driverStages, driverOutput, batchRows,
                    delivery, driverCount > 1, consumer.destination.isLocal(), consumer.tracksRows(), preparation,
                    sample != null ? sample.buckets : null, predicate, set != null && set.aggregate().kind.isUnion());
            if (scan != null && !state.context().isOverriddenIntrinsics(scan.getTableToken()) && canSampleIndex(scan)) {
                final Handle<TableScan> handle = segment.getTableScanHandle();
                state.adaptiveIndexes.add(handle);
                scanNode.setAdaptiveIndex(handle);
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
        explained.clear();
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
                    filter.describe(scope);
                } else {
                    operators.add(generator.describeFilter(consumerResidual, gate != null ? scan.getResidualAlgorithm() : null, segmentOutput,
                            metadata, metadata, null, null, null));
                }
            } catch (Throwable th) {
                Misc.freeObjList(operators, th);
                Misc.free(segment, th);
                throw th;
            }
            explained.add(generator.subqueries.withSubqueries(new ExplainNode("Filter").predicate("filter", generator.printer.expressionText(consumerResidual)).output(segmentOutput), consumerResidual));
        }
        try {
            metadata = consumer.finish(segment, metadata, operators, explained, driverCount);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        final Subplan subplan = generator.pipeline(segment, metadata, node, base, consumer.remainingTop, scan, segment, operators, explained,
                consumer.destination == ScanDestination.GROUP_PARTITIONS);
        return consumer.destination == ScanDestination.HASH_BUILD ? subplan.withLocalBuild(segment) : subplan;
    }

    /** Describes the filters and projections common to the scan drivers and a SAMPLE BY preparation. */
    private RecordMetadata scanStages(@Nullable ScanPlan scan, RecordMetadata metadata, OutputSchema output, @Nullable BoundExpression residual,
                                      int top, boolean shareFilters, @Nullable IntHashSet lateColumns, ObjList<OperatorDescriptor<?>> stages,
                                      @Nullable ObjList<ExplainNode> explained)
            throws SqlException {
        if (residual != null) {
            addFilter(residual, null, output, metadata, stages, shareFilters, lateColumns);
        }
        for (int i = state.chain.size() - 1; i > top; i--) {
            final LogicalPlan stage = state.chain.getQuick(i);
            if (stage instanceof FilterPlan filter && !isScanResidual(filter, scan)) {
                addFilter(filter.getPredicate(), filter.getAlgorithm(), filter.getChild().getOutput(), metadata, stages, shareFilters, lateColumns);
                if (explained != null) {
                    generator.lowering.explain(filter, null, explained);
                }
            } else {
                metadata = generator.lowering.lower(stage, scan, null, metadata, stages, explained);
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
            if (scan != null && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES) {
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
     * The delivery the segment's output takes to a consumer on its owner. The rows arrive in any order only where the
     * consumer reads no order and nothing evaluates what can fail: the drivers only select columns, and an aggregate
     * reads its keys and arguments directly from the rows.
     */
    private BatchDelivery serialDelivery(BatchDelivery delivery, int base, int consumerTop, ObjList<OperatorDescriptor<?>> operators, boolean evaluatesInDrivers) {
        return delivery.toSerialConsumer(!evaluatesInDrivers && consumerTop >= base && state.chain.getQuick(consumerTop) instanceof AggregatePlan aggregate
                && ChainTraits.ofDescribed(operators).isColumnSelection() && readsColumns(aggregate));
    }

    private static boolean readsColumns(AggregatePlan aggregate) {
        if (!selectsColumns(aggregate.getGroupingExpressions())) {
            return false;
        }
        final ObjList<FunctionExpression> calls = aggregate.getAggregates();
        for (int i = 0; i < calls.size(); i++) {
            final FunctionExpression call = calls.getQuick(i);
            if (call.getOverload().getOrderDependence() != FunctionFactory.OrderDependence.NONE || !selectsColumns(call.getArguments())) {
                return false;
            }
        }
        return true;
    }

    /**
     * The gather that delivers the output of {@code drivers} drivers to a consumer on the segment's owner: an ordered
     * gather that {@code order} names, or one that hands over ready batches.
     */
    static ExplainNode gather(BatchDelivery delivery, int drivers, String order, OutputSchema output, ExplainNode input) {
        final String name = delivery.mode() == BatchDelivery.Mode.ORDERED ? "Ordered Gather" : "Gather";
        return new ExplainNode(name).workers(drivers).note(delivery.gatherNote(order)).output(output).child(input);
    }

    private int scanBatchRows(@Nullable ScanPlan scan) {
        int stages = generator.hasUnstableUpdateSet ? 1 : 0;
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
     * The frames of the plan's first execution over the runtime intervals of the scan, which values of the execution
     * bound, such as bind variables, {@code now()} or the range of a materialized view refresh: the planner extracts
     * them as functions the frames evaluate when they open, and the template from which later executions build them.
     * The frames of a scan without the template build once, which makes the plan generate each later execution again.
     */
    private RuntimeFrames runtimeFrames(ScanPlan scan, PlanTable table) throws SqlException {
        assert scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME;
        final BoundExpression predicate = scan.getIntervalPredicate();
        // the bounds an earlier extraction built belong to another scan
        generator.intervalBounds.takeSuspendable();
        generator.intervalBounds.beginTemplate();
        generator.intervals.of(scan.getNativeTimestampType());
        try {
            if (predicate != null) {
                generator.intervals.extract(predicate, scan.getNativeTimestampColumnId(), scan.getOutput(), generator.intervalBounds, generator.expressionRewriter,
                        scan.getDepth(), state.context());
            }
            // the range that a context imposes on the table, such as a materialized view refresh's, is that context's
            if (state.context().isOverriddenIntrinsics(scan.getTableToken())) {
                generator.intervals.override(scan.getTableToken(), state.context());
            }
            final WindowJoinStep join = scan.getJoinIntervalStep();
            if (join != null) {
                final int type = scan.getNativeTimestampType();
                generator.intervals.merge(scan.getJoinIntervals(), join.getIntervalLo(type), join.getIntervalHi(type));
            }
            final RuntimeIntrinsicIntervalModel model = generator.intervals.build(table.getPartitionedBy());
            try {
                final boolean isIntervalWaiting = generator.intervalBounds.takeSuspendable();
                final IntervalModelTemplate template = generator.intervalBounds.takeTemplate(model, table.getPartitionedBy(), isIntervalWaiting);
                final IntervalModelTemplate intervalTemplate = state.context().getCairoEngine().getBatchTestHooks().isIntervalTemplateDeclined() ? null : template;
                generator.isReusable &= intervalTemplate != null;
                return new RuntimeFrames(ScanFactoryGenerator.newFrames(scan, model, table, frameOrder(scan)), intervalTemplate, isIntervalWaiting);
            } catch (Throwable th) {
                Misc.free(model, th);
                throw th;
            }
        } finally {
            generator.intervals.clear();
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
     * The description of the scan, with the facts of its table that planning read.
     */
    private ScanDescriptor describeScan(ScanPlan scan) throws SqlException {
        return describeScan(scan, null, null);
    }

    /**
     * {@code frames}: the frames of the first execution over the scan's runtime intervals, which carry their template,
     * or null for a scan without runtime intervals; {@code keys}: the sub-query of the keys of the scan's index read
     * that the planner generated, or null. Where the planner built either, it builds the scan of the first execution
     * over them as it describes the plan, when the read path keeps the scan on mapped frames whatever reads it: a scan
     * that may read explicitly reads as what reads it requires once the plan is described, and the first execution
     * builds its scan over the frames then. Takes them, also on failure.
     */
    private ScanDescriptor describeScan(ScanPlan scan, @Nullable RuntimeFrames frames, @Nullable KeySubquery keys) throws SqlException {
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        assert accessPath != ScanPlan.AccessPath.EMPTY && accessPath != ScanPlan.AccessPath.POSTING_DISTINCT
                && accessPath != ScanPlan.AccessPath.UPDATE_STUB : accessPath;
        final ScanDescriptor described;
        try {
            final PlanTable table = generator.planTables.of(scan);
            final int columnCount = scan.getOutput().getColumnCount();
            final IntList indexes = new IntList(columnCount);
            final IntList shifts = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                final int sourceIndex = scan.getSourceColumnIndexes().getQuick(i);
                indexes.add(sourceIndex);
                shifts.add(Numbers.msb(ColumnType.sizeOf(table.getColumnType(sourceIndex))));
            }
            described = new ScanDescriptor(generator.readPaths, generator.configuration, scan, table.getTableDescriptor(), table.getPartitionedBy(),
                    table.hasParquetPartitions(), table.getPartitionTableVersion(), scanMetadata(scan, table), indexes, shifts, describeIndex(scan, table),
                    isTierRead(scan) ? scan.getTableToken() : null, scan.isUpdate() || scan == generator.requiredRowIdScan,
                    frames != null ? frames.template() : null, frames != null && frames.isWaiting(), frames != null ? frames.frames() : null, keys);
        } catch (Throwable th) {
            if (frames != null) {
                Misc.free(frames.frames(), th);
            }
            Misc.free(keys, th);
            throw th;
        }
        if ((frames != null || keys != null) && !described.getReadPath().isExplicit()) {
            try {
                described.describe(state.scope());
            } catch (Throwable th) {
                Misc.free(described, th);
                throw th;
            }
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
     * unless its rows come in page frames, which drivers read in parallel as they read a table's.
     */
    Subplan functionSourceSubplan(FunctionSourcePlan plan, int base) throws SqlException {
        generator.hasExternalDataSource |= plan.hasExternalDataSource();
        final ExpressionNode call = generator.functionSources.getExpression(plan);
        final RecordCursorFactory factory = generator.functionSources.takeSourceFactory(plan, state.context());
        final RecordMetadata sourceMetadata;
        final ObjList<CharSequence> arguments;
        try {
            sourceMetadata = CursorBatchSource.metadataOf(factory, state.context());
            // a filter that folds to false over the source empties it instead, see BatchPlanGenerator#emptied
            if (state.chain.size() > base && state.chain.getLast() instanceof FilterPlan filter && filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE) {
                Misc.free(generator.recordFunction(filter.getPredicate(), generator.emptySchema, null));
                state.chain.setPos(state.chain.size() - 1);
            }
            arguments = callArguments(call);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        if (plan.getRecordName() != null) {
            if (factory instanceof BatchScanProvider provider) {
                final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
                final Subplan fields = segmentSubplan(describeProviderScan(plan, sourceMetadata, null, factory), plan, provider.explain(arguments),
                        plan.getRecordSchema(), null, null, null, state.chain.size(), null, false);
                return generator.pipeline(new RecordSourceDescriptor(fields.pipeline(), sourceMetadata), metadata,
                        new ExplainNode("Record Projection").output(metadata).child(fields.node()), base, state.chain.size() - 1, null, null,
                        new ObjList<>(), new ObjList<>());
            }
            final IntList indexes = new IntList(sourceMetadata.getColumnCount());
            for (int i = 0, n = sourceMetadata.getColumnCount(); i < n; i++) {
                indexes.add(i);
            }
            final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
            final ExplainNode node = new ExplainNode("Record Projection").output(metadata).child(explain(factory, arguments, state.context()));
            return generator.pipeline(describeSource(plan, factory, indexes, true), metadata, node, base, state.chain.size() - 1, null, null,
                    new ObjList<>(), new ObjList<>());
        }
        final IntList columnIndexes = plan.getSourceColumnIndexes();
        final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
        if (factory instanceof BatchScanProvider provider) {
            final int top = state.chain.size() - 1;
            // the drivers filter the rows, so the row groups that statistics prove hold no row can go unread
            final ProviderScanDescriptor described = describeProviderScan(plan, metadata, top >= base
                    && state.chain.getQuick(top) instanceof FilterPlan filter && isDriverStage(filter) && state.context().isParquetRowGroupPruningEnabled()
                    ? filter.getPredicate() : null, factory);
            return segmentSubplan(described, plan, provider.explain(arguments).output(plan.getOutput()), plan.getOutput(), null, null, null,
                    base, null, false);
        }
        final ExplainNode node = explain(factory, arguments, state.context()).output(plan.getOutput());
        return generator.pipeline(describeSource(plan, factory, columnIndexes, false), metadata, node, base, state.chain.size() - 1,
                null, null, new ObjList<>(), new ObjList<>());
    }

    /**
     * The descriptor of the scan of the table function {@code plan}, which builds the scan of the plan's first execution
     * over {@code factory} as the plan is described, see {@link ProviderScanDescriptor}. Takes the factory, also on
     * failure.
     */
    private ProviderScanDescriptor describeProviderScan(FunctionSourcePlan plan, RecordMetadata metadata, @Nullable BoundExpression pruning,
                                                        RecordCursorFactory factory) throws SqlException {
        final ProviderScanDescriptor described = new ProviderScanDescriptor(generator.readPaths, plan, metadata, pruning, factory);
        try {
            described.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(described, th);
            throw th;
        }
        return described;
    }

    /**
     * The descriptor of the source of the table function {@code plan}, which builds the source of the plan's first
     * execution over {@code factory} as the plan is described, see {@link FunctionSourceDescriptor}. Takes the factory,
     * also on failure.
     */
    private FunctionSourceDescriptor describeSource(FunctionSourcePlan plan, RecordCursorFactory factory, IntList columnIndexes, boolean isRecord)
            throws SqlException {
        final FunctionSourceDescriptor described = new FunctionSourceDescriptor(plan, columnIndexes, isRecord, factory);
        try {
            described.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(described, th);
            throw th;
        }
        return described;
    }

    /**
     * The projections of the chain from {@code top} down to {@code last} over the batches of {@code input}, a serial
     * stage, which a fan-out hands to the drivers that compute them, as many as each execution runs. Takes the
     * pipeline of {@code input}, on success or failure.
     */
    Subplan parallelProjection(Subplan input, int base, int top, int last, int drivers) throws SqlException {
        final ObjList<OperatorDescriptor<?>> stages = new ObjList<>();
        final ObjList<ExplainNode> explained = new ObjList<>();
        final FanOutSegmentDescriptor segment;
        RecordMetadata metadata = input.metadata();
        ExplainNode node = input.node();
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
            node = new ExplainNode("Round Robin").workers(drivers).output(inputSchema).child(node);
            for (int stage = top; stage >= last; stage--) {
                metadata = generator.lowering.lower(state.chain.getQuick(stage), null, null, metadata, stages, explained);
            }
            for (int i = 0; i < explained.size(); i++) {
                node = explained.getQuick(i).workers(drivers).child(node);
            }
            // the lanes compute values, whose errors a serial execution raises in input order
            final BatchDelivery delivery = generator.deliveries.of(state.chain.getQuick(last)).toSerialConsumer(false);
            node = gather(delivery, drivers, "restores input order", state.chain.getQuick(last).getOutput(), node);
            segment = new FanOutSegmentDescriptor(generator.configuration, input.pipeline(), input.metadata(), columns, stages, metadata, delivery, false);
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            Misc.free(input.pipeline(), th);
            throw th;
        }
        try {
            segment.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(segment, th);
            throw th;
        }
        return generator.pipeline(segment, metadata, node, base, last - 1, null, null, new ObjList<>(), new ObjList<>(), true);
    }

    Subplan scanSubplan(ScanPlan scan, int base, @Nullable SetScan set, boolean isBuildInput) throws SqlException {
        final BoundExpression gate = scan.getResidual() != null && isGate(scan.getResidualAlgorithm()) ? scan.getResidual() : null;
        final boolean isIndexedLatestBy = isIndexedLatestBy(scan);
        // a latest read through the index evaluates the residual itself, on the candidates of each key newest first
        final BoundExpression candidatePredicate = gate == null && isIndexedLatestBy ? scan.getResidual() : null;
        final BoundExpression residual = gate == null && !isIndexedLatestBy ? scan.getResidual() : null;
        final KeySubquery keys = scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_SUBQUERY
                || isIndexedLatestBy && scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_SUBQUERY
                ? KeySubquery.of(scan.getKeySubquery(), generator.functionInstantiator, state.context()) : null;
        final RuntimeFrames frames;
        try {
            // runtime intervals extract as the plan is described, and the frames of the first execution read them
            frames = scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME ? runtimeFrames(scan, generator.planTables.of(scan)) : null;
        } catch (Throwable th) {
            Misc.free(keys, th);
            throw th;
        }
        return segmentSubplan(describeScan(scan, frames, keys), scan, null, scan.getOutput(), gate, residual, candidatePredicate, base, set, isBuildInput);
    }

    /**
     * Generates the read of a table that the plan proves empty, and the chain above it.
     */
    Subplan emptyScanSubplan(ScanPlan scan, int base) throws SqlException {
        final PlanTable table = generator.planTables.of(scan);
        final RecordMetadata metadata = scanMetadata(scan, table);
        final ExplainNode node = new ExplainNode("Empty Scan").table(scan.getTableToken().getTableName()).output(scan.getOutput());
        return generator.pipeline(new EmptyScanDescriptor(scan, table.getTableDescriptor()), metadata, node, base, state.chain.size() - 1, scan, null,
                new ObjList<>(), new ObjList<>());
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
        final ExplainNode node = new ExplainNode("Empty Scan").table(scan.getTableToken().getTableName()).output(scan.getOutput());
        return generator.pipeline(new EmptyScanDescriptor(scan, table), metadata, node, base, state.chain.size() - 1, scan, null, new ObjList<>(),
                new ObjList<>());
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
        final RuntimeFrames frames = scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME ? runtimeFrames(scan, table) : null;
        final IndexDistinctDescriptor described = new IndexDistinctDescriptor(scan, table.getTableDescriptor(), table.getPartitionedBy(),
                frames != null ? frames.template() : null, keyIndex, new IntList(scan.getSourceColumnIndexes()), workers > 1,
                frames != null ? frames.frames() : null);
        return generator.pipeline(described, metadata, generator.subqueries.withSubqueries(node, scan), base, aggregateIndex - 1, null, null, new ObjList<>(),
                new ObjList<>());
    }

    /**
     * The scan that a join reads directly, see {@link JoinScan}: its description, whose scan for the first execution the
     * planner builds where runtime values bound its intervals, which extract as the plan is described.
     */
    JoinScan scan(ScanPlan scan) throws SqlException {
        return new JoinScan(segmentScan(scan));
    }

    /**
     * The description of the scan that the driver segment of a join reads, see
     * {@link TimeSeriesJoinPlanner#scanSegment}, as {@link #scan} describes it.
     */
    ScanDescriptor segmentScan(ScanPlan scan) throws SqlException {
        // runtime intervals extract as the plan is described, and the frames of the first execution read them
        return describeScan(scan, scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME
                ? runtimeFrames(scan, generator.planTables.of(scan)) : null, null);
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

        ExplainNode explain(int drivers, OutputSchema output, ExplainNode child) {
            return child;
        }

        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators,
                              ObjList<ExplainNode> explained, int drivers) throws SqlException {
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
        abstract RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators,
                                       ObjList<ExplainNode> explained, int drivers) throws SqlException;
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
        ExplainNode explain(int drivers, OutputSchema output, ExplainNode child) {
            return Fusion.partialNode(drivers, output, child);
        }

        @Override
        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators,
                              ObjList<ExplainNode> explained, int drivers) throws SqlException {
            return fusion.finish(generator.aggregates, input, operators, explained, partials, drivers, !destination.isLocal());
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
        ExplainNode explain(int drivers, OutputSchema output, ExplainNode child) {
            final ExplainNode node = new ExplainNode("Partial Sample By").workers(drivers).output(output).child(child);
            if (plan.getOffset() == null) {
                node.note("preparation reads the first observation on the same scan snapshot");
            }
            return node;
        }

        @Override
        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators,
                              ObjList<ExplainNode> explained, int drivers) throws SqlException {
            final RecordMetadata result = generator.aggregates.mergeSampleBy(plan, input, operators, partials);
            generator.lowering.explain(plan, BatchAggregatePlanner.MERGED_SAMPLE_BY, explained);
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
        ExplainNode explain(int drivers, OutputSchema output, ExplainNode child) {
            return set.aggregate().kind == SetOperationKind.UNION_ALL ? Fusion.partialNode(drivers, output, child) : child;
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
        ExplainNode explain(int drivers, OutputSchema output, ExplainNode child) {
            return new ExplainNode("Group By Candidates").workers(drivers).output(output).child(child);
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
        ExplainNode explain(int drivers, OutputSchema output, ExplainNode child) {
            return new ExplainNode("Top K Candidates").workers(drivers).detail("keys", generator.printer.sortKeysText(sort)).output(output).child(child);
        }

        @Override
        RecordMetadata finish(SegmentDescriptor segment, RecordMetadata input, ObjList<OperatorDescriptor<?>> operators,
                              ObjList<ExplainNode> explained, int drivers) throws SqlException {
            final RecordMetadata result = generator.lowering.sort(sort, scan, segment, input, operators, candidates);
            generator.lowering.explain(sort, null, explained);
            return result;
        }
    }

    private void addFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata,
                           ObjList<OperatorDescriptor<?>> operators, boolean shareFilters, @Nullable IntHashSet lateColumns) throws SqlException {
        final Handle<ObjList<BatchFilter>> keys = shareFilters ? new Handle<>("filters of the drivers that share the first one's symbol keys") : null;
        final Handle<ExpressionPlanData.ScalarResults> scalars = shareFilters && isParallelScalarPredicate(predicate)
                ? new Handle<>("scalar copies of the filters of the drivers") : null;
        operators.add(generator.describeFilter(predicate, algorithm, input, metadata, metadata, keys, scalars, operators.size() == 0 ? lateColumns : null));
    }

    /**
     * The frames of the plan's first execution over the runtime intervals of a scan, the template of the intervals, from
     * which later executions build them, or null where none can, and whether they can wait for WAL progress.
     */
    private record RuntimeFrames(PartitionFrameCursorFactory frames, @Nullable IntervalModelTemplate template, boolean isWaiting) {
    }
}
