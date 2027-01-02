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
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSeriesProvider;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.PhysicalFanOutInput;
import io.questdb.griffin.batch.PhysicalFunctionSource;
import io.questdb.griffin.batch.PhysicalRecordSource;
import io.questdb.griffin.batch.PhysicalSeriesInput;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.expr.NativeExecutionLowering;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.expr.PhysicalDynamicFilter;
import io.questdb.griffin.batch.expr.PhysicalFilter;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.griffin.batch.join.JoinScan;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.griffin.batch.scan.IndexScan;
import io.questdb.griffin.batch.scan.PhysicalEmptyScan;
import io.questdb.griffin.batch.scan.PhysicalIndexFetch;
import io.questdb.griffin.batch.scan.PhysicalIndexKeysInput;
import io.questdb.griffin.batch.scan.PhysicalLatestPredicate;
import io.questdb.griffin.batch.scan.PhysicalProviderScan;
import io.questdb.griffin.batch.scan.PhysicalScan;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.griffin.batch.scan.PhysicalTableScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.window.WindowSteps;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.lv.LiveViewInMemoryBuffer;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.IntervalModelTemplate;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.codegen.ScanFactoryGenerator;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.OrderingFunctionFactory;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.BatchOperatorLowering.isScanResidual;
import static io.questdb.griffin.batch.plan.BatchOperatorLowering.isSortLimit;
import static io.questdb.griffin.batch.BatchRuntime.BATCH_ROW_COUNT;
import static io.questdb.griffin.batch.plan.PlanRules.hasUnstableStage;
import static io.questdb.griffin.batch.plan.PlanRules.isDriverStage;
import static io.questdb.griffin.batch.plan.PlanRules.isGate;
import static io.questdb.griffin.batch.plan.PlanRules.isIndexRead;
import static io.questdb.griffin.batch.plan.PlanRules.isIndexedLatestBy;
import static io.questdb.griffin.batch.plan.PlanRules.isSerial;
import static io.questdb.griffin.batch.plan.PlanRules.split;

/**
 * Plans the scans and the driver segments that read them, and the table function sources, for {@link BatchPlanGenerator}.
 */
final class BatchSegmentPlanner {
    private static final int TEXT_SET_MAX_FEW = 4;
    private static final int VARCHAR_MAX_INLINED_BYTES = 9;
    private final DictColumnCollector dictColumnCollector = new DictColumnCollector();
    private final BatchPlanGenerator generator;
    // Active enclosing JoinPlan single-key VARCHAR probe inputs and their key column IDs.
    private final IntList joinProbeColumnIds = new IntList();
    private final ObjList<LogicalPlan> joinProbePlans = new ObjList<>();
    private final IntHashSet parallelReadColumns = new IntHashSet();
    private OutputSchema parallelReadSchema;
    private final ExpressionVisitor parallelReadCollector = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int idx = parallelReadSchema.getColumnIndexById(column.getColumnId());
            if (idx >= 0) {
                parallelReadColumns.add(idx);
            }
        }
        return TreeWalk.CONTINUE;
    };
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

    private static @Nullable IntHashSet lateFilterColumns(BoundExpression predicate, OutputSchema input) {
        final IntHashSet columns = new IntHashSet();
        final boolean isComplete = predicate.walk(expression -> {
            if (expression instanceof ColumnExpression column) {
                columns.add(input.getColumnIndexById(column.getColumnId()));
            } else if (expression instanceof FunctionExpression call
                    && call.getOverload().getImplementation() instanceof HostFunctionFactory) {
                return TreeWalk.STOP;
            }
            return TreeWalk.CONTINUE;
        });
        return isComplete && columns.size() > 0 && columns.size() < input.getColumnCount() && !columns.contains(-1) ? columns : null;
    }

    private static boolean canSampleIndex(ScanPlan scan) {
        final boolean isForcedCovering = scan.getIndexRead() == ScanPlan.IndexRead.COVERING
                && (scan.getAccessPath() != ScanPlan.AccessPath.SYMBOL_PATTERN || scan.hasHint(ScanPlan.HINT_FORCE_USE_COVERING));
        if (isForcedCovering || scan.getIndexOrder() == IndexOrder.KEY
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

    /**
     * {@code limit}, whose bounds the index read under it evaluates too as it opens, or null where they wait for WAL
     * progress, which the open of the LIMIT does in a step that can suspend.
     */
    private static @Nullable LimitPlan indexLimit(@Nullable LimitPlan limit) {
        return limit == null || BatchOpen.canSuspend(limit.getLo(), limit.getHi()) ? null : limit;
    }

    private static boolean isCheapNativeFilter(BoundExpression predicate) {
        return !PhysicalFilter.isByRow(predicate) && !LogicalPlans.hasSubquery(predicate);
    }

    /**
     * Whether the index read of {@code scan} delivers the rows of each key after all rows of the one before. Those of a
     * single key have the order of the table then.
     */
    private static boolean isKeyByKey(ScanPlan scan) {
        return scan.getIndexOrder() == IndexOrder.KEY
                && (scan.getAccessPath() != ScanPlan.AccessPath.SYMBOL_INDEX || scan.getIndexKeys().size() > 1);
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
     * Generates the driver segment over the scan and the chain above it: the conjuncts of {@code residual} that can run in
     * parallel, and the filters and projections next to the scan run in parallel drivers. The scan is {@code described}, which
     * the segment takes on success or failure. {@code candidatePredicate} is the residual a latest read through the index
     * evaluates in each driver's source, and {@code gate} one that has one value for the execution, see {@code Gate}, which
     * comes alone. {@code leaf} is the plan the scan reads: a table, or a table function, which
     * {@code sourceNode} describes. Where the drivers run every stage of the chain, or every one up to a sort or a window
     * whose rows they keep, whatever reads the rows next adds its stages to them, see {@link DriverRows}.
     */
    private PlanRows segmentRows(PhysicalTableScan described, LogicalPlan leaf, @Nullable ExplainNode sourceNode,
                                 OutputSchema output, @Nullable BoundExpression gate, @Nullable BoundExpression residual,
                                 @Nullable BoundExpression candidatePredicate, int base) throws SqlException {
        final ScanPlan scan = leaf instanceof ScanPlan table ? table : null;
        final RecordMetadata scanMetadata = described.getMetadata();
        final boolean isIndexed = described.isIndexed();
        final boolean isUpdate = described.isUpdate();
        final boolean isKeyOrder = scan != null && isIndexed && isKeyByKey(scan);
        // each key returns to every Parquet frame, so one fetch reads a batch of rows of any keys at a time
        final boolean fetchIndexRows = isKeyOrder && !isUpdate && described.isParquetRead();
        final RecordMetadata metadata;
        final BoundExpression consumerResidual;
        final int consumerTop;
        final OutputSchema segmentOutput;
        final boolean isFrameFilter;
        PhysicalLatestPredicate predicate = null;
        RuntimeFilterRegistry.LeafAttachment rfLeaf = null;
        PhysicalTableScan ownedScan = described;
        // the rows own the scan, and the segment the rows
        DriverRows rows = null;
        PhysicalSegment segment = null;
        boolean isTaken = false;
        try {
            final boolean isDemanded = residual != null && isConsumerDemanded(residual, state.demandBase, state.chain.size());
            final boolean isConsumed = fetchIndexRows || isDemanded && SqlExecutionRequirements.requiresLiveWalProgress(residual)
                    || residual != null && drawsInTurns(scan) && isSerial(residual);
            final PlanRules.SplitPredicate split = residual == null || isConsumed ? new PlanRules.SplitPredicate(null, residual)
                    : split(residual, isDemanded, generator.expressionRewriter);
            final BoundExpression driverResidual = split.parallel();
            consumerResidual = split.serial();
            final boolean isResidualParallel = consumerResidual == null && !fetchIndexRows;
            final boolean canCountScan = !isIndexed || described.canCountIndexedRows();
            boolean preservesScanSize = residual == null && (gate == null || !BatchOpen.canSuspend(gate, null)) && canCountScan;
            int top = state.chain.size() - 1;
            for (; isResidualParallel && top >= base; top--) {
                final LogicalPlan stage = state.chain.getQuick(top);
                if (stage instanceof FilterPlan filter && isScanResidual(filter, scan)) {
                    continue;
                }
                if (stage instanceof FilterPlan filter && isGate(filter.getAlgorithm())) {
                    preservesScanSize &= !BatchOpen.canSuspend(filter.getPredicate(), null);
                } else if (isDriverStage(stage)
                        && !(stage instanceof FilterPlan filter && isConsumerDemanded(filter.getPredicate(), state.demandBase, top))
                        && !(stage instanceof ProjectPlan project && isConsumerDemanded(project.getExpressions(), state.demandBase, top))) {
                    preservesScanSize &= stage instanceof ProjectPlan project && !BatchPlanGenerator.canProjectFail(project)
                            || stage instanceof SortPlan;
                } else {
                    break;
                }
            }
            consumerTop = top;
            if (ownedScan.isParquetRead() && !isUpdate) {
                ownedScan.setDictColumns(computeDictColumns(leaf, output, driverResidual, consumerTop, base));
            }
            segmentOutput = consumerTop < state.chain.size() - 1 ? state.chain.getQuick(consumerTop + 1).getOutput() : output;
            final boolean countFromScan = preservesScanSize && consumerTop >= base
                    && (scan != null || ownedScan.isParquetRead())
                    && state.chain.getQuick(consumerTop) instanceof AggregatePlan aggregate && LogicalPlans.isCount(aggregate);
            final Parallelism parallelism = state.parallelism();
            final String serialReason = countFromScan ? "counts the rows the scan reports"
                    : parallelism.getWalReason() != null ? parallelism.getWalReason()
                      : candidatePredicate != null && isSerial(candidatePredicate) ? "evaluates the latest by predicate in scan order" : null;
            final int batchRows = scanBatchRows(scan);
            isFrameFilter = consumerResidual != null && batchRows == Integer.MAX_VALUE && consumerResidual.isVolatile()
                    && !SqlExecutionRequirements.requiresLiveWalProgress(consumerResidual);
            final LogicalPlan boundary = consumerTop < state.chain.size() - 1 ? state.chain.getQuick(consumerTop + 1) : leaf;
            predicate = candidatePredicate != null
                    ? PhysicalLatestPredicate.of(candidatePredicate, output, scanMetadata, state.scope()) : null;
            final BoundExpression firstPredicate = firstPredicate(scan, driverResidual, consumerTop);
            final boolean isFilterRead = firstPredicate != null && batchRows == BATCH_ROW_COUNT && !isIndexed && !isUpdate;
            final IntHashSet fullFilterColumns = isFilterRead ? lateFilterColumns(firstPredicate, output) : null;
            final FilterPlan firstChainFilter = scan == null
                    && consumerTop < state.chain.size() - 1
                    && state.chain.getLast() instanceof FilterPlan filter
                    && !isGate(filter.getAlgorithm())
                    && !PhysicalFilter.isByRow(filter.getPredicate())
                    ? filter
                    : null;
            final boolean isNativeMmapLateAllowed = scan != null
                    && !isTierRead(scan)
                    && !ownedScan.getReadPath().isExplicit()
                    && !ownedScan.isParquetRead()
                    && generator.configuration.isBatchReadLateMaterializationEnabled()
                    && hasAnyVarSizeColumn(output);
            final boolean isLateFilterSplitAllowed = isFilterRead
                    && (ownedScan.getReadPath().canReadLate()
                    || (ownedScan.isParquetRead() && generator.configuration.isBatchReadLateMaterializationEnabled())
                    || isNativeMmapLateAllowed);
            final PlanRules.SplitPredicate lateFilterSplit = isLateFilterSplitAllowed
                    && ((scan != null && driverResidual != null && firstPredicate == driverResidual)
                    || (firstChainFilter != null && firstPredicate == firstChainFilter.getPredicate()))
                    ? trySplitLateFilter(leaf, firstPredicate, output, fullFilterColumns, ownedScan.isParquetRead() || isNativeMmapLateAllowed, generator.expressionRewriter)
                    : null;
            final BoundExpression orderedDriverResidual = scan != null && driverResidual != null
                    ? orderPureConjuncts(leaf, driverResidual, output, generator.expressionRewriter)
                    : driverResidual;
            final BoundExpression orderedChainPredicate = firstChainFilter != null
                    ? orderPureConjuncts(leaf, firstChainFilter.getPredicate(), firstChainFilter.getChild().getOutput(), generator.expressionRewriter)
                    : null;
            final BoundExpression earlyDriverResidual = lateFilterSplit != null && scan != null
                    ? orderPureConjuncts(leaf, lateFilterSplit.parallel(), output, generator.expressionRewriter)
                    : orderedDriverResidual;
            final BoundExpression lateDriverResidual = lateFilterSplit != null && scan != null
                    ? orderPureConjuncts(leaf, lateFilterSplit.serial(), output, generator.expressionRewriter)
                    : null;
            final BoundExpression earlyChainPredicate = lateFilterSplit != null && firstChainFilter != null
                    ? orderPureConjuncts(leaf, lateFilterSplit.parallel(), firstChainFilter.getChild().getOutput(), generator.expressionRewriter)
                    : orderedChainPredicate;
            final BoundExpression lateChainPredicate = lateFilterSplit != null && firstChainFilter != null
                    ? orderPureConjuncts(leaf, lateFilterSplit.serial(), firstChainFilter.getChild().getOutput(), generator.expressionRewriter)
                    : null;
            final IntHashSet filterColumns = lateFilterSplit != null
                    ? lateFilterColumns(lateFilterSplit.parallel(), output)
                    : fullFilterColumns;
            final IntHashSet lateAuxOnlyColumns = isFilterRead
                    && (ownedScan.getReadPath().canReadLate() || isNativeMmapLateAllowed)
                    && !ownedScan.isParquetRead()
                    && filterColumns != null
                    && earlyDriverResidual != null
                    && firstPredicate == driverResidual
                    ? computePredicateAuxOnlyColumns(earlyDriverResidual, output, filterColumns)
                    : null;
            final PhysicalFilter.DriverReads filterReads = isFilterRead
                    ? filterReads(
                    ownedScan,
                    scan,
                    output,
                    filterColumns,
                    lateAuxOnlyColumns,
                    lateFilterSplit != null ? lateFilterSplit.serial() : null,
                    consumerResidual,
                    base
            )
                    : PhysicalFilter.DriverReads.NONE;
            // Stage-0 DynamicFilterOperator runs BEFORE firstPredicate, so any column read by firstPredicate is also
            // consumed downstream of the runtime filter and must never be skipped when RLE dictionary filtering decides it.
            IntHashSet rfConsumedColumns = filterReads.consumedColumns();
            if (rfConsumedColumns != null && firstPredicate != null) {
                if (fullFilterColumns == null) {
                    rfConsumedColumns = null;
                } else {
                    final IntHashSet union = new IntHashSet(rfConsumedColumns.size() + fullFilterColumns.size());
                    union.addAll(rfConsumedColumns);
                    union.addAll(fullFilterColumns);
                    rfConsumedColumns = union.size() < output.getColumnCount() ? union : null;
                }
            }
            final boolean isParquetScan = ownedScan.isParquetRead();
            final boolean isNativeWhereBeforeRf = !isParquetScan && hasCheapNativeScanWhere(scan, driverResidual, consumerTop);
            rfLeaf = state.runtimeFilters != null
                    ? state.runtimeFilters.buildLeafAttachment(
                    leaf,
                    scanMetadata,
                    scan != null ? scan.getSourceColumnIndexes() : null,
                    isParquetScan,
                    !isNativeWhereBeforeRf && batchRows == BATCH_ROW_COUNT && !isIndexed && !isUpdate,
                    rfConsumedColumns
            )
                    : null;
            final boolean isCountFromScan = countFromScan && rfLeaf == null;
            if (isCountFromScan && ownedScan.canCountIndexedRows()) {
                ownedScan.setCountOnly();
            }
            final String effectiveSerialReason = countFromScan && !isCountFromScan
                    ? (parallelism.getWalReason() != null ? parallelism.getWalReason()
                       : candidatePredicate != null && isSerial(candidatePredicate) ? "evaluates the latest by predicate in scan order" : null)
                    : serialReason;
            final StageChoice effectiveChoice = effectiveSerialReason != null ? parallelism.serial(effectiveSerialReason) : parallelism.parallel(null);
            final int effectiveDriverCount = effectiveChoice.workers();
            int latestTop = consumerTop;
            while (latestTop >= base && state.chain.getQuick(latestTop) instanceof SortPlan sort && !sort.requiresSort()) {
                // the scan has the order
                latestTop--;
            }
            final LogicalPlan consuming = latestTop >= base && effectiveSerialReason == null ? state.chain.getQuick(latestTop) : null;
            final boolean isLatestBy = consuming instanceof LatestByPlan;
            int windowTop = latestTop;
            while (windowTop >= base && state.chain.getQuick(windowTop) instanceof ProjectPlan project && PlanRules.runsInDrivers(project)) {
                windowTop--;
            }
            final boolean isWindowAfterOrder = latestTop < consumerTop && windowTop >= base && effectiveSerialReason == null
                    && state.chain.getQuick(windowTop) instanceof WindowPlan window
                    && effectiveDriverCount > 1 && WindowSteps.isParallel(window);
            // a read of the index in key order has the order already, and no tail that a LIMIT could start from
            final boolean isKeyOrderNoOpSort = latestTop < consumerTop && effectiveSerialReason == null && isKeyOrder;
            // the drivers put the rows out for the stage above theirs to go on in drivers
            final boolean isDriven = (effectiveDriverCount > 1 && isLatestBy) || isWindowAfterOrder || isKeyOrderNoOpSort || switch (consuming) {
                case null -> latestTop < base;
                case AggregatePlan aggregate ->
                        (effectiveDriverCount > 1 || generator.sharedResults.isProducer(aggregate))
                                && BatchAggregatePlanner.canGroup(aggregate);
                case DistinctPlan distinct ->
                        effectiveDriverCount > 1 && distinct.getAlgorithm() == DistinctPlan.Algorithm.TIME_SERIES;
                case SampleByPlan sample -> effectiveDriverCount > 1 && BatchAggregatePlanner.canSample(sample);
                case SortPlan sort ->
                        effectiveDriverCount > 1 && batchRows == BATCH_ROW_COUNT && generator.lowering.sortsInDrivers(sort);
                case WindowPlan window -> effectiveDriverCount > 1 && WindowSteps.isParallel(window);
                default -> false;
            };
            // Aux-only VARCHAR columns may only feed a consumer grouping when the grouping runs directly inside the
            // scan drivers without gathering raw scan rows across PhysicalSegment / WindowCopier.
            final boolean canConsumeGroupingInDrivers = isDriven
                    && consumerResidual == null
                    && !fetchIndexRows
                    && effectiveSerialReason == null
                    && (consuming instanceof SampleByPlan sample
                    && effectiveDriverCount > 1
                    && BatchAggregatePlanner.canSample(sample)
                    || consuming instanceof AggregatePlan aggregate
                    && BatchAggregatePlanner.canGroup(aggregate)
                    && !(LogicalPlans.isCount(aggregate) && isCountFromScan)
                    && (effectiveDriverCount > 1
                    || generator.sharedResults.isProducer(aggregate)
                    && generator.lowering.groupLimit(aggregate) == null
                    && !GroupSpec.isMorselOrdered(aggregate)));
            if (rfLeaf != null) {
                ownedScan.setRuntimeFilters(rfLeaf.scanFilters());
            } else if ((ownedScan.getReadPath().isExplicit() || ownedScan.isParquetRead() || isNativeMmapLateAllowed) && !isUpdate && !isIndexed) {
                ownedScan.setAuxOnlyColumns(computeAuxOnlyColumns(
                        scan,
                        output,
                        gate,
                        driverResidual,
                        consumerResidual,
                        candidatePredicate,
                        base,
                        consumerTop,
                        latestTop,
                        canConsumeGroupingInDrivers,
                        ownedScan.getReadPath().isExplicit() && !ownedScan.isParquetRead()
                ));
            }
            final ExplainNode scanNode = ownedScan.show(scan == null ? sourceNode : generator.explainer.explainScan(scan,
                    candidatePredicate != null ? candidatePredicate : driverResidual, state.context().isOverriddenIntrinsics(scan.getTableToken())));
            if (rfLeaf != null) {
                scanNode.predicate("dynamic filter", rfLeaf.explainText());
            }
            final PhysicalScanInput input = new PhysicalScanInput(generator.configuration, ownedScan, predicate, batchRows, effectiveChoice);
            ownedScan = null;
            predicate = null;
            rows = new DriverRows(generator, input, leaf, scanMetadata, effectiveDriverCount, "restores scan order");
            if (gate != null) {
                rows.addGate(gate).show(generator.explainer.explainFilter(gate, output));
            }
            final PhysicalOperator<?> lateRf = rfLeaf != null ? rfLeaf.lateOperator() : null;
            final boolean hasEarlyLateRf = lateRf != null && !isNativeWhereBeforeRf;
            if (hasEarlyLateRf) {
                rows.getStages().add(lateRf);
            }
            rfLeaf = null;
            final @Nullable IntHashSet downstreamConsumed = isParquetScan && isFilterRead
                    ? (lateFilterSplit == null
                       ? filterReads.consumedColumns()
                       : consumedColumnsAfterFilter(scan, output, null, consumerResidual, base))
                    : null;
            final PhysicalFilter.DriverReads stageFilterReads;
            final PhysicalFilter.DriverReads lateSplitFilterReads;
            if (hasEarlyLateRf) {
                if (isParquetScan && isFilterRead) {
                    final @Nullable IntHashSet rfKeyCols = lateRf instanceof PhysicalDynamicFilter pdf ? pdf.collectKeyColumns() : null;
                    stageFilterReads = PhysicalFilter.DriverReads.secondaryParquet(downstreamConsumed, rfKeyCols, described.isRowBackward(), false);
                } else {
                    stageFilterReads = PhysicalFilter.DriverReads.NONE;
                }
                lateSplitFilterReads = PhysicalFilter.DriverReads.NONE;
            } else {
                stageFilterReads = filterReads;
                if (lateFilterSplit != null && isParquetScan && isFilterRead && isPureAndInfallible(leaf, lateFilterSplit.parallel())) {
                    lateSplitFilterReads = PhysicalFilter.DriverReads.secondaryParquet(downstreamConsumed, filterColumns, described.isRowBackward(), true);
                } else {
                    lateSplitFilterReads = PhysicalFilter.DriverReads.NONE;
                }
            }
            metadata = addScanStages(
                    rows,
                    scan,
                    output,
                    hasEarlyLateRf ? orderedDriverResidual : earlyDriverResidual,
                    hasEarlyLateRf ? null : lateDriverResidual,
                    hasEarlyLateRf ? orderedChainPredicate : earlyChainPredicate,
                    hasEarlyLateRf ? null : lateChainPredicate,
                    consumerTop,
                    stageFilterReads,
                    lateSplitFilterReads,
                    isNativeWhereBeforeRf ? lateRf : null
            );
            rows.setRows(metadata, segmentOutput);
            rows.setPlan(boundary);
            if (consumerResidual == null && !fetchIndexRows) {
                generator.attachLevel4RuntimeFilters(rows, leaf);
            }
            explainDictionaries(scanNode, rows.getStages());
            if (scan != null && !isCountFromScan && !state.context().isOverriddenIntrinsics(scan.getTableToken()) && canSampleIndex(scan)) {
                state.adaptiveIndexes.add(input.sampleIndex());
            }
            if (isLatestBy && scan != null && isIndexedLatestBy(scan) && ChainTraits.ofPhysical(rows.getStages()).isStream()) {
                // indexed LATEST ON relies on scan frame row ids for tie order
                input.trackFrameRows(ReadPathPolicy.Reason.SCAN_FRAMES);
            }
            if (isDriven && consumerResidual == null && !fetchIndexRows) {
                isTaken = true;
                return generator.driven(rows, base, isLatestBy ? latestTop : consumerTop);
            }
            if (latestTop >= base && state.chain.getQuick(latestTop) instanceof AggregatePlan aggregate
                    && GroupSpec.isMorselRounded(aggregate) && BatchAggregatePlanner.canGroup(aggregate)) {
                rows.fixMorsels();
            }
            final BatchDelivery delivery = generator.deliveries.of(boundary).toSerialConsumer();
            segment = new PhysicalSegment(generator.configuration, rows.takeRows(), metadata, delivery, false);
            if (effectiveDriverCount > 1) {
                segment.show(gather(delivery, "restores scan order", segmentOutput));
            }
        } catch (Throwable th) {
            if (segment != null) {
                Misc.free(segment, th);
            } else if (rows != null && !isTaken) {
                if (rfLeaf != null) {
                    Misc.free(rfLeaf.lateOperator(), th);
                }
                Misc.free(rows, th);
            } else if (rows == null) {
                if (rfLeaf != null) {
                    Misc.free(rfLeaf.lateOperator(), th);
                }
                Misc.free(predicate, th);
                Misc.free(ownedScan, th);
            }
            throw th;
        }
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        try {
            if (fetchIndexRows) {
                operators.add(new PhysicalIndexFetch(segment.getTableScanHandle()));
            }
            if (consumerResidual != null) {
                assert scan != null;
                if (isFrameFilter) {
                    segment.getReadPath().require(ReadPathPolicy.Reason.SCAN_FRAMES);
                }
                operators.add(generator.describeFilter(consumerResidual, null, segmentOutput, metadata));
                operators.getLast().show(generator.explainer.explainFilter(consumerResidual, segmentOutput));
            }
            if (consumerResidual != null || fetchIndexRows) {
                generator.attachLevel4RuntimeFilters(operators, metadata, leaf);
            }
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        return generator.pipeline(segment, metadata, base, consumerTop, scan, operators);
    }

    private static @Nullable IntHashSet collectGroupingDictColumns(GroupingPlan grouping, IntIntHashMap columnIdToScanCol) {
        IntHashSet result = null;
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (keys.getQuick(i) instanceof ColumnExpression colExpr) {
                final int scanCol = columnIdToScanCol.get(colExpr.getColumnId());
                if (scanCol >= 0) {
                    if (result == null) {
                        result = new IntHashSet();
                    }
                    result.add(scanCol);
                }
            }
        }
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression agg = aggregates.getQuick(i).withoutAggregateFilters();
            if (agg.getOverload().getAggregateLowering() == AggregateLowering.Family.COUNT_DISTINCT
                    && agg.getArgumentCount() > 0
                    && agg.argumentAt(0) instanceof ColumnExpression colExpr) {
                final int scanCol = columnIdToScanCol.get(colExpr.getColumnId());
                if (scanCol >= 0) {
                    if (result == null) {
                        result = new IntHashSet();
                    }
                    result.add(scanCol);
                }
            }
        }
        return result;
    }

    /**
     * Registers single-key VARCHAR probe inputs of {@code join} so Parquet scans feeding them can emit
     * {@link ColumnView#LAYOUT_DICT} directly into {@code DictJoinProbeCache}. Returns the stack mark
     * for {@link #popJoinProbeDictKeys(int)}.
     */
    int pushJoinProbeDictKeys(JoinPlan join) {
        final int mark = joinProbePlans.size();
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (!isDictProbeEligibleKind(step.getJoinType()) || step.getNullKeyMatch() != null) {
                continue;
            }
            final JoinKey singleKey = singleEffectiveKey(step.getKeys());
            if (singleKey == null) {
                continue;
            }
            final BuildSide plannedSide = JoinStepRules.buildSide(steps, i, state.observedDrivingPlans);
            final boolean canSwap = plannedSide == BuildSide.SMALLER
                    || JoinStepRules.canRederiveBuildSide(steps, i, state.observedDrivingPlans);
            if (i == 1 && (plannedSide != BuildSide.MASTER || canSwap)) {
                final LogicalPlan masterInput = steps.getQuick(0).getInput();
                if (isVarcharColumn(masterInput.getOutput(), singleKey.getMasterColumnId())) {
                    joinProbePlans.add(masterInput);
                    joinProbeColumnIds.add(singleKey.getMasterColumnId());
                }
            }
            if (plannedSide == BuildSide.MASTER || canSwap) {
                final LogicalPlan slaveInput = step.getInput();
                if (isVarcharColumn(slaveInput.getOutput(), singleKey.getSlaveColumnId())) {
                    joinProbePlans.add(slaveInput);
                    joinProbeColumnIds.add(singleKey.getSlaveColumnId());
                }
            }
        }
        return mark;
    }

    void popJoinProbeDictKeys(int mark) {
        joinProbePlans.setPos(mark);
        joinProbeColumnIds.setPos(mark);
    }

    private static boolean isDictProbeEligibleKind(JoinKind kind) {
        return switch (kind) {
            case INNER, LEFT_OUTER, OUTER_LEFT, RIGHT_OUTER, FULL_OUTER, SEMI, ANTI -> true;
            default -> false;
        };
    }

    private static @Nullable JoinKey singleEffectiveKey(ObjList<JoinKey> keys) {
        JoinKey found = null;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getLookupKeyIndex() != -1) {
                continue;
            }
            if (found != null) {
                return null;
            }
            found = key;
        }
        return found;
    }

    private static boolean isVarcharColumn(OutputSchema schema, int columnId) {
        final int idx = schema.getColumnIndexById(columnId);
        return idx >= 0 && ColumnType.tagOf(schema.getColumnType(idx)) == ColumnType.VARCHAR;
    }

    /**
     * Splits a scan residual or table-function filter conjunction into a narrower Phase-1 late filter and a Phase-2
     * filter evaluated after the payload read when doing so strictly reduces the Phase-1 column footprint:
     * <ol>
     *   <li>Fixed-width conjuncts ahead of variable-size conjuncts;</li>
     *   <li>When every conjunct references variable-size columns and at least one data-reading conjunct is negated
     *       (such as {@code NOT LIKE} or {@code !=}), aux-only VARCHAR and positive data-reading conjuncts ahead of
     *       negated data-reading conjuncts;</li>
     *   <li>When every conjunct references variable-size columns without a negated split, aux-only VARCHAR conjuncts
     *       ahead of data-reading variable-size conjuncts;</li>
     *   <li>When every scan column is fixed-width, wide ({@code >= 4B}) point-equality conjuncts ahead of narrower
     *       or non-equality conjuncts, provided the remaining payload columns are at least half as wide as Phase 1.</li>
     * </ol>
     * Preserves evaluation order unless every conjunct is pure and infallible.
     */
    private static @Nullable PlanRules.SplitPredicate trySplitLateFilter(
            LogicalPlan leaf,
            BoundExpression predicate,
            OutputSchema output,
            @Nullable IntHashSet fullFilterColumns,
            boolean keepAuxOnlyWithFixed,
            io.questdb.griffin.plan.logical.BoundExpressionRewriter rewriter
    ) throws SqlException {
        if (!isCheapNativeFilter(predicate)) {
            return null;
        }
        final ObjList<BoundExpression> conjuncts = new ObjList<>();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        final int count = conjuncts.size();
        if (count < 2) {
            return null;
        }
        final ObjList<BoundExpression> fixed = new ObjList<>(count);
        final ObjList<BoundExpression> variable = new ObjList<>(count);
        boolean hasSeenVariable = false;
        boolean isVarReordered = false;
        for (int i = 0; i < count; i++) {
            final BoundExpression conjunct = conjuncts.getQuick(i);
            final boolean isVar = referencesVarSizeColumn(conjunct, output);
            if (isVar) {
                hasSeenVariable = true;
                variable.add(conjunct);
            } else {
                if (hasSeenVariable) {
                    isVarReordered = true;
                }
                fixed.add(conjunct);
            }
        }
        // Case 1: fixed-width conjuncts before variable-size conjuncts.
        if (fixed.size() > 0 && variable.size() > 0) {
            // On Parquet and native mmap scans, keep aux-only VARCHAR conjuncts (e.g. <> '', = '', IS [NOT] NULL)
            // in the same filter stage when no data-reading variable conjunct exists, so Parquet DictionaryFilter
            // and native Phase-1 aux-only evaluation decide every conjunct without touching .d data.
            if (keepAuxOnlyWithFixed) {
                final IntIntHashMap varcharColMap = buildVarcharColumnMap(output);
                final IntHashSet needsData = varcharColMap != null ? new IntHashSet() : null;
                boolean hasDataVar = false;
                for (int i = 0, n = variable.size(); i < n; i++) {
                    if (!isAuxOnlyVarConjunct(variable.getQuick(i), output, varcharColMap, needsData)) {
                        hasDataVar = true;
                        break;
                    }
                }
                if (!hasDataVar) {
                    return null;
                }
            }
            return tryBuildSplit(leaf, conjuncts, fixed, variable, isVarReordered, output, fullFilterColumns, rewriter);
        }
        // Cases 2 & 3: all conjuncts touch variable-size columns.
        if (fixed.size() == 0) {
            final IntIntHashMap varcharColMap = buildVarcharColumnMap(output);
            final IntHashSet needsData = varcharColMap != null ? new IntHashSet() : null;
            final ObjList<BoundExpression> posEarly = new ObjList<>(count);
            final ObjList<BoundExpression> negLate = new ObjList<>(count);
            boolean hasSeenNegLate = false;
            boolean isNegReordered = false;
            final ObjList<BoundExpression> auxEarly = new ObjList<>(count);
            final ObjList<BoundExpression> dataLate = new ObjList<>(count);
            boolean hasSeenDataLate = false;
            boolean isAuxReordered = false;
            boolean hasPositiveDataVar = false;
            for (int i = 0; i < count; i++) {
                final BoundExpression conjunct = conjuncts.getQuick(i);
                final boolean isAuxOnly = isAuxOnlyVarConjunct(conjunct, output, varcharColMap, needsData);
                if (isAuxOnly) {
                    if (hasSeenDataLate) {
                        isAuxReordered = true;
                    }
                    auxEarly.add(conjunct);
                    if (hasSeenNegLate) {
                        isNegReordered = true;
                    }
                    posEarly.add(conjunct);
                } else {
                    hasSeenDataLate = true;
                    dataLate.add(conjunct);
                    if (isNegatedPredicate(conjunct)) {
                        hasSeenNegLate = true;
                        negLate.add(conjunct);
                    } else {
                        hasPositiveDataVar = true;
                        if (hasSeenNegLate) {
                            isNegReordered = true;
                        }
                        posEarly.add(conjunct);
                    }
                }
            }
            if (hasPositiveDataVar && negLate.size() > 0) {
                final PlanRules.SplitPredicate negSplit = tryBuildSplit(
                        leaf, conjuncts, posEarly, negLate, isNegReordered, output, fullFilterColumns, rewriter
                );
                if (negSplit != null) {
                    return negSplit;
                }
            }
            if (auxEarly.size() > 0 && dataLate.size() > 0) {
                return tryBuildSplit(
                        leaf, conjuncts, auxEarly, dataLate, isAuxReordered, output, fullFilterColumns, rewriter
                );
            }
            return null;
        }
        // Case 4: all scan columns are fixed-width; split wide (>= 4B) point equalities ahead of narrow/range/IN.
        if (hasAnyVarSizeColumn(output)) {
            return null;
        }
        final ObjList<BoundExpression> wideEq = new ObjList<>(count);
        final ObjList<BoundExpression> otherFixed = new ObjList<>(count);
        boolean hasSeenOther = false;
        boolean isFixedReordered = false;
        for (int i = 0; i < count; i++) {
            final BoundExpression conjunct = conjuncts.getQuick(i);
            if (isWideFixedPointEquality(conjunct, output)) {
                if (hasSeenOther) {
                    isFixedReordered = true;
                }
                wideEq.add(conjunct);
            } else {
                hasSeenOther = true;
                otherFixed.add(conjunct);
            }
        }
        if (wideEq.size() == 0 || otherFixed.size() == 0) {
            return null;
        }
        if (isFixedReordered && !isAllPureAndInfallible(leaf, conjuncts)) {
            return null;
        }
        final BoundExpression earlyPredicate = combineConjuncts(wideEq, rewriter);
        final IntHashSet earlyCols = lateFilterColumns(earlyPredicate, output);
        if (earlyCols == null || (fullFilterColumns != null && earlyCols.size() >= fullFilterColumns.size())) {
            return null;
        }
        long earlyBytes = 0;
        long payloadBytes = 0;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final long width = ColumnType.sizeOf(output.getColumnType(i));
            if (earlyCols.contains(i)) {
                earlyBytes += width;
            } else {
                payloadBytes += width;
            }
        }
        if (payloadBytes * 2 < earlyBytes) {
            return null;
        }
        return new PlanRules.SplitPredicate(earlyPredicate, combineConjuncts(otherFixed, rewriter));
    }

    private static @Nullable PlanRules.SplitPredicate tryBuildSplit(
            LogicalPlan leaf,
            ObjList<BoundExpression> allConjuncts,
            ObjList<BoundExpression> early,
            ObjList<BoundExpression> late,
            boolean isReordered,
            OutputSchema output,
            @Nullable IntHashSet fullFilterColumns,
            io.questdb.griffin.plan.logical.BoundExpressionRewriter rewriter
    ) throws SqlException {
        if (early.size() == 0 || late.size() == 0) {
            return null;
        }
        if (isReordered && !isAllPureAndInfallible(leaf, allConjuncts)) {
            return null;
        }
        final BoundExpression earlyPredicate = combineConjuncts(early, rewriter);
        final IntHashSet earlyCols = lateFilterColumns(earlyPredicate, output);
        if (earlyCols == null || (fullFilterColumns != null && earlyCols.size() >= fullFilterColumns.size())) {
            return null;
        }
        return new PlanRules.SplitPredicate(earlyPredicate, combineConjuncts(late, rewriter));
    }

    private static boolean isPureAndInfallible(LogicalPlan leaf, BoundExpression expr) {
        if (expr.isVolatile()
                || SqlExecutionRequirements.isObserved(expr)
                || LogicalPlans.hasSubquery(expr)
                || BatchFallibility.canFail(leaf, expr)) {
            return false;
        }
        return expr.walk(node -> {
            if (node instanceof FunctionExpression call && isShortCircuitFallible(call)) {
                return TreeWalk.STOP;
            }
            return TreeWalk.CONTINUE;
        });
    }

    /**
     * Strict short-circuit-safe fallibility guard for reordering {@code AND} conjuncts: unlike
     * {@link BatchFallibility#canFail} (which treats constant-operand implicit conversions as row-order
     * independent), hoisting a fallible conjunct ahead of an earlier short-circuiting conjunct can turn a
     * zero-match row into an exception (e.g. {@code WHERE v = 'match' AND i + 'x' > 0}). Also rejects
     * operations with runtime error paths not marked in {@link BatchFallibility} (such as {@code CONCAT}
     * length limits and {@code TIMESTAMP_FLOOR*}/{@code TIMESTAMP_CEIL} overflow).
     */
    private static boolean isShortCircuitFallible(FunctionExpression call) {
        final FunctionFactoryDescriptor overload = call.getOverload();
        if (!Fallibility.areArgumentsInfallible(call) || overload.getFactory().isFallible(call.getArguments())) {
            return true;
        }
        final ScalarLowering.Operation op = overload.getScalarLowering();
        if (op == null) {
            return true;
        }
        final FunctionFactory impl = overload.getImplementation();
        if (impl instanceof HostFunctionFactory || impl instanceof RecordFreeFunctionFactory) {
            return true;
        }
        if (BatchFallibility.canCallFail(call)) {
            return true;
        }
        final boolean isOpFallible = switch (op) {
            case ADD_TIMESTAMP_LONG, BAR, BASE64, CONCAT, EQ_GEOHASH_STR, EQ_INT_STR, EQ_LONG256_STR,
                 EQ_SYMBOL_LONG, EQ_UUID_STR, IPV4_CONTAINED_BY, IPV4_CONTAINED_BY_OR_EQUAL,
                 IPV4_CONTAINS, IPV4_CONTAINS_OR_EQUAL, LPAD, MAKE_GEOHASH, MATCH, NETMASK, NOT_MATCH,
                 QUOTE_IDENT, REPLACE, RPAD, SPLIT_PART, SUB_TIMESTAMP_LONG, TIMESTAMP_CEIL,
                 TIMESTAMP_FLOOR, TIMESTAMP_FLOOR_FROM, TIMESTAMP_FLOOR_OFFSET, TIMESTAMP_FLOOR_OFFSET_UTC,
                 TO_CHAR_BINARY, TO_DATE, TO_LONG128, TO_LONG256, TO_PG_DATE, TO_STR, TO_TIMESTAMP,
                 TO_TIMEZONE, TO_UTC, TO_UUID, WITHIN_BOX, WITHIN_GEOHASH, WITHIN_RADIUS -> true;
            case CAST -> {
                if (call.getArgumentCount() == 0) {
                    yield true;
                }
                final int srcType = call.argumentAt(0).getDataType();
                final int dstType = call.getDataType();
                if (ColumnType.isDecimal(dstType)) {
                    yield !BatchFallibility.isExactDecimal(call);
                }
                if (srcType == ColumnType.NULL) {
                    yield false;
                }
                if (ColumnType.isVarcharOrString(dstType)
                        && (ColumnType.isVarcharOrString(srcType) || ColumnType.isSymbol(srcType))) {
                    yield false;
                }
                yield !BatchFallibility.convertsWithoutFailure(srcType);
            }
            case SUBSTRING -> call.getArgumentCount() >= 3
                    && !(call.argumentAt(2) instanceof ConstantExpression c && !c.isNull() && c.getLongValue() >= 0);
            case LIKE, ILIKE, GLOB ->
                    call.getArgumentCount() < 2 || !(call.argumentAt(1) instanceof ConstantExpression);
            case DATE_TRUNC, EXTRACT ->
                    call.getArgumentCount() < 1 || !(call.argumentAt(0) instanceof ConstantExpression);
            case CASE, SWITCH, COALESCE ->
                    ColumnType.isDecimal(call.getDataType()) && !BatchFallibility.isExactDecimal(call);
            default -> false;
        };
        if (isOpFallible) {
            return true;
        }
        if (op == ScalarLowering.Operation.CAST || BatchFallibility.isExactDecimal(call)) {
            return false;
        }
        final int resultType = call.getDataType();
        final boolean isChoice = op == ScalarLowering.Operation.CASE
                || op == ScalarLowering.Operation.SWITCH
                || op == ScalarLowering.Operation.COALESCE
                || op == ScalarLowering.Operation.NULLIF
                || op == ScalarLowering.Operation.GREATEST
                || op == ScalarLowering.Operation.LEAST;
        final boolean isTextIn = op == ScalarLowering.Operation.IN_VARCHAR
                || op == ScalarLowering.Operation.IN_STR
                || op == ScalarLowering.Operation.IN_SYMBOL;
        final boolean isTypedIn = op == ScalarLowering.Operation.IN_CHAR
                || op == ScalarLowering.Operation.IN_UUID
                || op == ScalarLowering.Operation.IN_IPV4
                || op == ScalarLowering.Operation.IN_LONG256;
        final OrderingFunctionFactory orderingFactory = overload.getFactory() instanceof OrderingFunctionFactory f
                && f.getComparedType() != ColumnType.UNDEFINED ? f : null;
        boolean hasCoarseTime = false;
        boolean hasNanoTime = ColumnType.isTimestampNano(resultType);
        final int firstArgType = call.getArgumentCount() > 0 ? call.argumentAt(0).getDataType() : ColumnType.UNDEFINED;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            final int argType = arg.getDataType();
            if (Fallibility.isCoarseTime(argType)) {
                hasCoarseTime = true;
            }
            if (ColumnType.isTimestampNano(argType)) {
                hasNanoTime = true;
            }
            if (orderingFactory != null
                    && NullValue.ofArgument(arg, NullValue.NOT_NULL, orderingFactory.getComparedType()) == NullValue.MAY_FAIL) {
                return true;
            }
            if (argType == ColumnType.NULL
                    || BatchFallibility.convertsWithoutFailure(argType)
                    || BatchFallibility.readsWithoutConversion(call, i)) {
                continue;
            }
            if (isChoice && (argType == resultType
                    || (ColumnType.isVarcharOrString(resultType) && (ColumnType.isVarcharOrString(argType) || ColumnType.isSymbol(argType))))) {
                continue;
            }
            if (isTextIn && (ColumnType.isVarcharOrString(argType) || ColumnType.isSymbol(argType) || argType == ColumnType.CHAR)) {
                continue;
            }
            if (isTypedIn && argType == firstArgType) {
                continue;
            }
            return true;
        }
        return hasCoarseTime && hasNanoTime;
    }

    private static boolean isAllPureAndInfallible(LogicalPlan leaf, ObjList<BoundExpression> conjuncts) {
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (!isPureAndInfallible(leaf, conjuncts.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code expression} calls a server function or volatile clock function ({@code systimestamp()},
     * {@code systimestamp_ns()}, {@code sysdate()}) that can route evaluation to Java {@code ServerColumns},
     * where {@code VarcharTypeDriver.getSplitValue()} requires full {@code .d} data for out-of-line rows.
     */
    private static boolean hasServerOrVolatileClockCall(BoundExpression expression) {
        return NativeExecutionLowering.callsServer(expression)
                || !expression.walk(node -> {
            if (node instanceof FunctionExpression call) {
                final ScalarLowering.Operation op = call.getOverload().getScalarLowering();
                if (op == ScalarLowering.Operation.SYSTIMESTAMP
                        || op == ScalarLowering.Operation.SYSTIMESTAMP_NS
                        || op == ScalarLowering.Operation.SYSDATE) {
                    return TreeWalk.STOP;
                }
            }
            return TreeWalk.CONTINUE;
        });
    }

    private static @Nullable IntIntHashMap buildVarcharColumnMap(OutputSchema output) {
        IntIntHashMap map = null;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (ColumnType.tagOf(output.getColumnType(i)) == ColumnType.VARCHAR) {
                if (map == null) {
                    map = new IntIntHashMap();
                }
                map.put(output.getColumnId(i), i);
            }
        }
        return map;
    }

    private static boolean isAuxOnlyVarConjunct(
            BoundExpression conjunct,
            OutputSchema output,
            @Nullable IntIntHashMap varcharColMap,
            @Nullable IntHashSet needsData
    ) {
        if (varcharColMap == null
                || needsData == null
                || SqlExecutionRequirements.isObserved(conjunct)
                || hasServerOrVolatileClockCall(conjunct)) {
            return false;
        }
        final boolean[] hasNonVarcharVarSize = new boolean[1];
        conjunct.walk(node -> {
            if (node instanceof ColumnExpression column) {
                final int idx = output.getColumnIndexById(column.getColumnId());
                if (idx >= 0) {
                    final int type = output.getColumnType(idx);
                    if (ColumnType.isVarSize(type) && ColumnType.tagOf(type) != ColumnType.VARCHAR) {
                        hasNonVarcharVarSize[0] = true;
                        return TreeWalk.STOP;
                    }
                }
            }
            return TreeWalk.CONTINUE;
        });
        if (hasNonVarcharVarSize[0]) {
            return false;
        }
        needsData.clear();
        checkAuxOnlyExpression(conjunct, varcharColMap, needsData);
        return needsData.size() == 0;
    }

    /**
     * Statically orders pure, infallible top-level {@code AND} conjuncts ahead of runtime adaptive reordering
     * by general cost/selectivity tier:
     * <ol>
     *   <li>fixed-width predicates;</li>
     *   <li>aux-only VARCHAR predicates (nullness, empty/length, inlined {@code <= 9B} comparisons);</li>
     *   <li>positive data-reading variable-length predicates;</li>
     *   <li>negative data-reading variable-length predicates ({@code NOT LIKE}, {@code !=}, {@code NOT IN}, etc.).</li>
     * </ol>
     * Preserves original relative order within each tier and leaves the expression untouched when already ordered
     * or when any conjunct is volatile, observed, contains a subquery, or may fail.
     */
    public static BoundExpression orderPureConjuncts(
            LogicalPlan leaf,
            BoundExpression predicate,
            OutputSchema output,
            io.questdb.griffin.plan.logical.BoundExpressionRewriter rewriter
    ) throws SqlException {
        if (!isCheapNativeFilter(predicate)) {
            return predicate;
        }
        final ObjList<BoundExpression> conjuncts = new ObjList<>();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        final int count = conjuncts.size();
        if (count < 2) {
            return predicate;
        }
        IntIntHashMap varcharColMap = null;
        IntHashSet needsData = null;
        boolean hasBuiltVarcharMap = false;
        final ObjList<BoundExpression> tier0 = new ObjList<>(count);
        final ObjList<BoundExpression> tier1 = new ObjList<>(count);
        final ObjList<BoundExpression> tier2 = new ObjList<>(count);
        final ObjList<BoundExpression> tier3 = new ObjList<>(count);
        int maxTier = 0;
        boolean isReordered = false;
        for (int i = 0; i < count; i++) {
            final BoundExpression conjunct = conjuncts.getQuick(i);
            final int tier;
            if (!referencesVarSizeColumn(conjunct, output)) {
                tier = 0;
                tier0.add(conjunct);
            } else {
                if (!hasBuiltVarcharMap) {
                    hasBuiltVarcharMap = true;
                    varcharColMap = buildVarcharColumnMap(output);
                    needsData = varcharColMap != null ? new IntHashSet() : null;
                }
                if (isAuxOnlyVarConjunct(conjunct, output, varcharColMap, needsData)) {
                    tier = 1;
                    tier1.add(conjunct);
                } else if (!isNegatedPredicate(conjunct)) {
                    tier = 2;
                    tier2.add(conjunct);
                } else {
                    tier = 3;
                    tier3.add(conjunct);
                }
            }
            if (tier < maxTier) {
                isReordered = true;
            } else {
                maxTier = tier;
            }
        }
        if (!isReordered || !isAllPureAndInfallible(leaf, conjuncts)) {
            return predicate;
        }
        final ObjList<BoundExpression> ordered = new ObjList<>(count);
        ordered.addAll(tier0);
        ordered.addAll(tier1);
        ordered.addAll(tier2);
        ordered.addAll(tier3);
        return combineConjuncts(ordered, rewriter);
    }

    private static boolean isNegatedPredicate(BoundExpression expr) {
        if (!(expr instanceof FunctionExpression call)) {
            return false;
        }
        return call.getOverload().getScalarLowering() == ScalarLowering.Operation.NOT
                || call.getOverload().isNegated()
                || Chars.equals(call.getIntrinsicName(), "!=")
                || Chars.equals(call.getIntrinsicName(), "<>");
    }

    private static boolean hasAnyVarSizeColumn(OutputSchema output) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (ColumnType.isVarSize(output.getColumnType(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isWideFixedPointEquality(BoundExpression conjunct, OutputSchema output) {
        if (!(conjunct instanceof FunctionExpression call)
                || call.getArgumentCount() != 2
                || call.getOverload().isNegated()
                || !Chars.equals(call.getIntrinsicName(), "=")) {
            return false;
        }
        final BoundExpression a0 = call.argumentAt(0);
        final BoundExpression a1 = call.argumentAt(1);
        return isWideFixedColEqScalar(a0, a1, output) || isWideFixedColEqScalar(a1, a0, output);
    }

    private static boolean isWideFixedColEqScalar(BoundExpression colExpr, BoundExpression valExpr, OutputSchema output) {
        if (!(colExpr instanceof ColumnExpression col) || col.isCast()) {
            return false;
        }
        final int idx = output.getColumnIndexById(col.getColumnId());
        if (idx < 0) {
            return false;
        }
        final int type = output.getColumnType(idx);
        if (ColumnType.isVarSize(type) || ColumnType.sizeOf(type) < Integer.BYTES) {
            return false;
        }
        if (valExpr instanceof ConstantExpression c) {
            return !c.isNull();
        }
        return valExpr instanceof BindVariableExpression;
    }

    /**
     * Returns the subset of VARCHAR columns in {@code filterColumns} that {@code predicate} accesses solely through
     * their 16-byte aux (.i) header, so Phase 1 of a native two-phase late read can skip their .d files even when a
     * later stage needs their full text.
     */
    private static @Nullable IntHashSet computePredicateAuxOnlyColumns(
            BoundExpression predicate,
            OutputSchema output,
            IntHashSet filterColumns
    ) {
        if (PhysicalFilter.isByRow(predicate)
                || LogicalPlans.hasSubquery(predicate)
                || SqlExecutionRequirements.isObserved(predicate)
                || hasServerOrVolatileClockCall(predicate)) {
            return null;
        }
        IntIntHashMap columnIdToScanCol = null;
        IntHashSet candidateCols = null;
        for (int i = 0, n = filterColumns.size(); i < n; i++) {
            final int scanCol = filterColumns.get(i);
            if (ColumnType.tagOf(output.getColumnType(scanCol)) == ColumnType.VARCHAR) {
                if (columnIdToScanCol == null) {
                    columnIdToScanCol = new IntIntHashMap();
                    candidateCols = new IntHashSet();
                }
                columnIdToScanCol.put(output.getColumnId(scanCol), scanCol);
                candidateCols.add(scanCol);
            }
        }
        if (columnIdToScanCol == null) {
            return null;
        }
        final IntHashSet needsData = new IntHashSet();
        checkAuxOnlyExpression(predicate, columnIdToScanCol, needsData);
        if (needsData.size() >= candidateCols.size()) {
            return null;
        }
        final IntHashSet result = new IntHashSet(candidateCols.size() - needsData.size());
        for (int i = 0, n = candidateCols.size(); i < n; i++) {
            final int scanCol = candidateCols.get(i);
            if (!needsData.contains(scanCol)) {
                result.add(scanCol);
            }
        }
        return result.size() > 0 ? result : null;
    }

    private static BoundExpression combineConjuncts(
            ObjList<BoundExpression> conjuncts,
            io.questdb.griffin.plan.logical.BoundExpressionRewriter rewriter
    ) throws SqlException {
        BoundExpression all = conjuncts.getQuick(0);
        for (int i = 1, n = conjuncts.size(); i < n; i++) {
            final BoundExpression next = conjuncts.getQuick(i);
            all = rewriter.combineConjunction(all, next, next.getPosition());
        }
        return all;
    }

    private static boolean referencesVarSizeColumn(BoundExpression expression, OutputSchema output) {
        final boolean[] found = new boolean[1];
        expression.walk(node -> {
            if (node instanceof ColumnExpression column) {
                final int idx = output.getColumnIndexById(column.getColumnId());
                if (idx >= 0 && ColumnType.isVarSize(output.getColumnType(idx))) {
                    found[0] = true;
                    return TreeWalk.STOP;
                }
            }
            return TreeWalk.CONTINUE;
        });
        return found[0];
    }

    /**
     * Collects VARCHAR scan columns whose consumers across this segment read only the 16-byte aux (.i) header
     * (never .d data) and never pass the column out of the segment: {@code length_bytes(col)},
     * {@code col IS [NOT] NULL}, {@code COUNT(col)}, and constant equality / small {@code IN} with inlined
     * ({@code <= 9} UTF-8 byte) or NULL constants.
     */
    private @Nullable IntHashSet computeAuxOnlyColumns(
            @Nullable ScanPlan scan,
            OutputSchema scanOutput,
            @Nullable BoundExpression gate,
            @Nullable BoundExpression driverResidual,
            @Nullable BoundExpression consumerResidual,
            @Nullable BoundExpression candidatePredicate,
            int base,
            int consumerTop,
            int latestTop,
            boolean canConsumeGroupingInDrivers,
            boolean allowInlinedConstants
    ) {
        IntIntHashMap columnIdToScanCol = null;
        IntList liveScanCols = null;
        IntHashSet allVarcharCols = null;
        for (int i = 0, n = scanOutput.getColumnCount(); i < n; i++) {
            if (ColumnType.tagOf(scanOutput.getColumnType(i)) == ColumnType.VARCHAR) {
                if (columnIdToScanCol == null) {
                    columnIdToScanCol = new IntIntHashMap();
                    liveScanCols = new IntList();
                    allVarcharCols = new IntHashSet();
                }
                columnIdToScanCol.put(scanOutput.getColumnId(i), i);
                liveScanCols.add(i);
                allVarcharCols.add(i);
            }
        }
        if (columnIdToScanCol == null) {
            return null;
        }
        final IntHashSet needsData = new IntHashSet();
        if (gate != null) {
            markReferencedVarcharCols(gate, columnIdToScanCol, needsData);
        }
        if (consumerResidual != null) {
            markReferencedVarcharCols(consumerResidual, columnIdToScanCol, needsData);
        }
        if (candidatePredicate != null) {
            markReferencedVarcharCols(candidatePredicate, columnIdToScanCol, needsData);
        }
        if (driverResidual != null) {
            if (PhysicalFilter.isByRow(driverResidual)
                    || LogicalPlans.hasSubquery(driverResidual)
                    || hasServerOrVolatileClockCall(driverResidual)) {
                markReferencedVarcharCols(driverResidual, columnIdToScanCol, needsData);
            } else {
                checkAuxOnlyExpression(driverResidual, columnIdToScanCol, needsData, allowInlinedConstants);
            }
        }
        IntIntHashMap nextMap = null;
        IntList nextLive = null;
        for (int idx = state.chain.size() - 1; idx >= base; idx--) {
            final LogicalPlan stage = state.chain.getQuick(idx);
            if (stage instanceof FilterPlan filter) {
                if (isScanResidual(filter, scan)) {
                    continue;
                }
                final BoundExpression pred = filter.getPredicate();
                if (idx <= consumerTop
                        || isGate(filter.getAlgorithm())
                        || PhysicalFilter.isByRow(pred)
                        || LogicalPlans.hasSubquery(pred)
                        || hasServerOrVolatileClockCall(pred)) {
                    markReferencedVarcharCols(pred, columnIdToScanCol, needsData);
                } else {
                    checkAuxOnlyExpression(pred, columnIdToScanCol, needsData, allowInlinedConstants);
                }
                continue;
            }
            if (stage instanceof SortPlan sort && !sort.requiresSort()) {
                continue;
            }
            if (stage instanceof ProjectPlan project) {
                if (idx <= consumerTop || PlanRules.isByRow(project) || BatchOperatorLowering.isReferencing(project)
                        || generator.lowering.isSortPayload(project)) {
                    markAllLiveCols(liveScanCols, needsData);
                    break;
                }
                if (nextMap == null) {
                    nextMap = new IntIntHashMap();
                    nextLive = new IntList();
                } else {
                    nextMap.clear();
                    nextLive.clear();
                }
                final OutputSchema projOut = project.getOutput();
                final ObjList<BoundExpression> exprs = project.getExpressions();
                boolean hasServerCall = false;
                for (int j = 0, m = exprs.size(); j < m && !hasServerCall; j++) {
                    hasServerCall = hasServerOrVolatileClockCall(exprs.getQuick(j));
                }
                for (int j = 0, m = exprs.size(); j < m; j++) {
                    final BoundExpression expr = exprs.getQuick(j);
                    if (expr instanceof ColumnExpression colExpr && !colExpr.isCast()) {
                        final int scanCol = columnIdToScanCol.get(colExpr.getColumnId());
                        if (scanCol >= 0) {
                            nextMap.put(projOut.getColumnId(j), scanCol);
                            nextLive.add(scanCol);
                        }
                    } else if (LogicalPlans.hasSubquery(expr)
                            || hasServerOrVolatileClockCall(expr)
                            || (hasServerCall && (expr.getFunctionFlags() & BoundExpression.RANDOM) != 0)) {
                        markReferencedVarcharCols(expr, columnIdToScanCol, needsData);
                    } else {
                        checkAuxOnlyExpression(expr, columnIdToScanCol, needsData, allowInlinedConstants);
                    }
                }
                final IntIntHashMap tmp = columnIdToScanCol;
                columnIdToScanCol = nextMap;
                nextMap = tmp;
                final IntList tmpLive = liveScanCols;
                liveScanCols = nextLive;
                nextLive = tmpLive;
                if (liveScanCols.size() == 0) {
                    break;
                }
                continue;
            }
            if (idx == latestTop && canConsumeGroupingInDrivers) {
                if (stage instanceof AggregatePlan aggregate && BatchAggregatePlanner.canGroup(aggregate)) {
                    checkGroupingAuxOnly(aggregate, columnIdToScanCol, needsData, allowInlinedConstants);
                    liveScanCols.clear();
                    break;
                }
                if (stage instanceof SampleByPlan sample && BatchAggregatePlanner.canSample(sample)) {
                    checkGroupingAuxOnly(sample, columnIdToScanCol, needsData, allowInlinedConstants);
                    liveScanCols.clear();
                    break;
                }
            }
            markAllLiveCols(liveScanCols, needsData);
            break;
        }
        // Any VARCHAR scan column still live past `base` escapes to an enclosing operator or query output.
        markAllLiveCols(liveScanCols, needsData);
        if (needsData.size() >= allVarcharCols.size()) {
            return null;
        }
        final IntHashSet result = new IntHashSet(allVarcharCols.size() - needsData.size());
        for (int i = 0, n = allVarcharCols.size(); i < n; i++) {
            final int scanCol = allVarcharCols.get(i);
            if (!needsData.contains(scanCol)) {
                result.add(scanCol);
            }
        }
        return result.size() > 0 ? result : null;
    }

    private static void checkGroupingAuxOnly(
            GroupingPlan grouping,
            IntIntHashMap columnIdToScanCol,
            IntHashSet needsData,
            boolean allowInlinedConstants
    ) {
        // InputProjection.isByRow() switches the entire projection to Java PreEvaluation if any sibling expression
        // is observed; NativeBindings also routes server-calling and sibling RANDOM expressions to ServerColumns.
        boolean isObserved = false;
        boolean hasServerCall = false;
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            if (!isObserved && SqlExecutionRequirements.isObserved(key)) {
                isObserved = true;
            }
            if (!hasServerCall && hasServerOrVolatileClockCall(key)) {
                hasServerCall = true;
            }
        }
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression agg = aggregates.getQuick(i);
            for (int a = 0, m = agg.getArgumentCount(); a < m; a++) {
                final BoundExpression arg = agg.argumentAt(a);
                if (!isObserved && SqlExecutionRequirements.isObserved(arg)) {
                    isObserved = true;
                }
                if (!hasServerCall && hasServerOrVolatileClockCall(arg)) {
                    hasServerCall = true;
                }
            }
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            if (isObserved
                    || key instanceof ColumnExpression
                    || LogicalPlans.hasSubquery(key)
                    || hasServerOrVolatileClockCall(key)
                    || (hasServerCall && (key.getFunctionFlags() & BoundExpression.RANDOM) != 0)) {
                markReferencedVarcharCols(key, columnIdToScanCol, needsData);
            } else {
                checkAuxOnlyExpression(key, columnIdToScanCol, needsData, allowInlinedConstants);
            }
        }
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression agg = aggregates.getQuick(i);
            FunctionFactoryDescriptor baseOverload = agg.getOverload();
            int baseArgCount = agg.getArgumentCount();
            while (baseOverload.getImplementation() instanceof FilteredAggregateFactory filtered) {
                baseOverload = filtered.getBase();
                baseArgCount--;
            }
            for (int f = baseArgCount, total = agg.getArgumentCount(); f < total; f++) {
                final BoundExpression filterExpr = agg.argumentAt(f);
                if (isObserved
                        || PhysicalFilter.isByRow(filterExpr)
                        || LogicalPlans.hasSubquery(filterExpr)
                        || hasServerOrVolatileClockCall(filterExpr)
                        || (hasServerCall && (filterExpr.getFunctionFlags() & BoundExpression.RANDOM) != 0)) {
                    markReferencedVarcharCols(filterExpr, columnIdToScanCol, needsData);
                } else {
                    checkAuxOnlyExpression(filterExpr, columnIdToScanCol, needsData, allowInlinedConstants);
                }
            }
            // Direct bare non-cast COUNT(col) bypasses InputProjection and reads only the aux null bit.
            if (baseOverload.getAggregateLowering() == AggregateLowering.Family.COUNT
                    && baseArgCount == 1
                    && agg.argumentAt(0) instanceof ColumnExpression col
                    && !col.isCast()
                    && ColumnType.tagOf(col.getDataType()) == ColumnType.VARCHAR) {
                continue;
            }
            for (int a = 0; a < baseArgCount; a++) {
                final BoundExpression arg = agg.argumentAt(a);
                if (isObserved
                        || arg instanceof ColumnExpression
                        || LogicalPlans.hasSubquery(arg)
                        || hasServerOrVolatileClockCall(arg)
                        || (hasServerCall && (arg.getFunctionFlags() & BoundExpression.RANDOM) != 0)) {
                    markReferencedVarcharCols(arg, columnIdToScanCol, needsData);
                } else {
                    checkAuxOnlyExpression(arg, columnIdToScanCol, needsData, allowInlinedConstants);
                }
            }
        }
    }

    private static void checkAuxOnlyExpression(
            BoundExpression expression,
            IntIntHashMap columnIdToScanCol,
            IntHashSet needsData
    ) {
        checkAuxOnlyExpression(expression, columnIdToScanCol, needsData, true);
    }

    private static void checkAuxOnlyExpression(
            BoundExpression expression,
            IntIntHashMap columnIdToScanCol,
            IntHashSet needsData,
            boolean allowInlinedConstants
    ) {
        if (expression instanceof ColumnExpression column) {
            final int scanCol = columnIdToScanCol.get(column.getColumnId());
            if (scanCol >= 0) {
                needsData.add(scanCol);
            }
            return;
        }
        if (!(expression instanceof FunctionExpression call)) {
            return;
        }
        final ScalarLowering.Operation op = call.getOverload().getScalarLowering();
        if (op == ScalarLowering.Operation.LENGTH_BYTES
                && call.getArgumentCount() == 1
                && (ColumnType.tagOf(call.getDataType()) == ColumnType.INT || ColumnType.tagOf(call.getDataType()) == ColumnType.LONG)
                && isTrackedVarcharColumn(call.argumentAt(0), columnIdToScanCol)) {
            return;
        }
        if ((op == ScalarLowering.Operation.EQ_VARCHAR || op == ScalarLowering.Operation.EQ_VARCHAR_STR)
                && call.getArgumentCount() == 2) {
            final BoundExpression a0 = call.argumentAt(0);
            final BoundExpression a1 = call.argumentAt(1);
            if (isTrackedVarcharColumn(a0, columnIdToScanCol) && a1 instanceof ConstantExpression c1
                    && isAuxOnlyVarcharConstant(c1, allowInlinedConstants)) {
                return;
            }
            if (isTrackedVarcharColumn(a1, columnIdToScanCol) && a0 instanceof ConstantExpression c0
                    && isAuxOnlyVarcharConstant(c0, allowInlinedConstants)) {
                return;
            }
        }
        if (op == ScalarLowering.Operation.IN_VARCHAR
                && !call.getOverload().isNegated()
                && call.getArgumentCount() >= 1
                && call.getArgumentCount() - 1 <= TEXT_SET_MAX_FEW
                && isTrackedVarcharColumn(call.argumentAt(0), columnIdToScanCol)) {
            boolean isAllAuxOnly = true;
            for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
                if (!(call.argumentAt(i) instanceof ConstantExpression c)
                        || !isAuxOnlyVarcharConstant(c, allowInlinedConstants)) {
                    isAllAuxOnly = false;
                    break;
                }
            }
            if (isAllAuxOnly) {
                return;
            }
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            checkAuxOnlyExpression(call.argumentAt(i), columnIdToScanCol, needsData, allowInlinedConstants);
        }
    }

    private static boolean isAuxOnlyVarcharConstant(ConstantExpression constant, boolean allowInlinedConstants) {
        if (allowInlinedConstants) {
            return isInlinedVarcharConstant(constant);
        }
        if (constant.isNull()) {
            return true;
        }
        final int tag = ColumnType.tagOf(constant.getDataType());
        if (tag == ColumnType.VARCHAR) {
            final Utf8Sequence value = constant.getVarcharValue();
            return value == null || value.size() == 0;
        }
        if (tag == ColumnType.STRING) {
            final CharSequence value = constant.getStrValue();
            return value == null || value.length() == 0;
        }
        return false;
    }

    private static boolean isTrackedVarcharColumn(BoundExpression expr, IntIntHashMap columnIdToScanCol) {
        return expr instanceof ColumnExpression col
                && !col.isCast()
                && ColumnType.tagOf(col.getDataType()) == ColumnType.VARCHAR
                && columnIdToScanCol.get(col.getColumnId()) >= 0;
    }

    private static boolean isInlinedVarcharConstant(ConstantExpression constant) {
        if (constant.isNull()) {
            return true;
        }
        final int tag = ColumnType.tagOf(constant.getDataType());
        if (tag == ColumnType.VARCHAR) {
            final Utf8Sequence value = constant.getVarcharValue();
            return value == null || value.size() <= VARCHAR_MAX_INLINED_BYTES;
        }
        if (tag == ColumnType.STRING) {
            final CharSequence value = constant.getStrValue();
            if (value == null) {
                return true;
            }
            final int len = value.length();
            if (len > VARCHAR_MAX_INLINED_BYTES) {
                return false;
            }
            int utf8Bytes = 0;
            for (int i = 0; i < len; i++) {
                final char c = value.charAt(i);
                if (c < 0x80) {
                    utf8Bytes += 1;
                } else if (c < 0x800) {
                    utf8Bytes += 2;
                } else if (Character.isHighSurrogate(c) && i + 1 < len && Character.isLowSurrogate(value.charAt(i + 1))) {
                    utf8Bytes += 4;
                    i++;
                } else if (Character.isSurrogate(c)) {
                    utf8Bytes += 1;
                } else {
                    utf8Bytes += 3;
                }
                if (utf8Bytes > VARCHAR_MAX_INLINED_BYTES) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    private static void markReferencedVarcharCols(
            BoundExpression expression,
            IntIntHashMap columnIdToScanCol,
            IntHashSet needsData
    ) {
        expression.walk(node -> {
            if (node instanceof ColumnExpression column) {
                final int scanCol = columnIdToScanCol.get(column.getColumnId());
                if (scanCol >= 0) {
                    needsData.add(scanCol);
                }
            }
            return TreeWalk.CONTINUE;
        });
    }

    private static void markAllLiveCols(IntList liveScanCols, IntHashSet needsData) {
        for (int i = 0, n = liveScanCols.size(); i < n; i++) {
            needsData.add(liveScanCols.getQuick(i));
        }
    }

    /**
     * Collects pass-through VARCHAR scan column indexes feeding a GROUP BY key, COUNT(DISTINCT col) argument,
     * DISTINCT key, single-key relational hash-join probe column, or native driver-level filter predicate so Parquet
     * decoding can emit dictionary codes ({@link ColumnView#LAYOUT_DICT}) directly.
     */
    private @Nullable IntHashSet computeDictColumns(
            LogicalPlan leaf,
            OutputSchema scanOutput,
            @Nullable BoundExpression driverResidual,
            int consumerTop,
            int base
    ) {
        IntIntHashMap columnIdToScanCol = null;
        for (int i = 0, n = scanOutput.getColumnCount(); i < n; i++) {
            if (ColumnType.tagOf(scanOutput.getColumnType(i)) == ColumnType.VARCHAR) {
                if (columnIdToScanCol == null) {
                    columnIdToScanCol = new IntIntHashMap();
                }
                columnIdToScanCol.put(scanOutput.getColumnId(i), i);
            }
        }
        if (columnIdToScanCol == null) {
            return null;
        }
        IntHashSet filterDictCols = null;
        if (driverResidual != null && !PhysicalFilter.isByRow(driverResidual)) {
            filterDictCols = collectReferencedDictColumns(driverResidual, columnIdToScanCol, null);
        }
        for (int idx = state.chain.size() - 1; idx > consumerTop; idx--) {
            final LogicalPlan stage = state.chain.getQuick(idx);
            if (stage instanceof FilterPlan filter && !isGate(filter.getAlgorithm()) && !PhysicalFilter.isByRow(filter.getPredicate())) {
                filterDictCols = collectReferencedDictColumns(filter.getPredicate(), columnIdToScanCol, filterDictCols);
            } else if (stage instanceof ProjectPlan) {
                // Stop scanning driver filters once a projection rewrites column ids.
                break;
            }
        }
        IntIntHashMap nextMap = null;
        boolean reachedBase = true;
        IntHashSet consumerResult = null;
        for (int idx = state.chain.size() - 1; idx >= base; idx--) {
            final LogicalPlan stage = state.chain.getQuick(idx);
            if (stage instanceof FilterPlan || (stage instanceof SortPlan sort && !sort.requiresSort())) {
                continue;
            }
            if (stage instanceof ProjectPlan project) {
                if (nextMap == null) {
                    nextMap = new IntIntHashMap();
                } else {
                    nextMap.clear();
                }
                final OutputSchema projOut = project.getOutput();
                final ObjList<BoundExpression> exprs = project.getExpressions();
                for (int j = 0, m = exprs.size(); j < m; j++) {
                    if (ColumnType.tagOf(projOut.getColumnType(j)) == ColumnType.VARCHAR
                            && exprs.getQuick(j) instanceof ColumnExpression colExpr) {
                        final int scanCol = columnIdToScanCol.get(colExpr.getColumnId());
                        if (scanCol >= 0) {
                            nextMap.put(projOut.getColumnId(j), scanCol);
                        }
                    }
                }
                if (nextMap.size() == 0) {
                    return filterDictCols;
                }
                final IntIntHashMap tmp = columnIdToScanCol;
                columnIdToScanCol = nextMap;
                nextMap = tmp;
                continue;
            }
            if (stage instanceof AggregatePlan aggregate) {
                consumerResult = collectGroupingDictColumns(aggregate, columnIdToScanCol);
                reachedBase = false;
                break;
            }
            if (stage instanceof SampleByPlan sample && BatchAggregatePlanner.canSample(sample)) {
                consumerResult = collectGroupingDictColumns(sample, columnIdToScanCol);
                reachedBase = false;
                break;
            }
            if (stage instanceof DistinctPlan distinct) {
                final OutputSchema distOut = distinct.getOutput();
                for (int j = 0, m = distOut.getColumnCount(); j < m; j++) {
                    final int scanCol = columnIdToScanCol.get(distOut.getColumnId(j));
                    if (scanCol >= 0) {
                        if (consumerResult == null) {
                            consumerResult = new IntHashSet();
                        }
                        consumerResult.add(scanCol);
                    }
                }
                reachedBase = false;
                break;
            }
            reachedBase = false;
            break;
        }
        if (reachedBase && joinProbePlans.size() > 0) {
            final LogicalPlan subplanRoot = state.chain.size() > base ? state.chain.getQuick(base) : leaf;
            for (int k = joinProbePlans.size() - 1; k >= 0; k--) {
                if (joinProbePlans.getQuick(k) == subplanRoot) {
                    final int scanCol = columnIdToScanCol.get(joinProbeColumnIds.getQuick(k));
                    if (scanCol >= 0) {
                        if (consumerResult == null) {
                            consumerResult = new IntHashSet();
                        }
                        consumerResult.add(scanCol);
                    }
                }
            }
        }
        if (filterDictCols == null) {
            return consumerResult;
        }
        if (consumerResult == null) {
            return filterDictCols;
        }
        consumerResult.addAll(filterDictCols);
        return consumerResult;
    }

    private @Nullable IntHashSet collectReferencedDictColumns(
            BoundExpression expr,
            IntIntHashMap columnIdToScanCol,
            @Nullable IntHashSet target
    ) {
        return dictColumnCollector.collect(expr, columnIdToScanCol, target);
    }

    /**
     * Shows at {@code scanNode} the conjuncts that the scan's dictionary-filtered stage can test on Parquet
     * dictionaries.
     */
    private void explainDictionaries(ExplainNode scanNode, ObjList<PhysicalOperator<?>> stages) {
        if (stages.size() > 0 && stages.getQuick(0) instanceof PhysicalFilter filter && filter.getDictionaryConjuncts().size() > 0) {
            scanNode.predicate("dictionary filter", generator.printer.conjunctionText(filter.getDictionaryConjuncts()));
        } else if (stages.size() > 1 && stages.getQuick(1) instanceof PhysicalFilter filter && filter.getDictionaryConjuncts().size() > 0) {
            scanNode.predicate("dictionary filter", generator.printer.conjunctionText(filter.getDictionaryConjuncts()));
        }
    }

    /**
     * What the filter right over a scan of {@code output} reads besides its rows, which reads {@code lateColumns} first. Of
     * Parquet files it may read their dictionaries, and then the scan decodes no column that only the filter reads: the
     * stages of the chain from {@code base} on, and {@code consumerResidual}, what the drivers leave of the predicate of
     * the scan, tell what they read.
     */
    private PhysicalFilter.DriverReads filterReads(PhysicalTableScan described, @Nullable ScanPlan scan, OutputSchema output,
                                                   @Nullable IntHashSet lateColumns, @Nullable IntHashSet lateAuxOnlyColumns,
                                                   @Nullable BoundExpression lateSplitResidual,
                                                   @Nullable BoundExpression consumerResidual, int base) {
        final @Nullable IntHashSet consumed = described.isParquetRead() || (lateColumns != null && !described.getReadPath().isExplicit())
                ? consumedColumnsAfterFilter(scan, output, lateSplitResidual, consumerResidual, base)
                : null;
        if (!described.isParquetRead()) {
            return new PhysicalFilter.DriverReads(lateColumns, lateAuxOnlyColumns, false, consumed, described.isRowBackward());
        }
        return new PhysicalFilter.DriverReads(lateColumns, true, consumed, described.isRowBackward());
    }

    private @Nullable IntHashSet consumedColumnsAfterFilter(
            @Nullable ScanPlan scan,
            OutputSchema output,
            @Nullable BoundExpression lateSplitResidual,
            @Nullable BoundExpression consumerResidual,
            int base
    ) {
        final IntHashSet consumed = new IntHashSet();
        final PlanExpressionVisitor reads = new PlanExpressionVisitor() {
            @Override
            public int visitColumnId(int columnId, int position) {
                final int index = output.getColumnIndexById(columnId);
                if (index >= 0) {
                    consumed.add(index);
                }
                return columnId;
            }

            @Override
            public BoundExpression visitExpression(BoundExpression expression) {
                expression.walk(node -> {
                    if (node instanceof ColumnExpression column) {
                        visitColumnId(column.getColumnId(), -1);
                    }
                    return TreeWalk.CONTINUE;
                });
                return expression;
            }
        };
        if (lateSplitResidual != null) {
            reads.visitExpression(lateSplitResidual);
        }
        if (consumerResidual != null) {
            reads.visitExpression(consumerResidual);
        }
        // the filter right over a table function is a stage of the chain, that of a table the residual of its scan
        int at = state.chain.size() - (scan == null ? 2 : 1);
        while (at >= base && state.chain.getQuick(at) instanceof FilterPlan filter) {
            if (!isScanResidual(filter, scan)) {
                filter.visitReads(reads);
            }
            at--;
        }
        // an aggregate and a projection compute their output from their expressions alone;
        // a sort payload projection moves above the sort, which consumes every column below it
        if (at < base || !(state.chain.getQuick(at) instanceof AggregatePlan
                || state.chain.getQuick(at) instanceof ProjectPlan project && !generator.lowering.isSortPayload(project))) {
            return null;
        }
        state.chain.getQuick(at).visitReads(reads);
        return consumed.size() < output.getColumnCount() ? consumed : null;
    }

    /**
     * The predicate that the first stage over a scan evaluates over the columns of the scan, or null: the
     * {@code residual} of a table, or the filter right over a table function. The stages over the scan are those of the
     * chain above {@code top}.
     */
    private @Nullable BoundExpression firstPredicate(@Nullable ScanPlan scan, @Nullable BoundExpression residual, int top) {
        return scan == null && top < state.chain.size() - 1 && state.chain.getLast() instanceof FilterPlan filter ? filter.getPredicate() : residual;
    }

    private boolean hasCheapNativeScanWhere(@Nullable ScanPlan scan, @Nullable BoundExpression driverResidual, int top) {
        if (driverResidual != null) {
            return isCheapNativeFilter(driverResidual);
        }
        final int first = state.chain.size() - 1;
        if (first > top && state.chain.getQuick(first) instanceof FilterPlan filter
                && !isScanResidual(filter, scan) && !isGate(filter.getAlgorithm())) {
            return isCheapNativeFilter(filter.getPredicate());
        }
        return false;
    }

    /**
     * Adds to {@code rows}, those of a scan, the filters and projections that its drivers run: that of {@code residual},
     * then the stages of the chain above {@code top}. {@code filterReads}: what a filter right over the scan asks of it.
     * Returns the metadata of the rows.
     */
    private RecordMetadata addScanStages(DriverRows rows, @Nullable ScanPlan scan, OutputSchema output, @Nullable BoundExpression residual,
                                         @Nullable BoundExpression lateResidual, @Nullable BoundExpression earlyChainPredicate,
                                         @Nullable BoundExpression lateChainPredicate, int top,
                                         PhysicalFilter.DriverReads filterReads,
                                         PhysicalFilter.DriverReads lateSplitFilterReads,
                                         @Nullable PhysicalOperator<?> deferredLateRf) throws SqlException {
        final ObjList<PhysicalOperator<?>> stages = rows.getStages();
        RecordMetadata metadata = rows.metadata();
        boolean isDeferredRfPending = deferredLateRf != null;
        try {
            if (residual != null) {
                addFilter(residual, null, output, metadata, stages, filterReads);
                if (lateResidual != null) {
                    addFilter(lateResidual, null, output, metadata, stages, lateSplitFilterReads);
                }
            }
            final int firstChainIdx = state.chain.size() - 1;
            for (int i = firstChainIdx; i > top; i--) {
                final LogicalPlan stage = state.chain.getQuick(i);
                if (stage instanceof FilterPlan filter && !isScanResidual(filter, scan)) {
                    if (isGate(filter.getAlgorithm())) {
                        if (isDeferredRfPending) {
                            stages.add(deferredLateRf);
                            isDeferredRfPending = false;
                        }
                        generator.lowering.explain(filter, null, rows.addGate(filter.getPredicate()));
                    } else if (i == firstChainIdx && earlyChainPredicate != null) {
                        if (isDeferredRfPending && !isCheapNativeFilter(earlyChainPredicate)) {
                            stages.add(deferredLateRf);
                            isDeferredRfPending = false;
                        }
                        addFilter(earlyChainPredicate, filter.getAlgorithm(), filter.getChild().getOutput(), metadata, stages, filterReads);
                        if (lateChainPredicate != null) {
                            addFilter(lateChainPredicate, null, filter.getChild().getOutput(), metadata, stages, lateSplitFilterReads);
                        }
                        generator.lowering.explain(filter, null, stages.getLast());
                    } else {
                        final BoundExpression stagePredicate = !PhysicalFilter.isByRow(filter.getPredicate())
                                ? orderPureConjuncts(filter.getChild(), filter.getPredicate(), filter.getChild().getOutput(), generator.expressionRewriter)
                                : filter.getPredicate();
                        if (isDeferredRfPending && !isCheapNativeFilter(stagePredicate)) {
                            stages.add(deferredLateRf);
                            isDeferredRfPending = false;
                        }
                        addFilter(stagePredicate, filter.getAlgorithm(), filter.getChild().getOutput(), metadata, stages, filterReads);
                        generator.lowering.explain(filter, null, stages.getLast());
                    }
                } else {
                    if (isDeferredRfPending) {
                        stages.add(deferredLateRf);
                        isDeferredRfPending = false;
                    }
                    metadata = generator.lowering.lowerDriverStage(stage, scan, metadata, stages);
                }
                rows.setRows(metadata, stage.getOutput());
                generator.attachLevel4RuntimeFilters(rows, stage);
            }
            if (isDeferredRfPending) {
                stages.add(deferredLateRf);
                isDeferredRfPending = false;
            }
            return metadata;
        } catch (Throwable th) {
            if (isDeferredRfPending) {
                Misc.free(deferredLateRf, th);
            }
            throw th;
        }
    }

    /**
     * Whether a predicate whose rows others observe, see {@link SqlExecutionRequirements#isObserved}, under the chain's plans
     * {@code [top, below)}, runs where its consumer's demand reaches it, so that it evaluates no row the consumer does not
     * read, see {@link BatchOperator#demand}: the stage of every plan above it passes the demand on, see
     * {@link BatchStageRule#passesDemand}. One that draws random numbers as well evaluates the rows of a frame at once.
     */
    boolean isConsumerDemanded(BoundExpression predicate, int top, int below) {
        return SqlExecutionRequirements.isObserved(predicate) && passesDemand(top, below);
    }

    /**
     * Whether any expression in {@code expressions} is observed under a chain whose stages in {@code [top, below)}
     * all pass consumer demand down, so the projection must run on the consumer rather than in parallel drivers.
     */
    boolean isConsumerDemanded(ObjList<BoundExpression> expressions, int top, int below) {
        boolean isObserved = false;
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (SqlExecutionRequirements.isObserved(expressions.getQuick(i))) {
                isObserved = true;
                break;
            }
        }
        return isObserved && passesDemand(top, below);
    }

    private boolean passesDemand(int top, int below) {
        for (int i = top; i < below; i++) {
            if (!(state.chain.getQuick(i) instanceof UnaryPlan stage) || !BatchStageRule.of(stage).passesDemand(stage)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The label of the gather through which a consumer on the segment's owner takes the output of the drivers: an ordered
     * gather that {@code order} names, or one that hands over ready batches.
     */
    static ExplainNode gather(BatchDelivery delivery, String order, OutputSchema output) {
        final String name = delivery.mode() == BatchDelivery.Mode.ORDERED ? "Ordered Gather" : "Gather";
        return new ExplainNode(name).note(delivery.gatherNote(order)).output(output);
    }

    /**
     * Whether several stages draw, the filter of {@code scan} or those of the chain, which legacy evaluates for one row
     * after another: the batches that reach them are then those of the scan, which no stage below may merge.
     */
    boolean drawsInTurns(@Nullable ScanPlan scan) {
        int stages = state.hasUnstableUpdateSet() ? 1 : 0;
        if (scan != null && hasUnstableStage(scan)) {
            stages++;
        }
        for (int i = state.chain.size() - 1; stages < 2 && i >= 0; i--) {
            if (hasUnstableStage(state.chain.getQuick(i))) {
                stages++;
            }
        }
        return stages > 1;
    }

    private int scanBatchRows(@Nullable ScanPlan scan) {
        if (!drawsInTurns(scan)) {
            return BATCH_ROW_COUNT;
        }
        return scan != null && !scan.isUpdate() && hasUnstableStage(scan) && state.context().isParallelFilterEnabled()
                && (scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES || scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_PATTERN
                || scan.getIndexRead() == ScanPlan.IndexRead.COVERING) ? Integer.MAX_VALUE : 1;
    }

    /**
     * The runtime intervals of the scan, which values of the execution bound, such as bind variables, {@code now()} or
     * the range of a materialized view refresh: the planner extracts them only to record their template, from which
     * every execution builds its own, see {@code PhysicalScan.frames}, and frees the functions the extraction built,
     * whose sub-queries stand in, see {@link FunctionInstantiator#beginSubqueryStandIns}: the scan claims the plans of
     * those sub-queries, which its executions read, see {@link SubqueryCatalog#claim}. The extraction neither shares
     * the value of a scalar sub-query bound with the consumers of that sub-query nor parks a declined bound for them,
     * since no consumer builds as the plan is described: each execution shares its own.
     */
    private RuntimeIntervals runtimeIntervals(ScanPlan scan, PlanTable table, boolean isKeepInitialModel) throws SqlException {
        assert scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME;
        if (scan.getIntervalPredicate() != null) {
            NativeExpressionLowering.checkBatchRoutes(scan.getIntervalPredicate());
        }
        final FunctionInstantiator instantiator = generator.functionInstantiator;
        final int sharedBoundMark = instantiator.getSharedBoundMark();
        // the bounds an earlier extraction built belong to another scan
        generator.intervalBounds.takeSuspendable();
        generator.intervalBounds.beginTemplate();
        RuntimeIntrinsicIntervalModel model = null;
        RuntimeIntrinsicIntervalModel adopted = null;
        Throwable failure = null;
        instantiator.beginSubqueryStandIns(generator.subqueries.claims());
        try {
            model = generator.extractIntervals(scan, table.getPartitionedBy(), state.context());
            final boolean isWaiting = generator.intervalBounds.takeSuspendable();
            final IntervalModelTemplate template = generator.intervalBounds.takeTemplate(model, table.getPartitionedBy(), isWaiting);
            final boolean isDeclined = state.context().getCairoEngine().getBatchTestHooks().isIntervalTemplateDeclined();
            // Hand the extracted model directly to the first execution when it holds real functions
            // (no subquery stand-ins, no WAL-waiting bounds, and template not declined) so runtime-constant
            // bound functions are owned by the factory instead of being closed before compile() returns.
            final boolean canAdopt = isKeepInitialModel && model != null && !isDeclined && !isWaiting
                    && (scan.getIntervalPredicate() == null || !LogicalPlans.hasSubquery(scan.getIntervalPredicate()));
            if (canAdopt) {
                adopted = model;
                model = null;
            }
            return new RuntimeIntervals(isDeclined ? null : template, isWaiting, adopted);
        } catch (Throwable th) {
            if (model == null && adopted == null) {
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
            if (failure != null) {
                failure = Misc.freeBestEffort(failure, adopted);
            }
            if (primary == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * The description of the index read of {@code scan}, over rows of {@code metadata}, or null for a scan of frames.
     */
    private @Nullable PhysicalScan.Index describeIndex(ScanPlan scan, PlanTable table, @Nullable LimitPlan briefTailLimit) throws SqlException {
        if (!isIndexRead(scan.getAccessPath()) && !isIndexedLatestBy(scan)) {
            return null;
        }
        final OutputSchema output = scan.getOutput();
        final int keyColumnIndex = output.getColumnIndexById(scan.getIndexColumnId());
        assert keyColumnIndex >= 0 : "the scan reads its key column";
        final boolean isKeyOrder = isKeyByKey(scan);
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
        final boolean isBackward = isLatest || scan.getIndexDirection() == SortDirection.DESCENDING;
        final boolean isCoveringForced = scan.getIndexRead() == ScanPlan.IndexRead.COVERING && scan.hasHint(ScanPlan.HINT_FORCE_USE_COVERING);
        final int tableKeyCol = scan.getSourceColumnIndexes().getQuick(keyColumnIndex);
        final boolean isPostingCountable = !isLatest && !scan.isUpdate()
                && isIndexRead(scan.getAccessPath())
                && IndexType.isPosting(table.getIndexType(tableKeyCol));
        final LimitPlan deliveryLimit = generator.deliveries.of(scan).limit();
        return PhysicalScan.Index.of(kind, keyColumnIndex, isCoveringForced, isPostingCountable, coveringMapping, values, pattern,
                pattern != null && MatchSymbolFunctionFactory.isNegatedPattern(pattern), isKeyOrder, isRankDescending, isBackward, isLatest,
                indexLimit(deliveryLimit != null ? deliveryLimit : briefTailLimit));
    }

    private @Nullable LimitPlan findBriefTailLimit(ScanPlan scan, int base) {
        final BatchDelivery delivery = generator.deliveries.of(scan);
        if (delivery.limit() != null || !delivery.isLimited()) {
            return null;
        }
        for (int i = state.chain.size() - 1; i >= base; i--) {
            final LogicalPlan stage = state.chain.getQuick(i);
            if (stage instanceof FilterPlan || stage instanceof ProjectPlan || stage instanceof SortPlan sort && !sort.requiresSort()) {
                continue;
            }
            if (stage instanceof LimitPlan limit && !BatchOperatorLowering.isSortLimit(limit)) {
                final LimitBounds.Values bounds = BatchOperatorLowering.constantBounds(limit);
                if (bounds != null) {
                    final long lastRows = bounds.getLastRowCount();
                    if (lastRows >= 0 && BatchRuntime.isSmall(lastRows)) {
                        return limit;
                    }
                }
            }
            break;
        }
        return null;
    }

    /**
     * The description of the scan, with the facts of its table that planning read, and the template of its runtime
     * intervals, which the planner extracts here.
     */
    private PhysicalScan describeScan(ScanPlan scan, @Nullable LimitPlan briefTailLimit) throws SqlException {
        return describeScan(scan, false, briefTailLimit);
    }

    private PhysicalScan describeScan(ScanPlan scan, boolean forceAscending) throws SqlException {
        return describeScan(scan, forceAscending, null);
    }

    private PhysicalScan describeScan(ScanPlan scan, boolean forceAscending, @Nullable LimitPlan briefTailLimit) throws SqlException {
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        assert accessPath != ScanPlan.AccessPath.EMPTY && accessPath != ScanPlan.AccessPath.POSTING_DISTINCT
                && accessPath != ScanPlan.AccessPath.UPDATE_STUB : accessPath;
        final PlanTable table = generator.planTables.of(scan);
        final RuntimeIntervals intervals = scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME ? runtimeIntervals(scan, table, true) : null;
        RuntimeIntrinsicIntervalModel initialIntervals = intervals != null ? intervals.initialModel() : null;
        final PhysicalScan described;
        try {
            final int columnCount = scan.getOutput().getColumnCount();
            final IntList indexes = new IntList(columnCount);
            final IntList shifts = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                final int sourceIndex = scan.getSourceColumnIndexes().getQuick(i);
                indexes.add(sourceIndex);
                shifts.add(Numbers.msb(ColumnType.sizeOf(table.getColumnType(sourceIndex))));
            }
            described = new PhysicalScan(generator.readPaths, generator.configuration, scan, table.getTableDescriptor(),
                    table.getPartitionedBy(), table.hasParquetPartitions(), table.hasCatalogPartitions(), table.isExplicitCatalogReadSupported(),
                    table.getPartitionTableVersion(),
                    scanMetadata(scan, table), indexes, shifts,
                    describeIndex(scan, table, briefTailLimit), isTierRead(scan) ? scan.getTableToken() : null, scan.isUpdate() || scan == state.requiredRowIdScan,
                    intervals != null ? intervals.template() : null, intervals != null && intervals.isWaiting(), forceAscending, initialIntervals);
            initialIntervals = null;
        } catch (Throwable th) {
            Misc.free(initialIntervals, th);
            throw th;
        }
        try {
            final CursorExpression keys = described.getKeySubquery();
            if (keys != null) {
                // the keys of an index read: the build generates the sub-query under the execution's context, as rows
                generator.subqueries.claim(keys.getSubquery(), false);
            }
            return described;
        } catch (Throwable th) {
            Misc.free(described, th);
            throw th;
        }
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
     * unless its rows come in page frames, which drivers read in parallel as they read a table's, or are a long series, of
     * which each driver writes parts.
     */
    PlanRows functionSourceRows(FunctionSourcePlan plan, int base) throws SqlException {
        state.hasExternalDataSource |= plan.hasExternalDataSource();
        // each execution builds the sub-queries that the arguments of the call read from their plans
        generator.subqueries.claim(plan);
        // the sources keep the factory, which the source of the plan's first execution builds over
        final RecordCursorFactory factory = generator.functionSources.peekSourceFactory(plan, state.context());
        final RecordMetadata sourceMetadata = CursorBatchSource.metadataOf(factory, state.context());
        // a filter that folds to false over the source empties it instead, see BatchPlanGenerator#emptied
        if (state.chain.size() > base && state.chain.getLast() instanceof FilterPlan filter && filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE) {
            state.chain.setPos(state.chain.size() - 1);
        }
        final ObjList<CharSequence> arguments = callArguments(plan);
        final ExplainNode node = generator.subqueries.withSubqueries(factory instanceof BatchScanProvider provider
                ? provider.explain(arguments) : explain(factory, arguments, state.context()), plan);
        if (plan.getRecordName() != null) {
            if (factory instanceof BatchScanProvider provider) {
                final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
                final PlanRows fields = segmentRows(
                        new PhysicalProviderScan(
                                generator.readPaths,
                                plan,
                                sourceMetadata,
                                false,
                                provider.supportsExplicitIo(),
                                provider.isParquetRead()
                        ),
                        plan,
                        node,
                        plan.getRecordSchema(),
                        null,
                        null,
                        null,
                        state.chain.size()
                );
                final Subplan serialFields = fields.serial();
                PhysicalRecordSource records = null;
                try {
                    records = new PhysicalRecordSource(serialFields.pipeline(), sourceMetadata);
                    records.show(new ExplainNode("Record Projection").output(metadata).keepRows());
                } catch (Throwable th) {
                    if (records != null) {
                        Misc.free(records, th);
                    } else {
                        Misc.free(serialFields, th);
                    }
                    throw th;
                }
                return generator.pipeline(records, metadata, base, state.chain.size() - 1, null, new ObjList<>());
            }
            final IntList indexes = new IntList(sourceMetadata.getColumnCount());
            for (int i = 0, n = sourceMetadata.getColumnCount(); i < n; i++) {
                indexes.add(i);
            }
            final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
            final PhysicalFunctionSource records = new PhysicalFunctionSource(plan, indexes, true, null);
            try {
                // the source, under the projection of its records
                records.show(node);
                records.show(new ExplainNode("Record Projection").output(metadata).keepRows());
            } catch (Throwable th) {
                Misc.free(records, th);
                throw th;
            }
            return generator.pipeline(records, metadata, base, state.chain.size() - 1, null, new ObjList<>());
        }
        final IntList columnIndexes = plan.getSourceColumnIndexes();
        final GenericRecordMetadata metadata = functionMetadata(plan, sourceMetadata);
        if (factory instanceof BatchScanProvider provider) {
            final int top = state.chain.size() - 1;
            // the drivers filter the rows, so the row groups that statistics prove hold no row can go unread
            final boolean hasPruning = provider.isParquetRead()
                    && top >= base
                    && state.chain.getQuick(top) instanceof FilterPlan filter
                    && isDriverStage(filter)
                    && state.context().isParquetRowGroupPruningEnabled();
            final PhysicalProviderScan described = new PhysicalProviderScan(
                    generator.readPaths,
                    plan,
                    metadata,
                    hasPruning,
                    provider.supportsExplicitIo(),
                    provider.isParquetRead()
            );
            return segmentRows(described, plan, node.output(plan.getOutput()), plan.getOutput(), null, null, null, base);
        }
        node.output(plan.getOutput());
        int top = state.chain.size() - 1;
        final int drivers = state.parallelism().getDrivers();
        if (drivers > 1 && factory instanceof BatchSeriesProvider series && series.isDivisible()) {
            final PhysicalSeriesInput input = new PhysicalSeriesInput(plan, metadata);
            DriverRows rows = null;
            try {
                input.show(node.workers(drivers));
                rows = new DriverRows(generator, input, plan, metadata, drivers, "restores input order");
                generator.attachLevel4RuntimeFilters(rows, plan);
            } catch (Throwable th) {
                if (rows != null) {
                    Misc.free(rows, th);
                } else {
                    Misc.free(input, th);
                }
                throw th;
            }
            return generator.driven(rows, base, top);
        }
        BoundExpression predicate = null;
        FilterPlan foldedFilter = null;
        if (factory instanceof BatchSourceProvider provider && provider.isReadOnDemand() && top >= base
                && state.chain.getQuick(top) instanceof FilterPlan filter && !isGate(filter.getAlgorithm())
                && !PhysicalFilter.isByRow(filter.getPredicate())) {
            predicate = filter.getPredicate();
            foldedFilter = filter;
            node.predicate("filter", generator.printer.expressionText(predicate));
            generator.subqueries.withSubqueries(node, filter);
            top--;
        }
        final PhysicalFunctionSource source = new PhysicalFunctionSource(plan, columnIndexes, false, predicate);
        final ObjList<PhysicalOperator<?>> ops = new ObjList<>();
        try {
            source.show(node);
            generator.attachLevel4RuntimeFilters(ops, metadata, plan);
            if (foldedFilter != null) {
                generator.attachLevel4RuntimeFilters(ops, metadata, foldedFilter);
            }
        } catch (Throwable th) {
            Misc.freeObjList(ops, th);
            Misc.free(source, th);
            throw th;
        }
        return generator.pipeline(source, metadata, base, top, null, ops);
    }

    /**
     * The chain from {@code top} down to {@code base} over {@code input}, the rows of {@code plan}, a serial stage, whose
     * batches a fan-out hands to the drivers that run the projection at {@code top}, and the stages after it as far as
     * drivers can. Takes the pipeline of {@code input}, on success or failure.
     */
    PlanRows parallelProjection(Subplan input, LogicalPlan plan, int base, int top, int drivers) throws SqlException {
        PhysicalFanOutInput lanes = null;
        final DriverRows rows;
        try {
            final ProjectPlan first = (ProjectPlan) state.chain.getQuick(top);
            final OutputSchema inputSchema = first.getChild().getOutput();
            final int[] columns;
            parallelReadColumns.clear();
            parallelReadSchema = inputSchema;
            try {
                final ObjList<BoundExpression> expressions = first.getExpressions();
                for (int i = 0, n = expressions.size(); i < n; i++) {
                    expressions.getQuick(i).walk(parallelReadCollector);
                }
                columns = new int[parallelReadColumns.size()];
                for (int i = 0; i < columns.length; i++) {
                    columns[i] = parallelReadColumns.get(i);
                }
            } finally {
                parallelReadColumns.clear();
                parallelReadSchema = null;
            }
            lanes = new PhysicalFanOutInput(input.pipeline(), input.metadata(), columns);
            lanes.show(new ExplainNode("Round Robin").workers(drivers).output(inputSchema));
            rows = new DriverRows(generator, lanes, plan, input.metadata(), drivers, "restores input order");
        } catch (Throwable th) {
            if (lanes != null) {
                Misc.free(lanes, th);
            } else {
                Misc.free(input, th);
            }
            throw th;
        }
        return generator.driven(rows, base, top);
    }

    PlanRows scanRows(ScanPlan scan, int base) throws SqlException {
        final BoundExpression gate = scan.getResidual() != null && isGate(scan.getResidualAlgorithm()) ? scan.getResidual() : null;
        final boolean isIndexedLatestBy = isIndexedLatestBy(scan);
        // a latest read through the index evaluates the residual itself, on the candidates of each key newest first
        final BoundExpression candidatePredicate = gate == null && isIndexedLatestBy ? scan.getResidual() : null;
        final BoundExpression residual = gate == null && !isIndexedLatestBy ? scan.getResidual() : null;
        return segmentRows(describeScan(scan, findBriefTailLimit(scan, base)), scan, null, scan.getOutput(), gate, residual, candidatePredicate, base);
    }

    /**
     * Generates the read of a table that the plan proves empty, and the chain above it.
     */
    PlanRows emptyScanRows(ScanPlan scan, int base) throws SqlException {
        final PlanTable table = generator.planTables.of(scan);
        final RecordMetadata metadata = scanMetadata(scan, table);
        final PhysicalEmptyScan empty = new PhysicalEmptyScan(scan, table.getTableDescriptor());
        final ObjList<PhysicalOperator<?>> ops = new ObjList<>();
        try {
            empty.show(new ExplainNode("Empty Scan").table(scan.getTableToken().getTableName()).output(scan.getOutput()));
            generator.attachLevel4RuntimeFilters(ops, metadata, scan);
        } catch (Throwable th) {
            Misc.freeObjList(ops, th);
            Misc.free(empty, th);
            throw th;
        }
        return generator.pipeline(empty, metadata, base, state.chain.size() - 1, scan, ops);
    }

    /**
     * Generates the scan of the target of a sequenced UPDATE, which reads no row, and the chain above it: each execution
     * builds its frames over the write metadata the statement validates against, as planning read it.
     */
    PlanRows updateStubRows(ScanPlan scan, int base) throws SqlException {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final TableDescriptor table;
        try (TableRecordMetadata tableMetadata = state.context().getMetadataForWrite(scan.getTableToken(), scan.getMetadataVersion())) {
            table = ScanFactoryGenerator.updateStubTable(scan, tableMetadata, metadata);
        }
        final PhysicalEmptyScan empty = new PhysicalEmptyScan(scan, table);
        final ObjList<PhysicalOperator<?>> ops = new ObjList<>();
        try {
            empty.show(new ExplainNode("Empty Scan").table(scan.getTableToken().getTableName()).output(scan.getOutput()));
            generator.attachLevel4RuntimeFilters(ops, metadata, scan);
        } catch (Throwable th) {
            Misc.freeObjList(ops, th);
            Misc.free(empty, th);
            throw th;
        }
        return generator.pipeline(empty, metadata, base, state.chain.size() - 1, scan, ops);
    }

    /**
     * The scan of the distinct values of the key of the aggregate over {@code scan}, which lists the keys its posting
     * index holds in the scan's intervals, and the chain above the aggregate.
     */
    PlanRows distinctKeysRows(ScanPlan scan, int base) throws SqlException {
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
        final RuntimeIntervals intervals = scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME ? runtimeIntervals(scan, table, false) : null;
        final PhysicalIndexKeysInput input = new PhysicalIndexKeysInput(scan, table.getTableDescriptor(), table.getPartitionedBy(),
                intervals != null ? intervals.template() : null, keyIndex, new IntList(scan.getSourceColumnIndexes()));
        DriverRows rows = null;
        try {
            input.show(generator.subqueries.withSubqueries(node, scan));
            rows = new DriverRows(generator, input, aggregate, metadata, workers, null);
            generator.attachLevel4RuntimeFilters(rows, aggregate);
        } catch (Throwable th) {
            if (rows != null) {
                Misc.free(rows, th);
            } else {
                Misc.free(input, th);
            }
            throw th;
        }
        return generator.driven(rows, base, aggregateIndex - 1);
    }

    /**
     * The scan that a join reads directly, see {@link JoinScan}.
     */
    JoinScan scan(ScanPlan scan) throws SqlException {
        return scan(scan, false);
    }

    /**
     * The scan that a join or parallel ordered merge reads directly, optionally forcing ascending frame order for
     * {@link FrameTable} + descending {@link io.questdb.griffin.batch.kernel.NativeSlices}.
     */
    JoinScan scan(ScanPlan scan, boolean forceAscending) throws SqlException {
        return new JoinScan(describeScan(scan, forceAscending));
    }

    /**
     * Metadata produced by {@code scan}, computed without claiming subqueries or constructing a {@link PhysicalScan}.
     */
    RecordMetadata scanMetadata(ScanPlan scan) {
        return scanMetadata(scan, generator.planTables.of(scan));
    }

    /**
     * Whether the drivers that produce rows can run {@code stage}, a plan over the rows, see {@link DriverRows#add}: a filter
     * or a projection, or a plan that adds nothing for them to run, as a gate or the LIMIT that the sort under it applies.
     */
    boolean runsInDrivers(LogicalPlan stage) {
        return switch (stage) {
            case FilterPlan filter ->
                    isGate(filter.getAlgorithm()) || isDriverStage(filter) && !PhysicalFilter.isByRow(filter.getPredicate());
            case LimitPlan limit -> isSortLimit(limit);
            case ProjectPlan project -> PlanRules.runsInDrivers(project);
            case SortPlan sort -> !sort.requiresSort();
            default -> false;
        };
    }

    /**
     * Describes {@code stage}, which {@link #runsInDrivers}, over rows of {@code metadata} after {@code stages}, and
     * returns the metadata of its output.
     */
    RecordMetadata driverStage(LogicalPlan stage, RecordMetadata metadata, ObjList<PhysicalOperator<?>> stages) throws SqlException {
        return generator.lowering.lowerDriverStage(stage, null, metadata, stages);
    }

    private void addFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata,
                           ObjList<PhysicalOperator<?>> operators, PhysicalFilter.DriverReads filterReads) throws SqlException {
        operators.add(generator.describeFilter(predicate, algorithm, input, metadata, metadata,
                operators.size() == 0 || (operators.size() == 1 && filterReads.isSecondaryParquet())
                        ? filterReads : PhysicalFilter.DriverReads.NONE));
    }

    /**
     * The arguments of the table function call {@code source} as written, but one that reads sub-queries, which names them
     * by their numbers. The parser stores more than two in reverse.
     */
    private ObjList<CharSequence> callArguments(FunctionSourcePlan source) {
        final ObjList<CharSequence> arguments = new ObjList<>();
        final ExpressionNode call = generator.functionSources.getExpression(source);
        final FunctionExpression bound = generator.functionSources.getCall(source);
        if (call != null) {
            for (int i = 0, n = call.paramCount; i < n; i++) {
                final ExpressionNode argument = n == 1 ? call.rhs : n == 2 ? (i == 0 ? call.lhs : call.rhs) : call.args.getQuick(n - 1 - i);
                final StringSink text = new StringSink();
                if (bound != null && PlanRules.readsSubquery(bound.argumentAt(i))) {
                    text.put(generator.printer.expressionText(bound.argumentAt(i)));
                } else if (argument.paramCount == 1 && Chars.equals(argument.token, "-") && argument.rhs.type == ExpressionNode.CONSTANT) {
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

    private static final class DictColumnCollector implements ExpressionVisitor {
        private @Nullable IntIntHashMap columnIdToScanCol;
        private @Nullable IntHashSet target;

        @Nullable IntHashSet collect(
                BoundExpression expr,
                IntIntHashMap columnIdToScanCol,
                @Nullable IntHashSet target
        ) {
            this.columnIdToScanCol = columnIdToScanCol;
            this.target = target;
            try {
                expr.walk(this);
                return this.target;
            } finally {
                this.columnIdToScanCol = null;
                this.target = null;
            }
        }

        @Override
        public TreeWalk visit(BoundExpression node) {
            if (node instanceof ColumnExpression col) {
                assert columnIdToScanCol != null;
                final int scanCol = columnIdToScanCol.get(col.getColumnId());
                if (scanCol >= 0) {
                    if (target == null) {
                        target = new IntHashSet();
                    }
                    target.add(scanCol);
                }
            }
            return TreeWalk.CONTINUE;
        }
    }

    /**
     * The template of the runtime intervals of a scan, from which each execution builds them, or null where none can, see
     * {@code PhysicalScan.frames}, and whether they can wait for WAL progress.
     */
    private record RuntimeIntervals(@Nullable IntervalModelTemplate template, boolean isWaiting,
                                    @Nullable RuntimeIntrinsicIntervalModel initialModel) {
    }
}
