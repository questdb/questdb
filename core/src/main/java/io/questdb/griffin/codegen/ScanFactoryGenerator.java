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


package io.questdb.griffin.codegen;

import io.questdb.MessageBus;
import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.ProjectableRecordCursorFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.InstantiatedIntervalBounds;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.DeferredSingleSymbolFilterPageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.DeferredSymbolIndexFilteredRowCursorFactory;
import io.questdb.griffin.engine.table.DeferredSymbolIndexRowCursorFactory;
import io.questdb.griffin.engine.table.FilterOnExcludedValuesRecordCursorFactory;
import io.questdb.griffin.engine.table.FilterOnSubQueryRecordCursorFactory;
import io.questdb.griffin.engine.table.FilterOnValuesRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LastRowsRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestBySubQueryRecordCursorFactory;
import io.questdb.griffin.engine.table.MasterSuffixLimitFunction;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.griffin.engine.table.PostingIndexDistinctRecordCursorFactory;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.SortedSymbolIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.SymbolPatternIndexRecordCursorFactory;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortKeys;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Builds table scans, index scans, function sources and LATEST BY over a table: the access path
 * {@link io.questdb.griffin.optimiser.SqlOptimiser#planAccessPaths access path planning} recorded on
 * the {@link ScanPlan}, over the interval model of the current {@link GenerationFrame}.
 */
public final class ScanFactoryGenerator {
    private final CairoConfiguration configuration;
    private final BoundExpressionRewriter expressionRewriter;
    private final FilterFactoryGenerator filterGenerator;
    private final FunctionInstantiator functionInstantiator;
    private final TableFunctionSources functionSources;
    private final InstantiatedIntervalBounds intervalBounds;
    private final LatestByFactoryGenerator latestByGenerator;
    private final PlanTables planTables;
    private final PageFrameReduceTaskFactory reduceTaskFactory;

    ScanFactoryGenerator(
            CairoConfiguration configuration,
            FilterFactoryGenerator filterGenerator,
            LatestByFactoryGenerator latestByGenerator,
            FunctionInstantiator functionInstantiator,
            BoundExpressionRewriter expressionRewriter,
            TableFunctionSources functionSources,
            PageFrameReduceTaskFactory reduceTaskFactory,
            PlanTables planTables
    ) {
        this.configuration = configuration;
        this.filterGenerator = filterGenerator;
        this.latestByGenerator = latestByGenerator;
        this.functionInstantiator = functionInstantiator;
        this.expressionRewriter = expressionRewriter;
        this.functionSources = functionSources;
        this.intervalBounds = new InstantiatedIntervalBounds(functionInstantiator);
        this.reduceTaskFactory = reduceTaskFactory;
        this.planTables = planTables;
    }

    /**
     * The plain single-key index scan a covering factory falls back to: the same plan this
     * method's caller builds when {@code /*+ no_covering *}{@code /} is set, minus the filter.
     * The filter stays with the wrapper above the covering factory, which applies it to
     * whichever of the two delegates runs, so putting it here too would both double-filter and
     * double-own the function.
     * <p>
     * The returned factory OWNS {@code dfcFactory} and {@code symbolFunc}: the covering factory
     * shares both with it rather than duplicating them, and frees them through this backup.
     */
    private static RecordCursorFactory buildSingleSymbolIndexScan(
            CairoConfiguration configuration,
            RecordMetadata queryMeta,
            PartitionFrameCursorFactory dfcFactory,
            int keyColumnIndex,
            Function symbolFunc,
            int indexDirection,
            boolean isOrderByAdviceFollowed,
            IntList columnIndexes,
            IntList columnSizeShifts,
            boolean isRandomAccess
    ) {
        return new DeferredSingleSymbolFilterPageFrameRecordCursorFactory(
                configuration,
                keyColumnIndex,
                symbolFunc,
                new DeferredSymbolIndexRowCursorFactory(keyColumnIndex, symbolFunc, indexDirection),
                queryMeta,
                dfcFactory,
                isOrderByAdviceFollowed,
                columnIndexes,
                columnSizeShifts,
                isRandomAccess
        );
    }

    private static boolean countSymbols(BoundExpression expression, IntList keyIds, IntList counts) {
        if (!(expression instanceof FunctionExpression call)) {
            return true;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!countSymbols(call.argumentAt(i), keyIds, counts)) {
                    return false;
                }
            }
            return true;
        }
        if (call.isOr()) {
            return false;
        }
        switch (call.getIntrinsicName()) {
            case "=" -> {
                for (int i = 0; i < 2; i++) {
                    final int key = keyPosition(call.argumentAt(i), keyIds);
                    if (key >= 0) {
                        final BoundExpression value = call.argumentAt(1 - i);
                        if (!(value instanceof ConstantExpression) && !(value instanceof BindVariableExpression)) {
                            return false;
                        }
                        counts.increment(key, 1);
                    }
                }
            }
            case "in" -> {
                if (keyPosition(call.argumentAt(0), keyIds) >= 0) {
                    for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
                        if (call.argumentAt(i) instanceof CursorExpression) {
                            return false;
                        }
                    }
                    counts.increment(keyPosition(call.argumentAt(0), keyIds), call.getArgumentCount() - 1);
                }
            }
            case "!=", "<>" -> {
                return keyPosition(call.argumentAt(0), keyIds) < 0 && keyPosition(call.argumentAt(1), keyIds) < 0;
            }
            case "not" -> {
                return call.argumentAt(0) instanceof FunctionExpression negated && "in".equals(negated.getIntrinsicName())
                        && keyPosition(negated.argumentAt(0), keyIds) < 0;
            }
            default -> {
            }
        }
        return true;
    }

    private static int frameOrder(ScanPlan scan) {
        return scan.getScanDirection() == SortDirection.DESCENDING ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC;
    }

    private static int indexDirection(ScanPlan scan) {
        return scan.getIndexDirection() == SortDirection.DESCENDING ? IndexReader.DIR_BACKWARD : IndexReader.DIR_FORWARD;
    }

    /**
     * Whether the generator extracts the intervals of the scan from its predicate: when runtime values bound them, as
     * it instantiates the functions of those values, and to verify the planned ones.
     */
    private static boolean isIntervalExtractionRequired(ScanPlan scan) {
        return scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME || ParanoiaState.PLAN_PARANOIA_MODE;
    }

    private static RuntimeIntrinsicIntervalModel staticIntervals(ScanPlan scan, int partitionBy) {
        return new RuntimeIntervalModel(ColumnType.getTimestampDriver(scan.getNativeTimestampType()), partitionBy,
                new LongList(scan.getStaticIntervals()), new ObjList<>());
    }

    private static int keyPosition(BoundExpression expression, IntList keyIds) {
        return expression instanceof ColumnExpression column && column.isDirectReference()
                ? keyIds.indexOf(column.getColumnId(), 0, keyIds.size()) : -1;
    }

    private static SortDirection requestedDirection(ScanPlan scan) {
        final SortKeys requestedOrder = scan.getRequestedOrder();
        return requestedOrder.isEmpty() ? SortDirection.ASCENDING : requestedOrder.getDirections().getQuick(0);
    }

    private static Record.CharSequenceFunction subqueryKeyGetter(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING -> Record.GET_STR;
            case ColumnType.SYMBOL -> Record.GET_SYM;
            default -> Record.GET_VARCHAR;
        };
    }

    private static void verifyIntervals(ScanPlan scan, @Nullable IntervalExtractor scanIntervals) {
        final ScanPlan.IntervalScan extracted = scanIntervals == null ? ScanPlan.IntervalScan.NONE : scanIntervals.getIntervalScan();
        if (extracted != scan.getIntervalScan()
                || extracted == ScanPlan.IntervalScan.STATIC && !scanIntervals.getStaticIntervals().equals(scan.getStaticIntervals())) {
            throw new AssertionError("planned scan intervals differ from the extracted intervals");
        }
    }

    private static void verifyPushdown(ParquetPushdown pushdown, @Nullable BoundExpression predicate, SqlExecutionContext executionContext) {
        if (pushdown.isPushed() != (predicate != null && executionContext.isParquetRowGroupPruningEnabled())) {
            throw new AssertionError("planned Parquet pushdown differs from the predicate the generator reads the rows under");
        }
    }

    /**
     * The interval model of the scan: none, the static intervals planning recorded, or the runtime intervals the
     * generator extracted into {@code scanIntervals}, which then own the functions of their bounds.
     */
    private RuntimeIntrinsicIntervalModel buildIntervals(ScanPlan scan, @Nullable IntervalExtractor scanIntervals, PlanTable table) {
        if (ParanoiaState.PLAN_PARANOIA_MODE) {
            verifyIntervals(scan, scanIntervals);
        }
        return switch (scan.getIntervalScan()) {
            case NONE -> null;
            case STATIC -> staticIntervals(scan, table.getPartitionedBy());
            case RUNTIME -> {
                assert scanIntervals != null : "runtime intervals planned without their extraction";
                yield scanIntervals.build(table.getPartitionedBy());
            }
        };
    }

    /**
     * Prunes the Parquet row groups the frames read by the conditions operator planning records for the scan, see
     * {@link ScanPlan#getPushdown}, when the table has Parquet partitions. Under
     * {@link ParanoiaState#PLAN_PARANOIA_MODE} checks the plan against the predicate that prunes them, see
     * {@link PlanToFactoryRules#pushdownPredicate}.
     */
    private void configurePushdown(PartitionFrameCursorFactory frames, ScanPlan scan, RecordMetadata metadata, PlanTable table,
                                   SqlExecutionContext executionContext) throws SqlException {
        final ParquetPushdown pushdown = scan.getPushdown();
        if (ParanoiaState.PLAN_PARANOIA_MODE) {
            verifyPushdown(pushdown, PlanToFactoryRules.pushdownPredicate(scan), executionContext);
        }
        if (!pushdown.isPushed()) {
            return;
        }
        final long partitionTableVersion = table.getPartitionTableVersion();
        if (!table.hasParquetPartitions()) {
            frames.setPushdownFilterCondition(partitionTableVersion, null);
            return;
        }
        final ObjList<PushdownFilterCondition> conditions = PushdownFilterConditionBuilder.build(pushdown,
                scan.getOutput(), metadata, null, metadata, functionInstantiator, executionContext);
        if (conditions != null) {
            frames.setPushdownFilterCondition(partitionTableVersion, conditions);
        }
    }

    /**
     * Ends the interval extraction of the scan, which the scan's factory holds the result of: clears the extractor and
     * frees the declined sub-query bounds the residual of the scan did not adopt, see
     * {@link FunctionInstantiator#releaseParkedSubqueries}.
     */
    private RecordCursorFactory endExtraction(GenerationFrame frame, ScanPlan scan, RecordCursorFactory factory) {
        Throwable failure = Misc.clearBestEffort(null, frame.intervals);
        failure = functionInstantiator.releaseParkedSubqueries(failure, scan.getOutput());
        if (failure != null) {
            Misc.free(factory, failure);
            CairoException.rethrowCleanupFailure(failure);
        }
        return factory;
    }

    private void endExtraction(GenerationFrame frame, ScanPlan scan, Throwable primary) {
        Misc.clear(frame.intervals, primary);
        functionInstantiator.releaseParkedSubqueries(primary, scan.getOutput());
    }

    /**
     * The row count the parallel filter over the scan stops after, {@code limit} as the scan records it; none for a scan
     * a MASTER_SUFFIX LIMIT reads, see {@link ScanPlan#isMasterSuffixRead}, whose factory that LIMIT does not control: a
     * source read builds the scan again, and reads every row of it.
     */
    private static @Nullable BoundExpression filterLimit(GenerationFrame frame, ScanPlan scan, @Nullable BoundExpression limit) {
        return scan.isMasterSuffixRead() && !isMasterSuffix(frame, scan) ? null : limit;
    }

    /**
     * Whether the MASTER_SUFFIX LIMIT the frame holds controls the factory the generator builds for the scan.
     */
    private static boolean isMasterSuffix(GenerationFrame frame, ScanPlan scan) {
        return frame.masterSuffixLimit != null && frame.masterSuffixScan == scan;
    }

    /**
     * Restricts the key of a scan of one key that a bind variable holds to the lists of its values in the residual, so
     * that an execution with another value reads no rows.
     */
    private static void restrictBoundKey(ObjList<Function> keys, ScanPlan scan) {
        if (keys.size() == 1 && scan.getIndexKeys().getQuick(0) instanceof BindVariableExpression) {
            keys.setQuick(0, SymbolKeyExtractor.restrictKey(keys.getQuick(0), scan.getResidual(), scan.getIndexColumnId()));
        }
    }

    /**
     * Filters the base, the scan the generator placed at {@code placementLo}, see {@link GenerationFrame#placeScan}.
     */
    private RecordCursorFactory filterScan(GenerationFrame frame, RecordCursorFactory base, ScanPlan scan, BoundExpression residual,
                                           @Nullable PreparedFilter stolenFilter, int placementLo, SqlExecutionContext executionContext)
            throws SqlException {
        final Function filter;
        try {
            filter = functionInstantiator.instantiate(residual, scan.getOutput(), base.getMetadata(), executionContext);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        if (executionContext.isLiveViewCompile() && executionContext.getQueryEngine() == QueryEngine.BATCH && stolenFilter == null) {
            return new LiveViewCompiledPlan.Filter(base, filter);
        }
        if (stolenFilter != null) {
            stolenFilter.of(residual, scan.getOutput(), filter, scan.isResidualJitEligible());
            return base;
        }
        return filterGenerator.generate(frame, residual, scan.getOutput(), base, filter, placementLo, executionContext,
                scan.getResidualAlgorithm(), scan.isResidualJitEligible(), filterLimit(frame, scan, scan.getFilterLimit()), scan.isResidualPreTouched());
    }

    /**
     * Builds the scan through {@code builder} over the intervals the generator extracts for it from {@code predicate}
     * into the frame's extractor, when it extracts any, see {@link #isIntervalExtractionRequired}, and ends the
     * extraction once the builder returns or fails, see {@link #endExtraction}: no other code clears the extractor
     * the build uses.
     */
    private RecordCursorFactory generateExtracted(GenerationFrame frame, ScanPlan scan, @Nullable BoundExpression predicate,
                                                  SqlExecutionContext executionContext, ExtractedScanBuilder builder) throws SqlException {
        final RecordCursorFactory factory;
        try {
            IntervalExtractor scanIntervals = null;
            if (predicate != null && scan.getNativeTimestampColumnId() >= 0
                    && isIntervalExtractionRequired(scan)) {
                frame.intervals.extract(predicate, scan.getNativeTimestampColumnId(), scan.getNativeTimestampType(), scan.getOutput(),
                        scan.hasParquetPartitions(), intervalBounds, expressionRewriter, scan.getDepth(), executionContext);
                scanIntervals = frame.intervals;
            }
            factory = builder.build(scanIntervals);
        } catch (Throwable th) {
            endExtraction(frame, scan, th);
            throw th;
        }
        return endExtraction(frame, scan, factory);
    }

    private RecordCursorFactory generateIndexedScan(
            GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext, IntervalExtractor scanIntervals,
            GenericRecordMetadata metadata, PlanTable table, IntList indexes, IntList shifts, @Nullable PreparedFilter stolenFilter
    ) throws SqlException {
        final BoundExpression residual = scan.getResidual();
        final int keyIndex = scan.getOutput().getColumnIndexById(scan.getIndexColumnId());
        final boolean isExcluded = scan.getAccessPath() == ScanPlan.AccessPath.EXCLUDED_SYMBOL_INDEX;
        final ObjList<BoundExpression> values = isExcluded ? scan.getExcludedKeys() : scan.getIndexKeys();
        final int keyCount = values.size();
        final int indexDirection = indexDirection(scan);
        final boolean isCovering = scan.getIndexRead() == ScanPlan.IndexRead.COVERING;
        final int mark = frame.markResources();
        try {
            final RuntimeIntrinsicIntervalModel intervalModel = frame.own(buildIntervals(scan, scanIntervals, table));
            final Function filter = residual == null ? null
                    : frame.own(functionInstantiator.instantiate(residual, scan.getOutput(), metadata, executionContext));
            if (ParanoiaState.PLAN_PARANOIA_MODE && filter != null && filter.isConstant()) {
                throw new AssertionError("index access path residual folds to a constant");
            }
            final ObjList<Function> keys = frame.ownList(new ObjList<>(keyCount));
            instantiateKeys(values, keys, scan, metadata, executionContext);
            if (!isExcluded) {
                restrictBoundKey(keys, scan);
            }
            final int[] coveringMapping = !isExcluded && isCovering ? buildCoveringMapping(table, indexes.getQuick(keyIndex), indexes) : null;
            frame.untrack(mark, intervalModel);
            final PartitionFrameCursorFactory frames = frame.own(newFrames(scan, intervalModel, table, frameOrder(scan)));
            configurePushdown(frames, scan, metadata, table, executionContext);
            if (isExcluded) {
                frame.commitResources(mark);
                return new FilterOnExcludedValuesRecordCursorFactory(configuration, metadata, frames, keys,
                        keyIndex, filter, scan.getIndexOrder(), requestedDirection(scan),
                        indexDirection, indexes, shifts, configuration.getMaxSymbolNotEqualsCount());
            }
            if (coveringMapping == null) {
                frame.commitResources(mark);
                return keyCount == 1
                        ? generateSingleSymbolIndexScan(metadata, frames, keyIndex, keys.getQuick(0), filter, indexDirection,
                        scan.isRequestedOrderDelivered(), indexes, shifts, null, scan)
                        : generateSymbolValuesIndexScan(metadata, frames, keys, keyIndex, filter, scan.getIndexOrder(),
                        requestedDirection(scan), indexDirection, indexes, shifts, null, scan);
            }
            frame.untrack(mark, frames);
            frame.untrack(mark, keys);
            final RecordCursorFactory factory = keyCount == 1
                    ? generateSingleSymbolIndexScan(metadata, frames, keyIndex, keys.getQuick(0), null, indexDirection,
                    scan.isRequestedOrderDelivered(), indexes, shifts, coveringMapping, scan)
                    : generateSymbolValuesIndexScan(metadata, frames, keys, keyIndex, null, scan.getIndexOrder(),
                    requestedDirection(scan), indexDirection, indexes, shifts, coveringMapping, scan);
            frame.commitResources(mark);
            if (filter == null) {
                return factory;
            }
            if (stolenFilter != null) {
                stolenFilter.of(residual, scan.getOutput(), filter, false);
                return factory;
            }
            return filterGenerator.generateCovering(frame, residual, scan.getOutput(), (CoveringIndexRecordCursorFactory) factory, filter,
                    executionContext, scan.getResidualAlgorithm() != null && scan.getResidualAlgorithm().isParallel(),
                    filterLimit(frame, scan, scan.getCoveredFilterLimit()), scan.isResidualPreTouched());
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Reads the last rows of the scan that the MASTER_SUFFIX LIMIT of the frame asks for. Consumes the scan, including
     * on failure.
     */
    private RecordCursorFactory generateLastRows(GenerationFrame frame, RecordCursorFactory scan, SqlExecutionContext executionContext) throws SqlException {
        final MasterSuffixLimitFunction count;
        try {
            count = filterGenerator.instantiateMasterSuffixLimit(frame, executionContext);
        } catch (Throwable th) {
            Misc.free(scan, th);
            throw th;
        }
        return new LastRowsRecordCursorFactory(configuration, scan, count);
    }

    private RecordCursorFactory generateLatestByScan(GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext,
                                                     IntervalExtractor scanIntervals, LatestByPlan latest, GenericRecordMetadata metadata,
                                                     PlanTable table, IntList indexes,
                                                     IntList shifts) throws SqlException {
        final BoundExpression residual = scan.getResidual();
        final CursorExpression keySubquery = scan.getKeySubquery();
        final int mark = frame.markResources();
        try {
            Function filter = residual == null ? null
                    : frame.own(functionInstantiator.instantiate(residual, scan.getOutput(), metadata, executionContext));
            if (filter != null && scan.getIndexRead() == ScanPlan.IndexRead.NONE) {
                filter = frame.adopt(mark, filter, filterGenerator.compileLatestBy(frame, filter, residual, scan.getOutput(), metadata,
                        scan.isResidualJitEligible(), executionContext));
            }
            final ObjList<Function> keys = frame.ownList(new ObjList<>());
            instantiateKeys(scan.getIndexKeys(), keys, scan, metadata, executionContext);
            if (keySubquery == null) {
                restrictBoundKey(keys, scan);
            }
            final ObjList<Function> excludedKeys = frame.ownList(new ObjList<>());
            instantiateKeys(scan.getExcludedKeys(), excludedKeys, scan, metadata, executionContext);
            final PartitionFrameCursorFactory frames = frame.own(newFrames(scan, buildIntervals(scan, scanIntervals, table), table, frameOrder(scan)));
            configurePushdown(frames, scan, metadata, table, executionContext);
            if (keySubquery == null) {
                return latestByGenerator.generateLatestByScan(frame, mark, scan, frames, metadata, table, indexes, shifts,
                        latest.getKeyColumnIds(), filter, keys, excludedKeys, executionContext);
            }
            final RecordCursorFactory subquery = frame.own(functionInstantiator.generateSubquery(keySubquery, executionContext));
            final Record.CharSequenceFunction keyGetter = subqueryKeyGetter(subquery.getMetadata().getColumnType(0));
            frame.commitResources(mark);
            return new LatestBySubQueryRecordCursorFactory(configuration, metadata, frames,
                    scan.getOutput().getColumnIndexById(latest.getKeyColumnIds().getQuick(0)), subquery, filter,
                    scan.getIndexRead() != ScanPlan.IndexRead.NONE, keyGetter, indexes, shifts);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    private RecordCursorFactory generatePageFrameScan(GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext,
                                                      IntervalExtractor scanIntervals, GenericRecordMetadata metadata,
                                                      PlanTable table, IntList indexes, IntList shifts,
                                                      @Nullable PreparedFilter stolenFilter, int placementLo) throws SqlException {
        final BoundExpression residual = scan.getTableToken().isLiveView() ? null : scan.getResidual();
        final int order = frameOrder(scan);
        final PartitionFrameCursorFactory frames = newFrames(scan, buildIntervals(scan, scanIntervals, table), table, order);
        try {
            configurePushdown(frames, scan, metadata, table, executionContext);
        } catch (Throwable th) {
            Misc.free(frames, th);
            throw th;
        }
        RecordCursorFactory factory = generateScan(frames, metadata, order, PlanToFactoryRules.isPageFrameAdviceFollowed(scan),
                indexes, shifts, scan.isRandomAccess(),
                PhysicalProperties.supportsPageFrameTimeFrameCursor(scan, scan.isRandomAccess()) == PhysicalProperties.Capability.YES);
        if (scan.isLastRowsRead() && isMasterSuffix(frame, scan)) {
            factory = generateLastRows(frame, factory, executionContext);
        }
        if (residual == null) {
            return factory;
        }
        return filterScan(frame, factory, scan, residual, stolenFilter, placementLo, executionContext);
    }

    private RecordCursorFactory generatePostingDistinctScan(AggregatePlan aggregate, ScanPlan scan, IntervalExtractor scanIntervals,
                                                            PlanTable table) {
        final ColumnExpression key = (ColumnExpression) aggregate.getGroupingExpressions().getQuick(0);
        final int index = scan.getSourceColumnIndexes().getQuick(scan.getOutput().getColumnIndexById(key.getColumnId()));
        final GenericRecordMetadata metadata = new GenericRecordMetadata()
                .add(table.newColumnMetadata(index, Chars.toString(aggregate.getOutput().getColumnName(0))));
        final IntList indexes = new IntList();
        indexes.add(index);
        if (scan.isIntervalScan() && table.getTimestampIndex() != index) {
            indexes.add(table.getTimestampIndex());
        }
        final PartitionFrameCursorFactory frames = newFrames(scan, buildIntervals(scan, scanIntervals, table), table,
                PartitionFrameCursorFactory.ORDER_ASC);
        return new PostingIndexDistinctRecordCursorFactory(metadata, frames, index, 0, indexes);
    }

    private RecordCursorFactory generateReaderScan(GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext,
                                                   IntervalExtractor scanIntervals, LatestByPlan latest, PlanTable table,
                                                   @Nullable PreparedFilter stolenFilter) throws SqlException {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final IntList indexes = new IntList(scan.getOutput().getColumnCount());
        final IntList shifts = new IntList(scan.getOutput().getColumnCount());
        for (int i = 0, n = scan.getOutput().getColumnCount(); i < n; i++) {
            final int sourceIndex = scan.getSourceColumnIndexes().getQuick(i);
            indexes.add(sourceIndex);
            metadata.add(table.newColumnMetadata(sourceIndex, table.getColumnName(sourceIndex)));
            shifts.add(Numbers.msb(ColumnType.sizeOf(table.getColumnType(sourceIndex))));
        }
        metadata.setTimestampIndex(PhysicalProperties.timestampIndex(scan));
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        if (accessPath == null) {
            throw new IllegalStateException("scan access path is not planned");
        }
        final int placementLo = frame.placementMark();
        frame.placeScan(scan, table);
        return switch (accessPath) {
            case EMPTY ->
                    frame.emptied(placementLo, frame.placementMark(), new EmptyTableRecordCursorFactory(metadata));
            case PAGE_FRAMES -> generatePageFrameScan(frame, scan, executionContext, scanIntervals, metadata, table,
                    indexes, shifts, stolenFilter, placementLo);
            case SORTED_SYMBOL_INDEX -> {
                final PartitionFrameCursorFactory frames = newFrames(scan, buildIntervals(scan, scanIntervals, table), table, frameOrder(scan));
                yield new SortedSymbolIndexRecordCursorFactory(configuration, metadata, frames,
                        scan.getOutput().getColumnIndexById(scan.getIndexColumnId()),
                        scan.getRequestedOrder().getDirections().getQuick(0) == SortDirection.ASCENDING,
                        indexDirection(scan), indexes, shifts);
            }
            case SYMBOL_INDEX, EXCLUDED_SYMBOL_INDEX ->
                    generateIndexedScan(frame, scan, executionContext, scanIntervals, metadata,
                            table, indexes, shifts, stolenFilter);
            case SYMBOL_SUBQUERY ->
                    generateSubqueryScan(frame, scan, executionContext, scanIntervals, metadata, table, indexes, shifts);
            case SYMBOL_PATTERN -> generateSymbolPatternIndex(frame, scan, executionContext, scanIntervals, metadata,
                    table, indexes, shifts, stolenFilter);
            case LATEST_BY_SUBQUERY, LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_ALL_INDEXED, LATEST_BY_STATIC_SYMBOL,
                 LATEST_BY_SYMBOLS,
                 LATEST_BY_ALL -> generateLatestByScan(frame, scan, executionContext, scanIntervals, latest, metadata,
                    table, indexes, shifts);
            case UPDATE_STUB, POSTING_DISTINCT ->
                    throw new IllegalStateException("access path does not read the table through a reader scan");
        };
    }

    private RecordCursorFactory generateScan(GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext, IntervalExtractor scanIntervals,
                                             LatestByPlan latest, @Nullable PreparedFilter stolenFilter) throws SqlException {
        final RecordCursorFactory factory = generateTableScan(frame, scan, executionContext, scanIntervals, latest, stolenFilter);
        if (!scan.getTableToken().isLiveView() || scan.isUpdate()) {
            return factory;
        }
        // The live-view wrapper pins the in-memory tier and routes rows by seam timestamp.
        return new LiveViewRecordCursorFactory(executionContext.getCairoEngine(), scan.getTableToken(), factory);
    }

    private RecordCursorFactory generateSubqueryScan(GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext,
                                                     IntervalExtractor scanIntervals, GenericRecordMetadata metadata, PlanTable table,
                                                     IntList indexes, IntList shifts) throws SqlException {
        final BoundExpression residual = scan.getResidual();
        final int mark = frame.markResources();
        try {
            final PartitionFrameCursorFactory frames = frame.own(newFrames(scan, buildIntervals(scan, scanIntervals, table), table, frameOrder(scan)));
            configurePushdown(frames, scan, metadata, table, executionContext);
            final Function filter = residual == null ? null
                    : frame.own(functionInstantiator.instantiate(residual, scan.getOutput(), metadata, executionContext));
            final RecordCursorFactory subquery = frame.own(functionInstantiator.generateSubquery(scan.getKeySubquery(), executionContext));
            final Record.CharSequenceFunction keyGetter = subqueryKeyGetter(subquery.getMetadata().getColumnType(0));
            frame.commitResources(mark);
            return new FilterOnSubQueryRecordCursorFactory(configuration, metadata, frames, subquery,
                    scan.getOutput().getColumnIndexById(scan.getIndexColumnId()), filter, keyGetter, indexes, shifts);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    private RecordCursorFactory generateSymbolPatternIndex(
            GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext, IntervalExtractor scanIntervals,
            GenericRecordMetadata metadata, PlanTable table, IntList indexes, IntList shifts, @Nullable PreparedFilter stolenFilter
    ) throws SqlException {
        final BoundExpression predicate = scan.getResidual();
        final FunctionExpression pattern = scan.getKeyPattern();
        final OutputSchema input = scan.getOutput();
        final BoundExpression residual = expressionRewriter.removeConjunct(predicate, pattern);
        final boolean isCovering = scan.getIndexRead() == ScanPlan.IndexRead.COVERING;
        final AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter filter =
                filterGenerator.instantiatePatternFilter(frame, pattern, residual, input, metadata, executionContext);
        if (filter == null) {
            throw new AssertionError("symbol pattern provider declaration differs from the instantiated function");
        }
        final int mark = frame.markResources();
        frame.own(filter);
        ObjList<Function> workerFilters = null;
        Function limit = null;
        final BoundExpression limitCount = filterLimit(frame, scan, isCovering ? scan.getCoveredFilterLimit() : scan.getFilterLimit());
        final boolean isParallel = scan.getResidualAlgorithm() != null && scan.getResidualAlgorithm().isParallel() && stolenFilter == null;
        try {
            if (isParallel) {
                workerFilters = frame.ownList(filterGenerator.instantiatePatternWorkers(frame, pattern, residual, input, metadata, filter, executionContext));
                if (limitCount != null) {
                    limit = frame.own(filterGenerator.instantiateLimit(frame, limitCount, input, executionContext));
                }
            }
            final PartitionFrameCursorFactory frames = frame.own(newFrames(scan, buildIntervals(scan, scanIntervals, table), table, frameOrder(scan)));
            configurePushdown(frames, scan, metadata, table, executionContext);
            final int limitPosition = limitCount == null ? 0 : limitCount.getPosition();
            final boolean isTimeFrameSupported = PhysicalProperties.supportsPageFrameTimeFrameCursor(scan, true) == PhysicalProperties.Capability.YES;
            final boolean isPreTouched = scan.isResidualPreTouched();
            frame.commitResources(mark);
            return generateSymbolPatternIndex(frames, metadata, table, indexes, shifts, filter, predicate, pattern, residual, input,
                    workerFilters, limit, limitPosition, scan.getIndexOrder(), isCovering,
                    isParallel, isPreTouched, isTimeFrameSupported, stolenFilter, executionContext);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Builds the scan over {@code scanIntervals}, the intervals the generator extracted for it, narrowed to the range
     * the execution context imposes on the table and to the window join step of the scan. Without extracted intervals
     * it narrows the frame's extractor, which the end of the extraction clears, see {@link #generateExtracted}.
     */
    private RecordCursorFactory generateTableScan(GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext,
                                                  @Nullable IntervalExtractor scanIntervals, LatestByPlan latest,
                                                  @Nullable PreparedFilter stolenFilter) throws SqlException {
        if (scan.getAccessPath() == ScanPlan.AccessPath.UPDATE_STUB) {
            return generateUpdateStub(scan, executionContext);
        }
        final boolean isOverridden = executionContext.isOverriddenIntrinsics(scan.getTableToken());
        final WindowJoinStep step = scan.getJoinIntervalStep();
        if (!isOverridden && step == null || !isIntervalExtractionRequired(scan)) {
            return generateReaderScan(frame, scan, executionContext, scanIntervals, latest, planTables.of(scan), stolenFilter);
        }
        final int timestampType = scan.getNativeTimestampType();
        final IntervalExtractor rangeIntervals;
        if (scanIntervals != null) {
            rangeIntervals = scanIntervals;
        } else {
            rangeIntervals = frame.intervals;
            rangeIntervals.of(timestampType);
        }
        if (isOverridden) {
            rangeIntervals.override(scan.getTableToken(), executionContext);
        }
        if (step != null) {
            final long hi = step.getIntervalHi(timestampType);
            final long lo = step.getIntervalLo(timestampType);
            rangeIntervals.merge(scan.getJoinIntervals(), lo, hi);
        }
        return generateReaderScan(frame, scan, executionContext, rangeIntervals, latest, planTables.of(scan), stolenFilter);
    }

    /**
     * Builds the scan of a sequenced UPDATE, which reads no rows and takes no reader. The UPDATE target's columns carry
     * the sequencer metadata the statement validates against, which the table's reader may not have caught up with;
     * the columns of any other scan carry its table's metadata. The apply job runs the UPDATE under the root context,
     * so the scan keeps the frames of the read: each execution of the statement opens it, and the frames check that
     * the context may read what the read references, as they do for a scan that reads rows.
     */
    private RecordCursorFactory generateUpdateStub(ScanPlan scan, SqlExecutionContext executionContext) {
        final OutputSchema output = scan.getOutput();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        if (!scan.isUpdate()) {
            final PlanTable table = planTables.of(scan);
            for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                final int index = scan.getSourceColumnIndexes().getQuick(i);
                metadata.add(table.newColumnMetadata(index, table.getColumnName(index)));
            }
            metadata.setTimestampIndex(PhysicalProperties.timestampIndex(scan));
            final ObjList<PartitionFrameCursorFactory> frames = new ObjList<>(1);
            frames.add(newFrames(scan, null, table, PartitionFrameCursorFactory.ORDER_ASC));
            return new EmptyTableRecordCursorFactory(metadata, frames);
        }
        final TableRecordMetadata tableMetadata = executionContext.getMetadataForWrite(scan.getTableToken(), scan.getMetadataVersion());
        ObjList<PartitionFrameCursorFactory> frames = null;
        final RecordCursorFactory factory;
        try {
            frames = new ObjList<>(1);
            frames.add(newUpdateStubFrames(scan, tableMetadata, metadata));
            factory = new EmptyTableRecordCursorFactory(metadata, tableMetadata.getTableToken(), frames);
        } catch (Throwable th) {
            Misc.freeObjList(frames, th);
            Misc.free(tableMetadata, th);
            throw th;
        }
        return SqlCodeGenerator.closeAfter(tableMetadata, factory);
    }

    private void instantiateKeys(ObjList<BoundExpression> values, ObjList<Function> keys, ScanPlan scan,
                                 RecordMetadata metadata, SqlExecutionContext executionContext) throws SqlException {
        keys.checkCapacity(keys.size() + values.size());
        for (int i = 0, n = values.size(); i < n; i++) {
            keys.add(SymbolKeyExtractor.instantiateValue(values.getQuick(i), scan.getOutput(), metadata, functionInstantiator, executionContext));
        }
    }

    /**
     * Maps each column a scan reads, by its position in {@code columnIndexes}, to its position among the columns the
     * covering index of the key column includes, or -1 for the key column.
     */
    public static int[] buildCoveringMapping(TableAccessInfo table, int keyColumnIndex, IntList columnIndexes) {
        final int[] mapping = new int[columnIndexes.size()];
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            final int columnIndex = columnIndexes.getQuick(i);
            mapping[i] = columnIndex == keyColumnIndex ? -1 : table.getCoveredPosition(keyColumnIndex, columnIndex);
        }
        return mapping;
    }

    /**
     * The frames of a scan whose intervals planning computed, or which reads every partition, in the scan's order, of
     * the table that {@code descriptor} describes, partitioned by {@code partitionBy}.
     */
    public static PartitionFrameCursorFactory newFrames(ScanPlan scan, TableDescriptor descriptor, int partitionBy) {
        assert scan.getIntervalScan() != ScanPlan.IntervalScan.RUNTIME;
        return newFrames(scan, scan.getIntervalScan() == ScanPlan.IntervalScan.STATIC ? staticIntervals(scan, partitionBy) : null, descriptor,
                frameOrder(scan));
    }

    public static PartitionFrameCursorFactory newFrames(ScanPlan scan, RuntimeIntrinsicIntervalModel intervalModel,
                                                        PlanTable table, int order) {
        return newFrames(scan, intervalModel, table.getTableDescriptor(), order);
    }

    /**
     * The frames of the scan of a sequenced UPDATE's target, whose columns it lays out into {@code metadata} from
     * {@code tableMetadata}, the write metadata the statement validates against.
     */
    public static PartitionFrameCursorFactory newUpdateStubFrames(ScanPlan scan, TableRecordMetadata tableMetadata, GenericRecordMetadata metadata) {
        return newFrames(scan, null, updateStubTable(scan, tableMetadata, metadata), PartitionFrameCursorFactory.ORDER_ASC);
    }

    /**
     * The description of the target of a sequenced UPDATE that its scan reads, whose columns it lays out into
     * {@code metadata} from {@code tableMetadata}, see {@link #newUpdateStubFrames}.
     */
    public static TableDescriptor updateStubTable(ScanPlan scan, TableRecordMetadata tableMetadata, GenericRecordMetadata metadata) {
        final int columnCount = tableMetadata.getColumnCount();
        final ObjList<String> columnNames = new ObjList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columnNames.add(tableMetadata.getColumnName(i));
        }
        final OutputSchema output = scan.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int index = tableMetadata.getColumnIndex(output.getColumnName(i));
            metadata.add(TableColumnMetadata.copyOf(tableMetadata, index, columnNames.getQuick(index)));
        }
        metadata.setTimestampIndex(PhysicalProperties.timestampIndex(scan));
        // the binder binds the target's source columns from the same write metadata, see UpdateBinder.bindTarget
        return new TableDescriptor(columnNames, tableMetadata.getTimestampIndex(), tableMetadata.getTimestampType(), false);
    }

    /**
     * Estimates how many values of each key a residual admits: equalities and IN lists over a key
     * count their values, and anything that can admit arbitrary values leaves every key unbounded.
     */
    public static IntList symbolCounts(BoundExpression residual, IntList keyIds) {
        final IntList counts = new IntList(keyIds.size());
        counts.setAll(keyIds.size(), 0);
        if (!countSymbols(residual, keyIds, counts)) {
            counts.setAll(keyIds.size(), Integer.MAX_VALUE);
        }
        for (int i = 0, n = counts.size(); i < n; i++) {
            if (counts.getQuick(i) == 0) {
                counts.setQuick(i, Integer.MAX_VALUE);
            }
        }
        return counts;
    }

    public static PartitionFrameCursorFactory newFrames(ScanPlan scan, RuntimeIntrinsicIntervalModel intervalModel,
                                                        TableDescriptor descriptor, int order) {
        final PartitionFrameCursorFactory frames;
        if (intervalModel == null) {
            frames = new FullPartitionFrameCursorFactory(scan.getTableToken(), scan.getMetadataVersion(), descriptor, order,
                    scan.getViewRead(), scan.isUpdate());
        } else {
            try {
                frames = new IntervalPartitionFrameCursorFactory(scan.getTableToken(), scan.getMetadataVersion(), intervalModel,
                        descriptor, order, scan.getViewRead(), scan.isUpdate());
            } catch (Throwable th) {
                Misc.free(intervalModel, th);
                throw th;
            }
        }
        try {
            frames.setAuthorizedColumnIndexes(scan.getAuthorizedColumnIndexes());
            frames.setRowCountProbe(scan.getRowCountProbe());
            frames.setRowCountRange(scan.getMinRowCount(), scan.getMaxRowCount());
        } catch (Throwable th) {
            Misc.free(frames, th);
            throw th;
        }
        return frames;
    }

    /**
     * Prunes the Parquet row groups the function source reads by the conditions operator planning records for the
     * predicate of the filter over it, see {@link FunctionSourcePlan#getPushdown}, when the source may have Parquet
     * partitions. Under {@link ParanoiaState#PLAN_PARANOIA_MODE} checks the plan against {@code residual}, that predicate.
     */
    void configurePushdown(FunctionSourcePlan source, RecordCursorFactory base, BoundExpression residual,
                           SqlExecutionContext executionContext) throws SqlException {
        final ParquetPushdown pushdown = source.getPushdown();
        if (ParanoiaState.PLAN_PARANOIA_MODE) {
            verifyPushdown(pushdown, residual, executionContext);
        }
        final RecordCursorFactory target = CodegenSupport.unwrapSelected(base);
        if (pushdown.isPushed() && target.mayHaveParquetPartitions(executionContext)) {
            target.setPushdownFilterCondition(PushdownFilterConditionBuilder.build(pushdown, source.getOutput(), base.getMetadata(),
                    target == base ? null : source.getSourceColumnIndexes(), target.getMetadata(), functionInstantiator, executionContext));
        }
    }

    /**
     * Builds the scan of a filter fused into it. With a {@code stolenFilter}, builds the scan without the filter, which
     * a parallel consumer steals, and prepares the filter over it there.
     */
    RecordCursorFactory generateFiltered(GenerationFrame frame, ScanPlan scan, BoundExpression predicate, @Nullable PreparedFilter stolenFilter,
                                         SqlExecutionContext executionContext) throws SqlException {
        return generateExtracted(frame, scan, predicate, executionContext, scanIntervals -> {
            final int placementLo = frame.placementMark();
            final RecordCursorFactory factory = generateScan(frame, scan, executionContext, scanIntervals, null, stolenFilter);
            final BoundExpression residual = scan.getResidual();
            // Rows the live view serves from memory bypass the wrapped scan, so only intervals go below it.
            return scan.getTableToken().isLiveView() && residual != null
                    ? filterScan(frame, factory, scan, residual, stolenFilter, placementLo, executionContext) : factory;
        });
    }

    RecordCursorFactory generateFunctionSource(FunctionSourcePlan plan, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory base = functionSources.takeFactory(plan, executionContext);
        final GenericRecordMetadata metadata;
        final IntList mapping;
        try {
            final RecordMetadata baseMetadata = base.getMetadata();
            final IntList sourceIndexes = plan.getSourceColumnIndexes();
            final int timestampIndex = PhysicalProperties.timestampIndex(plan);
            boolean isIdentity = sourceIndexes.size() == baseMetadata.getColumnCount() && timestampIndex == baseMetadata.getTimestampIndex();
            for (int i = 0, n = sourceIndexes.size(); i < n; i++) {
                isIdentity &= sourceIndexes.getQuick(i) == i;
            }
            if (isIdentity) {
                return base;
            }
            metadata = new GenericRecordMetadata();
            mapping = new IntList(sourceIndexes);
            for (int i = 0, n = mapping.size(); i < n; i++) {
                metadata.add(baseMetadata.getColumnMetadata(mapping.getQuick(i)));
            }
            metadata.setTimestampIndex(timestampIndex);
            if (base instanceof ProjectableRecordCursorFactory projectable) {
                projectable.setQueryProjectedMetadata(metadata);
                return base;
            }
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        final int tsIdx = metadata.getTimestampIndex();
        final boolean hasDeclaredTimestamp = tsIdx >= 0
                && mapping.getQuick(tsIdx) != base.getMetadata().getTimestampIndex();
        return CodegenSupport.select(metadata, mapping, base, false, hasDeclaredTimestamp);
    }

    RecordCursorFactory generateLatestBy(GenerationFrame frame, LatestByPlan latest, ScanPlan scan, SqlExecutionContext executionContext) throws SqlException {
        final BoundExpression predicate = latest.getChild() instanceof FilterPlan filter ? filter.getPredicate() : null;
        return generateExtracted(frame, scan, predicate, executionContext,
                scanIntervals -> generateScan(frame, scan, executionContext, scanIntervals, latest, null));
    }

    /**
     * Builds the DISTINCT of the aggregate's single key from the posting index its scan reads, see
     * {@link PlanToFactoryRules#postingDistinctScan}.
     */
    RecordCursorFactory generatePostingDistinct(GenerationFrame frame, AggregatePlan aggregate, ScanPlan scan, SqlExecutionContext executionContext)
            throws SqlException {
        final BoundExpression predicate = aggregate.getChild() instanceof FilterPlan filter ? filter.getPredicate() : null;
        return generateExtracted(frame, scan, predicate, executionContext, scanIntervals -> {
            final PlanTable table = planTables.of(scan);
            frame.placeScan(scan, table);
            IntervalExtractor rangeIntervals = scanIntervals;
            if (executionContext.isOverriddenIntrinsics(scan.getTableToken()) && isIntervalExtractionRequired(scan)) {
                if (rangeIntervals == null) {
                    rangeIntervals = frame.intervals;
                    rangeIntervals.of(scan.getNativeTimestampType());
                }
                rangeIntervals.override(scan.getTableToken(), executionContext);
            }
            return generatePostingDistinctScan(aggregate, scan, rangeIntervals, table);
        });
    }

    RecordCursorFactory generateScan(GenerationFrame frame, ScanPlan scan, SqlExecutionContext executionContext) throws SqlException {
        return generateExtracted(frame, scan, null, executionContext,
                scanIntervals -> generateScan(frame, scan, executionContext, scanIntervals, null, null));
    }

    /**
     * Consumes the frames on entry, including on failure. The scan serves time frames when
     * {@code isTimeFrameSupported}, see {@link PhysicalProperties#supportsPageFrameTimeFrameCursor}.
     */
    RecordCursorFactory generateScan(
            PartitionFrameCursorFactory frames,
            RecordMetadata queryMetadata,
            int order,
            boolean isFollowingOrderByAdvice,
            IntList columnIndexes,
            IntList columnSizeShifts,
            boolean isRandomAccessSupported,
            boolean isTimeFrameSupported
    ) {
        return new PageFrameRecordCursorFactory(configuration, queryMetadata, frames, new PageFrameRowCursorFactory(order),
                isFollowingOrderByAdvice, null, true, columnIndexes, columnSizeShifts, isRandomAccessSupported, isTimeFrameSupported, false);
    }

    /**
     * Consumes frames, key and filter on entry, including on failure; covering scans leave filtering to their caller.
     */
    RecordCursorFactory generateSingleSymbolIndexScan(
            RecordMetadata metadata,
            PartitionFrameCursorFactory frames,
            int keyIndex,
            Function key,
            @Nullable Function filter,
            int indexDirection,
            boolean isOrderByAdviceFollowed,
            IntList columnIndexes,
            IntList columnSizeShifts,
            int @Nullable [] coveringMapping,
            ScanPlan scan
    ) {
        if (coveringMapping != null) {
            assert filter == null;
            final RecordCursorFactory backup = scan.hasCoveringBackup()
                    ? buildSingleSymbolIndexScan(configuration, metadata, frames, keyIndex,
                    key, indexDirection, isOrderByAdviceFollowed, columnIndexes, columnSizeShifts, scan.isRandomAccess())
                    : null;
            return new CoveringIndexRecordCursorFactory(metadata, frames, columnIndexes.getQuick(keyIndex),
                    key, columnIndexes, coveringMapping, null, false, null, null,
                    backup, scan.isCoveringBackupSuppressed());
        }
        if (filter == null) {
            return buildSingleSymbolIndexScan(configuration, metadata, frames, keyIndex,
                    key, indexDirection, isOrderByAdviceFollowed, columnIndexes, columnSizeShifts, scan.isRandomAccess());
        }
        return new PageFrameRecordCursorFactory(configuration, metadata, frames,
                new DeferredSymbolIndexFilteredRowCursorFactory(keyIndex, key, filter, indexDirection), isOrderByAdviceFollowed,
                filter, false, columnIndexes, columnSizeShifts, scan.isRandomAccess(), false, false);
    }

    /**
     * Consumes the frames, the prepared filter, the worker filters and the limit on entry, including on failure. With
     * a {@code stolenFilter}, builds the factory a parallel consumer reads the frames of, the page-frame scan or the
     * covering adaptive one, and prepares the filter over it there; otherwise filters in parallel when
     * {@code isParallel}. Its page-frame scans serve time frames when {@code isTimeFrameSupported}, see
     * {@link PhysicalProperties#supportsPageFrameTimeFrameCursor}.
     */
    RecordCursorFactory generateSymbolPatternIndex(
            PartitionFrameCursorFactory frames,
            GenericRecordMetadata metadata,
            TableAccessInfo table,
            IntList columnIndexes,
            IntList columnSizeShifts,
            AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter filter,
            BoundExpression predicate,
            FunctionExpression pattern,
            @Nullable BoundExpression residual,
            OutputSchema input,
            @Nullable ObjList<Function> workerFilters,
            @Nullable Function limit,
            int limitPosition,
            IndexOrder indexOrder,
            boolean isCovering,
            boolean isParallel,
            boolean isPreTouchEnabled,
            boolean isTimeFrameSupported,
            @Nullable PreparedFilter stolenFilter,
            SqlExecutionContext executionContext
    ) {
        if (stolenFilter != null && !isCovering) {
            assert workerFilters == null && limit == null;
            AdaptiveSymbolPatternRecordCursorFactory.NonOwningPartitionFrameCursorFactory stolenFrames = null;
            RecordCursorFactory leaf = null;
            try {
                stolenFrames = new AdaptiveSymbolPatternRecordCursorFactory.NonOwningPartitionFrameCursorFactory(frames);
                stolenFrames.ofStolenFilter(filter, columnIndexes);
                frames = null;
                leaf = new PageFrameRecordCursorFactory(configuration, metadata, stolenFrames,
                        new PageFrameRowCursorFactory(stolenFrames.getOrder()), false, null, true, columnIndexes, columnSizeShifts, true,
                        isTimeFrameSupported, false);
                stolenFrames = null;
                stolenFilter.ofPattern(predicate, input, filter, pattern, residual);
                return leaf;
            } catch (Throwable th) {
                Misc.free(leaf, th);
                Misc.free(stolenFrames, th);
                Misc.free(frames, th);
                Misc.free(filter, th);
                throw th;
            }
        }
        final IntHashSet filterColumnIndexes = new IntHashSet();
        RecordCursorFactory coveringDelegate = null;
        RecordCursorFactory indexDelegate = null;
        RecordCursorFactory scanDelegate = null;
        AdaptiveSymbolPatternRecordCursorFactory adaptive = null;
        boolean isSelfFiltering = false;
        final CairoEngine engine;
        final MessageBus messageBus;
        final int workerCount;
        try {
            if (isParallel) {
                engine = executionContext.getCairoEngine();
                messageBus = executionContext.getMessageBus();
                workerCount = executionContext.getSharedQueryWorkerCount();
            } else {
                engine = null;
                messageBus = null;
                workerCount = 0;
            }
            FilterFactoryGenerator.collectColumnIndexes(predicate, input, filterColumnIndexes);
            final int keyColumnIndex = filter.getSymbolColumnIndex();
            final boolean isNegated = filter.isNegated();
            final IntList effectiveKeys = new IntList();
            final AdaptiveSymbolPatternRecordCursorFactory.NonOwningPartitionFrameCursorFactory sharedFrames =
                    new AdaptiveSymbolPatternRecordCursorFactory.NonOwningPartitionFrameCursorFactory(frames);
            indexDelegate = new SymbolPatternIndexRecordCursorFactory(configuration, metadata, sharedFrames, keyColumnIndex,
                    effectiveKeys, indexOrder, IndexReader.DIR_FORWARD, columnIndexes, columnSizeShifts);
            if (isCovering) {
                final int[] coveringMapping = buildCoveringMapping(table, columnIndexes.getQuick(keyColumnIndex), columnIndexes);
                coveringDelegate = new CoveringIndexRecordCursorFactory(metadata, sharedFrames, columnIndexes.getQuick(keyColumnIndex),
                        null, columnIndexes, coveringMapping, null, false, null, effectiveKeys, null, false);
            }
            scanDelegate = new PageFrameRecordCursorFactory(configuration, metadata, sharedFrames,
                    new PageFrameRowCursorFactory(frames.getOrder()), false, null, true, columnIndexes, columnSizeShifts, true,
                    isTimeFrameSupported, false);
            if (coveringDelegate == null && isParallel) {
                final RecordCursorFactory baseScan = scanDelegate;
                scanDelegate = null;
                isSelfFiltering = true;
                // AsyncFilteredRecordCursorFactory consumes baseScan, filter, workerFilters, and limit on entry.
                scanDelegate = new AsyncFilteredRecordCursorFactory(engine, configuration,
                        messageBus, baseScan, filter, filterColumnIndexes, reduceTaskFactory, workerFilters,
                        limit, limitPosition, workerCount, isPreTouchEnabled, null);
            }
            final RecordCursorFactory ownedIndex = indexDelegate;
            final RecordCursorFactory ownedCovering = coveringDelegate;
            final RecordCursorFactory ownedScan = scanDelegate;
            final PartitionFrameCursorFactory ownedFrames = frames;
            indexDelegate = null;
            coveringDelegate = null;
            scanDelegate = null;
            frames = null;
            // AdaptiveSymbolPatternRecordCursorFactory consumes ownedFrames and all delegates on entry.
            adaptive = new AdaptiveSymbolPatternRecordCursorFactory(metadata, ownedFrames, sharedFrames, columnIndexes, effectiveKeys,
                    columnIndexes.getQuick(keyColumnIndex), isNegated, configuration.getSymbolPatternIndexThreshold(), filter,
                    isSelfFiltering, ownedIndex, ownedCovering, ownedScan);
            if (isSelfFiltering) {
                return adaptive;
            }
            if (stolenFilter != null) {
                stolenFilter.ofPattern(predicate, input, filter, pattern, residual);
                return adaptive;
            }
        } catch (Throwable th) {
            Misc.free(adaptive, th);
            Misc.free(coveringDelegate, th);
            Misc.free(indexDelegate, th);
            Misc.free(scanDelegate, th);
            Misc.free(frames, th);
            if (!isSelfFiltering) {
                Misc.freeObjList(workerFilters, th);
                Misc.free(limit, th);
                Misc.free(filter, th);
            }
            throw th;
        }
        if (!isParallel) {
            return new FilteredRecordCursorFactory(adaptive, filter);
        }
        return new AsyncFilteredRecordCursorFactory(engine, configuration, messageBus,
                adaptive, filter, filterColumnIndexes, reduceTaskFactory, workerFilters, limit, limitPosition,
                workerCount, isPreTouchEnabled, null);
    }

    /**
     * Consumes frames, key functions and filter, including on failure; the key list is borrowed.
     */
    RecordCursorFactory generateSymbolValuesIndexScan(
            RecordMetadata metadata,
            PartitionFrameCursorFactory frames,
            ObjList<Function> keys,
            int keyIndex,
            @Nullable Function filter,
            IndexOrder indexOrder,
            SortDirection orderDirection,
            int indexDirection,
            IntList columnIndexes,
            IntList columnSizeShifts,
            int @Nullable [] coveringMapping,
            ScanPlan scan
    ) {
        if (coveringMapping == null) {
            return new FilterOnValuesRecordCursorFactory(configuration, metadata, frames, keys, keyIndex,
                    filter, indexOrder, orderDirection,
                    indexDirection, columnIndexes, columnSizeShifts);
        }
        assert filter == null;
        final int readerKeyIndex = columnIndexes.getQuick(keyIndex);
        final RecordCursorFactory backup = scan.hasCoveringBackup()
                ? new FilterOnValuesRecordCursorFactory(configuration, metadata, frames, keys, keyIndex,
                null, indexOrder, orderDirection,
                indexDirection, columnIndexes, columnSizeShifts)
                : null;
        return new CoveringIndexRecordCursorFactory(metadata, frames, readerKeyIndex,
                null, columnIndexes, coveringMapping, keys, false, null, null, backup, scan.isCoveringBackupSuppressed());
    }

    @FunctionalInterface
    private interface ExtractedScanBuilder {
        RecordCursorFactory build(@Nullable IntervalExtractor scanIntervals) throws SqlException;
    }
}
