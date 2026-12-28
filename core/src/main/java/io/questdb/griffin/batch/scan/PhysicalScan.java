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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.griffin.batch.sort.PhysicalLimit;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.IntervalModelTemplate;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.codegen.PushdownFilterConditionBuilder;
import io.questdb.griffin.codegen.ScanFactoryGenerator;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.model.RuntimeIntervalModel;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the scan of a table: its frames, the columns it reads, the rows an index selects, the facts of the
 * table that planning read, so that a scan builds without the compilation's copy of the table, and its read path,
 * which builds a {@link TableScan} of the table's frames or an {@link IoTableScan} of explicit reads, see
 * {@link ReadPathPolicy}.
 * A scan builds for every execution: its frames, over intervals that planning computed or runtime intervals of the
 * execution's own, see {@link #frames}, the sub-query of its keys, which the execution builds from the sub-query's
 * plan, and the functions of its keys and of its Parquet pushdown; the first execution as every other. Each build adds
 * the frames of its scan to the table scans of the execution, see {@link ExecutionScope#addTableScan}.
 */
public final class PhysicalScan extends PhysicalTableScan {
    private final IntList columnIndexes;
    private final IntList columnSizeShifts;
    private final CairoConfiguration configuration;
    private final @Nullable Index index;
    // the template of the runtime intervals of the scan, or null for a scan without them or one whose executions
    // extract them again, see #frames
    private final @Nullable IntervalModelTemplate intervals;
    // the runtime interval model built during planning, adopted by the first execution (and freed on close if unused)
    private @Nullable RuntimeIntrinsicIntervalModel initialIntervals;
    private final boolean isBackward;
    // when true, frames open in ORDER_ASC even for a DESCENDING ScanPlan (e.g. FrameTable + descending Slices)
    private final boolean isForceAscending;
    // the runtime intervals of the frames can wait for WAL progress, see TableScan#waitsAtOpen
    private final boolean isIntervalWaiting;
    private final boolean hasParquetPartitions;
    private final boolean isUpdate;
    private final @Nullable TableToken liveView;
    private final RecordMetadata metadata;
    private final int partitionBy;
    private final long partitionTableVersion;
    private final ScanPlan scan;
    private final TableDescriptor table;

    /**
     * The scan whose read path {@code readPaths} chooses. {@code liveView}: the live view whose frames the scan routes
     * through its in-memory tier, or null. {@code index}: the index read of the scan, or null. {@code isUpdate}: the
     * scan reads the rows that an UPDATE writes, or keeps their row ids. {@code intervals}: the template of the runtime
     * intervals of the scan, from which each execution builds its intervals, or null for a scan without runtime
     * intervals or one whose executions extract them again, see {@link #frames}; {@code isIntervalWaiting}: they can
     * wait for WAL progress.
     */
    public PhysicalScan(ReadPathPolicy readPaths, CairoConfiguration configuration, ScanPlan scan, TableDescriptor table, int partitionBy,
                   boolean hasParquetPartitions, boolean hasCatalogPartitions, boolean isExplicitCatalogReadSupported,
                   long partitionTableVersion, RecordMetadata metadata,
                   IntList columnIndexes, IntList columnSizeShifts, @Nullable Index index, @Nullable TableToken liveView, boolean isUpdate,
                   @Nullable IntervalModelTemplate intervals, boolean isIntervalWaiting) throws SqlException {
        this(readPaths, configuration, scan, table, partitionBy, hasParquetPartitions, hasCatalogPartitions, isExplicitCatalogReadSupported,
                partitionTableVersion, metadata, columnIndexes, columnSizeShifts, index, liveView, isUpdate, intervals, isIntervalWaiting, false);
    }

    public PhysicalScan(ReadPathPolicy readPaths, CairoConfiguration configuration, ScanPlan scan, TableDescriptor table, int partitionBy,
                   boolean hasParquetPartitions, boolean hasCatalogPartitions, boolean isExplicitCatalogReadSupported,
                   long partitionTableVersion, RecordMetadata metadata,
                   IntList columnIndexes, IntList columnSizeShifts, @Nullable Index index, @Nullable TableToken liveView, boolean isUpdate,
                   @Nullable IntervalModelTemplate intervals, boolean isIntervalWaiting, boolean forceAscending) throws SqlException {
        this(readPaths, configuration, scan, table, partitionBy, hasParquetPartitions, hasCatalogPartitions, isExplicitCatalogReadSupported,
                partitionTableVersion, metadata, columnIndexes, columnSizeShifts, index, liveView, isUpdate, intervals, isIntervalWaiting,
                forceAscending, null);
    }

    public PhysicalScan(ReadPathPolicy readPaths, CairoConfiguration configuration, ScanPlan scan, TableDescriptor table, int partitionBy,
                   boolean hasParquetPartitions, boolean hasCatalogPartitions, boolean isExplicitCatalogReadSupported,
                   long partitionTableVersion, RecordMetadata metadata,
                   IntList columnIndexes, IntList columnSizeShifts, @Nullable Index index, @Nullable TableToken liveView, boolean isUpdate,
                   @Nullable IntervalModelTemplate intervals, boolean isIntervalWaiting, boolean forceAscending,
                   @Nullable RuntimeIntrinsicIntervalModel initialIntervals) throws SqlException {
        super(readPaths.ofTableScan(index != null, liveView != null || scan.getTableToken().isLiveView(), isUpdate, hasCatalogPartitions,
                isExplicitCatalogReadSupported, isIntervalWaiting, scan.getBindingAlias(), scan.getQbName(),
                scan.getBindingAlias() != null ? scan.getBindingAlias() : scan.getTableToken().getTableName()));
        if (index != null && index.limit() != null) {
            PhysicalLimit.checkBounds(index.limit());
        }
        this.intervals = intervals;
        this.initialIntervals = initialIntervals;
        this.isIntervalWaiting = isIntervalWaiting;
        this.configuration = configuration;
        this.scan = scan;
        this.table = table;
        this.partitionBy = partitionBy;
        this.hasParquetPartitions = hasParquetPartitions;
        this.partitionTableVersion = partitionTableVersion;
        this.metadata = metadata;
        this.columnIndexes = columnIndexes;
        this.columnSizeShifts = columnSizeShifts;
        this.index = index;
        this.liveView = liveView;
        this.isUpdate = isUpdate;
        this.isForceAscending = forceAscending;
        this.isBackward = !forceAscending && scan.getScanDirection() == SortDirection.DESCENDING;
    }

    /**
     * The frames of {@code scan} for the execution of {@code scope}, over the table that {@code table} describes,
     * partitioned by {@code partitionBy}, which the caller owns: over the intervals planning computed, or over runtime
     * intervals of the execution's own, which {@code intervals}, the template of the scan's runtime intervals, builds,
     * or, for bounds the planning's extraction could not record a template of, the extraction builds again, see
     * {@link ExecutionScope#extractIntervals}. Every execution of a plan therefore builds its own intervals from the
     * plan.
     */
    static PartitionFrameCursorFactory frames(ExecutionScope scope, ScanPlan scan, TableDescriptor table, int partitionBy,
                                              @Nullable IntervalModelTemplate intervals) throws SqlException {
        return frames(scope, scan, table, partitionBy, intervals, false);
    }

    static PartitionFrameCursorFactory frames(ExecutionScope scope, ScanPlan scan, TableDescriptor table, int partitionBy,
                                              @Nullable IntervalModelTemplate intervals, boolean forceAscending) throws SqlException {
        return frames(scope, scan, table, partitionBy, intervals, forceAscending, null);
    }

    private static PartitionFrameCursorFactory frames(ExecutionScope scope, ScanPlan scan, TableDescriptor table, int partitionBy,
                                                      @Nullable IntervalModelTemplate intervals, boolean forceAscending,
                                                      @Nullable RuntimeIntrinsicIntervalModel initialModel) throws SqlException {
        final int order = !forceAscending && scan.getScanDirection() == SortDirection.DESCENDING
                ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC;
        final PartitionFrameCursorFactory frames;
        if (scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME) {
            final RuntimeIntrinsicIntervalModel model;
            if (initialModel != null) {
                model = initialModel;
            } else {
                model = intervals != null
                        ? intervals.instantiate(scope.getFunctionInstantiator(), scope.getExecutionContext())
                        : scope.extractIntervals(scan, partitionBy);
            }
            try {
                frames = ScanFactoryGenerator.newFrames(scan, model, table, order);
            } catch (Throwable th) {
                Misc.free(model, th);
                throw th;
            }
        } else if (forceAscending) {
            Misc.free(initialModel);
            final RuntimeIntrinsicIntervalModel model = scan.getIntervalScan() == ScanPlan.IntervalScan.STATIC
                    ? new RuntimeIntervalModel(ColumnType.getTimestampDriver(scan.getNativeTimestampType()), partitionBy,
                    new LongList(scan.getStaticIntervals()), new ObjList<>())
                    : null;
            frames = ScanFactoryGenerator.newFrames(scan, model, table, PartitionFrameCursorFactory.ORDER_ASC);
        } else {
            Misc.free(initialModel);
            frames = ScanFactoryGenerator.newFrames(scan, table, partitionBy);
        }
        return frames;
    }

    @Override
    protected synchronized void freeOwned() {
        initialIntervals = Misc.free(initialIntervals);
    }

    private synchronized @Nullable RuntimeIntrinsicIntervalModel takeInitialIntervals() {
        final RuntimeIntrinsicIntervalModel model = initialIntervals;
        initialIntervals = null;
        return model;
    }

    @Override
    public RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    @Nullable CharSequence getScanName() {
        return scan.getBindingAlias() != null ? scan.getBindingAlias() : scan.getTableToken().getTableName();
    }

    /**
     * Builds the scan of the execution of {@code scope}, which the caller owns, in the path of its read path.
     */
    @Override
    MorselScan buildScan(ExecutionScope scope) throws SqlException {
        return getReadPath().isExplicit() ? newExplicitScan(scope) : newMappedScan(scope);
    }

    /**
     * Builds the scan of the execution of {@code scope} that reads the column files with explicit reads, whose frames
     * join the execution's table scans.
     */
    private IoTableScan newExplicitScan(ExecutionScope scope) throws SqlException {
        assert !readsSubquery() : "an index read reads the frames of the table";
        final PartitionFrameCursorFactory frames = frames(scope, scan, table, partitionBy, intervals, isForceAscending, takeInitialIntervals());
        IoTableScan ioScan = null;
        try {
            scope.addTableScan((AbstractPartitionFrameCursorFactory) frames);
            // as for a scan of frames: the residual's bounds publish here, and the frames learn the partition table
            // version, whose change to Parquet plans the query again
            configurePushdown(frames, scope.getFunctionInstantiator(), scope.getExecutionContext());
            ioScan = new IoTableScan(getReadPath(), configuration, metadata, (AbstractPartitionFrameCursorFactory) frames, columnIndexes, isBackward,
                    isFrameSplitFixed());
            ioScan.setDictColumns(getDictColumns());
            if (hasRuntimeFilters()) {
                ioScan.setRuntimeFilters(ScanRuntimeFilter.instantiateAll(getRuntimeFilters(), scope, this));
            }
            return ioScan;
        } catch (Throwable th) {
            if (ioScan != null) {
                Misc.free(ioScan, th);
            } else {
                Misc.free(frames, th);
            }
            throw th;
        }
    }

    /**
     * Builds the scan of the frames of the table for the execution of {@code scope}, with the sub-query of the keys of
     * its index read, which the execution builds from the sub-query's plan.
     */
    private TableScan newMappedScan(ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final KeySubquery keys = readsSubquery() ? KeySubquery.of(scan.getKeySubquery(), instantiator, context) : null;
        final PartitionFrameCursorFactory frames;
        try {
            frames = frames(scope, scan, table, partitionBy, intervals, isForceAscending, takeInitialIntervals());
        } catch (Throwable th) {
            Misc.free(keys, th);
            throw th;
        }
        final TableScan tableScan = newScan(frames, keys, instantiator, context);
        try {
            if (hasRuntimeFilters()) {
                tableScan.setRuntimeFilters(ScanRuntimeFilter.instantiateAll(getRuntimeFilters(), scope, this));
            }
            scope.addTableScan((AbstractPartitionFrameCursorFactory) frames);
        } catch (Throwable th) {
            Misc.free(tableScan, th);
            throw th;
        }
        return tableScan;
    }

    @Override
    public boolean isIndexed() {
        return index != null;
    }

    @Override
    public boolean isParquetRead() {
        return hasParquetPartitions;
    }

    @Override
    public boolean isRowBackward() {
        return index != null ? index.isRowBackward : isBackward;
    }

    @Override
    int getNativeTimestampType() {
        return scan.getNativeTimestampType();
    }

    @Override
    int nativeTimestampOriginColumn() {
        if (isBackward || index != null || isUpdate || liveView != null || scan.getTableToken().isLiveView()
                || scan.getResidual() != null || scan.getFrameResidual() != null || scan.getPushdown().isPushed()) {
            return -1;
        }
        final int nativeTsId = scan.getNativeTimestampColumnId();
        return nativeTsId < 0 ? -1 : scan.getOutput().getColumnIndexById(nativeTsId);
    }

    @Override
    public boolean isUpdate() {
        return isUpdate;
    }

    /**
     * The scan over {@code frames}, which it owns on success or failure, as is {@code keys}, the sub-query of the keys
     * of its index read, or null.
     */
    private TableScan newScan(PartitionFrameCursorFactory frames, @Nullable KeySubquery keys, FunctionInstantiator instantiator,
                              SqlExecutionContext context) throws SqlException {
        IndexScan indexScan = null;
        try {
            if (!scan.getTableToken().isLiveView()) {
                configurePushdown(frames, instantiator, context);
            }
            if (index != null) {
                indexScan = index.build(scan, metadata, keys, instantiator, configuration, context);
            }
            final TableScan tableScan = new TableScan(getReadPath(), metadata, frames, columnIndexes, columnSizeShifts, isBackward, indexScan, liveView, isUpdate,
                    isIntervalWaiting || keys != null && keys.waitsAtOpen(), isFrameSplitFixed());
            tableScan.setDictColumns(getDictColumns());
            return tableScan;
        } catch (Throwable th) {
            Misc.free(frames, th);
            if (indexScan != null) {
                Misc.free(indexScan, th);
            } else {
                Misc.free(keys, th);
            }
            throw th;
        }
    }

    private void configurePushdown(PartitionFrameCursorFactory frames, FunctionInstantiator instantiator,
                                   SqlExecutionContext context) throws SqlException {
        final ParquetPushdown pushdown = scan.getPushdown();
        if (!pushdown.isPushed()) {
            return;
        }
        if (!hasParquetPartitions) {
            frames.setPushdownFilterCondition(partitionTableVersion, null);
            return;
        }
        final ObjList<PushdownFilterCondition> conditions = PushdownFilterConditionBuilder.build(pushdown,
                scan.getOutput(), metadata, null, metadata, instantiator, context);
        if (conditions != null) {
            frames.setPushdownFilterCondition(partitionTableVersion, conditions);
        }
    }

    /**
     * The sub-query that lists the keys of the scan's index read, whose plan each build reads, or null.
     */
    public @Nullable CursorExpression getKeySubquery() {
        return readsSubquery() ? scan.getKeySubquery() : null;
    }

    /**
     * Whether building the scan reads the plan of a sub-query, the sub-query that lists the keys of its index read.
     */
    private boolean readsSubquery() {
        return index != null && index.kind == IndexScan.KEYS_SUBQUERY;
    }

    /**
     * The index read of a scan, see {@link IndexScan}: the key set of {@code kind}, from the values, the pattern or the
     * sub-query that the plan holds, and the order it delivers.
     */
    public record Index(int kind, int keyColumnIndex, boolean isCoveringForced, @Nullable int[] coveringMapping, ObjList<BoundExpression> values,
                 @Nullable FunctionExpression pattern, boolean isNegated, boolean isKeyOrder, boolean isRankDescending, boolean isRowBackward,
                 boolean isLatest, @Nullable LimitPlan limit) {

        public static Index of(int kind, int keyColumnIndex, boolean isCoveringForced, @Nullable int[] coveringMapping, ObjList<BoundExpression> values,
                               @Nullable FunctionExpression pattern, boolean isNegated, boolean isKeyOrder, boolean isRankDescending, boolean isRowBackward,
                               boolean isLatest, @Nullable LimitPlan limit) throws SqlException {
            for (int i = 0, n = values.size(); i < n; i++) {
                NativeExpressionLowering.checkBatchRoutes(values.getQuick(i));
            }
            if (pattern != null) {
                NativeExpressionLowering.checkBatchRoutes(pattern);
            }
            if (limit != null) {
                PhysicalLimit.checkBounds(limit);
            }
            return new Index(kind, keyColumnIndex, isCoveringForced, coveringMapping, values, pattern, isNegated, isKeyOrder, isRankDescending,
                    isRowBackward, isLatest, limit);
        }

        /**
         * The index read over rows of {@code metadata}, which owns {@code keys} once built.
         */
        IndexScan build(ScanPlan scan, RecordMetadata metadata, @Nullable KeySubquery keys, FunctionInstantiator instantiator,
                        CairoConfiguration configuration, SqlExecutionContext context) throws SqlException {
            final OutputSchema output = scan.getOutput();
            final ObjList<Function> functions = new ObjList<>(values.size());
            Function match = null;
            LimitBounds bounds = null;
            try {
                for (int i = 0, n = values.size(); i < n; i++) {
                    functions.add(SymbolKeyExtractor.instantiateValue(values.getQuick(i), output, metadata, instantiator, context));
                }
                if (kind == IndexScan.KEYS_VALUES && functions.size() == 1 && values.getQuick(0) instanceof BindVariableExpression) {
                    functions.setQuick(0, SymbolKeyExtractor.restrictKey(functions.getQuick(0), scan.getResidual(), scan.getIndexColumnId()));
                }
                if (pattern != null) {
                    match = newPattern(pattern, output, metadata, instantiator, configuration, context);
                    assert match instanceof SymbolKeySetProvider;
                }
                if (limit != null) {
                    bounds = PhysicalLimit.bounds(limit, limit.getChild().getOutput(), instantiator, context);
                }
                return new IndexScan(keyColumnIndex, isCoveringForced, coveringMapping, kind, functions, match, isNegated, keys, isKeyOrder,
                        isRankDescending, isRowBackward, isLatest, bounds);
            } catch (Throwable th) {
                Misc.freeObjList(functions, th);
                Misc.free(match, th);
                Misc.free(bounds, th);
                throw th;
            }
        }
    }

    /** The function of {@code pattern}, a LIKE or a match of a SYMBOL column, which finds the keys of the values that match. */
    static Function newPattern(FunctionExpression pattern, OutputSchema input, RecordMetadata metadata, FunctionInstantiator instantiator,
                            CairoConfiguration configuration, SqlExecutionContext context) throws SqlException {
        final FunctionExpression positive = pattern.getArgumentCount() == 1 ? (FunctionExpression) pattern.argumentAt(0) : pattern;
        final ObjList<Function> arguments = new ObjList<>(2);
        final IntList positions = new IntList(2);
        try {
            for (int i = 0; i < 2; i++) {
                arguments.add(instantiator.instantiateBatchExpression(positive.argumentAt(i), input, metadata, context, null));
                positions.add(positive.getArgumentPosition(i));
            }
            return MatchSymbolFunctionFactory.positivePatternFactory(pattern).newInstance(positive.getPosition(), arguments, positions,
                    configuration, context);
        } catch (Throwable th) {
            Misc.freeObjList(arguments, th);
            throw th;
        }
    }
}
