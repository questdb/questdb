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

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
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
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the scan of a table: its frames, the columns it reads, the rows an index selects, the facts of the
 * table that planning read, so that a scan builds without the compilation's copy of the table, and its read path,
 * which builds a {@link TableScan} of the table's frames or an {@link IoTableScan} of explicit reads, see
 * {@link ReadPathPolicy}.
 * A scan builds for every execution: its frames, over intervals that planning computed or that the template of its
 * runtime intervals builds, the sub-query of its keys, which the execution builds from the sub-query's plan, and the
 * functions of its keys and of its Parquet pushdown. The scan of the plan's first execution builds over what planning
 * built for it: the frames over the runtime intervals the planner extracted, and the sub-query of the keys the planner
 * generated, which shows in EXPLAIN; a scan whose runtime intervals have no template builds that once. Each build adds
 * the frames of its scan to the table scans of the execution, see {@link ExecutionScope#addTableScan}.
 */
final class ScanDescriptor extends TableScanDescriptor {
    private final IntList columnIndexes;
    private final IntList columnSizeShifts;
    private final CairoConfiguration configuration;
    private final @Nullable Index index;
    // the template of the runtime intervals of the scan, or null for a scan without them
    private final @Nullable IntervalModelTemplate intervals;
    private final boolean isBackward;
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
    // the frames over the runtime intervals the planner extracted and the sub-query of the keys it generated, which the
    // first build takes, or null
    private @Nullable PartitionFrameCursorFactory firstFrames;
    private @Nullable KeySubquery firstKeys;

    /**
     * The scan whose read path {@code readPaths} chooses. {@code liveView}: the live view whose frames the scan routes
     * through its in-memory tier, or null. {@code index}: the index read of the scan, or null. {@code isUpdate}: the
     * scan reads the rows that an UPDATE writes, or keeps their row ids. {@code intervals}: the template of the runtime
     * intervals of the scan, from which each execution builds its intervals, or null for a scan without runtime
     * intervals or one that cannot build them so; {@code isIntervalWaiting}: they can wait for WAL progress.
     * {@code firstFrames}: the frames over the runtime intervals the planner extracted, and {@code firstKeys}: the
     * sub-query of the keys of the index read it generated, or null; the first build takes them, and the descriptor
     * owns them until then.
     */
    ScanDescriptor(ReadPathPolicy readPaths, CairoConfiguration configuration, ScanPlan scan, TableDescriptor table, int partitionBy,
                   boolean hasParquetPartitions, long partitionTableVersion, RecordMetadata metadata, IntList columnIndexes, IntList columnSizeShifts,
                   @Nullable Index index, @Nullable TableToken liveView, boolean isUpdate, @Nullable IntervalModelTemplate intervals,
                   boolean isIntervalWaiting, @Nullable PartitionFrameCursorFactory firstFrames, @Nullable KeySubquery firstKeys) {
        super(readPaths.ofTableScan(index != null, liveView != null || scan.getTableToken().isLiveView(), isUpdate, hasParquetPartitions,
                buildsEachExecution(scan, intervals), isIntervalWaiting));
        this.intervals = intervals;
        this.isIntervalWaiting = isIntervalWaiting;
        this.firstFrames = firstFrames;
        this.firstKeys = firstKeys;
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
        this.isBackward = scan.getScanDirection() == SortDirection.DESCENDING;
    }

    /**
     * Whether the frames of {@code scan} build for every execution, see {@link #frames}: unless runtime values bound
     * its intervals and {@code intervals}, the template that the first execution's extraction recorded, is null, as
     * for an extraction that built a bound the template cannot build again. Such a scan builds once, for the plan's
     * first execution, and its plan generates every later execution again.
     */
    static boolean buildsEachExecution(ScanPlan scan, @Nullable IntervalModelTemplate intervals) {
        return scan.getIntervalScan() != ScanPlan.IntervalScan.RUNTIME || intervals != null;
    }

    /**
     * The frames of {@code scan} for the execution of {@code scope}, over the table that {@code table} describes,
     * partitioned by {@code partitionBy}, which the caller owns: over the intervals planning computed, or over intervals
     * of the execution's own, which {@code intervals}, the template of the scan's runtime intervals, builds.
     */
    static PartitionFrameCursorFactory frames(ExecutionScope scope, ScanPlan scan, TableDescriptor table, int partitionBy,
                                              @Nullable IntervalModelTemplate intervals) throws SqlException {
        assert buildsEachExecution(scan, intervals) : "the frames of runtime intervals without a template build once, as planning extracts them";
        final PartitionFrameCursorFactory frames;
        if (intervals != null) {
            final RuntimeIntrinsicIntervalModel model = intervals.instantiate(scope.getFunctionInstantiator(), scope.getExecutionContext());
            try {
                frames = ScanFactoryGenerator.newFrames(scan, model, table, scan.getScanDirection() == SortDirection.DESCENDING
                        ? PartitionFrameCursorFactory.ORDER_DESC : PartitionFrameCursorFactory.ORDER_ASC);
            } catch (Throwable th) {
                Misc.free(model, th);
                throw th;
            }
        } else {
            frames = ScanFactoryGenerator.newFrames(scan, table, partitionBy);
        }
        return frames;
    }

    @Override
    public void close() {
        firstFrames = Misc.free(firstFrames);
        firstKeys = Misc.free(firstKeys);
    }

    @Override
    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * Builds the scan of the execution of {@code scope}, which the caller owns, in the path of its read path, over what
     * planning built for the first execution, see {@link ScanDescriptor}.
     */
    @Override
    MorselScan buildScan(ExecutionScope scope) throws SqlException {
        return getReadPath().isExplicit() ? newExplicitScan(scope) : newMappedScan(scope);
    }

    /**
     * The scan of the execution of {@code scope}, which the caller owns, for a consumer that reads its frames, whose read
     * path keeps it on them, see {@link ReadPathPolicy.Reason#JOIN_FRAMES}.
     */
    TableScan instantiateFrames(ExecutionScope scope) throws SqlException {
        assert !getReadPath().isExplicit() : "a consumer reads the frames of a scan of explicit reads";
        return instantiate(scope).getFrameScan();
    }

    /**
     * Builds the scan of the execution of {@code scope} that reads the column files with explicit reads, whose frames
     * join the execution's table scans: the first build takes the frames over the runtime intervals the planner
     * extracted.
     */
    private IoTableScan newExplicitScan(ExecutionScope scope) throws SqlException {
        assert firstKeys == null;
        PartitionFrameCursorFactory frames = firstFrames;
        firstFrames = null;
        if (frames == null) {
            frames = frames(scope, scan, table, partitionBy, intervals);
        }
        try {
            scope.addTableScan((AbstractPartitionFrameCursorFactory) frames);
            // as for a scan of frames: the residual's bounds publish here, and the frames learn the partition table
            // version, whose change to Parquet plans the query again
            configurePushdown(frames, scope.getFunctionInstantiator(), scope.getExecutionContext());
            return new IoTableScan(getReadPath(), configuration, metadata, (AbstractPartitionFrameCursorFactory) frames, columnIndexes, isBackward,
                    isFrameSplitFixed());
        } catch (Throwable th) {
            Misc.free(frames, th);
            throw th;
        }
    }

    /**
     * Builds the scan of the frames of the table for the execution of {@code scope}, over what planning built for the
     * first execution, see {@link ScanDescriptor}.
     */
    private TableScan newMappedScan(ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        KeySubquery keys = firstKeys;
        firstKeys = null;
        if (keys == null && readsSubquery()) {
            keys = KeySubquery.of(scan.getKeySubquery(), instantiator, context);
        }
        PartitionFrameCursorFactory frames = firstFrames;
        firstFrames = null;
        if (frames == null) {
            try {
                frames = frames(scope, scan, table, partitionBy, intervals);
            } catch (Throwable th) {
                Misc.free(keys, th);
                throw th;
            }
        }
        final TableScan tableScan = newScan(frames, keys, instantiator, context);
        try {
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
    public boolean isRowBackward() {
        return index != null ? index.isRowBackward : isBackward;
    }

    @Override
    public boolean isUpdate() {
        return isUpdate;
    }

    @Override
    public boolean supportsFilteredRewind() {
        return liveView == null && !isUpdate && (index == null || !index.isLatest);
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
                indexScan = index.build(scan.getOutput(), metadata, keys, instantiator, configuration, context);
            }
            return new TableScan(getReadPath(), metadata, frames, columnIndexes, columnSizeShifts, isBackward, indexScan, liveView, isUpdate,
                    isIntervalWaiting || keys != null && keys.waitsAtOpen(), isFrameSplitFixed());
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
     * Whether building the scan reads the plan of a sub-query: the planner generates the sub-query of the first
     * execution, and the scan of that execution builds as the plan is described.
     */
    boolean readsSubquery() {
        return index != null && index.kind == IndexScan.KEYS_SUBQUERY;
    }

    /**
     * The index read of a scan, see {@link IndexScan}: the key set of {@code kind}, from the values, the pattern or the
     * sub-query that the plan holds, and the order it delivers.
     */
    record Index(int kind, int keyColumnIndex, boolean isCoveringForced, @Nullable int[] coveringMapping, ObjList<BoundExpression> values,
                 @Nullable FunctionExpression pattern, boolean isNegated, boolean isKeyOrder, boolean isRankDescending, boolean isRowBackward,
                 boolean isLatest) {

        /**
         * The index read over rows of {@code metadata}, which owns {@code keys} once built.
         */
        IndexScan build(OutputSchema output, RecordMetadata metadata, @Nullable KeySubquery keys, FunctionInstantiator instantiator,
                        CairoConfiguration configuration, SqlExecutionContext context) throws SqlException {
            final ObjList<Function> functions = new ObjList<>(values.size());
            Function match = null;
            try {
                for (int i = 0, n = values.size(); i < n; i++) {
                    functions.add(SymbolKeyExtractor.instantiateValue(values.getQuick(i), output, metadata, instantiator, context));
                }
                if (pattern != null) {
                    match = BatchSymbolPattern.prepare(pattern, output, metadata, instantiator, configuration, context);
                    assert match instanceof SymbolKeySetProvider;
                }
                return new IndexScan(keyColumnIndex, isCoveringForced, coveringMapping, kind, functions, match, isNegated, keys, isKeyOrder,
                        isRankDescending, isRowBackward, isLatest);
            } catch (Throwable th) {
                Misc.freeObjList(functions, th);
                Misc.free(match, th);
                throw th;
            }
        }
    }
}
