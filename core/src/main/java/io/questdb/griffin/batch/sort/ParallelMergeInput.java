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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.join.TableRows;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeSlices;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Execution-time {@link SegmentInput} for parallel ordered {@code UNION ALL} merges.
 * <p>
 * On {@link #prepare(int, SegmentPreparation.Host)}, {@link MergeRanges} partitions the {@code K} open
 * {@link FrameTable} branches into disjoint time ranges (or takes a 1-range owner-thread shortcut via
 * {@link SegmentPreparation.Host#useOwner()} when {@code activeDriverCount == 1} or the active window fits within
 * {@link MergeRanges#PARALLEL_MERGE_MIN_ROWS}). When all branches are row-preserving and seekable, a downstream
 * {@link BatchLimit} pushes its global rank window {@code [lo, hi)} via {@link #limitRows(long, long)}, allowing
 * {@link MergeRanges} to seek to the exact {@code [t_lo, t_hi]} timestamp window in {@code O(K log N)} without
 * materializing skipped rows.
 */
final class ParallelMergeInput implements SegmentInput {
    // Skip-heavy LIMIT threshold above which a non-seekable parallel merge routes to 1-driver BatchMerge
    // using zero-copy NativeSort.skipStreams instead of materializing discarded rows across parallel drivers.
    static final long SKIP_HEAVY_THRESHOLD = 4L * BatchRuntime.BATCH_ROW_COUNT;

    private final @Nullable LimitBounds briefLimit;
    private final @Nullable BatchMerge firstMerge;
    private final boolean hasWaitingTable;
    private final ObjList<SharedOpen.Hold<SqlExecutionContext>> holds;
    private final boolean isAscending;
    private final boolean isFixed;
    private final boolean isRowPreserving;
    private final BatchOpen.Step openTables = this::openTables;
    private final long ownedRowBytes;
    private final MergeRanges ranges;
    // readers not yet handed to drivers via newDriverSource
    private final ObjList<Reader> readers;
    private final ObjList<FrameTable> tables;

    private long calculatedSize = -1;
    private boolean canSeekExact;
    private boolean hasCalculatedSize;
    private boolean hasRowLimit;
    private boolean isBriefExecution;
    private boolean isPrepared;
    private long limitHi = Long.MAX_VALUE;
    private long limitLo;
    private @Nullable MemoryTracker memoryTracker;
    private volatile int nextRange;
    private int openedTables;
    private @Nullable BatchTestHooks.PendingInjection pendingInjection;
    private long preDynamicFilterReportedSize = -1;
    private int rangeCount;
    private long reportedSize = -1;
    private long rowBound;
    private long singleStreamSkip;
    private long singleStreamTake = Long.MAX_VALUE;

    ParallelMergeInput(
            ObjList<Reader> readers,
            ObjList<FrameTable> tables,
            boolean isAscending,
            boolean isOutputNano,
            boolean isFixed,
            boolean isRowPreserving,
            long ownedRowBytes,
            @Nullable LimitBounds briefLimit
    ) {
        this.briefLimit = briefLimit;
        this.readers = readers;
        this.firstMerge = readers.size() > 0 ? readers.getQuick(0).merge : null;
        this.tables = tables;
        this.isAscending = isAscending;
        this.isFixed = isFixed;
        this.isRowPreserving = isRowPreserving;
        this.ownedRowBytes = ownedRowBytes;
        this.ranges = new MergeRanges(tables, isAscending, isOutputNano);
        this.holds = new ObjList<>(tables.size());
        boolean waits = false;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final FrameTable table = tables.getQuick(b);
            waits |= table.waitsAtOpen();
            holds.add(table.newHold());
        }
        this.hasWaitingTable = waits;
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.getQuick(i).input = this;
        }
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        ranges.reset();
        calculatedSize = -1;
        canSeekExact = false;
        hasCalculatedSize = false;
        hasRowLimit = false;
        isBriefExecution = false;
        isPrepared = false;
        limitLo = 0;
        limitHi = Long.MAX_VALUE;
        memoryTracker = open.getExecutionContext().getMemoryTracker();
        nextRange = 0;
        openedTables = 0;
        pendingInjection = open.getExecutionContext().getCairoEngine().getBatchTestHooks().getPendingInjection();
        preDynamicFilterReportedSize = -1;
        rangeCount = 0;
        reportedSize = -1;
        rowBound = 0;
        singleStreamSkip = 0;
        singleStreamTake = Long.MAX_VALUE;
        if (briefLimit != null) {
            briefLimit.initFunctions(null, open.getExecutionContext());
            briefLimit.evaluate();
            final LimitBounds.Values values = briefLimit.getValues();
            isBriefExecution = values.isFirstN() && BatchRuntime.isSmall(values.getHi());
        }
        if (hasWaitingTable) {
            open.await(openTables);
        } else {
            openTables(open);
        }
    }

    @Override
    public long calculateSize() {
        if (!isRowPreserving) {
            return -1;
        }
        if (hasCalculatedSize) {
            return calculatedSize;
        }
        long size = 0;
        for (int b = 0, n = tables.size(); b < n; b++) {
            size = BatchSource.unionSize(size, tables.getQuick(b).getScan().calculateSize());
            if (size < 0) {
                break;
            }
        }
        calculatedSize = size;
        hasCalculatedSize = true;
        return size;
    }

    @Override
    public boolean canLimitRows() {
        return canSeekExact;
    }

    @Override
    public boolean canOpenLate() {
        return !hasWaitingTable;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, ranges);
        failure = Misc.freeBestEffort(failure, briefLimit);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, readers));
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (firstMerge != null) {
            firstMerge.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        if (firstMerge != null && firstMerge.hasUnreadyRuntimeFilter(candidates)) {
            return true;
        }
        for (int i = 0, n = tables.size(); i < n; i++) {
            if (tables.getQuick(i).getScan().hasUnreadyRuntimeFilter(candidates)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isExactRowLimit() {
        // Range clipping keeps the full tie bucket at the upper boundary timestamp so BatchLimit enforces takeLeft.
        return false;
    }

    @Override
    public void limitRows(long lo, long hi) {
        assert canSeekExact && !isPrepared;
        hasRowLimit = true;
        limitLo = Math.max(0L, lo);
        limitHi = Math.max(limitLo, hi);
    }

    @Override
    public boolean needsPreparation(int phase) {
        return phase == 0;
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        final Reader reader = readers.getQuick(driver);
        readers.setQuick(driver, null);
        return reader;
    }

    @Override
    public long ownedRowBytes() {
        return ownedRowBytes;
    }

    @Override
    public long preDynamicFilterReportedSize() {
        return preDynamicFilterReportedSize;
    }

    boolean canSkipSingleStream(DriverSegment segment) {
        return !canSeekExact
                && !isFixed
                && !isPrepared
                && segment.getDriverCount() > 0
                && segment.getDriver(0).getPipeline().hasNoStages()
                && segment.getRows().getPhaseCount() == 1;
    }

    void setSkipRows(long skipRows, long takeRows) {
        assert !canSeekExact && !isFixed && !isPrepared && skipRows > 0;
        singleStreamSkip = skipRows;
        singleStreamTake = Math.max(0L, takeRows);
    }

    @Override
    public int prepare(int phase, SegmentPreparation.Host host) {
        assert phase == 0;
        if (!isPrepared) {
            if (singleStreamSkip > 0) {
                if (singleStreamTake == 0) {
                    rangeCount = 0;
                    isPrepared = true;
                    return getPhaseCount();
                }
                rangeCount = ranges.prepare(1, false, false, 0L, Long.MAX_VALUE, memoryTracker, pendingInjection);
            } else {
                final int targetDrivers = isBriefExecution && !isFixed ? 1 : host.getActiveDriverCount();
                rangeCount = ranges.prepare(targetDrivers, isFixed, hasRowLimit, limitLo, limitHi, memoryTracker, pendingInjection);
            }
            isPrepared = true;
            if (rangeCount <= 1 && !isFixed) {
                host.useOwner();
            }
        }
        return rangeCount == 0 ? getPhaseCount() : 0;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = ranges.release(failure);
        calculatedSize = -1;
        canSeekExact = false;
        hasCalculatedSize = false;
        hasRowLimit = false;
        isBriefExecution = false;
        isPrepared = false;
        limitLo = 0;
        limitHi = Long.MAX_VALUE;
        memoryTracker = null;
        nextRange = 0;
        openedTables = 0;
        pendingInjection = null;
        preDynamicFilterReportedSize = -1;
        rangeCount = 0;
        reportedSize = -1;
        rowBound = 0;
        singleStreamSkip = 0;
        singleStreamTake = Long.MAX_VALUE;
        if (briefLimit != null) {
            failure = briefLimit.release(failure);
        }
        for (int b = holds.size() - 1; b >= 0; b--) {
            failure = holds.getQuick(b).detach(failure);
        }
        return failure;
    }

    @Override
    public long reportedSize() {
        return reportedSize;
    }

    @Override
    public long rowBound() {
        return rowBound;
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return (int) Math.min(MergeRanges.TARGET_RANGE_ROWS, Integer.MAX_VALUE);
    }

    @Override
    public void stop() {
    }

    private static boolean isBranchSeekable(TableScan scan) {
        if (!scan.canCountRows() || !scan.canLimitRows()) {
            return false;
        }
        if (!(scan.getPageFrameCursor() instanceof TablePageFrameCursor cursor)
                || cursor.hasActivePushdownFilter()
                || cursor.hasCustomFrames()
                || cursor.hasInexactFrames()
                || cursor.hasLeadFrames()) {
            return false;
        }
        final TableReader reader = cursor.getTableReader();
        if (reader == null || reader.hasAnyDelta() || reader.hasCatalogPartitions()) {
            return false;
        }
        final int scanTsIndex = scan.getMetadata().getTimestampIndex();
        if (scanTsIndex < 0) {
            return false;
        }
        final int tableTsIndex = reader.getMetadata().getTimestampIndex();
        return tableTsIndex >= 0 && tableTsIndex == cursor.getColumnMapping().getColumnIndex(scanTsIndex);
    }

    private synchronized boolean claim(Reader reader) {
        if (nextRange >= rangeCount) {
            return false;
        }
        reader.range = nextRange++;
        return true;
    }

    private void openTables(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        for (int n = tables.size(); openedTables < n; openedTables++) {
            holds.getQuick(openedTables).attach(executionContext);
        }
        long bound = 0;
        long reported = isRowPreserving ? 0 : -1;
        long preDynReported = isRowPreserving ? 0 : -1;
        boolean seekable = isRowPreserving;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final TableScan scan = tables.getQuick(b).getScan();
            bound = BatchSource.unionSize(bound, scan.rowBound());
            if (isRowPreserving) {
                reported = BatchSource.unionSize(reported, scan.reportedSize());
                preDynReported = BatchSource.unionSize(preDynReported, scan.preDynamicFilterReportedSize());
                if (seekable && !isBranchSeekable(scan)) {
                    seekable = false;
                }
            }
        }
        rowBound = bound;
        reportedSize = reported;
        preDynamicFilterReportedSize = preDynReported;
        canSeekExact = seekable;
    }

    /**
     * Per-driver {@link DriverSource} owning {@code K} branch {@link TableRows} pipelines, {@code K} standalone
     * {@link SlicesHandle}s, a pooled {@link BatchMerge}, and its {@link BufferPool}.
     */
    static final class Reader implements DriverSource {
        private final ObjList<TableRows> branchRows;
        private final BatchMerge merge;
        private final BufferPool pool;
        private final ObjList<SlicesHandle> slices;
        private int batchRows = BatchRuntime.BATCH_ROW_COUNT;
        private SqlExecutionContext context;
        private ParallelMergeInput input;
        private int range;

        Reader(BatchMerge merge, ObjList<TableRows> branchRows, ObjList<SlicesHandle> slices, BufferPool pool) {
            this.merge = merge;
            this.branchRows = branchRows;
            this.slices = slices;
            this.pool = pool;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            batchRows = BatchRuntime.BATCH_ROW_COUNT;
            context = open.getExecutionContext();
            pool.open(context);
            merge.beginOpen(open);
        }

        @Override
        public boolean canClaimAtOnce(int phase) {
            return phase == 0 && input.nextRange < input.rangeCount;
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            return phase == 0 && input.claim(this);
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            // BatchMerge owns the branch pipelines (whose close() closes their TableRows/FrameReaders).
            failure = Misc.freeBestEffort(failure, merge);
            failure = Misc.freeObjListBestEffort(failure, slices);
            CairoException.rethrowCleanupFailure(pool.release(failure));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return merge.getSymbolTable(columnIndex);
        }

        @Override
        public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
            failure = merge.resetForNextRange(failure);
            for (int b = 0, n = branchRows.size(); b < n; b++) {
                final TableRows branch = branchRows.getQuick(b);
                branch.getPipeline().resetStages();
                failure = branch.releaseCopied(failure);
            }
            for (int b = 0, n = slices.size(); b < n; b++) {
                final SlicesHandle handle = slices.getQuick(b);
                final long address = handle.getAddress();
                if (address != 0) {
                    try {
                        NativeSlices.closeFrame(address);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                    if (failure == null) {
                        handle.setBusy(false);
                    }
                }
            }
            return failure;
        }

        @Override
        public boolean looksUpFrames() {
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return merge.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            int entered = 0;
            try {
                for (int n = branchRows.size(); entered < n; entered++) {
                    branchRows.getQuick(entered).enterStep(slices.getQuick(entered).getAddress());
                }
                return merge.next();
            } finally {
                for (int i = entered - 1; i >= 0; i--) {
                    branchRows.getQuick(i).exitStep();
                }
            }
        }

        @Override
        public void openMorsel(int ordinal) {
            final MergeRanges ranges = input.ranges;
            final boolean isAscending = input.isAscending;
            final boolean hasNulls = ranges.hasNulls(range);
            CairoException.rethrowCleanupFailure(merge.resetForNextRange(null));
            final long residualSkip = range == 0
                    ? (input.singleStreamSkip > 0 ? input.singleStreamSkip : ranges.getResidualSkip())
                    : 0L;
            if (residualSkip > 0) {
                merge.setSkipRows(residualSkip);
            }
            if (input.singleStreamSkip > 0 && input.rangeCount == 1) {
                final long cap = Math.min(batchRows, Math.max(1L, input.singleStreamTake));
                merge.demand(cap, cap);
            } else if (input.hasRowLimit && input.rangeCount == 1) {
                final long cap = Math.min(batchRows, Math.max(1L, ranges.getWindowRows()));
                merge.demand(cap, cap);
            } else if (batchRows < BatchRuntime.BATCH_ROW_COUNT) {
                merge.demand(batchRows, batchRows);
            } else {
                merge.demand(Long.MAX_VALUE, Long.MAX_VALUE);
            }
            for (int b = 0, n = branchRows.size(); b < n; b++) {
                final SlicesHandle handle = slices.getQuick(b);
                final long address = handle.open(context);
                handle.setBusy(true);
                final long from = ranges.getFrom(b, range);
                final long to = ranges.getTo(b, range);
                if (isAscending) {
                    NativeSlices.beginRange(address, from, to, hasNulls);
                } else {
                    NativeSlices.beginRangeDesc(address, from, to, hasNulls);
                }
                branchRows.getQuick(b).getPipeline().resetStages();
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            batchRows = BatchRuntime.BATCH_ROW_COUNT;
            failure = merge.release(failure);
            for (int b = 0, n = slices.size(); b < n; b++) {
                try {
                    slices.getQuick(b).release();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            context = null;
            return pool.release(failure);
        }

        @Override
        public void setBatchByteLimit(long bytes) {
            for (int b = 0, n = branchRows.size(); b < n; b++) {
                branchRows.getQuick(b).getPipeline().batchByteLimit = bytes;
            }
        }

        @Override
        public void setBatchRows(int rows) {
            this.batchRows = Math.max(1, rows);
        }
    }

    /**
     * Kept native {@link NativeSlices} handle for one branch of one driver.
     */
    static final class SlicesHandle extends KeptDriver {
        private final int timeColumn;

        SlicesHandle(int timeColumn, @Nullable ExecutionMemory memory) {
            super(memory, MemoryTag.NATIVE_DEFAULT);
            this.timeColumn = timeColumn;
        }

        @Override
        public long create(long allocator) {
            return NativeSlices.create(timeColumn, allocator);
        }

        @Override
        public void destroy(long address) {
            NativeSlices.destroy(address);
        }

        @Override
        public void renew(long address, long excess) {
            NativeSlices.renew(address, excess);
        }
    }
}
