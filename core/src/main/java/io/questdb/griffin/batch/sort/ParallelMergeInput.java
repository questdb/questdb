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
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.join.TableRows;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeSlices;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Execution-time {@link SegmentInput} for parallel ordered {@code UNION ALL} merges.
 * <p>
 * On {@link #prepare(int, SegmentPreparation.Host)}, {@link MergeRanges} partitions the {@code K} open
 * {@link FrameTable} branches into disjoint time ranges (or takes a 1-range owner-thread shortcut via
 * {@link SegmentPreparation.Host#useOwner()} when {@code activeDriverCount == 1} or total rows fit within
 * {@link MergeRanges#PARALLEL_MERGE_MIN_ROWS}). Each driver claims one range at a time, slices every branch to that
 * range via {@link NativeSlices}, and runs a driver-local {@link BatchMerge} whose output flows directly into any
 * fused downstream stages on the same driver.
 */
final class ParallelMergeInput implements SegmentInput {
    private final @Nullable LimitBounds briefLimit;
    private final @Nullable BatchMerge firstMerge;
    private final boolean hasWaitingTable;
    private final ObjList<SharedOpen.Hold<SqlExecutionContext>> holds;
    private final boolean isAscending;
    private final boolean isFixed;
    private final BatchOpen.Step openTables = this::openTables;
    private final long ownedRowBytes;
    private final MergeRanges ranges;
    // readers not yet handed to drivers via newDriverSource
    private final ObjList<Reader> readers;
    private final ObjList<FrameTable> tables;

    private boolean isBriefExecution;
    private boolean isPrepared;
    private volatile int nextRange;
    private int openedTables;
    private @Nullable BatchTestHooks.PendingInjection pendingInjection;
    private int rangeCount;
    private long rowBound;

    ParallelMergeInput(ObjList<Reader> readers, ObjList<FrameTable> tables, boolean isAscending, boolean isOutputNano,
                       boolean isFixed, long ownedRowBytes, @Nullable LimitBounds briefLimit) {
        this.briefLimit = briefLimit;
        this.readers = readers;
        this.firstMerge = readers.size() > 0 ? readers.getQuick(0).merge : null;
        this.tables = tables;
        this.isAscending = isAscending;
        this.isFixed = isFixed;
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
        isBriefExecution = false;
        isPrepared = false;
        nextRange = 0;
        openedTables = 0;
        pendingInjection = open.getExecutionContext().getCairoEngine().getBatchTestHooks().getPendingInjection();
        rangeCount = 0;
        rowBound = 0;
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

    private void openTables(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        for (int n = tables.size(); openedTables < n; openedTables++) {
            holds.getQuick(openedTables).attach(executionContext);
            rowBound += tables.getQuick(openedTables).getRowCount();
        }
    }

    @Override
    public long calculateSize() {
        return -1;
    }

    @Override
    public boolean canOpenLate() {
        return !hasWaitingTable;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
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
    public int prepare(int phase, SegmentPreparation.Host host) {
        assert phase == 0;
        if (!isPrepared) {
            final int targetDrivers = isBriefExecution && !isFixed ? 1 : host.getActiveDriverCount();
            rangeCount = ranges.prepare(targetDrivers, isFixed, pendingInjection);
            isPrepared = true;
            if (rangeCount <= 1 && !isFixed) {
                host.useOwner();
            }
        }
        return rangeCount == 0 ? getPhaseCount() : 0;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        ranges.reset();
        isBriefExecution = false;
        isPrepared = false;
        nextRange = 0;
        openedTables = 0;
        pendingInjection = null;
        rangeCount = 0;
        rowBound = 0;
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
        return -1;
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

    private synchronized boolean claim(Reader reader) {
        if (nextRange >= rangeCount) {
            return false;
        }
        reader.range = nextRange++;
        return true;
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
