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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.DriverBatches;
import io.questdb.griffin.batch.DriverPipeline;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.SegmentDelivery;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The rows of a parallel SPLICE JOIN, as the input of the segment above it, whose drivers join disjoint time ranges
 * {@link TimeRanges} in rounds. Each side is either a {@link FrameTable} (sliced directly in place with zero
 * materialization) or a {@link SpliceBuild} (materialized in parallel into a {@code SpliceStore} during
 * {@link #prepare(int, SegmentPreparation.Host)}).
 * <p>
 * When a {@link SpliceBuild} side runs on a single active driver (unless {@code isFixed}) or under a tight
 * {@link MemoryTracker} budget where estimated store bytes exceed one quarter of the limit, {@link SpliceInput}
 * bypasses {@code SpliceStore} materialization completely at open time and executes a single-range streaming sweep on
 * the owner thread ({@code SideSource::Stream}, {@code Waiting::None}, zero worker wakeups).
 */
final class SpliceInput implements ExecutionMemory.Kept, SegmentInput {
    // about what the kernel keeps of a row beside its values: its time and its key
    private static final int KEPT_ROW_BYTES = 32;
    // the part of the memory limit of a query that the rows of the ranges between two rounds (or SpliceStore) take at most
    private static final int LIMIT_PART = 4;
    // soft cap on total live row bytes kept across two generations in unlimited ordered SPLICE mode
    static final long MAX_ORDERED_BYTES = 256L << 20;
    // cap on concurrent live ranges per round so high worker counts do not multiply range memory
    static final int MAX_ORDERED_WIDTH = 32;
    private static final int MAX_UNORDERED_WIDTH = 64;
    // the most and the fewest rows of either side in a range
    private static final int MAX_RANGE_ROWS = 1 << 18;
    private static final int MIN_RANGE_ROWS = 1 << 16;
    // under a memory limit, ranges with fewer rows would be mostly the state of their drivers
    private static final int MIN_LIMITED_RANGE_ROWS = 4 * BatchRuntime.BATCH_ROW_COUNT;
    static final int RANGES = 256;
    // the ranges between two rounds, for each driver: a driver that ends one early finds another
    private static final int RANGES_PER_DRIVER = 2;
    // conservative per-column variable-width payload estimate for SpliceStore open-time budget checks
    private static final int STORE_VAR_BYTES = 64;
    // what the kernel keeps of a value of variable size that stays on the pages of the table
    private static final int VIEW_BYTES = 16;

    private final BatchOpen.Step chooseAndOpenStep = this::chooseAndOpen;
    private final KeptBlock description;
    private final SideFailure failure = new SideFailure();
    private final @Nullable BatchPipeline firstLeftPipeline;
    private final @Nullable BatchPipeline firstRightPipeline;
    private final boolean hasBuildSide;
    private final boolean isFixed;
    private final boolean isOrdered;
    private final IntList leftKeyColumns = new IntList();
    private final @Nullable FrameTable leftTable;
    private final @Nullable SharedOpen.Hold<SqlExecutionContext> leftHold;
    private final @Nullable SpliceBuild leftBuild;
    private final SweepSide leftSide;
    private final @Nullable ExecutionMemory memory;
    private final @Nullable BatchOpen.Step openRightStoredStep;
    private final @Nullable BatchOpen.Step openRightStreamStep;
    private final @Nullable BatchOpen.Step openRightUpstreamStep;
    private final TimeRanges ranges;
    private final ObjList<Reader> readers;
    private final IntList rightKeyColumns = new IntList();
    private final @Nullable FrameTable rightTable;
    private final @Nullable SharedOpen.Hold<SqlExecutionContext> rightHold;
    private final @Nullable SpliceBuild rightBuild;
    private final SweepSide rightSide;

    private @Nullable PlanAnalysis analysis;
    private SqlExecutionContext context;
    // whether the round has tasks that drivers claimed
    private boolean hasRound;
    // whether the last task of the join ended
    private boolean isEnded;
    private boolean isJoinDirty;
    private boolean isJoinKept;
    private boolean isJoinReady;
    // whether open-time fallback bypassed SpliceStore materialization for a 1-range streaming sweep
    private boolean isStreamingFallback;
    private long join;
    private long leftRows;
    private int nextTask;
    private int pageFrameMaxRows;
    private int plannedDriverCount;
    private long rangeRows;
    private long rightRows;
    private long rowCount;
    private int taskCount;
    private @Nullable MemoryTracker tracker;
    private int width;

    SpliceInput(
            ObjList<Reader> readers,
            @Nullable FrameTable leftTable,
            @Nullable SpliceBuild leftBuild,
            SweepSide leftSide,
            @Nullable FrameTable rightTable,
            @Nullable SpliceBuild rightBuild,
            SweepSide rightSide,
            boolean isOrdered,
            boolean isFixed,
            @Nullable ExecutionMemory memory
    ) {
        assert (leftTable != null) ^ (leftBuild != null);
        assert (rightTable != null) ^ (rightBuild != null);
        this.memory = memory;
        this.description = new KeptBlock(memory);
        this.readers = readers;
        this.firstLeftPipeline = readers.size() > 0 && readers.getQuick(0).left != null ? readers.getQuick(0).left.getPipeline() : null;
        this.firstRightPipeline = readers.size() > 0 && readers.getQuick(0).right != null ? readers.getQuick(0).right.getPipeline() : null;
        this.leftTable = leftTable;
        this.leftBuild = leftBuild;
        this.leftSide = leftSide;
        this.rightTable = rightTable;
        this.rightBuild = rightBuild;
        this.rightSide = rightSide;
        if (leftBuild != null) {
            leftBuild.setBudgetOwner(this);
        }
        if (rightBuild != null) {
            rightBuild.setBudgetOwner(this);
        }
        this.openRightUpstreamStep = rightBuild != null ? rightBuild::beginOpenUpstream : null;
        this.openRightStreamStep = rightBuild != null ? rightBuild::openForStream : null;
        this.openRightStoredStep = rightBuild != null ? rightBuild::openForStored : null;
        this.hasBuildSide = leftBuild != null || rightBuild != null;
        this.isOrdered = isOrdered || isFixed;
        this.isFixed = isFixed;
        this.leftHold = leftTable != null ? leftTable.newHold() : null;
        this.rightHold = rightTable != null ? rightTable.newHold() : null;
        final TimeRanges.RangeSide leftRangeSide = leftTable != null ? new TimeRanges.FrameTableSide(leftTable) : leftBuild.rangeSide;
        final TimeRanges.RangeSide rightRangeSide = rightTable != null ? new TimeRanges.FrameTableSide(rightTable) : rightBuild.rangeSide;
        this.ranges = new TimeRanges(leftRangeSide, rightRangeSide);
        if (readers.size() > 0) {
            final long sweepAddr = readers.getQuick(0).driver.getSweepAddress();
            final long keyCount = Unsafe.getLong(sweepAddr + NativeSweepJoins.SWEEP_KEY_COUNT_OFFSET);
            final long keysAddr = Unsafe.getLong(sweepAddr + NativeSweepJoins.SWEEP_KEYS_OFFSET);
            for (int i = 0; i < keyCount; i++) {
                final long key = keysAddr + (long) i * NativeColumns.KEY_SIZE;
                leftKeyColumns.add(Unsafe.getInt(key + NativeColumns.KEY_LEFT_OFFSET));
                rightKeyColumns.add(Unsafe.getInt(key + NativeColumns.KEY_RIGHT_OFFSET));
            }
        }
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.getQuick(i).input = this;
        }
    }

    @TestOnly
    static QueryBudget.Handle newSingleDriverPagesHandle(Object budgetOwner) {
        final SingleDriverStream stream = new SingleDriverStream(null, null);
        stream.setBudgetOwner(budgetOwner);
        if (stream.budgetOwner != budgetOwner) {
            throw new AssertionError("expected shared SpliceInput budget owner");
        }
        return stream.pages;
    }

    private static boolean containsColumn(IntList columns, int column) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i) == column) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the kernel copies the texts of the rows that it keeps of {@code side}: those of decoded frames
     * or stages that allocate transient outputs, which go with them.
     */
    private static boolean copiesTexts(SweepSide side, IntList keyColumns, @Nullable FrameTable table, boolean hasStages) {
        if (table != null && (hasStages || table.getAddressCache().hasDecodedFrames())) {
            final RecordMetadata meta = side.metadata();
            for (int i = 0, n = side.outputColumns().size(); i < n; i++) {
                if (ColumnType.isVarSize(meta.getColumnType(side.outputColumns().getQuick(i)))) {
                    return true;
                }
            }
            for (int i = 0, n = keyColumns.size(); i < n; i++) {
                if (ColumnType.isVarSize(meta.getColumnType(keyColumns.getQuick(i)))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * About what the kernel keeps of a row of {@code side} whose texts stay where they are.
     */
    private static int rowBytes(SweepSide side, IntList keyColumns) {
        int bytes = KEPT_ROW_BYTES;
        final RecordMetadata meta = side.metadata();
        final IntList outCols = side.outputColumns();
        for (int i = 0, n = outCols.size(); i < n; i++) {
            final int type = meta.getColumnType(outCols.getQuick(i));
            bytes += ColumnType.isVarSize(type) ? VIEW_BYTES : ColumnType.sizeOf(type);
        }
        for (int i = 0, n = keyColumns.size(); i < n; i++) {
            final int keyCol = keyColumns.getQuick(i);
            if (!containsColumn(outCols, keyCol)) {
                final int type = meta.getColumnType(keyCol);
                bytes += ColumnType.isVarSize(type) ? VIEW_BYTES : ColumnType.sizeOf(type);
            }
        }
        return bytes;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        hasRound = isEnded = isStreamingFallback = isJoinReady = false;
        nextTask = taskCount = 0;
        leftRows = rightRows = rowCount = 0;
        rangeRows = 0;
        width = 0;
        plannedDriverCount = 0;
        failure.clear();
        context = open.getExecutionContext();
        analysis = PlanAnalysis.of(context);
        pageFrameMaxRows = context.getPageFrameMaxRows();
        tracker = context.getMemoryTracker();
        if (leftHold != null) {
            leftHold.attach(context);
        }
        if (rightHold != null) {
            rightHold.attach(context);
        }
        if (!hasBuildSide) {
            assert leftTable != null && rightTable != null;
            leftRows = leftTable.getRowCount();
            rightRows = rightTable.getRowCount();
            rowCount = leftRows + rightRows;
            planRanges(BatchRuntime.executionDriverCount(context, readers.size()));
            return;
        }
        if (leftBuild != null) {
            leftBuild.beginOpenUpstream(open);
        }
        if (openRightUpstreamStep != null) {
            open.then(openRightUpstreamStep);
        }
        open.then(chooseAndOpenStep);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (firstLeftPipeline != null) {
            firstLeftPipeline.collectUnbuiltProducedFilters(out);
        }
        if (leftBuild != null) {
            leftBuild.collectUnbuiltProducedFilters(out);
        }
        if (firstRightPipeline != null) {
            firstRightPipeline.collectUnbuiltProducedFilters(out);
        }
        if (rightBuild != null) {
            rightBuild.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return (firstLeftPipeline != null && firstLeftPipeline.hasUnreadyRuntimeFilter(candidates))
                || (leftTable != null && leftTable.getScan().hasUnreadyRuntimeFilter(candidates))
                || (leftBuild != null && leftBuild.hasUnreadyRuntimeFilter(candidates))
                || (firstRightPipeline != null && firstRightPipeline.hasUnreadyRuntimeFilter(candidates))
                || (rightTable != null && rightTable.getScan().hasUnreadyRuntimeFilter(candidates))
                || (rightBuild != null && rightBuild.hasUnreadyRuntimeFilter(candidates));
    }

    @Override
    public long calculateSize() {
        return -1;
    }

    @Override
    public boolean canOpenLate() {
        return leftTable == null && rightTable == null;
    }

    @Override
    public boolean canOverlap() {
        return hasBuildSide && !isStreamingFallback
                && (leftBuild == null || leftBuild.isParallel())
                && (rightBuild == null || rightBuild.isParallel());
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        destroy();
        description.close();
        failure = Misc.freeBestEffort(failure, ranges);
        failure = Misc.freeObjListBestEffort(failure, readers);
        failure = Misc.freeBestEffort(failure, rightBuild);
        failure = Misc.freeBestEffort(failure, leftBuild);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public long estimateBytes(long limit) {
        if (!hasBuildSide || isStreamingFallback) {
            return 0;
        }
        long total = 0;
        if (leftBuild != null) {
            final long bound = leftBuild.rowBound();
            if (bound < 0) {
                return -1;
            }
            final long perRow = leftBuild.storeRowBytes();
            if (perRow > 0 && bound > (Long.MAX_VALUE - total) / perRow) {
                return Long.MAX_VALUE;
            }
            total += bound * perRow;
        }
        if (rightBuild != null) {
            final long bound = rightBuild.rowBound();
            if (bound < 0) {
                return -1;
            }
            final long perRow = rightBuild.storeRowBytes();
            if (perRow > 0 && bound > (Long.MAX_VALUE - total) / perRow) {
                return Long.MAX_VALUE;
            }
            total += bound * perRow;
        }
        return total;
    }

    @Override
    public int getBusyDriverCount() {
        return (leftBuild != null ? leftBuild.getBusyDriverCount() : 0)
                + (rightBuild != null ? rightBuild.getBusyDriverCount() : 0);
    }

    @Override
    public boolean isSelfContained() {
        return (leftBuild == null || leftBuild.isSelfContained())
                && (rightBuild == null || rightBuild.isSelfContained());
    }

    @Override
    public boolean isSolo(int phase) {
        return phase == 0 && isStreamingFallback;
    }

    @Override
    public boolean needsPreparation(int phase) {
        return phase == 0 && hasBuildSide;
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        final Reader reader = readers.getQuick(driver);
        readers.setQuick(driver, null);
        return reader;
    }

    @Override
    public void destroy() {
        if (join != 0) {
            NativeSweepJoins.destroySplice(join);
            join = 0;
            isJoinReady = false;
            isJoinDirty = false;
            if (isJoinKept && memory != null) {
                memory.remove(this);
                isJoinKept = false;
            }
        }
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_JOIN_MAP;
    }

    @Override
    public void renew() {
        if (join != 0) {
            NativeSweepJoins.renewSplice(join, memory.getExcessBytes());
        }
    }

    /**
     * The drivers read the phase again for each round.
     */
    @Override
    public int nextPhase(int phase) {
        return isEnded ? phase + 1 : phase;
    }

    @Override
    public int prepare(int phase, SegmentPreparation.Host host) {
        if (phase > 0 || !hasBuildSide) {
            return phase;
        }
        if (isStreamingFallback) {
            host.useOneDriver();
            host.useOwner();
            plannedDriverCount = 1;
            width = 1;
            rangeRows = Long.MAX_VALUE;
            ranges.of(Long.MAX_VALUE);
            return phase;
        }
        if (leftBuild != null) {
            leftBuild.collectAndFinalize(context);
        }
        if (rightBuild != null) {
            rightBuild.collectAndFinalize(context);
        }
        leftRows = leftTable != null ? leftTable.getRowCount() : leftBuild.getRowCount();
        rightRows = rightTable != null ? rightTable.getRowCount() : rightBuild.getRowCount();
        rowCount = leftRows + rightRows;
        planRanges(Math.min(plannedDriverCount > 0 ? plannedDriverCount : readers.size(), Math.max(1, host.getActiveDriverCount())));
        if (ranges.getCount() <= 1) {
            host.useOwner();
        }
        return phase;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (join != 0) {
            if (memory == null || failure != null || isJoinDirty) {
                destroy();
            } else {
                try {
                    NativeSweepJoins.clearSplice(join);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    destroy();
                }
            }
        }
        isJoinReady = false;
        isJoinDirty = false;
        description.release();
        tracker = null;
        context = null;
        analysis = null;
        if (rightBuild != null) {
            failure = rightBuild.release(failure);
        }
        if (leftBuild != null) {
            failure = leftBuild.release(failure);
        }
        if (rightHold != null) {
            failure = rightHold.detach(failure);
        }
        if (leftHold != null) {
            failure = leftHold.detach(failure);
        }
        return failure;
    }

    @Override
    public long reportedSize() {
        return -1;
    }

    /**
     * Each row makes a pair at most.
     */
    @Override
    public long rowBound() {
        if (!hasBuildSide) {
            return rowCount;
        }
        if ((leftBuild == null || leftBuild.isFinalized()) && (rightBuild == null || rightBuild.isFinalized())) {
            return rowCount;
        }
        final long l = leftTable != null ? leftTable.getRowCount() : leftBuild.rowBound();
        final long r = rightTable != null ? rightTable.getRowCount() : rightBuild.rowBound();
        if (l < 0 || r < 0) {
            return -1;
        }
        return l > Long.MAX_VALUE - r ? Long.MAX_VALUE : l + r;
    }

    @Override
    public void setDriverCount(int driverCount) {
        if (!hasBuildSide) {
            if (driverCount <= 1 && !isFixed && plannedDriverCount > 1) {
                planRanges(1);
            }
            return;
        }
        plannedDriverCount = driverCount;
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return rangeRows > 0 ? (int) Math.min(rangeRows, Integer.MAX_VALUE) : BatchRuntime.BATCH_ROW_COUNT;
    }

    @Override
    public void stop() {
        if (leftBuild != null) {
            leftBuild.stop();
        }
        if (rightBuild != null) {
            rightBuild.stop();
        }
    }

    @Override
    public boolean waitsForEarlierPhases(int phase) {
        return isJoinReady;
    }

    private void chooseAndOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext ctx = open.getExecutionContext();
        final int execDrivers = BatchRuntime.executionDriverCount(ctx, readers.size());
        plannedDriverCount = execDrivers;
        final boolean isSmall = !ctx.getCairoEngine().getBatchTestHooks().isSmallDataShared() && BatchRuntime.isSmall(rowBound());
        final boolean hasActiveWorkers = !isSmall && BatchRuntime.hasActiveWorkers(ctx, execDrivers);
        final boolean isOverBudget = exceedsStoreBudget(tracker);
        // Skip SpliceStore materialization completely on single-worker runtime or tight MemoryTracker limits.
        isStreamingFallback = (!isFixed && !hasActiveWorkers) || isOverBudget;
        if (analysis != null && isStreamingFallback && readers.size() > 1) {
            analysis.addFact(this, "execution", isOverBudget ? "streamed on one driver within the memory limit" : "streamed on one driver");
        }
        if (leftBuild != null) {
            if (isStreamingFallback) {
                leftBuild.openForStream(open);
            } else {
                leftBuild.openForStored(open);
            }
        }
        final BatchOpen.Step rightStep = isStreamingFallback ? openRightStreamStep : openRightStoredStep;
        if (rightStep != null) {
            open.then(rightStep);
        }
    }

    private boolean exceedsStoreBudget(@Nullable MemoryTracker memoryTracker) {
        if (memoryTracker == null || !memoryTracker.hasLimit()) {
            return false;
        }
        // Under a memory limit, SpliceStore columns whose texts are copied into sweep buffers (STRING/BINARY/ARRAY,
        // NOT VARCHAR which stays zero-copy via lasting=1) force a 1-range sweep; stream directly instead of building.
        if ((leftBuild != null && leftBuild.hasCopiedStoreTexts()) || (rightBuild != null && rightBuild.hasCopiedStoreTexts())) {
            return true;
        }
        final long budget = Math.min(memoryTracker.getLimit() / LIMIT_PART, Math.max(0L, memoryTracker.getAvailableBytes()) / LIMIT_PART);
        if (budget <= 0) {
            return true;
        }
        long estimated = 0;
        if (leftBuild != null) {
            estimated = addStoreEstimate(estimated, leftBuild, budget);
            if (estimated > budget) {
                return true;
            }
        }
        if (rightBuild != null) {
            estimated = addStoreEstimate(estimated, rightBuild, budget);
            if (estimated > budget) {
                return true;
            }
        }
        return false;
    }

    private static long addStoreEstimate(long current, SpliceBuild build, long budget) {
        final long bound = build.rowBound();
        if (bound < 0) {
            // Unbounded non-table input under a memory limit: stream instead of risking OOM materializing it.
            return budget + 1;
        }
        final long perRow = build.storeRowBytes();
        if (perRow > 0 && bound > (budget - current) / perRow) {
            return budget + 1;
        }
        return current + bound * perRow;
    }

    private boolean claim(Reader reader) {
        if (nextTask == taskCount) {
            if (hasRound) {
                // the next round waits for the tasks of this one
                hasRound = false;
                return false;
            }
            if (!isJoinReady) {
                openJoin(reader.driver);
                isJoinReady = true;
            }
            taskCount = NativeSweepJoins.nextSpliceRound(join);
            nextTask = 0;
            hasRound = taskCount > 0;
            if (!hasRound) {
                isEnded = true;
                return false;
            }
        }
        if (!isStreamingFallback && ranges.getCount() > 1) {
            // may wait, and the claim then comes again
            ranges.find(NativeSweepJoins.spliceRanges(join));
        }
        reader.task = nextTask++;
        return true;
    }

    private void openJoin(SpliceDriver driver) {
        final long address;
        if (isStreamingFallback && leftTable == null && rightTable == null) {
            // Both sides stream directly on 1 range (zero RangesDesc needed; identical to BatchSpliceJoin).
            address = 0;
        } else {
            address = description.get(NativeSweepJoins.RANGES_SIZE, tracker);
            final int leftKind = leftTable != null ? NativeSweepJoins.SIDE_TABLE
                    : isStreamingFallback ? NativeSweepJoins.SIDE_STREAM : NativeSweepJoins.SIDE_STORE;
            final int rightKind = rightTable != null ? NativeSweepJoins.SIDE_TABLE
                    : isStreamingFallback ? NativeSweepJoins.SIDE_STREAM : NativeSweepJoins.SIDE_STORE;
            final long tablePtr = leftTable != null && rightTable != null ? rightTable.getTable() : 0;
            final long leftStorePtr = leftKind == NativeSweepJoins.SIDE_STORE ? leftBuild.getStore() : 0;
            final long rightStorePtr = rightKind == NativeSweepJoins.SIDE_STORE ? rightBuild.getStore() : 0;
            final int leftTimeCol = leftTable != null ? leftTable.getMetadata().getTimestampIndex() : 0;
            final int rightTimeCol = rightTable != null ? rightTable.getMetadata().getTimestampIndex() : 0;
            final int rangeCount = isStreamingFallback ? 1 : ranges.getCount();
            final int activeWidth = isStreamingFallback ? 1 : width;
            Unsafe.putLong(address + NativeSweepJoins.RANGES_TABLE_OFFSET, tablePtr);
            Unsafe.putLong(address + NativeSweepJoins.RANGES_LEFT_STORE_OFFSET, leftStorePtr);
            Unsafe.putLong(address + NativeSweepJoins.RANGES_RIGHT_STORE_OFFSET, rightStorePtr);
            Unsafe.putInt(address + NativeSweepJoins.RANGES_LEFT_KIND_OFFSET, leftKind);
            Unsafe.putInt(address + NativeSweepJoins.RANGES_RIGHT_KIND_OFFSET, rightKind);
            Unsafe.putInt(address + NativeSweepJoins.RANGES_LEFT_TIME_OFFSET, leftTimeCol);
            Unsafe.putInt(address + NativeSweepJoins.RANGES_RIGHT_TIME_OFFSET, rightTimeCol);
            Unsafe.putLong(address + NativeSweepJoins.RANGES_COUNT_OFFSET, rangeCount);
            Unsafe.putLong(address + NativeSweepJoins.RANGES_WIDTH_OFFSET, activeWidth);
            Unsafe.putLong(address + NativeSweepJoins.RANGES_IS_ORDERED_OFFSET, isOrdered && rangeCount > 1 ? 1 : 0);
        }
        if (join == 0) {
            join = driver.createJoin(address, ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker));
            if (memory != null) {
                memory.add(this);
                isJoinKept = true;
            }
        } else {
            isJoinDirty = true;
            NativeSweepJoins.resetSplice(join, address);
            isJoinDirty = false;
        }
    }

    private void planRanges(int driverCount) {
        plannedDriverCount = driverCount;
        width = planWidth(driverCount, isOrdered);
        rangeRows = driverCount > 1 || isFixed ? rangeRows(pageFrameMaxRows, tracker) : 0;
        if (rangeRows == 0) {
            // the one range has every row
            rangeRows = Math.max(1, Math.max(leftRows, rightRows));
        }
        ranges.of(rangeRows);
    }

    private static long maxRangeRows(int width, long rowBytes, boolean isOrdered, boolean isFixed) {
        if (!isOrdered || isFixed) {
            return MAX_RANGE_ROWS;
        }
        final long orderedCap = Math.max(MIN_LIMITED_RANGE_ROWS, MAX_ORDERED_BYTES / (2L * width * Math.max(1, rowBytes)));
        return Math.min(MAX_RANGE_ROWS, orderedCap);
    }

    private static long rangeCeiling(long rowCount, int maxRows, long maxRangeRows) {
        return Math.min(maxRangeRows, Math.max(maxRows, Numbers.ceilDiv(rowCount, RANGES)));
    }

    static int planWidth(int driverCount, boolean isOrdered) {
        if (isOrdered) {
            return driverCount <= 8
                    ? RANGES_PER_DRIVER * driverCount
                    : Math.min(Math.max(driverCount, 16), MAX_ORDERED_WIDTH);
        }
        return Math.min(RANGES_PER_DRIVER * driverCount, MAX_UNORDERED_WIDTH);
    }

    static long planRangeRows(
            long rowCount,
            int maxRows,
            int width,
            long rowBytes,
            long parquetRowGroupRows,
            long maxParquetFrameRows,
            boolean isOrdered,
            boolean isFixed,
            boolean hasLimit,
            long limitBytes,
            boolean hasCopiedTexts
    ) {
        final long maxRangeRows = maxRangeRows(width, rowBytes, isOrdered, isFixed);
        final long floor = Math.min(maxRangeRows, Math.min(MIN_RANGE_ROWS, maxRows));
        final long ceiling = rangeCeiling(rowCount, maxRows, maxRangeRows);
        long rows = Math.clamp(rowCount / RANGES, floor, Math.max(floor, ceiling));
        if (parquetRowGroupRows > rows && parquetRowGroupRows <= ceiling) {
            rows = parquetRowGroupRows;
        }
        if (!hasLimit) {
            return rows;
        }
        if (hasCopiedTexts) {
            return 0;
        }
        // of both generations: the rows of the ranges that wait and those of the ones that drivers read
        final long limitedRows = limitBytes / LIMIT_PART / width / (2L * Math.max(1, rowBytes));
        if (maxParquetFrameRows > 0 && limitedRows < maxParquetFrameRows) {
            return 0;
        }
        return limitedRows >= rows ? rows : limitedRows >= MIN_LIMITED_RANGE_ROWS ? limitedRows : 0;
    }

    private long rangeRows(int maxRows, @Nullable MemoryTracker tracker) {
        final long rowBytes = rowBytes(leftSide, leftKeyColumns) + rowBytes(rightSide, rightKeyColumns);
        final long ceiling = rangeCeiling(rowCount, maxRows, maxRangeRows(width, rowBytes, isOrdered, isFixed));
        final long leftPq = leftTable != null ? leftTable.parquetRowGroupRows(ceiling) : 0;
        final long rightPq = rightTable != null ? rightTable.parquetRowGroupRows(ceiling) : 0;
        final long parquetRows = Math.max(leftPq, rightPq);
        final boolean hasLimit = tracker != null && tracker.hasLimit();
        final long maxParquetRows = hasLimit
                ? Math.max(
                leftTable != null ? leftTable.parquetRowGroupRows(Long.MAX_VALUE) : 0,
                rightTable != null ? rightTable.parquetRowGroupRows(Long.MAX_VALUE) : 0
        )
                : 0;
        final boolean leftHasStages = firstLeftPipeline != null && !firstLeftPipeline.hasNoStages();
        final boolean rightHasStages = firstRightPipeline != null && !firstRightPipeline.hasNoStages();
        final boolean copies = hasLimit && (
                copiesTexts(leftSide, leftKeyColumns, leftTable, leftHasStages)
                        || copiesTexts(rightSide, rightKeyColumns, rightTable, rightHasStages)
                        || (leftBuild != null && leftBuild.hasCopiedStoreTexts())
                        || (rightBuild != null && rightBuild.hasCopiedStoreTexts())
        );
        return planRangeRows(
                rowCount,
                maxRows,
                width,
                rowBytes,
                parquetRows,
                maxParquetRows,
                isOrdered,
                isFixed,
                hasLimit,
                hasLimit ? tracker.getLimit() : 0,
                copies
        );
    }

    /**
     * Collects a non-table timestamp-ordered side into a native {@code SpliceStore} during {@link #prepare}, or
     * exposes a zero-materialization single-driver streaming {@link BatchPipeline} during open-time fallback.
     */
    static final class SpliceBuild implements PipelineSink, SymbolTableSource, QuietCloseable {
        private final DriverBatches buildBatches;
        private final long descAddress;
        private final int descSize;
        private final boolean hasCopiedTexts;
        private final RecordMetadata metadata;
        final TimeRanges.StoreSide rangeSide;
        private final @Nullable KeptRecords records;
        private final AsyncQueryErrorState rowFailure = new AsyncQueryErrorState();
        private final @Nullable DriverSegment segment;
        private final long storeBytesPerRow;
        private final StoreState storeState;
        private final BatchPipeline streamPipeline;
        private final @Nullable SingleDriverStream streamSource;
        private final @Nullable SegmentRows upstreamRows;
        private int activeBuildDrivers;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean hasRowFailure;
        private boolean isFinalized;
        private boolean isSegmentOpen;
        private boolean isStreamOpen;
        private boolean isUpstreamOpen;

        private SpliceBuild(
                @Nullable DriverSegment segment,
                @Nullable SegmentRows upstreamRows,
                BatchPipeline streamPipeline,
                @Nullable SingleDriverStream streamSource,
                RecordMetadata metadata,
                SweepSide sweep,
                IntList keyColumns,
                @Nullable ExecutionMemory memory
        ) {
            this.segment = segment;
            this.upstreamRows = upstreamRows;
            this.streamPipeline = streamPipeline;
            this.streamSource = streamSource;
            this.metadata = metadata;
            this.rangeSide = new TimeRanges.StoreSide(ColumnType.isTimestampNano(metadata.getColumnType(sweep.timeColumn())));
            this.records = KeptRecords.of(metadata);
            final int driverCount = segment != null ? segment.getDriverCount() : 1;
            DriverBatches batches = null;
            long desc = 0;
            int descBytes = 0;
            // Deduplicated retained columns = outputColumns U keyColumns U {timeColumn}.
            final IntList retained = new IntList(sweep.outputColumns().size() + keyColumns.size() + 1);
            addUnique(retained, sweep.outputColumns());
            addUnique(retained, keyColumns);
            if (!retained.contains(sweep.timeColumn())) {
                retained.add(sweep.timeColumn());
            }
            long perRow = KEPT_ROW_BYTES;
            boolean copiedTexts = false;
            for (int i = 0, n = retained.size(); i < n; i++) {
                final int type = metadata.getColumnType(retained.getQuick(i));
                perRow += ColumnType.isVarSize(type) ? (VIEW_BYTES + STORE_VAR_BYTES) : ColumnType.sizeOf(type);
                // VARCHAR stays zero-copy via lasting=1 in RangeDriver::push_from_store; STRING/BINARY/ARRAY copy.
                if (ColumnType.isVarSize(type) && !ColumnType.isVarchar(type)) {
                    copiedTexts = true;
                }
            }
            this.storeBytesPerRow = perRow;
            this.hasCopiedTexts = copiedTexts;
            try {
                batches = new DriverBatches(metadata, driverCount, memory);
                descBytes = NativeSweepJoins.STORE_SIZE + retained.size() * NativeColumns.COLUMN_SIZE;
                desc = Unsafe.malloc(descBytes, MemoryTag.NATIVE_DEFAULT);
                final long colsAddress = desc + NativeSweepJoins.STORE_SIZE;
                NativeColumns.putValueColumns(colsAddress, metadata, retained);
                Unsafe.putLong(desc + NativeSweepJoins.STORE_COLUMNS_OFFSET, colsAddress);
                Unsafe.putLong(desc + NativeSweepJoins.STORE_COLUMN_COUNT_OFFSET, retained.size());
                NativeColumns.putValueColumn(desc + NativeSweepJoins.STORE_TIME_OFFSET, metadata, sweep.timeColumn());
                Unsafe.putInt(desc + NativeSweepJoins.STORE_BATCH_COLUMNS_OFFSET, metadata.getColumnCount());
            } catch (Throwable th) {
                if (desc != 0) {
                    Unsafe.free(desc, descBytes, MemoryTag.NATIVE_DEFAULT);
                }
                Misc.free(batches, th);
                throw th;
            }
            this.buildBatches = batches;
            this.descSize = descBytes;
            this.descAddress = desc;
            this.storeState = new StoreState(desc, driverCount, memory);
        }

        private static void addUnique(IntList dst, IntList src) {
            for (int i = 0, n = src.size(); i < n; i++) {
                final int col = src.getQuick(i);
                if (!dst.contains(col)) {
                    dst.add(col);
                }
            }
        }

        static SpliceBuild ofParallel(
                DriverSegment segment,
                RecordMetadata metadata,
                SweepSide sweep,
                IntList keyColumns,
                @Nullable ExecutionMemory memory
        ) {
            final SegmentRows rows = segment.getRows();
            final SingleDriverStream source = new SingleDriverStream(rows, segment.getDriver(0).getPipeline());
            final BatchPipeline pipeline = new BatchPipeline(source, new ObjList<>(0));
            return new SpliceBuild(segment, rows, pipeline, source, metadata, sweep, keyColumns, memory);
        }

        static SpliceBuild ofSerial(
                BatchPipeline pipeline,
                RecordMetadata metadata,
                SweepSide sweep,
                IntList keyColumns,
                @Nullable ExecutionMemory memory
        ) {
            return new SpliceBuild(null, null, pipeline, null, metadata, sweep, keyColumns, memory);
        }

        @Override
        public boolean canEndInput() {
            // Lets MorselScheduler finish earlier morsels before surfacing a failing morsel's row error so
            // SpliceStore retains every row strictly before the failure for exact cross-side error precedence.
            return true;
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            storeState.destroy();
            failure = Misc.freeBestEffort(failure, streamPipeline);
            failure = Misc.freeBestEffort(failure, segment);
            failure = Misc.freeBestEffort(failure, buildBatches);
            Unsafe.free(descAddress, descSize, MemoryTag.NATIVE_DEFAULT);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return segment != null && isSegmentOpen ? segment.getSymbolTable(columnIndex) : streamPipeline.getSymbolTable(columnIndex);
        }

        @Override
        public boolean needsMorsel(int ordinal) {
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return segment != null && isSegmentOpen ? segment.newSymbolTable(columnIndex) : streamPipeline.newSymbolTable(columnIndex);
        }

        @Override
        public void push(int driver, int ordinal, BatchView batch) {
            if (batch.getRowError() != null) {
                batch.getRowError().throwError();
            }
            final int rowCount = batch.getRowCount();
            if (rowCount == 0) {
                return;
            }
            final NativeBatch nativeBatch = buildBatches.get(driver);
            final long handle = storeState.driverHandles[driver];
            final long store = storeState.store;
            if (records == null) {
                final long columns = nativeBatch.describeKept(batch, false, null);
                NativeSweepJoins.pushSpliceStore(handle, store, ordinal, columns, nativeBatch.getColumnCount(), rowCount);
                return;
            }
            synchronized (records) {
                final long columns = nativeBatch.describeKept(batch, false, records);
                NativeSweepJoins.pushSpliceStore(handle, store, ordinal, columns, nativeBatch.getColumnCount(), rowCount);
            }
        }

        void beginOpenUpstream(BatchOpen open) throws SqlException {
            isFinalized = false;
            hasRowFailure = false;
            rowFailure.clear();
            isSegmentOpen = false;
            isStreamOpen = false;
            activeBuildDrivers = 0;
            circuitBreaker = open.getExecutionContext().getCircuitBreaker();
            isUpstreamOpen = true;
            if (upstreamRows != null) {
                upstreamRows.beginOpen(open);
            } else {
                streamPipeline.beginOpen(open);
            }
        }

        /**
         * Resumable across {@code QueryPendingException}: collects all upstream rows into {@code SpliceStore} and
         * finalizes chunk ordering and widest {@code SYMBOL} dictionaries. Defers genuine row errors until the
         * sweep reaches the failing timestamp position so cross-side timestamp error precedence matches streaming.
         */
        void collectAndFinalize(SqlExecutionContext ctx) {
            if (isFinalized) {
                return;
            }
            final PlanAnalysis planAnalysis = PlanAnalysis.of(ctx);
            final int caller = planAnalysis != null ? planAnalysis.enter(this) : 0;
            try {
                if (!storeState.isOpen) {
                    final MemoryTracker memTracker = ctx.getMemoryTracker();
                    activeBuildDrivers = segment != null ? segment.getActiveDriverCount() : 1;
                    storeState.open(ctx, activeBuildDrivers);
                    if (records != null) {
                        records.open(memTracker);
                    }
                    buildBatches.open(memTracker, activeBuildDrivers);
                    if (segment != null) {
                        segment.deliverLocally(this);
                    }
                }
                long failedMorsel = -1;
                try {
                    if (segment != null) {
                        final BatchView unexpected = segment.next();
                        assert unexpected == null : "a splice build kept its rows and emitted a batch";
                    } else {
                        BatchView batch;
                        while ((batch = streamPipeline.next()) != null) {
                            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            push(0, 0, batch);
                        }
                    }
                } catch (QueryPendingException pending) {
                    throw pending;
                } catch (RuntimeException e) {
                    if (!BatchOperator.isRowError(e) || DriverSegment.isDefect(e)
                            || (segment != null && !segment.isDeliveryQuiescent())) {
                        throw e;
                    }
                    rowFailure.clear();
                    rowFailure.setError(e);
                    hasRowFailure = true;
                    // When segment is null (ofSerial) or ran sequentially without scheduler failure (isAlone /
                    // single-frame), every already-pushed chunk came strictly before the failure; retain all of them.
                    final int segmentFailed = segment != null ? segment.getFailedMorsel() : -1;
                    failedMorsel = segmentFailed >= 0 ? segmentFailed : Long.MAX_VALUE;
                }
                final long store = storeState.store;
                for (int i = 0; i < activeBuildDrivers; i++) {
                    NativeSweepJoins.finishSpliceStore(storeState.driverHandles[i], store);
                }
                final int colCount = metadata.getColumnCount();
                final long dictionariesAddress = buildBatches.describeDictionaries(colCount);
                NativeSweepJoins.finalizeSpliceStore(store, dictionariesAddress, colCount, failedMorsel);
                rangeSide.open(store);
                isFinalized = true;
                if (planAnalysis != null) {
                    planAnalysis.addRows(this, getRowCount());
                }
            } finally {
                if (planAnalysis != null) {
                    planAnalysis.leave(caller);
                }
            }
        }

        int getBusyDriverCount() {
            return segment != null && isSegmentOpen ? segment.getBusyDriverCount() : 0;
        }

        @Nullable KeptRecords getRecords() {
            return records;
        }

        long getRowCount() {
            return storeState.store != 0 && isFinalized ? NativeSweepJoins.spliceStoreRows(storeState.store) : 0;
        }

        @Nullable AsyncQueryErrorState getRowFailure() {
            return hasRowFailure ? rowFailure : null;
        }

        long getStore() {
            return storeState.store;
        }

        BatchPipeline getStreamPipeline() {
            return streamPipeline;
        }

        void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            if (segment != null) {
                segment.collectUnbuiltProducedFilters(out);
            } else {
                streamPipeline.collectUnbuiltProducedFilters(out);
            }
        }

        boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return segment != null
                    ? segment.hasUnreadyRuntimeFilter(candidates)
                    : streamPipeline.hasUnreadyRuntimeFilter(candidates);
        }

        boolean hasCopiedStoreTexts() {
            return hasCopiedTexts;
        }

        boolean isFinalized() {
            return isFinalized;
        }

        boolean isParallel() {
            return segment != null;
        }

        boolean isSelfContained() {
            return segment != null && segment.isSelfContained();
        }

        void openForStored(BatchOpen open) throws SqlException {
            if (segment != null) {
                isSegmentOpen = true;
                segment.beginOpenWithOpenRows(open);
            }
        }

        void openForStream(BatchOpen open) throws SqlException {
            if (segment != null) {
                isStreamOpen = true;
                streamPipeline.beginOpen(open);
            }
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            // Quiesce build workers and release upstream segments BEFORE releasing/destroying native store state
            // so no active build driver can push into freed native handles.
            if (isSegmentOpen && segment != null) {
                isSegmentOpen = false;
                isUpstreamOpen = false;
                failure = segment.release(failure);
            } else if (isStreamOpen) {
                isStreamOpen = false;
                isUpstreamOpen = false;
                failure = streamPipeline.release(failure);
                if (upstreamRows != null) {
                    failure = upstreamRows.release(upstreamRows.releasePreparations(failure));
                }
            } else if (isUpstreamOpen) {
                isUpstreamOpen = false;
                if (upstreamRows != null) {
                    failure = upstreamRows.release(upstreamRows.releasePreparations(failure));
                } else {
                    failure = streamPipeline.release(failure);
                }
            }
            final boolean isClean = isFinalized && failure == null;
            isFinalized = false;
            hasRowFailure = false;
            rowFailure.clear();
            rangeSide.release();
            failure = storeState.release(isClean, failure);
            failure = buildBatches.release(failure);
            activeBuildDrivers = 0;
            if (records != null) {
                failure = records.release(failure);
            }
            return failure;
        }

        long rowBound() {
            if (upstreamRows != null) {
                final long reported = upstreamRows.reportedSize();
                return reported >= 0 ? reported : upstreamRows.rowBound();
            }
            final long reported = streamPipeline.reportedSize();
            return reported >= 0 ? reported : streamPipeline.rowBound();
        }

        void setBudgetOwner(Object budgetOwner) {
            if (streamSource != null) {
                streamSource.setBudgetOwner(budgetOwner);
            }
        }

        void stop() {
            if (isSegmentOpen && segment != null) {
                segment.stop();
            } else if (isStreamOpen || (segment == null && isUpstreamOpen)) {
                streamPipeline.stop();
            } else if (upstreamRows != null && isUpstreamOpen) {
                upstreamRows.stop();
            }
        }

        long storeRowBytes() {
            return storeBytesPerRow;
        }

        /**
         * Manages a native {@code SpliceStore} and its matching {@code SpliceStoreDriver} handles as one atomic
         * {@link ExecutionMemory.Kept} unit so drivers never outlive their owning store across reuses or evictions.
         */
        private static final class StoreState implements ExecutionMemory.Kept {
            private final long descAddress;
            private final long[] driverHandles;
            private final @Nullable ExecutionMemory memory;
            private boolean isOpen;
            private long store;

            private StoreState(long descAddress, int maxDrivers, @Nullable ExecutionMemory memory) {
                this.descAddress = descAddress;
                this.driverHandles = new long[maxDrivers];
                this.memory = memory;
            }

            @Override
            public void destroy() {
                isOpen = false;
                for (int i = 0; i < driverHandles.length; i++) {
                    if (driverHandles[i] != 0) {
                        NativeSweepJoins.destroySpliceStoreDriver(driverHandles[i]);
                        driverHandles[i] = 0;
                    }
                }
                if (store != 0) {
                    NativeSweepJoins.destroySpliceStore(store);
                    store = 0;
                    if (memory != null) {
                        memory.remove(this);
                    }
                }
            }

            @Override
            public int getMemoryTag() {
                return MemoryTag.NATIVE_JOIN_MAP;
            }

            @Override
            public void renew() {
                assert memory != null;
                final long excess = memory.getExcessBytes();
                for (long handle : driverHandles) {
                    if (handle != 0) {
                        NativeSweepJoins.renewSpliceStoreDriver(handle, excess);
                    }
                }
                if (store != 0) {
                    NativeSweepJoins.renewSpliceStore(store, excess);
                }
            }

            void open(SqlExecutionContext ctx, int activeDrivers) {
                final long allocator = ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, ctx.getMemoryTracker());
                if (store == 0) {
                    store = NativeSweepJoins.createSpliceStore(descAddress, allocator);
                    if (memory != null) {
                        memory.add(this);
                    }
                }
                for (int i = 0; i < activeDrivers; i++) {
                    if (driverHandles[i] == 0) {
                        driverHandles[i] = NativeSweepJoins.createSpliceStoreDriver(store, allocator);
                    }
                }
                isOpen = true;
            }

            @Nullable Throwable release(boolean isReusable, @Nullable Throwable failure) {
                isOpen = false;
                if (store == 0) {
                    return failure;
                }
                if (memory == null || !isReusable) {
                    destroy();
                    return failure;
                }
                try {
                    for (long handle : driverHandles) {
                        if (handle != 0) {
                            NativeSweepJoins.renewSpliceStoreDriver(handle, 0);
                        }
                    }
                    NativeSweepJoins.renewSpliceStore(store, 0);
                } catch (Throwable th) {
                    destroy();
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                return failure;
            }
        }
    }

    /**
     * Zero-materialization single-driver streaming adapter over an already-open {@link SegmentRows} and its driver-0
     * {@link DriverPipeline}, used only when {@link SpliceInput} falls back to 1-range streaming at open time.
     */
    private static final class SingleDriverStream implements BatchSource {
        private final BatchOpen.Step finishOpenStep = this::finishOpen;
        private final SegmentPreparation.Host ownerHost = new SegmentPreparation.Host() {
            @Override
            public boolean canPrepareAhead() {
                return false;
            }

            @Override
            public int getActiveDriverCount() {
                return 1;
            }

            @Override
            public @Nullable MorselScan getDriverScan() {
                return rows.getInput().getScan();
            }

            @Override
            public void useOneDriver() {
            }

            @Override
            public void useOwner() {
            }
        };
        private final DriverPipeline pipeline;
        private final SegmentRows rows;
        private @Nullable QueryBudget budget;
        private Object budgetOwner = this;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int currentOrdinal;
        private boolean isMorselClaimed;
        private boolean isMorselOpened;
        private boolean isPhasePrepared;
        private boolean isPipelineOpen;
        private boolean isStopped;
        private int maxRows;
        private int nextOrdinal;
        private QueryBudget.Handle pages = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, this);
        private int phase;
        private @Nullable MemoryTracker tracker;

        private SingleDriverStream(SegmentRows rows, DriverPipeline pipeline) {
            this.rows = rows;
            this.pipeline = pipeline;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            final SqlExecutionContext ctx = open.getExecutionContext();
            circuitBreaker = ctx.getCircuitBreaker();
            tracker = ctx.getMemoryTracker();
            if (tracker != null && tracker.hasLimit()) {
                budget = tracker.getBudget();
                budget.register(pages);
            } else {
                budget = null;
            }
            phase = 0;
            nextOrdinal = 0;
            currentOrdinal = 0;
            isPhasePrepared = false;
            isMorselClaimed = false;
            isMorselOpened = false;
            isStopped = false;
            rows.setDriverCount(1);
            maxRows = rows.sizeMorsels(ctx.getCairoEngine().getBatchTestHooks().getMorselRows(), 1);
            pipeline.serveNormalBatches();
            isPipelineOpen = true;
            pipeline.beginOpen(open);
            open.then(finishOpenStep);
        }

        @Override
        public long calculateSize() {
            return -1;
        }

        @Override
        public void close() {
            // `DriverSegment` owns `rows` and `pipeline`.
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return pipeline.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return pipeline.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            final DriverSource source = pipeline.getSource();
            while (!isStopped && phase < rows.getPhaseCount()) {
                circuitBreaker.statefulThrowExceptionIfTripped();
                if (!isPhasePrepared) {
                    if (rows.needsPreparation(phase)) {
                        final int nextPhase = rows.prepare(phase, ownerHost);
                        if (nextPhase != phase) {
                            phase = nextPhase;
                            continue;
                        }
                    }
                    isPhasePrepared = true;
                }
                if (!isMorselClaimed) {
                    if (!pipeline.claim(phase, maxRows)) {
                        final int nextPhase = rows.nextPhase(phase);
                        if (nextPhase != phase) {
                            phase = nextPhase;
                            isPhasePrepared = false;
                        }
                        continue;
                    }
                    isMorselClaimed = true;
                    currentOrdinal = nextOrdinal++;
                }
                if (!isMorselOpened) {
                    pipeline.openMorsel(currentOrdinal);
                    isMorselOpened = true;
                }
                final BatchView batch;
                try {
                    admitWindow(source);
                    batch = pipeline.next(Long.MAX_VALUE, Long.MAX_VALUE);
                } catch (QueryPendingException e) {
                    if (budget != null && e != QueryPendingException.FOR_READ
                            && (e != QueryPendingException.FOR_OTHERS || budget.hasCapacityWaiters())) {
                        CairoException.rethrowCleanupFailure(letGoOfPages(source, null));
                    }
                    throw e;
                } catch (Throwable th) {
                    letGoOfPages(source, th);
                    throw th;
                }
                if (batch != null) {
                    if (batch.getRowError() != null) {
                        final Throwable cleanup = letGoOfPages(source, null);
                        try {
                            batch.getRowError().throwError();
                        } catch (Throwable th) {
                            if (cleanup != null) {
                                Misc.foldCleanupFailure(th, cleanup);
                            }
                            throw th;
                        }
                    }
                    if (batch.getRowCount() > 0) {
                        if (pages.getBytes() > 0 && budget != null
                                && (budget.hasDecodePageWaiters() || budget.hasOtherDecodeDrivers(budgetOwner))) {
                            CairoException.rethrowCleanupFailure(letGoOfPages(source, null));
                        }
                        return batch;
                    }
                    continue;
                }
                if (source.isHeld()) {
                    source.finishFrame();
                }
                source.forgetPages();
                releasePages();
                isMorselOpened = false;
                isMorselClaimed = false;
                CairoException.rethrowCleanupFailure(pipeline.leaveMorsel(null));
            }
            source.releaseSpareMemory();
            return null;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            tracker = null;
            final DriverSource source = pipeline.getSource();
            if (isMorselOpened) {
                isMorselOpened = false;
                try {
                    if (source.isHeld()) {
                        source.finishFrame();
                    }
                    source.forgetPages();
                    source.releaseSpareMemory();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                failure = pipeline.leaveMorsel(failure);
            } else {
                try {
                    source.forgetPages();
                    source.releaseSpareMemory();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            if (budget != null) {
                final QueryBudget released = budget;
                budget = null;
                try {
                    final long remaining = pages.getBytes();
                    if (remaining > 0 && released.releaseDecodePages(pages, remaining)) {
                        released.wakeCapacityWaiters();
                    }
                    released.unregister(pages);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            isMorselClaimed = false;
            if (isPipelineOpen) {
                isPipelineOpen = false;
                failure = pipeline.release(failure);
            }
            return failure;
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            rows.collectUnbuiltProducedFilters(out);
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return rows.hasUnreadyRuntimeFilter(candidates);
        }

        @Override
        public long reportedSize() {
            return -1;
        }

        @Override
        public boolean retainsNativePages() {
            // Conservative: upstream local-sink morsels may reuse direct-local buffers across batches.
            return false;
        }

        @Override
        public void stop() {
            isStopped = true;
            Throwable failure = letGoOfPages(pipeline.getSource(), null);
            try {
                rows.stop();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        void setBudgetOwner(Object budgetOwner) {
            assert budget == null : "budget owner must be set before beginOpen";
            this.budgetOwner = budgetOwner;
            this.pages = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, budgetOwner);
        }

        private void admitWindow(DriverSource source) {
            if (budget == null) {
                return;
            }
            final int pendingRows = source.pendingWindowRows();
            if (pendingRows == 0) {
                return;
            }
            final long wanted = source.pendingPageBytes(pendingRows);
            final long held = pages.getBytes();
            if (wanted > held) {
                final boolean isAdmitted = budget.reserveDecodePages(pages, wanted, true, true, true, null);
                assert isAdmitted : "single-driver stream always reserves its decode pages";
            } else if (wanted < held && budget.releaseDecodePages(pages, held - wanted)) {
                budget.wakeCapacityWaiters();
            }
        }

        private void finishOpen(BatchOpen ignored) {
            // Two streaming sides run concurrently alongside SpliceDriver's KeptRows and output batches under the
            // same query MemoryTracker, so each side takes one-sixteenth of the query limit for decoded windows.
            final long rawWindow = SegmentDelivery.Headless.decodeWindowBytes(tracker, 4);
            final long decodeWindow = tracker != null && tracker.getEffectiveLimit() > 0
                    ? Math.max(1, rawWindow)
                    : rawWindow;
            pipeline.getSource().setWindowByteLimit(decodeWindow);
            final long batchLimit = tracker != null && tracker.hasLimit()
                    ? Math.max(1, tracker.getBudget().getBatchShare() / 4)
                    : 0;
            pipeline.setBatchByteLimit(batchLimit);
        }

        private @Nullable Throwable letGoOfPages(DriverSource source, @Nullable Throwable failure) {
            try {
                source.forgetPages();
                source.freeWarmStorages();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                releasePages();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            return failure;
        }

        private void releasePages() {
            if (budget != null && budget.releaseDecodePages(pages, pages.getBytes())) {
                budget.wakeCapacityWaiters();
            }
        }
    }

    /**
     * The source of one driver of the segment, which runs the task that it claimed last.
     */
    static final class Reader implements DriverSource {
        private final SpliceDriver driver;
        private final @Nullable TableRows left;
        private final BatchOpen.Step openSymbolsStep = this::openSymbols;
        // the memory of the batches, which the batches the driver publishes hold
        private final BufferPool pool;
        private final @Nullable TableRows right;
        private SpliceInput input;
        // whether the task reads the rows of a range
        private boolean isReading;
        private int task;

        Reader(SpliceDriver driver, @Nullable TableRows left, @Nullable TableRows right, BufferPool pool) {
            this.driver = driver;
            this.left = left;
            this.right = right;
            this.pool = pool;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            isReading = false;
            pool.open(open.getExecutionContext());
            driver.beginOpenForInput(open, left != null, right != null);
            open.then(openSymbolsStep);
        }

        private void openSymbols(BatchOpen ignored) {
            final SymbolTableSource leftSyms = left != null ? left.getPipeline() : input.leftBuild;
            final SymbolTableSource rightSyms = right != null ? right.getPipeline() : input.rightBuild;
            final KeptRecords leftRecs = !input.isStreamingFallback && input.leftBuild != null ? input.leftBuild.getRecords() : null;
            final KeptRecords rightRecs = !input.isStreamingFallback && input.rightBuild != null ? input.rightBuild.getRecords() : null;
            driver.openSymbols(leftSyms, leftRecs, rightSyms, rightRecs);
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            return input.claim(this);
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(null, driver)));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return driver.getSymbolTable(columnIndex);
        }

        @Override
        public boolean looksUpFrames() {
            return left != null || right != null;
        }

        @Override
        public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
            if (left != null) {
                left.getPipeline().resetStages();
                failure = left.releaseCopied(failure);
            }
            if (right != null) {
                right.getPipeline().resetStages();
                failure = right.releaseCopied(failure);
            }
            return failure;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return driver.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            if (!isReading || (left == null && right == null)) {
                return driver.next();
            }
            if (left != null) {
                left.enterStep(NativeSweepJoins.spliceSlices(driver.getAddress(), input.join, false));
            }
            try {
                if (right != null) {
                    right.enterStep(NativeSweepJoins.spliceSlices(driver.getAddress(), input.join, true));
                }
                try {
                    return driver.next();
                } finally {
                    if (right != null) {
                        right.exitStep();
                    }
                }
            } finally {
                if (left != null) {
                    left.exitStep();
                }
            }
        }

        @Override
        public void openMorsel(int ordinal) {
            final boolean isLeftStore = !input.isStreamingFallback && input.leftBuild != null;
            final boolean isRightStore = !input.isStreamingFallback && input.rightBuild != null;
            final AsyncQueryErrorState leftErr = isLeftStore ? input.leftBuild.getRowFailure() : null;
            final AsyncQueryErrorState rightErr = isRightStore ? input.rightBuild.getRowFailure() : null;
            final int range = driver.begin(input.join, task, input.failure, isLeftStore, isRightStore, leftErr, rightErr);
            isReading = range >= 0;
            if (isReading && !(input.isStreamingFallback && left == null && right == null)) {
                final long leftFrom = input.isStreamingFallback ? Long.MIN_VALUE : input.ranges.getFrom(false, range);
                final long leftTo = input.isStreamingFallback ? Long.MAX_VALUE : input.ranges.getTo(false, range);
                final long rightFrom = input.isStreamingFallback ? Long.MIN_VALUE : input.ranges.getFrom(true, range);
                final long rightTo = input.isStreamingFallback ? Long.MAX_VALUE : input.ranges.getTo(true, range);
                NativeSweepJoins.beginSpliceRows(driver.getAddress(), input.join, leftFrom, leftTo, rightFrom, rightTo, range == 0);
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return pool.release(driver.release(failure));
        }

        @Override
        public void setBatchByteLimit(long bytes) {
            if (left != null) {
                left.getPipeline().setBatchByteLimit(bytes);
            }
            if (right != null) {
                right.getPipeline().setBatchByteLimit(bytes);
            }
            driver.setBatchByteLimit(bytes);
        }
    }

    /**
     * The error of a row that a side computes, in the first range that has one, tracked independently per side so a
     * later-timestamp failure on one side never overwrites an earlier-timestamp failure on the other.
     */
    static final class SideFailure {
        private final AsyncQueryErrorState leftError = new AsyncQueryErrorState();
        private final AsyncQueryErrorState rightError = new AsyncQueryErrorState();
        private int leftRange;
        private int rightRange;

        synchronized void clear() {
            leftError.clear();
            rightError.clear();
            leftRange = Integer.MAX_VALUE;
            rightRange = Integer.MAX_VALUE;
        }

        synchronized boolean hasError(boolean isRight) {
            return isRight ? rightError.hasError() : leftError.hasError();
        }

        /**
         * Whether no one needs a row of range {@code range} on {@code isRight}, as an earlier range on that side already failed.
         */
        synchronized boolean isBefore(boolean isRight, int range) {
            return (isRight ? rightRange : leftRange) < range;
        }

        synchronized void set(boolean isRight, int range, RuntimeException failure) {
            if (isRight) {
                if (range < rightRange) {
                    rightRange = range;
                    rightError.clear();
                    rightError.setError(failure);
                }
            } else if (range < leftRange) {
                leftRange = range;
                leftError.clear();
                leftError.setError(failure);
            }
        }

        synchronized void throwError(boolean isRight) {
            if (isRight) {
                rightError.throwError();
            } else {
                leftError.throwError();
            }
        }
    }
}
