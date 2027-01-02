/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSlices;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.nullSlaveTimestamp;

/**
 * Parallel time-range-partitioned keyed {@code ASOF} and {@code LT JOIN} with an anti-seesaw sparse-left guard.
 * <p>
 * At open/prepare time, inspects actual left row count, left minimum timestamp, right rows before {@code leftMinTs},
 * active worker count, and {@link MemoryTracker} budget:
 * <ul>
 *     <li><b>Sparse / small / 1-driver / tight-memory (Table right):</b> routes directly to {@code TableAsofDriver}
 *     (binary-search {@code TableSearch}) with zero full-table right sweep and zero worker wakeups on small inputs.</li>
 *     <li><b>Sparse / small / 1-driver / tight-memory (Build right):</b> bypasses {@code SpliceStore} materialization
 *     and streams 1-driver {@code NativeSweep} on the owner thread.</li>
 *     <li><b>Dense multi-driver (Table or Build right):</b> partitions into contiguous time ranges swept once per right
 *     row in Phase 0, separated by a single non-blocking phase barrier, then resolves open keys lock-free in Phase 1.
 *     When left is dense but concentrated at the tail ({@code rightRowsBeforeLeftMin} large), Range 0 starts directly
 *     at {@code leftMinTs} ({@code hasPrefix = true}) and resolves unseen keys via a deduplicated backward scan.</li>
 * </ul>
 */
final class AsofRangeInput implements ExecutionMemory.Kept, SegmentInput {
    private static final int FIRST_LIMITED_BATCH_ROWS = 32;
    private static final int FOLD_TASK_BASE = 1 << 20;
    private static final int LIMIT_PART = 4;
    private static final int MAX_CARRY_PARTS = 64;
    // Soft cap on buffered ordered Phase 0 left bytes per round across workers (unlimited mode).
    private static final long MAX_ORDERED_ROUND_BYTES = 128L << 20;
    private static final int MAX_ROUND_WIDTH = 32;
    // Ordered single-SYMBOL joins with <= 10K static symbols run 1.5-1.7x faster in TableSearch.
    private static final int MAX_SEARCH_SYMBOL_COUNT = 10_000;
    private static final int MAX_TOTAL_RANGES = 256;
    private static final long MIN_MEMORY_LIMIT_FOR_RANGES = 32L << 20;
    private static final long MIN_PREFIX_SKIP_ROWS = 65_536L;
    private static final long MIN_RANGE_LEFT_ROWS = 4_096L;
    private static final long MIN_TEST_RANGE_LEFT_ROWS = 64L;
    private static final int MODE_EMPTY = 0;
    private static final int MODE_RANGES = 3;
    private static final int MODE_STREAM_SWEEP = 2;
    private static final int MODE_TABLE_SEARCH = 1;
    private static final int ROUND_ADVANCE = 2;
    private static final int ROUND_DONE = 3;
    private static final int ROUND_FOLD = 4;
    private static final int ROUND_PHASE0 = 0;
    private static final int ROUND_PHASE1 = 1;
    private static final long SPARSE_RATIO_THRESHOLD = 64L;
    private static final int TASK_NONE = 0;
    private static final int TASK_RANGE_FOLD = 5;
    private static final int TASK_RANGE_PHASE0 = 3;
    private static final int TASK_RANGE_PHASE1 = 4;
    private static final int TASK_STREAM_SWEEP = 2;
    private static final int TASK_TABLE_SEARCH = 1;

    private final AsofSide asof;
    private final BatchOpen.Step chooseBuildOpenStep = this::chooseBuildOpen;
    private final @Nullable Reader firstReader;
    private final boolean hasBuildRight;
    private final boolean isFixed;
    private final boolean isLeftNano;
    private final boolean isOrdered;
    private final boolean isRightNano;
    private final SharedOpen.Hold<SqlExecutionContext> leftHold;
    private final int leftRowBytes;
    private final SweepSide leftSide;
    private final FrameTable leftTable;
    private final IntList masterColumns;
    private final @Nullable ExecutionMemory memory;
    private final LongList rangeLeftFrom = new LongList();
    private final LongList rangeLeftTo = new LongList();
    private final LongList rangeRightFrom = new LongList();
    private final LongList rangeRightTo = new LongList();
    private final TimeRanges ranges;
    private final ObjList<Reader> readers;
    private final @Nullable SpliceInput.SpliceBuild rightBuild;
    private final @Nullable SharedOpen.Hold<SqlExecutionContext> rightHold;
    private final int rightRowBytes;
    private final SweepSide rightSide;
    private final @Nullable FrameTable rightTable;
    private final int slaveColumnCount;
    private final long tableSpec;

    private @Nullable PlanAnalysis analysis;
    private SqlExecutionContext context;
    private int foldPartCount;
    private boolean hasPrefix;
    private boolean isBuildStreamFallback;
    private boolean isEnded;
    private boolean isJoinDirty;
    private boolean isJoinKept;
    private boolean isWaitingForPhaseBarrier;
    private long leftRows;
    private int maxRoundWidth;
    private int mode;
    private int nextSlot;
    private int pageFrameMaxRows;
    private int plannedDriverCount;
    private long rangeJoin;
    private int rangeJoinMaxWidth;
    private long rightRows;
    private int roundBase;
    private int roundState;
    private int roundWidth;
    private int totalRanges;
    private @Nullable MemoryTracker tracker;

    AsofRangeInput(
            ObjList<Reader> readers,
            FrameTable leftTable,
            @Nullable FrameTable rightTable,
            @Nullable SpliceInput.SpliceBuild rightBuild,
            long tableSpec,
            SweepSide leftSide,
            SweepSide rightSide,
            AsofSide asof,
            IntList masterColumns,
            int slaveColumnCount,
            boolean isOrdered,
            boolean isFixed,
            @Nullable ExecutionMemory memory
    ) {
        assert (rightTable != null) ^ (rightBuild != null);
        this.readers = readers;
        this.firstReader = readers.size() > 0 ? readers.getQuick(0) : null;
        this.leftTable = leftTable;
        this.rightTable = rightTable;
        this.rightBuild = rightBuild;
        this.hasBuildRight = rightBuild != null;
        this.tableSpec = tableSpec;
        this.leftSide = leftSide;
        this.rightSide = rightSide;
        this.asof = asof;
        this.masterColumns = masterColumns;
        this.slaveColumnCount = slaveColumnCount;
        this.isOrdered = isOrdered || isFixed;
        this.isFixed = isFixed;
        this.memory = memory;
        this.isLeftNano = ColumnType.isTimestampNano(leftSide.metadata().getColumnType(leftSide.timeColumn()));
        this.isRightNano = ColumnType.isTimestampNano(rightSide.metadata().getColumnType(rightSide.timeColumn()));
        this.leftRowBytes = estimateRowBytes(leftSide);
        this.rightRowBytes = estimateRowBytes(rightSide);
        this.leftHold = leftTable.newHold();
        this.rightHold = rightTable != null ? rightTable.newHold() : null;
        if (rightBuild != null) {
            rightBuild.setBudgetOwner(this);
        }
        final TimeRanges.RangeSide leftRangeSide = new TimeRanges.FrameTableSide(leftTable);
        final TimeRanges.RangeSide rightRangeSide = rightTable != null
                ? new TimeRanges.FrameTableSide(rightTable)
                : rightBuild.rangeSide;
        this.ranges = new TimeRanges(leftRangeSide, rightRangeSide);
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.getQuick(i).input = this;
        }
    }

    /**
     * Exact Java equivalent of Rust {@code right_bound_of(Clocks, Nearest, left_border)}: converts a left-unit
     * timestamp border into the exact right-unit inclusive upper bound for ASOF ({@code !isLt}) or LT ({@code isLt}).
     */
    static long rightBoundOf(boolean isLeftNano, boolean isRightNano, boolean isLt, long leftTs) {
        if (leftTs == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (isLeftNano == isRightNano) {
            if (!isLt) {
                return leftTs;
            }
            return leftTs == Long.MIN_VALUE + 1L ? Long.MIN_VALUE : leftTs - 1L;
        }
        if (!isLeftNano) {
            // Left is microsecond, right is nanosecond.
            if (leftTs > Long.MAX_VALUE / 1_000L) {
                return Long.MAX_VALUE;
            }
            if (leftTs < Long.MIN_VALUE / 1_000L) {
                return Long.MIN_VALUE;
            }
            final long fine = leftTs * 1_000L;
            if (fine == Long.MIN_VALUE) {
                return Long.MIN_VALUE;
            }
            return isLt ? fine - 1L : fine;
        }
        // Left is nanosecond, right is microsecond.
        if (!isLt) {
            return Math.floorDiv(leftTs, 1_000L);
        }
        return Math.floorDiv(leftTs - 1L, 1_000L);
    }

    private static int estimateRowBytes(SweepSide side) {
        int bytes = 32;
        for (int i = 0, n = side.outputColumns().size(); i < n; i++) {
            final int type = side.metadata().getColumnType(side.outputColumns().getQuick(i));
            bytes += ColumnType.isVarSize(type) ? 48 : Math.max(4, ColumnType.sizeOf(type));
        }
        return bytes;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        mode = MODE_EMPTY;
        isEnded = false;
        isBuildStreamFallback = false;
        isWaitingForPhaseBarrier = false;
        hasPrefix = false;
        leftRows = 0;
        rightRows = 0;
        totalRanges = 0;
        roundBase = 0;
        roundWidth = 0;
        maxRoundWidth = 1;
        nextSlot = 0;
        roundState = ROUND_DONE;
        plannedDriverCount = 0;
        rangeLeftFrom.clear();
        rangeLeftTo.clear();
        rangeRightFrom.clear();
        rangeRightTo.clear();

        context = open.getExecutionContext();
        analysis = PlanAnalysis.of(context);
        pageFrameMaxRows = context.getPageFrameMaxRows();
        tracker = context.getMemoryTracker();
        leftHold.attach(context);
        if (rightHold != null) {
            rightHold.attach(context);
        }
        leftRows = leftTable.getRowCount();
        if (!hasBuildRight) {
            assert rightTable != null;
            rightRows = rightTable.getRowCount();
            plannedDriverCount = BatchRuntime.executionDriverCount(context, readers.size());
            return;
        }
        assert rightBuild != null;
        rightBuild.beginOpenUpstream(open);
        open.then(chooseBuildOpenStep);
    }

    @Override
    public long calculateSize() {
        return leftRows;
    }

    @Override
    public boolean canOverlap() {
        return hasBuildRight && !isBuildStreamFallback && rightBuild != null && rightBuild.isParallel();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        destroy();
        failure = Misc.freeBestEffort(failure, ranges);
        failure = Misc.freeObjListBestEffort(failure, readers);
        failure = Misc.freeBestEffort(failure, rightBuild);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (rightBuild != null) {
            rightBuild.collectUnbuiltProducedFilters(out);
        }
    }

    @Override
    public void destroy() {
        if (rangeJoin != 0) {
            NativeTimeJoins.destroyRangeJoin(rangeJoin);
            rangeJoin = 0;
            rangeJoinMaxWidth = 0;
            isJoinDirty = false;
            if (isJoinKept && memory != null) {
                memory.remove(this);
                isJoinKept = false;
            }
        }
    }

    @Override
    public long estimateBytes(long limit) {
        if (!hasBuildRight || isBuildStreamFallback || rightBuild == null) {
            return 0;
        }
        final long bound = rightBuild.rowBound();
        if (bound < 0) {
            return -1;
        }
        final long perRow = rightBuild.storeRowBytes();
        if (perRow > 0 && bound > Long.MAX_VALUE / perRow) {
            return Long.MAX_VALUE;
        }
        return bound * perRow;
    }

    @Override
    public int getBusyDriverCount() {
        return rightBuild != null ? rightBuild.getBusyDriverCount() : 0;
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_JOIN_MAP;
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return leftTable.getScan().hasUnreadyRuntimeFilter(candidates)
                || (rightTable != null && rightTable.getScan().hasUnreadyRuntimeFilter(candidates))
                || (rightBuild != null && rightBuild.hasUnreadyRuntimeFilter(candidates));
    }

    @Override
    public boolean isSelfContained() {
        return rightBuild == null || rightBuild.isSelfContained();
    }

    @Override
    public boolean isSolo(int phase) {
        return phase == 0 && (mode == MODE_STREAM_SWEEP || (mode == MODE_TABLE_SEARCH && totalRanges <= 1));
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
    public int nextPhase(int phase) {
        return isEnded ? phase + 1 : phase;
    }

    @Override
    public int prepare(int phase, SegmentPreparation.Host host) {
        if (phase > 0) {
            return phase;
        }
        leftRows = leftTable.getRowCount();
        if (leftRows == 0) {
            mode = MODE_EMPTY;
            isEnded = true;
            return 1;
        }
        final int activeDrivers = Math.min(
                plannedDriverCount > 0 ? plannedDriverCount : readers.size(),
                Math.max(1, host.getActiveDriverCount())
        );

        if (hasBuildRight) {
            assert rightBuild != null;
            if (isBuildStreamFallback) {
                mode = MODE_STREAM_SWEEP;
                totalRanges = 1;
                nextSlot = 0;
                isWaitingForPhaseBarrier = false;
                host.useOneDriver();
                host.useOwner();
                return phase;
            }
            rightBuild.collectAndFinalize(context);
            if (rightBuild.getRowFailure() != null) {
                rightBuild.getRowFailure().throwError();
            }
            rightRows = rightBuild.getRowCount();
            if (rightRows > 0 && rightBuild.rangeSide.timeAtRow(0) == Numbers.LONG_NULL) {
                throw nullSlaveTimestamp();
            }
        } else {
            assert rightTable != null;
            rightRows = rightTable.getRowCount();
        }

        final boolean isSmallShared = context.getCairoEngine().getBatchTestHooks().isSmallDataShared();
        final boolean hasActiveWorkers = BatchRuntime.hasActiveWorkers(context, activeDrivers);
        final boolean hasWrappedKeys = firstReader != null && firstReader.hasWrappedKeys();
        final int staticRightSymCount = firstReader != null ? firstReader.singleStaticRightSymbolCount() : -1;
        final boolean preferSearchForSmallSymbol = isOrdered
                && !hasBuildRight
                && !isSmallShared
                && staticRightSymCount >= 0
                && staticRightSymCount <= MAX_SEARCH_SYMBOL_COUNT;
        final long minLeft = isSmallShared ? MIN_TEST_RANGE_LEFT_ROWS : MIN_RANGE_LEFT_ROWS;

        if (hasWrappedKeys
                || preferSearchForSmallSymbol
                || activeDrivers <= 1
                || (!hasActiveWorkers && !isFixed)
                || rightRows == 0
                || leftRows < minLeft
                || exceedsRangeMemoryLimit(activeDrivers, staticRightSymCount)) {
            if (!hasBuildRight) {
                planTableSearchFallback(activeDrivers, hasActiveWorkers, isSmallShared, host);
            } else {
                // Build right is already finalized in SpliceStore: run single-range RangeJoin over SpliceStore
                // (zero phase 1 work, zero buffering, direct streaming!).
                planSingleStoreRange(host);
            }
            return phase;
        }

        // Inspect actual left min timestamp & right rows before leftMinTs (zero right partition opens unless
        // leftMinTs lands deep inside a single huge native partition > MIN_PREFIX_SKIP_ROWS).
        final long leftMinTs = firstNonEmptyTimestamp(leftTable);
        final long rightBoundAtMin = rightBoundOf(isLeftNano, isRightNano, asof.isLt(), leftMinTs);
        final long rightBeforeLeftMin = rightBoundAtMin > Long.MIN_VALUE
                ? estimateRightRowsBefore(rightBoundAtMin)
                : 0L;
        final long rightSpanRows = Math.max(0L, rightRows - rightBeforeLeftMin);

        if (isTooSmallOrSparseForRanges(leftRows, rightSpanRows, isSmallShared)) {
            if (!hasBuildRight) {
                planTableSearchFallback(activeDrivers, hasActiveWorkers, isSmallShared, host);
            } else {
                planSingleStoreRange(host);
            }
            return phase;
        }

        // Dense multi-driver Time-Range Partitioning!
        final boolean usePrefix = rightBoundAtMin > Long.MIN_VALUE
                && rightBeforeLeftMin > Math.max(MIN_PREFIX_SKIP_ROWS, rightSpanRows / 8L);
        if (!planTimeRanges(activeDrivers, leftMinTs, rightBoundAtMin, rightSpanRows, usePrefix)) {
            if (!hasBuildRight) {
                planTableSearchFallback(activeDrivers, hasActiveWorkers, isSmallShared, host);
            } else {
                planSingleStoreRange(host);
            }
            return phase;
        }

        initOrResetRangeJoin();
        mode = MODE_RANGES;
        roundBase = 0;
        roundWidth = Math.min(maxRoundWidth, totalRanges);
        foldPartCount = foldPartCount(roundWidth);
        nextSlot = 0;
        roundState = ROUND_PHASE0;
        isWaitingForPhaseBarrier = false;
        return phase;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (rangeJoin != 0 && (memory == null || failure != null || isJoinDirty)) {
            destroy();
        }
        isJoinDirty = false;
        isWaitingForPhaseBarrier = false;
        tracker = null;
        context = null;
        analysis = null;
        if (rightBuild != null) {
            failure = rightBuild.release(failure);
        }
        if (rightHold != null) {
            failure = rightHold.detach(failure);
        }
        failure = leftHold.detach(failure);
        return failure;
    }

    @Override
    public void renew() {
        if (rangeJoin != 0) {
            NativeTimeJoins.renewRangeJoin(rangeJoin, memory.getExcessBytes());
        }
    }

    @Override
    public long reportedSize() {
        return leftRows;
    }

    @Override
    public long rowBound() {
        return leftRows;
    }

    @Override
    public void setDriverCount(int driverCount) {
        plannedDriverCount = driverCount;
    }

    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return (int) Math.min(Math.max(BatchRuntime.BATCH_ROW_COUNT, leftRows / Math.max(1, driverCount)), Integer.MAX_VALUE);
    }

    @Override
    public void stop() {
        if (rightBuild != null) {
            rightBuild.stop();
        }
    }

    @Override
    public boolean waitsForEarlierPhases(int phase) {
        return mode == MODE_RANGES && isWaitingForPhaseBarrier;
    }

    private void chooseBuildOpen(BatchOpen open) throws SqlException {
        assert rightBuild != null;
        final SqlExecutionContext ctx = open.getExecutionContext();
        final int execDrivers = BatchRuntime.executionDriverCount(ctx, readers.size());
        plannedDriverCount = execDrivers;
        final boolean isSmallShared = ctx.getCairoEngine().getBatchTestHooks().isSmallDataShared();
        final boolean isSmallLeft = !isSmallShared && leftRows < MIN_RANGE_LEFT_ROWS;
        final boolean hasActiveWorkers = !isSmallLeft && execDrivers > 1 && BatchRuntime.hasActiveWorkers(ctx, execDrivers);
        final boolean isOverBudget = exceedsStoreBudget(tracker);
        isBuildStreamFallback = (!isFixed && !hasActiveWorkers) || isOverBudget || leftRows == 0;
        if (analysis != null && isBuildStreamFallback && readers.size() > 1) {
            analysis.addFact(this, "execution", isOverBudget
                    ? "streamed on one driver within the memory limit"
                    : "streamed on one driver");
        }
        if (isBuildStreamFallback) {
            rightBuild.openForStream(open);
        } else {
            rightBuild.openForStored(open);
        }
    }

    private boolean claim(Reader reader) {
        switch (mode) {
            case MODE_EMPTY -> {
                isEnded = true;
                return false;
            }
            case MODE_TABLE_SEARCH -> {
                if (nextSlot >= totalRanges) {
                    isEnded = true;
                    return false;
                }
                reader.taskKind = TASK_TABLE_SEARCH;
                reader.rangeIdx = nextSlot++;
                reader.slotIdx = 0;
                return true;
            }
            case MODE_STREAM_SWEEP -> {
                if (nextSlot > 0) {
                    isEnded = true;
                    return false;
                }
                nextSlot = 1;
                reader.taskKind = TASK_STREAM_SWEEP;
                reader.rangeIdx = 0;
                reader.slotIdx = 0;
                return true;
            }
            case MODE_RANGES -> {
                if (roundState == ROUND_PHASE0) {
                    if (nextSlot < roundWidth) {
                        reader.taskKind = TASK_RANGE_PHASE0;
                        reader.slotIdx = nextSlot;
                        reader.rangeIdx = roundBase + nextSlot;
                        nextSlot++;
                        return true;
                    }
                    // All Phase 0 slots claimed: wait for in-flight Phase 0 tasks before Phase 1!
                    roundState = ROUND_PHASE1;
                    nextSlot = 0;
                    isWaitingForPhaseBarrier = true;
                    return false;
                }
                if (roundState == ROUND_PHASE1) {
                    if (nextSlot < roundWidth) {
                        reader.taskKind = TASK_RANGE_PHASE1;
                        reader.slotIdx = nextSlot;
                        reader.rangeIdx = roundBase + nextSlot;
                        nextSlot++;
                        return true;
                    }
                    if (roundBase + roundWidth < totalRanges) {
                        // Wait for all Phase 1 readers to finish reading carry_parts before parallel carry fold!
                        roundState = ROUND_FOLD;
                        nextSlot = 0;
                        isWaitingForPhaseBarrier = true;
                        return false;
                    }
                    roundState = ROUND_DONE;
                    isEnded = true;
                    return false;
                }
                if (roundState == ROUND_FOLD) {
                    if (nextSlot < foldPartCount) {
                        reader.taskKind = TASK_RANGE_FOLD;
                        reader.slotIdx = nextSlot;
                        reader.rangeIdx = roundBase;
                        nextSlot++;
                        return true;
                    }
                    // All fold partitions claimed: wait for fold workers to finish before O(W) round flip!
                    roundState = ROUND_ADVANCE;
                    nextSlot = 0;
                    isWaitingForPhaseBarrier = true;
                    return false;
                }
                if (roundState == ROUND_ADVANCE) {
                    // Barrier completed (inFlight == 0): all carry partitions already folded in parallel,
                    // so advanceRangeRound performs only an O(W) metadata flip under claim lock!
                    roundBase += roundWidth;
                    roundWidth = Math.min(maxRoundWidth, totalRanges - roundBase);
                    isJoinDirty = true;
                    NativeTimeJoins.advanceRangeRound(rangeJoin, roundWidth);
                    isJoinDirty = false;
                    roundState = ROUND_PHASE0;
                    reader.taskKind = TASK_RANGE_PHASE0;
                    reader.slotIdx = 0;
                    reader.rangeIdx = roundBase;
                    nextSlot = 1;
                    return true;
                }
                isEnded = true;
                return false;
            }
            default -> {
                isEnded = true;
                return false;
            }
        }
    }

    private long estimateRightRowsBefore(long rightTargetTs) {
        if (rightTable != null) {
            return estimateTableRowsBefore(rightTable, rightTargetTs);
        }
        assert rightBuild != null;
        return estimateStoreRowsBefore(rightBuild.rangeSide, rightRows, rightTargetTs);
    }

    private static long estimateStoreRowsBefore(TimeRanges.StoreSide storeSide, long rows, long targetTs) {
        if (rows <= 0) {
            return 0;
        }
        if (storeSide.timeAtRow(0) >= targetTs) {
            return 0;
        }
        if (storeSide.timeAtRow(rows - 1) < targetTs) {
            return rows;
        }
        long lo = 0;
        long hi = rows - 1;
        while (lo < hi) {
            final long mid = (lo + hi) >>> 1;
            if (storeSide.timeAtRow(mid) < targetTs) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static long estimateTableRowsBefore(FrameTable table, long targetTs) {
        final ConcurrentTimeFrameState frames = table.frames();
        final int frameCount = frames.getFrameCount();
        if (frameCount == 0) {
            return 0;
        }
        final DirectLongList rowCounts = frames.getFrameRowCounts();
        final PageFrameAddressCache addresses = frames.getAddressCache();
        final LongList partFloors = frames.getPartitionTimestamps();
        final LongList partCeilings = frames.getPartitionCeilings();
        long before = 0;
        int candidateFrame = -1;
        int candidatePartIdx = -1;
        long candidateRows = 0;
        for (int f = 0; f < frameCount; f++) {
            final long r = rowCounts.get(f);
            if (r == 0) {
                continue;
            }
            final int partIdx = frames.getFramePartitionIndexes().get(f);
            final long maxTs;
            if (addresses.getFrameFormat(f) == PartitionFormat.PARQUET) {
                final long pqMax = table.parquetMaxTime(addresses, f);
                maxTs = pqMax != Long.MAX_VALUE ? pqMax : partCeilings.getQuick(partIdx);
            } else {
                final long ceil = partCeilings.getQuick(partIdx);
                maxTs = ceil == Long.MAX_VALUE || ceil == Long.MIN_VALUE ? Long.MAX_VALUE : ceil - 1L;
            }
            if (maxTs < targetTs) {
                before += r;
            } else {
                candidateFrame = f;
                candidatePartIdx = partIdx;
                candidateRows = r;
                break;
            }
        }
        // Within a single huge native frame (e.g., 1-day partition with WHERE tl.ts > last_sec),
        // binary-search up to 16 probes on that frame's timestamp page for exact prefix row count.
        // Avoid opening native right partitions during prepare() when targetTs is at or before partition start
        // or the frame is smaller than MIN_PREFIX_SKIP_ROWS so worker threads open right partitions concurrently.
        if (candidateFrame >= 0
                && candidateRows > MIN_PREFIX_SKIP_ROWS
                && addresses.getFrameFormat(candidateFrame) == PartitionFormat.NATIVE
                && targetTs > partFloors.getQuick(candidatePartIdx)) {
            long lo = 0;
            long hi = candidateRows;
            int probes = 0;
            while (lo < hi && probes++ < 16) {
                final long mid = (lo + hi) >>> 1;
                final long ts = table.timeNear(candidateFrame, mid);
                if (ts < targetTs) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            before += lo;
        }
        return before;
    }

    private static int foldPartCount(int initialWidth) {
        if (initialWidth <= 1) {
            return 1;
        }
        return Math.min(MAX_CARRY_PARTS, Numbers.ceilPow2(initialWidth));
    }

    private boolean exceedsRangeMemoryLimit(int activeDrivers, int staticRightSymCount) {
        if (tracker == null || !tracker.hasLimit()) {
            return false;
        }
        final long limit = tracker.getLimit();
        if (limit < MIN_MEMORY_LIMIT_FOR_RANGES) {
            return true;
        }
        if (leftTable.getAddressCache().hasDecodedFrames() || (rightTable != null && rightTable.getAddressCache().hasDecodedFrames())) {
            // Under a memory limit with Parquet frames, TableSearch already bounds decoded frames cleanly.
            return limit < (128L << 20);
        }
        final long avail = Math.min(limit, Math.max(0L, tracker.getAvailableBytes()));
        if (avail < (16L << 20)
                || (isOrdered && (long) activeDrivers * leftRowBytes * BatchRuntime.BATCH_ROW_COUNT > avail / LIMIT_PART)) {
            return true;
        }
        // Account for per-driver right hash table + kept row snapshots under memory limits.
        final long estKeysPerDriver = staticRightSymCount >= 0
                ? Math.min(rightRows, staticRightSymCount)
                : Math.min(rightRows / Math.max(1, activeDrivers), 1L << 20);
        final long perKeyBytes = rightRowBytes + 24L;
        final long denom = Math.max(1L, (long) activeDrivers * perKeyBytes);
        return estKeysPerDriver > (avail / 2L) / denom;
    }

    private boolean exceedsStoreBudget(@Nullable MemoryTracker memoryTracker) {
        if (memoryTracker == null || !memoryTracker.hasLimit() || rightBuild == null) {
            return false;
        }
        if (rightBuild.hasCopiedStoreTexts()) {
            return true;
        }
        final long budget = Math.min(
                memoryTracker.getLimit() / LIMIT_PART,
                Math.max(0L, memoryTracker.getAvailableBytes()) / LIMIT_PART
        );
        if (budget <= 0) {
            return true;
        }
        final long bound = rightBuild.rowBound();
        if (bound < 0) {
            return true;
        }
        final long perRow = rightBuild.storeRowBytes();
        return perRow > 0 && bound > budget / perRow;
    }

    private static long firstNonEmptyTimestamp(FrameTable table) {
        final ConcurrentTimeFrameState frames = table.frames();
        final DirectLongList rowCounts = frames.getFrameRowCounts();
        for (int f = 0, n = frames.getFrameCount(); f < n; f++) {
            if (rowCounts.get(f) > 0) {
                return table.timeNear(f, 0);
            }
        }
        return Numbers.LONG_NULL;
    }

    private void initOrResetRangeJoin() {
        final int neededMaxWidth = Math.max(1, Math.min(MAX_ROUND_WIDTH, Math.max(maxRoundWidth, roundWidth)));
        if (rangeJoin != 0 && rangeJoinMaxWidth < neededMaxWidth) {
            destroy();
        }
        if (rangeJoin == 0) {
            final long allocator = ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker);
            final long masterSize = NativeColumns.columnsSize(masterColumns.size());
            final long masterAddr = masterSize > 0 ? Unsafe.malloc(masterSize, MemoryTag.NATIVE_DEFAULT) : 0;
            try (AsofSide.Description desc = asof.describe()) {
                if (masterAddr != 0) {
                    NativeColumns.putValueColumns(masterAddr, asof.metadata(), masterColumns);
                }
                rangeJoin = NativeTimeJoins.createRangeJoin(
                        tableSpec,
                        desc.address,
                        masterAddr,
                        masterColumns.size(),
                        neededMaxWidth,
                        isOrdered,
                        hasPrefix,
                        hasBuildRight,
                        allocator
                );
                rangeJoinMaxWidth = neededMaxWidth;
                if (memory != null) {
                    memory.add(this);
                    isJoinKept = true;
                }
            } finally {
                if (masterAddr != 0) {
                    Unsafe.free(masterAddr, masterSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        }
        isJoinDirty = true;
        final int initialWidth = Math.min(maxRoundWidth, totalRanges);
        final long prefixEnd = hasPrefix && rangeRightFrom.size() > 0 ? rangeRightFrom.getQuick(0) : Numbers.LONG_NULL;
        if (hasBuildRight) {
            assert rightBuild != null;
            NativeTimeJoins.resetRangeJoinStore(rangeJoin, rightBuild.getStore(), isOrdered, hasPrefix, prefixEnd, initialWidth);
        } else {
            assert rightTable != null;
            NativeTimeJoins.resetRangeJoinTable(rangeJoin, rightTable.getTable(), isOrdered, hasPrefix, prefixEnd, initialWidth);
        }
        isJoinDirty = false;
    }

    private static boolean isTooSmallOrSparseForRanges(long leftRows, long rightSpanRows, boolean isSmallShared) {
        final long minLeft = isSmallShared ? MIN_TEST_RANGE_LEFT_ROWS : MIN_RANGE_LEFT_ROWS;
        if (leftRows < minLeft) {
            return true;
        }
        // Sparse left scattered over much larger right span: binary-search TableSearch dominates full sweep!
        return rightSpanRows > leftRows * SPARSE_RATIO_THRESHOLD;
    }

    private void planSingleStoreRange(SegmentPreparation.Host host) {
        hasPrefix = false;
        rangeLeftFrom.clear();
        rangeLeftTo.clear();
        rangeRightFrom.clear();
        rangeRightTo.clear();
        rangeLeftFrom.add(Long.MIN_VALUE);
        rangeLeftTo.add(Long.MAX_VALUE);
        rangeRightFrom.add(Long.MIN_VALUE);
        rangeRightTo.add(Long.MAX_VALUE);
        totalRanges = 1;
        maxRoundWidth = 1;
        roundBase = 0;
        roundWidth = 1;
        foldPartCount = 1;
        nextSlot = 0;
        initOrResetRangeJoin();
        mode = MODE_RANGES;
        roundState = ROUND_PHASE0;
        isWaitingForPhaseBarrier = false;
        host.useOneDriver();
        host.useOwner();
    }

    private void planTableSearchFallback(
            int activeDrivers,
            boolean hasActiveWorkers,
            boolean isSmallShared,
            SegmentPreparation.Host host
    ) {
        rangeLeftFrom.clear();
        rangeLeftTo.clear();
        final boolean useSingle = activeDrivers <= 1
                || (!isFixed && !hasActiveWorkers)
                || (!isSmallShared && leftRows < MIN_RANGE_LEFT_ROWS);
        if (useSingle) {
            rangeLeftFrom.add(Long.MIN_VALUE);
            rangeLeftTo.add(Long.MAX_VALUE);
            totalRanges = 1;
            host.useOneDriver();
            host.useOwner();
        } else {
            // Partition strictly by left table borders (never sampling rightTable frames!).
            final int target = Math.min(activeDrivers * 2, MAX_TOTAL_RANGES);
            final LongList borders = sampleLeftBorders(leftTable, leftRows, target, Numbers.LONG_NULL);
            if (borders.size() == 0) {
                rangeLeftFrom.add(Long.MIN_VALUE);
                rangeLeftTo.add(Long.MAX_VALUE);
                totalRanges = 1;
                host.useOneDriver();
                host.useOwner();
            } else {
                final int rc = borders.size() + 1;
                for (int i = 0; i < rc; i++) {
                    rangeLeftFrom.add(i == 0 ? Long.MIN_VALUE : borders.getQuick(i - 1));
                    rangeLeftTo.add(i < borders.size() ? borders.getQuick(i) : Long.MAX_VALUE);
                }
                totalRanges = rc;
            }
        }
        mode = MODE_TABLE_SEARCH;
        nextSlot = 0;
        isWaitingForPhaseBarrier = false;
    }

    private boolean planTimeRanges(
            int activeDrivers,
            long leftMinTs,
            long rightBoundAtMin,
            long rightSpanRows,
            boolean usePrefix
    ) {
        maxRoundWidth = Math.min(activeDrivers, MAX_ROUND_WIDTH);
        // Decide target total ranges: 1 round of `maxRoundWidth` unless ordered buffering would exceed cap.
        int targetRanges = maxRoundWidth;
        if (isOrdered) {
            final long budget = tracker != null && tracker.hasLimit()
                    ? Math.min(MAX_ORDERED_ROUND_BYTES, tracker.getLimit() / LIMIT_PART)
                    : MAX_ORDERED_ROUND_BYTES;
            final long orderedRowsPerRound = Math.max(
                    (long) maxRoundWidth * BatchRuntime.BATCH_ROW_COUNT,
                    budget / Math.max(1, leftRowBytes)
            );
            if (leftRows > orderedRowsPerRound) {
                final long rounds = Numbers.ceilDiv(leftRows, orderedRowsPerRound);
                targetRanges = (int) Math.min(MAX_TOTAL_RANGES, Math.max(maxRoundWidth, rounds * maxRoundWidth));
            }
        }

        rangeLeftFrom.clear();
        rangeLeftTo.clear();
        rangeRightFrom.clear();
        rangeRightTo.clear();

        final LongList keptBorders;
        if (rightTable != null && !rightTable.isAllParquet()) {
            // For native right tables, partition strictly by left-table timestamps in prepare() so ZERO
            // right partitions are opened serially on the owner thread; all workers open right frames in parallel.
            final int target = Math.min(targetRanges, MAX_TOTAL_RANGES);
            keptBorders = sampleLeftBorders(leftTable, leftRows, target, usePrefix ? leftMinTs : Numbers.LONG_NULL);
        } else {
            final long spanRows = leftRows + rightSpanRows;
            long step = Math.max(BatchRuntime.BATCH_ROW_COUNT, Numbers.ceilDiv(spanRows, targetRanges));
            // Align to Parquet row-group size when Parquet frames are present so no row group is split across drivers!
            final long leftPq = leftTable.parquetRowGroupRows(Math.max(step, pageFrameMaxRows));
            final long rightPq = rightTable != null ? rightTable.parquetRowGroupRows(Math.max(step, pageFrameMaxRows)) : 0;
            final long pqStep = Math.max(leftPq, rightPq);
            if (pqStep > step) {
                step = pqStep;
            }
            ranges.of(step);
            final int rawCount = Math.min(ranges.getCount(), MAX_TOTAL_RANGES);
            if (rawCount <= 1) {
                return false;
            }
            ranges.find(rawCount);

            // Filter out borders before `leftMinTs` when `usePrefix` is active so Range 0 starts cleanly at `leftMinTs`.
            keptBorders = new LongList(rawCount);
            for (int i = 0; i < rawCount - 1; i++) {
                final long lTo = ranges.getTo(false, i);
                if (usePrefix && leftMinTs != Numbers.LONG_NULL && lTo < leftMinTs) {
                    continue;
                }
                if (keptBorders.size() == 0 || lTo > keptBorders.getLast()) {
                    keptBorders.add(lTo);
                }
            }
        }
        if (keptBorders.size() == 0) {
            return false;
        }

        final int rangeCount = keptBorders.size() + 1;
        this.hasPrefix = usePrefix;
        long prevRightTo = usePrefix
                ? (rightBoundAtMin == Long.MIN_VALUE ? Long.MIN_VALUE : rightBoundAtMin - 1L)
                : Long.MIN_VALUE;
        for (int i = 0; i < rangeCount; i++) {
            final long lFrom = i == 0 ? Long.MIN_VALUE : keptBorders.getQuick(i - 1);
            final long lTo = i < keptBorders.size() ? keptBorders.getQuick(i) : Long.MAX_VALUE;
            final long rFrom = prevRightTo;
            final long rTo;
            if (i < keptBorders.size()) {
                final long b = rightBoundOf(isLeftNano, isRightNano, asof.isLt(), lTo);
                rTo = Math.max(rFrom, b);
            } else {
                rTo = Long.MAX_VALUE;
            }
            rangeLeftFrom.add(lFrom);
            rangeLeftTo.add(lTo);
            rangeRightFrom.add(rFrom);
            rangeRightTo.add(rTo);
            prevRightTo = rTo;
        }
        this.totalRanges = rangeCount;
        return rangeCount > 1;
    }

    private static LongList sampleLeftBorders(FrameTable table, long rowCount, int targetRanges, long minTs) {
        final long step = Math.max(BatchRuntime.BATCH_ROW_COUNT, Numbers.ceilDiv(rowCount, targetRanges));
        final ConcurrentTimeFrameState frames = table.frames();
        final int frameCount = frames.getFrameCount();
        final DirectLongList rowCounts = frames.getFrameRowCounts();
        final LongList borders = new LongList(targetRanges);
        long accum = 0;
        int sampleIndex = 1;
        for (int f = 0; f < frameCount && sampleIndex < targetRanges; f++) {
            final long r = rowCounts.get(f);
            if (r == 0) {
                continue;
            }
            while (sampleIndex < targetRanges && accum + r >= step * sampleIndex) {
                final long rowInFrame = Math.min(r - 1, Math.max(0L, step * sampleIndex - accum - 1L));
                final long ts = table.timeNear(f, rowInFrame);
                sampleIndex++;
                if (ts != Numbers.LONG_NULL
                        && (minTs == Numbers.LONG_NULL || ts >= minTs)
                        && (borders.size() == 0 || ts > borders.getLast())) {
                    borders.add(ts);
                }
            }
            accum += r;
        }
        return borders;
    }

    /**
     * Per-driver execution source handling {@code MODE_RANGES} (Phase 0 & Phase 1), {@code MODE_TABLE_SEARCH},
     * and {@code MODE_STREAM_SWEEP}.
     */
    static final class Reader implements DriverSource {
        private final AsofSide asof;
        private final AsyncQueryErrorState deferredError = new AsyncQueryErrorState();
        private final JoinKeyColumns keys;
        private final TableRows left;
        private final NativeBatch leftNativeBatch;
        private final KeptDriver leftSlicesState;
        private final SweepSide leftSweep;
        private final IntList masterColumns;
        private final JoinedColumns masterOutCols;
        private final @Nullable ExecutionMemory memory;
        private final BatchOpen.Step openRightStep;
        private final BatchOpen.Step openSymbolsStep = this::openSymbols;
        private final BatchView output;
        private final ColumnView pickedScratch = new ColumnView();
        private final ColumnView sliceScratch = new ColumnView();
        private final BufferPool pool;
        private final KeptDriver rangeDriverState;
        private final @Nullable FrameReader rightFrameReader;
        private final @Nullable BatchPipeline rightStreamPipeline;
        private final SweepSide rightSweep;
        private final JoinedColumns slaveOutCols;
        private final KeptDriver tableAsofState;

        private long batchByteLimit;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private SqlExecutionContext context;
        private AsofRangeInput input;
        private boolean isBatchBegun;
        private boolean isLeftDone;
        private boolean isPhase0Begun;
        private boolean isPhase1Begun;
        private boolean isRetainedLeftOpen;
        private boolean isStreamBegun;
        private boolean isSweepOpen;
        private int lastLimitedSliceRows;
        private @Nullable BatchView leftBatch;
        private long leftSlices;
        private @Nullable PlanAnalysis metrics;
        private long rangeDriver;
        private int rangeIdx;
        private long reportedRangeRowsRead;
        private long reportedTableRowsRead;
        private @Nullable BatchView retainedLeft;
        private int slotIdx;
        private long streamJoin;
        private int streamRow;
        private @Nullable NativeSweep sweep;
        private long tableAsofDriver;
        private long tableSearchRowBytes;
        private int tableSearchRowOffset;
        private int tableSearchSliceRows;
        private int taskKind;

        Reader(
                TableRows left,
                int leftScanTimeCol,
                @Nullable FrameReader rightFrameReader,
                @Nullable BatchPipeline rightStreamPipeline,
                SweepSide leftSweep,
                SweepSide rightSweep,
                JoinKeyColumns keys,
                long tableSpec,
                AsofSide asof,
                IntList masterColumns,
                JoinedColumns masterOutCols,
                JoinedColumns slaveOutCols,
                BufferPool pool,
                BatchView output,
                @Nullable ExecutionMemory memory
        ) {
            this.left = left;
            this.rightFrameReader = rightFrameReader;
            this.rightStreamPipeline = rightStreamPipeline;
            this.leftSweep = leftSweep;
            this.rightSweep = rightSweep;
            this.keys = keys;
            this.asof = asof;
            this.masterColumns = masterColumns;
            this.masterOutCols = masterOutCols;
            this.slaveOutCols = slaveOutCols;
            this.pool = pool;
            this.output = output;
            this.memory = memory;
            this.leftNativeBatch = new NativeBatch(asof.metadata(), memory);
            this.openRightStep = rightFrameReader != null ? rightFrameReader::open : null;

            this.leftSlicesState = new KeptDriver(memory) {
                @Override
                public long create(long allocator) {
                    return NativeSlices.create(leftScanTimeCol, allocator);
                }

                @Override
                public void destroy(long address) {
                    NativeSlices.destroy(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeSlices.renew(address, excess);
                }
            };
            this.rangeDriverState = new KeptDriver(memory) {
                @Override
                public long create(long allocator) {
                    return NativeTimeJoins.createRangeDriver(input.rangeJoin, allocator);
                }

                @Override
                public void destroy(long address) {
                    NativeTimeJoins.destroyRangeDriver(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeTimeJoins.renewRangeDriver(address, excess);
                }
            };
            this.tableAsofState = new KeptDriver(memory) {
                @Override
                public long create(long allocator) {
                    try (AsofSide.Description desc = asof.describe()) {
                        return NativeTimeJoins.createTableAsof(tableSpec, allocator, desc.address);
                    }
                }

                @Override
                public void destroy(long address) {
                    NativeTimeJoins.destroyTableAsof(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeTimeJoins.renewTableAsof(address, excess);
                }
            };
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            context = open.getExecutionContext();
            circuitBreaker = context.getCircuitBreaker();
            metrics = PlanAnalysis.metricsOf(context);
            taskKind = TASK_NONE;
            batchByteLimit = 0;
            tableSearchRowBytes = 0;
            lastLimitedSliceRows = 0;
            tableSearchRowOffset = 0;
            tableSearchSliceRows = 0;
            isBatchBegun = isLeftDone = isPhase0Begun = isPhase1Begun = isStreamBegun = isSweepOpen = false;
            leftBatch = null;
            streamRow = 0;
            reportedRangeRowsRead = 0;
            reportedTableRowsRead = 0;
            deferredError.clear();

            pool.open(context);
            output.open(context.getMemoryTracker(), memory);
            leftNativeBatch.open(context.getMemoryTracker());
            leftSlices = leftSlicesState.open(context);
            left.getPipeline().beginOpen(open);
            if (openRightStep != null) {
                open.then(openRightStep);
            }
            open.then(openSymbolsStep);
        }

        @Override
        public boolean claimNext(int phase, int maxRows) {
            return input.claim(this);
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            Misc.free(rangeDriverState);
            Misc.free(tableAsofState);
            Misc.free(leftSlicesState);
            Misc.free(leftNativeBatch);
            failure = Misc.freeBestEffort(failure, sweep);
            sweep = null;
            failure = Misc.freeBestEffort(failure, retainedLeft);
            retainedLeft = null;
            failure = Misc.freeBestEffort(failure, output);
            failure = pool.release(failure);
            failure = Misc.freeBestEffort(failure, rightFrameReader);
            failure = Misc.freeBestEffort(failure, left);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            final int masterCount = masterColumns.size();
            return columnIndex < masterCount
                    ? masterOutCols.getSymbolTable(columnIndex)
                    : slaveOutCols.getSymbolTable(columnIndex - masterCount);
        }

        boolean hasWrappedKeys() {
            return slaveOutCols.hasWrappedKeys();
        }

        int singleStaticRightSymbolCount() {
            if (rightFrameReader == null || keys.size() != 1 || !ColumnType.isSymbol(keys.getType(0))) {
                return -1;
            }
            final SymbolTable st = rightFrameReader.getSymbols().getSymbolTable(keys.getRightColumn(0));
            return st instanceof StaticSymbolTable staticSt ? staticSt.getSymbolCount() : -1;
        }

        @Override
        public boolean looksUpFrames() {
            return true;
        }

        @Override
        public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
            if (rangeDriver != 0) {
                NativeTimeJoins.rangeCloseFrame(rangeDriver);
            }
            if (tableAsofDriver != 0) {
                NativeTimeJoins.closeAsofFrame(tableAsofDriver);
            }
            if (leftSlices != 0) {
                NativeSlices.closeFrame(leftSlices);
            }
            deferredError.clear();
            leftBatch = null;
            tableSearchRowBytes = 0;
            lastLimitedSliceRows = 0;
            tableSearchRowOffset = 0;
            tableSearchSliceRows = 0;
            isBatchBegun = false;
            isLeftDone = false;
            isPhase0Begun = false;
            isPhase1Begun = false;
            isStreamBegun = false;
            streamRow = 0;
            taskKind = TASK_NONE;
            left.getPipeline().resetStages();
            failure = releaseRetainedLeft(failure);
            return left.releaseCopied(failure);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            final int masterCount = masterColumns.size();
            return columnIndex < masterCount
                    ? masterOutCols.newSymbolTable(columnIndex)
                    : slaveOutCols.newSymbolTable(columnIndex - masterCount);
        }

        @Override
        public @Nullable BatchView next() {
            if (deferredError.hasError()) {
                deferredError.throwError();
            }
            return switch (taskKind) {
                case TASK_TABLE_SEARCH -> nextTableSearch();
                case TASK_STREAM_SWEEP -> nextStreamSweep();
                case TASK_RANGE_PHASE0 -> nextRangePhase0();
                case TASK_RANGE_PHASE1 -> nextRangePhase1();
                case TASK_RANGE_FOLD -> nextRangeFold();
                default -> null;
            };
        }

        @Override
        public void openMorsel(int ordinal) {
            deferredError.clear();
            leftBatch = null;
            lastLimitedSliceRows = 0;
            tableSearchRowOffset = 0;
            tableSearchSliceRows = 0;
            isBatchBegun = false;
            isLeftDone = false;
            isPhase0Begun = false;
            isPhase1Begun = false;
            isStreamBegun = false;
            streamRow = 0;

            switch (taskKind) {
                case TASK_TABLE_SEARCH -> {
                    if (tableAsofDriver == 0) {
                        tableAsofDriver = tableAsofState.open(context);
                    }
                    final long lFrom = input.rangeLeftFrom.getQuick(rangeIdx);
                    final long lTo = input.rangeLeftTo.getQuick(rangeIdx);
                    NativeSlices.beginRange(leftSlices, lFrom, lTo, rangeIdx == 0);
                }
                case TASK_STREAM_SWEEP -> {
                    assert rightStreamPipeline != null;
                    if (sweep == null) {
                        sweep = new NativeSweep(leftSweep, rightSweep, keys, memory, false, true, false);
                    }
                    if (!isSweepOpen) {
                        sweep.open(context.getMemoryTracker());
                        sweep.openSymbols(left.getPipeline(), input.rightBuild);
                        isSweepOpen = true;
                    }
                    if (streamJoin == 0) {
                        try (AsofSide.Description desc = asof.describe()) {
                            streamJoin = NativeSweepJoins.createAsof(
                                    sweep.getAddress(),
                                    Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP, context.getMemoryTracker()),
                                    desc.address
                            );
                        }
                    }
                    NativeSlices.beginRange(leftSlices, Long.MIN_VALUE, Long.MAX_VALUE, true);
                }
                case TASK_RANGE_PHASE0 -> {
                    if (rangeDriver == 0) {
                        rangeDriver = rangeDriverState.open(context);
                    }
                    final long lFrom = input.rangeLeftFrom.getQuick(rangeIdx);
                    final long lTo = input.rangeLeftTo.getQuick(rangeIdx);
                    NativeSlices.beginRange(leftSlices, lFrom, lTo, rangeIdx == 0);
                }
                case TASK_RANGE_PHASE1, TASK_RANGE_FOLD -> {
                    if (rangeDriver == 0) {
                        rangeDriver = rangeDriverState.open(context);
                    }
                }
                default -> {
                }
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            try {
                reportRangeRowsRead();
                reportTableRowsRead();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if (streamJoin != 0) {
                NativeSweepJoins.destroyAsof(streamJoin);
                streamJoin = 0;
            }
            rangeDriver = 0;
            tableAsofDriver = 0;
            leftSlices = 0;
            rangeDriverState.release();
            tableAsofState.release();
            leftSlicesState.release();
            deferredError.clear();
            leftBatch = null;
            batchByteLimit = 0;
            tableSearchRowBytes = 0;
            lastLimitedSliceRows = 0;
            tableSearchRowOffset = 0;
            tableSearchSliceRows = 0;
            taskKind = TASK_NONE;
            metrics = null;
            context = null;
            failure = leftNativeBatch.release(failure);
            isSweepOpen = false;
            if (sweep != null) {
                failure = sweep.release(failure);
            }
            failure = releaseRetainedLeft(failure);
            failure = output.release(failure);
            failure = pool.release(failure);
            failure = masterOutCols.release(failure);
            failure = slaveOutCols.release(failure);
            if (rightFrameReader != null) {
                failure = rightFrameReader.release(failure);
            }
            failure = left.releaseCopied(failure);
            return left.getPipeline().release(failure);
        }

        @Override
        public void setBatchByteLimit(long bytes) {
            batchByteLimit = bytes;
            left.getPipeline().setBatchByteLimit(bytes);
            if (rightStreamPipeline != null) {
                rightStreamPipeline.setBatchByteLimit(bytes);
            }
        }

        private int limitedSliceRows(int remaining) {
            if (batchByteLimit <= 0) {
                return remaining;
            }
            int maxRows = tableSearchRowBytes > 0
                    ? (int) Math.clamp(batchByteLimit / tableSearchRowBytes, 1L, BatchRuntime.BATCH_ROW_COUNT)
                    : FIRST_LIMITED_BATCH_ROWS;
            if (lastLimitedSliceRows > 0) {
                final int growthCap = Math.min(BatchRuntime.BATCH_ROW_COUNT, Math.max(FIRST_LIMITED_BATCH_ROWS, lastLimitedSliceRows * 2));
                maxRows = Math.min(maxRows, growthCap);
            }
            final int sliceRows = Math.min(remaining, maxRows);
            lastLimitedSliceRows = sliceRows;
            return sliceRows;
        }

        private void updateRowBytesEstimate(long rightWritten, long leftCopiedBytes, int rowCount) {
            if (batchByteLimit <= 0 || rowCount <= 0) {
                return;
            }
            final long totalWritten = rightWritten + leftCopiedBytes;
            final long measured = Math.max(1L, (totalWritten + rowCount - 1L) / rowCount);
            tableSearchRowBytes = tableSearchRowBytes == 0
                    ? measured
                    : Math.max(measured, tableSearchRowBytes >>> 1);
        }

        private void flushOpenRangeFrameIfLimited(long joinPtr) {
            if (rightFrameReader != null && rightFrameReader.isLimited()
                    && input.rightTable != null && input.rightTable.getAddressCache().hasDecodedFrames()) {
                NativeTimeJoins.rangeFlushOpenFrame(rangeDriver, joinPtr);
            }
        }

        private @Nullable BatchView nextLeftBatch() {
            left.enterStep(leftSlices);
            try {
                return left.getPipeline().next();
            } finally {
                left.exitStep();
            }
        }

        private @Nullable BatchView nextRangePhase0() {
            final long joinPtr = input.rangeJoin;
            final long rightTablePtr = rightFrameReader != null ? rightFrameReader.getRows() : 0;
            final long rightStorePtr = input.rightBuild != null ? input.rightBuild.getStore() : 0;

            if (!isPhase0Begun) {
                final long rFrom = input.rangeRightFrom.getQuick(rangeIdx);
                final long rTo = input.rangeRightTo.getQuick(rangeIdx);
                final boolean isFirstNoPrefix = rangeIdx == 0 && !input.hasPrefix;
                final boolean isLastRange = rangeIdx + 1 == input.totalRanges;
                NativeTimeJoins.rangeBeginPhase0(
                        rangeDriver,
                        joinPtr,
                        rightTablePtr,
                        rightStorePtr,
                        slotIdx,
                        rFrom,
                        rTo,
                        isFirstNoPrefix,
                        isLastRange
                );
                isPhase0Begun = true;
            }

            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                if (!isLeftDone && leftBatch == null) {
                    try {
                        leftBatch = nextLeftBatch();
                        if (leftBatch == null) {
                            isLeftDone = true;
                        } else {
                            leftBatch = retainLeftIfTransient(leftBatch);
                            tableSearchRowOffset = 0;
                            tableSearchSliceRows = 0;
                            isBatchBegun = false;
                        }
                    } catch (QueryPendingException pending) {
                        flushOpenRangeFrameIfLimited(joinPtr);
                        throw pending;
                    }
                }
                if (isLeftDone) {
                    // Finish sweeping remaining right rows up to rightToIncl and publish slot!
                    if (rightFrameReader != null) {
                        rightFrameReader.enterStep();
                    }
                    try {
                        if (rightFrameReader != null && rightFrameReader.takeReleased()) {
                            NativeTimeJoins.rangeCloseFrame(rangeDriver);
                        }
                        while (true) {
                            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            final int step = NativeTimeJoins.rangeFinishPhase0(rangeDriver, joinPtr, rightTablePtr, rightStorePtr);
                            if (step == NativeTimeJoins.RANGE_STEP_NEED_FRAME) {
                                assert rightFrameReader != null;
                                final int wanted = NativeTimeJoins.rangeWantedFrame(rangeDriver);
                                try {
                                    NativeTimeJoins.rangeOpenFrame(rangeDriver, joinPtr, rightTablePtr, rightFrameReader.openFrame(wanted));
                                } catch (QueryPendingException pending) {
                                    flushOpenRangeFrameIfLimited(joinPtr);
                                    throw pending;
                                }
                            } else {
                                reportRangeRowsRead();
                                taskKind = TASK_NONE;
                                return null;
                            }
                        }
                    } finally {
                        if (rightFrameReader != null) {
                            rightFrameReader.exitStep();
                        }
                    }
                }

                // Process `leftBatch`!
                assert leftBatch != null;
                if (!isBatchBegun) {
                    final int remaining = leftBatch.getRowCount() - tableSearchRowOffset;
                    final int sliceRows = limitedSliceRows(remaining);
                    tableSearchSliceRows = sliceRows;
                    NativeTimeJoins.rangeBeginBatch(
                            rangeDriver,
                            joinPtr,
                            rightTablePtr,
                            leftNativeBatch.describe(leftBatch, tableSearchRowOffset),
                            leftNativeBatch.getColumnCount(),
                            sliceRows
                    );
                    isBatchBegun = true;
                }
                final NativeOutputs nativeOut = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
                final long outAddr = nativeOut.getAddress();
                if (rightFrameReader != null) {
                    rightFrameReader.enterStep();
                }
                final int step;
                try {
                    if (rightFrameReader != null && rightFrameReader.takeReleased()) {
                        NativeTimeJoins.rangeCloseFrame(rangeDriver);
                    }
                    while (true) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        final int s = NativeTimeJoins.rangeStepBatch(rangeDriver, joinPtr, rightTablePtr, rightStorePtr, outAddr);
                        if (s == NativeTimeJoins.RANGE_STEP_NEED_FRAME) {
                            assert rightFrameReader != null;
                            final int wanted = NativeTimeJoins.rangeWantedFrame(rangeDriver);
                            try {
                                NativeTimeJoins.rangeOpenFrame(rangeDriver, joinPtr, rightTablePtr, rightFrameReader.openFrame(wanted));
                            } catch (QueryPendingException pending) {
                                flushOpenRangeFrameIfLimited(joinPtr);
                                throw pending;
                            }
                        } else {
                            step = s;
                            break;
                        }
                    }
                    // Under a memory limit with decoded Parquet frames, BatchDriver may evict decoded right
                    // frames once we return a batch. Snapshot any live raw frame row indices into slot.kept and
                    // close the open frame BEFORE exitStep() only when returning output (skip on RANGE_STEP_DONE
                    // since the loop continues directly without yielding to BatchDriver).
                    if (step != NativeTimeJoins.RANGE_STEP_DONE) {
                        flushOpenRangeFrameIfLimited(joinPtr);
                    }
                } finally {
                    if (rightFrameReader != null) {
                        rightFrameReader.exitStep();
                    }
                }
                reportRangeRowsRead();
                final BatchView completedLeft = leftBatch;
                final int sliceStart = tableSearchRowOffset;
                final int sliceRows = tableSearchSliceRows;
                tableSearchRowOffset += sliceRows;
                tableSearchSliceRows = 0;
                isBatchBegun = false;

                if (step == NativeTimeJoins.RANGE_STEP_DONE) {
                    if (tableSearchRowOffset >= completedLeft.getRowCount()) {
                        leftBatch = null;
                        tableSearchRowOffset = 0;
                    }
                    continue;
                }
                final int rowCount = NativeRowBatch.rowCount(outAddr);
                final long failure = NativeRowBatch.failure(outAddr);
                if (failure != 0 || tableSearchRowOffset >= completedLeft.getRowCount()) {
                    leftBatch = null;
                    tableSearchRowOffset = 0;
                }
                if (failure != 0) {
                    BatchOperator.deferRowError(deferredError, rowCount, NativeExpressions.cellError(failure));
                }
                final int masterCount = masterColumns.size();
                final long leftCopiedBytes;
                if (step == NativeTimeJoins.RANGE_STEP_HAS_DIRECT_OUTPUT) {
                    leftCopiedBytes = publishLeftColumns(completedLeft, sliceStart, rowCount);
                    slaveOutCols.publish(nativeOut, 0, output, masterCount);
                    attachRightSymbolOwner(masterCount);
                    slaveOutCols.remapWrappedKeys(completedLeft, sliceStart, output, masterCount, rowCount);
                } else if (step == NativeTimeJoins.RANGE_STEP_HAS_PARTIAL_OUTPUT) {
                    assert !slaveOutCols.hasWrappedKeys();
                    leftCopiedBytes = publishPickedLeftColumns(completedLeft, sliceStart, sliceRows, nativeOut, rowCount);
                    slaveOutCols.publish(nativeOut, masterCount, output, masterCount);
                    attachRightSymbolOwner(masterCount);
                } else {
                    assert !slaveOutCols.hasWrappedKeys();
                    leftCopiedBytes = 0;
                    masterOutCols.publish(nativeOut, 0, output, 0);
                    slaveOutCols.publish(nativeOut, masterCount, output, masterCount);
                    attachSymbolOwners(masterCount);
                }
                updateRowBytesEstimate(NativeRowBatch.writtenBytes(outAddr), leftCopiedBytes, rowCount);
                output.setRowCount(rowCount);
                return output;
            }
        }

        private @Nullable BatchView nextRangeFold() {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            final long joinPtr = input.rangeJoin;
            final long rightTablePtr = rightFrameReader != null ? rightFrameReader.getRows() : 0;
            final long rightStorePtr = input.rightBuild != null ? input.rightBuild.getStore() : 0;
            final NativeOutputs nativeOut = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            NativeTimeJoins.rangeBeginPhase1(rangeDriver, joinPtr, FOLD_TASK_BASE + slotIdx);
            NativeTimeJoins.rangeStepPhase1(rangeDriver, joinPtr, rightTablePtr, rightStorePtr, nativeOut.getAddress());
            taskKind = TASK_NONE;
            return null;
        }

        private @Nullable BatchView nextRangePhase1() {
            final long joinPtr = input.rangeJoin;
            final long rightTablePtr = rightFrameReader != null ? rightFrameReader.getRows() : 0;
            final long rightStorePtr = input.rightBuild != null ? input.rightBuild.getStore() : 0;

            if (!isPhase1Begun) {
                NativeTimeJoins.rangeBeginPhase1(rangeDriver, joinPtr, slotIdx);
                isPhase1Begun = true;
            }

            final NativeOutputs nativeOut = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            final long outAddr = nativeOut.getAddress();
            final boolean needRightStep = rightFrameReader != null && input.hasPrefix;
            if (needRightStep) {
                rightFrameReader.enterStep();
            }
            final int step;
            try {
                if (needRightStep && rightFrameReader.takeReleased()) {
                    NativeTimeJoins.rangeCloseFrame(rangeDriver);
                }
                while (true) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    final int s = NativeTimeJoins.rangeStepPhase1(rangeDriver, joinPtr, rightTablePtr, rightStorePtr, outAddr);
                    if (s == NativeTimeJoins.RANGE_STEP_NEED_FRAME) {
                        assert rightFrameReader != null;
                        final int wanted = NativeTimeJoins.rangeWantedFrame(rangeDriver);
                        NativeTimeJoins.rangeOpenFrame(rangeDriver, joinPtr, rightTablePtr, rightFrameReader.openFrame(wanted));
                    } else {
                        step = s;
                        break;
                    }
                }
            } finally {
                if (needRightStep) {
                    rightFrameReader.exitStep();
                }
            }
            reportRangeRowsRead();
            if (step == NativeTimeJoins.RANGE_STEP_DONE) {
                taskKind = TASK_NONE;
                return null;
            }
            final int rowCount = NativeRowBatch.rowCount(outAddr);
            final long failure = NativeRowBatch.failure(outAddr);
            if (failure != 0) {
                BatchOperator.deferRowError(deferredError, rowCount, NativeExpressions.cellError(failure));
            }
            final int masterCount = masterColumns.size();
            assert !slaveOutCols.hasWrappedKeys();
            masterOutCols.publish(nativeOut, 0, output, 0);
            slaveOutCols.publish(nativeOut, masterCount, output, masterCount);
            attachSymbolOwners(masterCount);
            output.setRowCount(rowCount);
            return output;
        }

        private @Nullable BatchView nextStreamSweep() {
            assert sweep != null && rightStreamPipeline != null;
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (leftBatch == null) {
                leftBatch = nextLeftBatch();
                if (leftBatch == null) {
                    rightStreamPipeline.stop();
                    taskKind = TASK_NONE;
                    return null;
                }
                leftBatch = retainLeftIfTransient(leftBatch);
                streamRow = 0;
                isStreamBegun = false;
            }
            if (!isStreamBegun) {
                final int remaining = leftBatch.getRowCount() - streamRow;
                final int sliceRows = limitedSliceRows(remaining);
                NativeSweepJoins.beginAsof(
                        streamJoin,
                        sweep.describeLeft(leftBatch, streamRow),
                        sweep.getColumnCount(false),
                        sliceRows
                );
                isStreamBegun = true;
            }
            final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            while (NativeSweepJoins.nextAsof(streamJoin, rows.getAddress()) == NativeRowBatch.PROGRESS_NEEDS_INPUT) {
                if (NativeSweepJoins.matchedAsof(streamJoin) > 0) {
                    NativeSweepJoins.cutAsof(streamJoin, rows.getAddress());
                    break;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                final BatchView rightBatch = rightStreamPipeline.next();
                if (rightBatch == null) {
                    NativeSweepJoins.finishAsof(streamJoin);
                } else {
                    NativeSweepJoins.pushAsof(
                            streamJoin,
                            sweep.describeKept(true, rightBatch, rightStreamPipeline.retainsNativePages()),
                            sweep.getColumnCount(true),
                            sweep.getLasting(true),
                            rightBatch.getRowCount()
                    );
                    if (NativeSweepJoins.hasNullTime(streamJoin)) {
                        throw nullSlaveTimestamp();
                    }
                }
            }
            final BatchView completed = leftBatch;
            final int sliceStart = streamRow;
            final int rowCount = NativeRowBatch.rowCount(rows.getAddress());
            final long failure = NativeRowBatch.failure(rows.getAddress());
            streamRow += rowCount;
            isStreamBegun = false;
            if (failure != 0 || streamRow >= completed.getRowCount()) {
                leftBatch = null;
                streamRow = 0;
            }
            if (failure != 0) {
                BatchOperator.deferRowError(deferredError, rowCount, NativeExpressions.cellError(failure));
            }
            final long leftCopiedBytes = publishLeftColumns(completed, sliceStart, rowCount);
            sweep.publishRight(rows, sweep.getColumnCount(false), output);
            sweep.remapRightWrappedKeys(completed, sliceStart, output, rowCount);
            updateRowBytesEstimate(NativeRowBatch.writtenBytes(rows.getAddress()), leftCopiedBytes, rowCount);
            output.setRowCount(rowCount);
            return output;
        }

        private @Nullable BatchView nextTableSearch() {
            assert rightFrameReader != null;
            if (leftBatch == null) {
                leftBatch = nextLeftBatch();
                if (leftBatch == null) {
                    reportTableRowsRead();
                    taskKind = TASK_NONE;
                    return null;
                }
                leftBatch = retainLeftIfTransient(leftBatch);
                tableSearchRowOffset = 0;
                tableSearchSliceRows = 0;
                isBatchBegun = false;
            }
            final NativeOutputs nativeOut = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            final long outAddr = nativeOut.getAddress();
            rightFrameReader.enterStep();
            try {
                if (rightFrameReader.takeReleased()) {
                    NativeTimeJoins.closeAsofFrame(tableAsofDriver);
                }
                final long rowsPtr = rightFrameReader.getRows();
                if (!isBatchBegun) {
                    final int remaining = leftBatch.getRowCount() - tableSearchRowOffset;
                    final int sliceRows = limitedSliceRows(remaining);
                    tableSearchSliceRows = sliceRows;
                    NativeTimeJoins.beginTableAsof(
                            tableAsofDriver,
                            rowsPtr,
                            leftNativeBatch.describe(leftBatch, tableSearchRowOffset),
                            leftNativeBatch.getColumnCount(),
                            sliceRows
                    );
                    isBatchBegun = true;
                }
                while (true) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    final int progress = NativeTimeJoins.nextTableAsof(tableAsofDriver, rowsPtr, outAddr);
                    if (progress == NativeRowBatch.PROGRESS_NEEDS_INPUT) {
                        final int wanted = (int) NativeTimeJoins.asofFrame(tableAsofDriver);
                        NativeTimeJoins.openAsofFrame(tableAsofDriver, rowsPtr, rightFrameReader.openFrame(wanted));
                    } else if (progress == NativeRowBatch.PROGRESS_EVALUATE) {
                        NativeTimeJoins.resolveAsof(tableAsofDriver, rightFrameReader.evaluate(nativeOut));
                    } else {
                        break;
                    }
                }
            } finally {
                rightFrameReader.exitStep();
            }
            reportTableRowsRead();
            final BatchView completed = leftBatch;
            final int sliceStart = tableSearchRowOffset;
            final int rowCount = NativeRowBatch.rowCount(outAddr);
            final long failure = NativeRowBatch.failure(outAddr);
            tableSearchRowOffset += tableSearchSliceRows;
            tableSearchSliceRows = 0;
            isBatchBegun = false;
            if (failure != 0 || tableSearchRowOffset >= completed.getRowCount()) {
                leftBatch = null;
                tableSearchRowOffset = 0;
            }
            if (failure != 0) {
                BatchOperator.deferRowError(deferredError, rowCount, NativeExpressions.cellError(failure));
            }
            final int masterCount = masterColumns.size();
            final long leftCopiedBytes = publishLeftColumns(completed, sliceStart, rowCount);
            slaveOutCols.publish(nativeOut, leftNativeBatch.getColumnCount(), output, masterCount);
            attachRightSymbolOwner(masterCount);
            slaveOutCols.remapWrappedKeys(completed, sliceStart, output, masterCount, rowCount);
            updateRowBytesEstimate(NativeRowBatch.writtenBytes(outAddr), leftCopiedBytes, rowCount);
            output.setRowCount(rowCount);
            return output;
        }

        private static boolean canRetainColumn(ColumnView src, int type) {
            return src.canRetain()
                    || (ColumnType.tagOf(type) == ColumnType.RECORD
                    && !src.isTransient()
                    && !src.hasRowErrors()
                    && (src.getIndexAddress() == 0 || src.getMappingOwner() != null));
        }

        private long publishLeftColumns(BatchView source, int rowOffset, int rowCount) {
            final BufferOwner leftSymbolOwner = left.getTable().getSymbolOwner();
            long copiedBytes = 0;
            for (int i = 0, n = masterColumns.size(); i < n; i++) {
                final int srcIdx = masterColumns.getQuick(i);
                final ColumnView src = source.getColumn(srcIdx);
                final ColumnView dst = output.getColumn(i);
                final int type = asof.metadata().getColumnType(srcIdx);
                if (canRetainColumn(src, type)) {
                    dst.copyFrom(src, rowOffset);
                } else if (src.getLayout() == ColumnView.LAYOUT_ABSENT && !src.hasRowErrors()) {
                    dst.ofAbsent();
                } else {
                    final ColumnBuffer buffer = output.getBuffer(i, type, rowCount);
                    buffer.clear();
                    buffer.appendColumnKeepingErrors(src, rowOffset, rowOffset + rowCount, 0, false);
                    copiedBytes += buffer.getAppendedBytes();
                    final SymbolTable symbols = src.getSymbolTable();
                    buffer.publish(dst, symbols != null ? symbols : masterOutCols.getSymbolTable(i));
                    if (dst.getSymbolTable() != null) {
                        final BufferOwner owner = src.getSymbolOwner();
                        dst.setSymbolOwner(owner != null ? owner : leftSymbolOwner);
                    }
                }
            }
            return copiedBytes;
        }

        private long publishPickedLeftColumns(BatchView source, int rowOffset, int sliceRows, NativeOutputs nativeOut, int rowCount) {
            final long outAddr = nativeOut.getAddress();
            final BufferOwner leftSymbolOwner = left.getTable().getSymbolOwner();
            long copiedBytes = 0;
            for (int i = 0, n = masterColumns.size(); i < n; i++) {
                final int srcIdx = masterColumns.getQuick(i);
                final ColumnView rawSrc = source.getColumn(srcIdx);
                final ColumnView src;
                if (rowOffset > 0) {
                    sliceScratch.copyFrom(rawSrc, rowOffset);
                    src = sliceScratch;
                } else {
                    src = rawSrc;
                }
                final ColumnView dst = output.getColumn(i);
                final int type = asof.metadata().getColumnType(srcIdx);
                final long descAddr = NativeRowBatch.column(outAddr, i);
                if (canRetainColumn(src, type)) {
                    dst.ofPicked(src, sliceRows, descAddr, nativeOut.allocation);
                } else if (src.getLayout() == ColumnView.LAYOUT_ABSENT && !src.hasRowErrors()) {
                    dst.ofAbsent();
                } else {
                    pickedScratch.ofPicked(src, sliceRows, descAddr, null);
                    final ColumnBuffer buffer = output.getBuffer(i, type, rowCount);
                    buffer.clear();
                    buffer.appendColumnKeepingErrors(pickedScratch, 0, rowCount, 0, false);
                    copiedBytes += buffer.getAppendedBytes();
                    final SymbolTable symbols = src.getSymbolTable();
                    buffer.publish(dst, symbols != null ? symbols : masterOutCols.getSymbolTable(i));
                    if (dst.getSymbolTable() != null) {
                        final BufferOwner owner = src.getSymbolOwner();
                        dst.setSymbolOwner(owner != null ? owner : leftSymbolOwner);
                    }
                }
            }
            return copiedBytes;
        }

        private BatchView retainLeftIfTransient(BatchView source) {
            if (source.canRetainColumns()) {
                return source;
            }
            if (source.deferredProjection != null) {
                source = leftNativeBatch.materialize(source);
            }
            final int colCount = asof.metadata().getColumnCount();
            if (retainedLeft == null) {
                retainedLeft = new BatchView(colCount, BatchRuntime.BATCH_ROW_COUNT, pool);
            }
            if (!isRetainedLeftOpen) {
                retainedLeft.open(context.getMemoryTracker());
                isRetainedLeftOpen = true;
            }
            final int rowCount = source.getRowCount();
            final BufferOwner leftSymbolOwner = left.getTable().getSymbolOwner();
            for (int i = 0; i < colCount; i++) {
                final ColumnView src = source.getColumn(i);
                final ColumnView dst = retainedLeft.getColumn(i);
                final int type = asof.metadata().getColumnType(i);
                if (canRetainColumn(src, type)) {
                    dst.copyFrom(src);
                } else if (src.getLayout() == ColumnView.LAYOUT_ABSENT && !src.hasRowErrors()) {
                    dst.ofAbsent();
                } else {
                    final ColumnBuffer buffer = retainedLeft.getBuffer(i, type, rowCount);
                    buffer.clear();
                    buffer.appendColumnKeepingErrors(src, 0, rowCount, 0, false);
                    SymbolTable symbols = src.getSymbolTable();
                    if (symbols == null && ColumnType.isSymbol(type)) {
                        symbols = left.getPipeline().getSymbolTable(i);
                    }
                    buffer.publish(dst, symbols);
                    if (symbols != null) {
                        final BufferOwner owner = src.getSymbolOwner();
                        dst.setSymbolOwner(owner != null ? owner : leftSymbolOwner);
                    }
                }
            }
            retainedLeft.setRowCount(rowCount);
            return retainedLeft;
        }

        private @Nullable Throwable releaseRetainedLeft(@Nullable Throwable failure) {
            isRetainedLeftOpen = false;
            if (retainedLeft != null) {
                failure = retainedLeft.release(failure);
            }
            return failure;
        }

        private void attachRightSymbolOwner(int masterCount) {
            if (rightFrameReader != null) {
                final BufferOwner rightOwner = rightFrameReader.getSymbolOwner();
                if (rightOwner != null) {
                    for (int i = masterCount, n = output.getColumnCount(); i < n; i++) {
                        final ColumnView col = output.getColumn(i);
                        if (col.getSymbolTable() != null) {
                            col.setSymbolOwner(rightOwner);
                        }
                    }
                }
            }
        }

        private void attachSymbolOwners(int masterCount) {
            final BufferOwner leftOwner = left.getTable().getSymbolOwner();
            if (leftOwner != null) {
                for (int i = 0; i < masterCount; i++) {
                    final ColumnView col = output.getColumn(i);
                    if (col.getSymbolTable() != null) {
                        col.setSymbolOwner(leftOwner);
                    }
                }
            }
            attachRightSymbolOwner(masterCount);
        }

        private void openSymbols(BatchOpen ignored) {
            final SymbolTableSource leftSyms = left.getPipeline();
            final SymbolTableSource rightSyms = rightFrameReader != null
                    ? rightFrameReader.getSymbols()
                    : input.rightBuild;
            masterOutCols.open(leftSyms, null);
            slaveOutCols.open(rightSyms, input.rightBuild != null ? input.rightBuild.getRecords() : null, leftSyms);
        }

        private void reportRangeRowsRead() {
            if (metrics != null && rangeDriver != 0) {
                final long read = NativeTimeJoins.rangeRowsRead(rangeDriver);
                if (read > reportedRangeRowsRead) {
                    metrics.addMetric(PlanAnalysis.Metric.SEARCHED_ROWS, read - reportedRangeRowsRead);
                    reportedRangeRowsRead = read;
                }
            }
        }

        private void reportTableRowsRead() {
            if (metrics != null && tableAsofDriver != 0) {
                final long read = NativeTimeJoins.asofRowsRead(tableAsofDriver);
                if (read > reportedTableRowsRead) {
                    metrics.addMetric(PlanAnalysis.Metric.SEARCHED_ROWS, read - reportedTableRowsRead);
                    reportedTableRowsRead = read;
                }
            }
        }
    }
}
