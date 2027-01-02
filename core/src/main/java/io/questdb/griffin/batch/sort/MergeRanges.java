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

import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.nanotime.Nanos;
import org.jetbrains.annotations.Nullable;

/**
 * Multi-branch quantile range splitter and {@code O(K log N)} rank-window seeker for {@link ParallelMergeInput}:
 * partitions {@code K} ordered {@link FrameTable} branches into disjoint, contiguous timestamp ranges so every row
 * with output timestamp {@code T} across all branches lands in the exact same range {@code r} (in ascending or
 * descending order).
 * <p>
 * When a downstream {@link BatchLimit} supplies a global rank window {@code [limitLo, limitHi)} over row-preserving
 * seekable branches, {@link #prepare} finds the exact inclusive output timestamp bounds {@code [windowMinTs, windowMaxTs]}
 * and the leading tie-bucket skip {@code residualSkip} via a two-phase K-way binary search:
 * <ol>
 *     <li>Phase 1 narrows {@code [boundLo, boundHi]} using partition ceilings and Parquet row-group min/max metadata
 *         with zero partition opens and zero Parquet decodes.</li>
 *     <li>Phase 2 refines inside {@code [boundLo, boundHi]} by opening only the straddling native partition(s) or
 *         lazily decoding only the single timestamp column of the straddling Parquet row group(s), caching each
 *         decoded buffer for the duration of the seek and freeing it immediately once range borders are computed.</li>
 * </ol>
 * Both seeking and quantile sampling are resumable across {@link QueryPendingException}.
 */
final class MergeRanges implements QuietCloseable {
    static final int MAX_MERGE_RANGES = 256;
    static final long PARALLEL_MERGE_MIN_ROWS = 65_536L;
    static final int SAMPLES_PER_RANGE = 16;
    static final long TARGET_RANGE_ROWS = 65_536L;

    private static final int SEEK_CLIP = 4;
    private static final int SEEK_HI_EXACT = 3;
    private static final int SEEK_HI_PHASE1 = 2;
    private static final int SEEK_LO_EXACT = 1;
    private static final int SEEK_LO_PHASE1 = 0;

    private static final int STATE_DONE = 3;
    private static final int STATE_INIT = 0;
    private static final int STATE_SAMPLE = 2;
    private static final int STATE_SEEK = 1;

    private final LongList borders = new LongList();
    private final LongList branchClipHi = new LongList();
    private final LongList branchClipLo = new LongList();
    private final ObjList<IntList> branchNonEmptyFrames;
    private final ObjList<LongList> branchPrefixRows;
    private final LongList branchRows = new LongList();
    private final boolean isAscending;
    private final boolean isOutputNano;
    private final ObjList<ParquetTsCache> parquetCaches;
    private final LongList samples = new LongList();
    private final ObjList<FrameTable> tables;

    // Resumable prepare() state across QueryPendingException.
    private int curFrame;
    private long curFrameStart;
    private long effectiveHi;
    private boolean hasRowLimit;
    private long limitLo;
    private long rankHi;
    private long rankLo;
    private int rangeCount;
    private long residualSkip;
    private int sampleBranch;
    private int sampleIndex;
    private long samplingTotalRows;
    private long searchHi;
    private long searchLo;
    private int seekStep;
    private int state = STATE_INIT;
    private long tHi;
    private long tLo;
    private int targetRanges;
    private long totalRows;
    private int totalSamples;
    private long windowMaxTs = Long.MAX_VALUE;
    private long windowMinTs = Long.MIN_VALUE;
    private long windowRows;

    MergeRanges(ObjList<FrameTable> tables, boolean isAscending, boolean isOutputNano) {
        this.tables = tables;
        this.isAscending = isAscending;
        this.isOutputNano = isOutputNano;
        final int branchCount = tables.size();
        this.branchNonEmptyFrames = new ObjList<>(branchCount);
        this.branchPrefixRows = new ObjList<>(branchCount);
        this.parquetCaches = new ObjList<>(branchCount);
        for (int b = 0; b < branchCount; b++) {
            branchNonEmptyFrames.add(new IntList());
            branchPrefixRows.add(new LongList());
            parquetCaches.add(null);
        }
    }

    /**
     * Largest timestamp in a branch's native unit whose converted output timestamp is {@code <= outTs}.
     */
    static long atOrBelow(long outTs, boolean isBranchNano, boolean isOutputNano) {
        if (outTs == Long.MIN_VALUE) {
            return Long.MIN_VALUE;
        }
        if (outTs == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        return beforeBorder(outTs + 1L, isBranchNano, isOutputNano);
    }

    /**
     * Largest timestamp in a branch's native unit whose converted output timestamp is strictly less than
     * {@code border}, guaranteeing every row that casts to the same output timestamp lands in the exact same merge
     * range across all branches.
     */
    static long beforeBorder(long border, boolean isBranchNano, boolean isOutputNano) {
        if (border == Long.MIN_VALUE) {
            return Long.MIN_VALUE;
        }
        if (isBranchNano == isOutputNano) {
            return border - 1L;
        }
        assert isBranchNano && !isOutputNano : "parallel merge does not widen TIMESTAMP to TIMESTAMP_NS";
        // Branch is TIMESTAMP_NS (ns), output is TIMESTAMP (us): ns / 1000 < border (truncating toward zero)
        if (border > 0) {
            return border > Long.MAX_VALUE / Nanos.MICRO_NANOS ? Long.MAX_VALUE : border * Nanos.MICRO_NANOS - 1L;
        }
        final long prevUs = border - 1L;
        return prevUs < Long.MIN_VALUE / Nanos.MICRO_NANOS ? Long.MIN_VALUE : prevUs * Nanos.MICRO_NANOS;
    }

    static long toOutputTime(long tableTime, boolean isBranchNano, boolean isOutputNano) {
        if (isBranchNano == isOutputNano || tableTime == Numbers.LONG_NULL) {
            return tableTime;
        }
        assert isBranchNano && !isOutputNano : "parallel merge does not widen TIMESTAMP to TIMESTAMP_NS";
        // Narrowing TIMESTAMP_NS -> TIMESTAMP (matches CommonUtils.nanosToMicros truncation toward zero)
        return tableTime / Nanos.MICRO_NANOS;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    /**
     * Exclusive lower bound of range {@code range} in the timestamp unit of branch {@code branch}.
     */
    long getFrom(int branch, int range) {
        final int sub = isAscending ? range : rangeCount - 1 - range;
        final boolean isBranchNano = tables.getQuick(branch).isNano();
        if (sub == 0) {
            return windowMinTs == Long.MIN_VALUE
                    ? Long.MIN_VALUE
                    : beforeBorder(windowMinTs, isBranchNano, isOutputNano);
        }
        return beforeBorder(borders.getQuick(sub - 1), isBranchNano, isOutputNano);
    }

    /**
     * Leading rows inside range {@code 0}'s boundary tie bucket to skip in {@link BatchMerge}.
     */
    long getResidualSkip() {
        return residualSkip;
    }

    /**
     * Inclusive upper bound of range {@code range} in the timestamp unit of branch {@code branch}.
     */
    long getTo(int branch, int range) {
        final int sub = isAscending ? range : rangeCount - 1 - range;
        final boolean isBranchNano = tables.getQuick(branch).isNano();
        if (sub == rangeCount - 1) {
            return windowMaxTs == Long.MAX_VALUE
                    ? Long.MAX_VALUE
                    : atOrBelow(windowMaxTs, isBranchNano, isOutputNano);
        }
        return beforeBorder(borders.getQuick(sub), isBranchNano, isOutputNano);
    }

    /**
     * Exact row count of the active rank window ({@code effectiveHi - limitLo}), or {@code totalRows} when unlimited.
     */
    long getWindowRows() {
        return windowRows;
    }

    /**
     * Whether range {@code range} owns NULL ({@link Long#MIN_VALUE}) timestamps.
     */
    boolean hasNulls(int range) {
        final int sub = isAscending ? range : rangeCount - 1 - range;
        return sub == 0 && windowMinTs == Long.MIN_VALUE;
    }

    /**
     * Computes merge ranges for the open tables, optionally seeking to global rank window {@code [limitLo, limitHi)},
     * resuming seamlessly if any partition open suspends with {@link QueryPendingException}.
     */
    int prepare(
            int activeDriverCount,
            boolean isFixed,
            boolean hasRowLimit,
            long limitLo,
            long limitHi,
            @Nullable MemoryTracker tracker,
            @Nullable BatchTestHooks.PendingInjection pendingInjection
    ) {
        if (state == STATE_DONE) {
            return rangeCount;
        }
        if (state == STATE_INIT) {
            initPrepare(activeDriverCount, isFixed, hasRowLimit, limitLo, limitHi);
            if (state == STATE_DONE) {
                return rangeCount;
            }
        }
        if (state == STATE_SEEK) {
            runSeek(activeDriverCount, isFixed, tracker, pendingInjection);
            if (state == STATE_DONE) {
                return rangeCount;
            }
        }
        assert state == STATE_SAMPLE;
        return runSample(pendingInjection);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseParquetCaches(failure);
        resetStateOnly();
        return failure;
    }

    void reset() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    private static int binarySearchLongArrayLE(long addr, int len, long threshold) {
        int lo = 0;
        int hi = len;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (Unsafe.getLong(addr + ((long) mid << 3)) <= threshold) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static long frameMaxBound(
            FrameTable table,
            ConcurrentTimeFrameState frames,
            PageFrameAddressCache addresses,
            int frame,
            long frameRows
    ) {
        if (addresses.getFrameFormat(frame) == PartitionFormat.PARQUET) {
            final long rgMax = table.parquetMaxTime(addresses, frame);
            if (rgMax != Long.MAX_VALUE) {
                return rgMax;
            }
        } else {
            final int part = frames.getFramePartitionIndexes().get(frame);
            if (frames.isPartitionOpened(part)) {
                final long page = addresses.getPageAddresses().get(
                        addresses.toColumnOffset(frame) + table.getScan().getMetadata().getTimestampIndex()
                );
                if (page == 0) {
                    return Long.MIN_VALUE;
                }
                return Unsafe.getLong(page + ((frameRows - 1L) << 3));
            }
        }
        assert table.isDesignatedTimestamp();
        final int part = frames.getFramePartitionIndexes().get(frame);
        final long ceiling = frames.getPartitionCeilings().getQuick(part);
        return ceiling != Long.MAX_VALUE && ceiling != Long.MIN_VALUE ? ceiling - 1L : Long.MAX_VALUE;
    }

    private static long frameMinBound(
            FrameTable table,
            ConcurrentTimeFrameState frames,
            PageFrameAddressCache addresses,
            int frame
    ) {
        if (addresses.getFrameFormat(frame) == PartitionFormat.PARQUET) {
            final long rgMin = table.parquetMinTime(addresses, frame);
            if (rgMin != Numbers.LONG_NULL) {
                return rgMin;
            }
        } else {
            final int part = frames.getFramePartitionIndexes().get(frame);
            if (frames.isPartitionOpened(part)) {
                final long page = addresses.getPageAddresses().get(
                        addresses.toColumnOffset(frame) + table.getScan().getMetadata().getTimestampIndex()
                );
                return page == 0 ? Long.MIN_VALUE : Unsafe.getLong(page);
            }
        }
        assert table.isDesignatedTimestamp();
        final int part = frames.getFramePartitionIndexes().get(frame);
        return frames.getPartitionTimestamps().getQuick(part);
    }

    private void buildNonEmptyFrameIndex() {
        for (int b = 0, n = tables.size(); b < n; b++) {
            final IntList nonEmpty = branchNonEmptyFrames.getQuick(b);
            final LongList prefix = branchPrefixRows.getQuick(b);
            nonEmpty.clear();
            prefix.clear();
            prefix.add(0L);
            final ConcurrentTimeFrameState frames = tables.getQuick(b).frames();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            long cumulative = 0;
            for (int f = 0, fc = frames.getFrameCount(); f < fc; f++) {
                final long fRows = rowCounts.get(f);
                if (fRows > 0) {
                    nonEmpty.add(f);
                    cumulative += fRows;
                    prefix.add(cumulative);
                }
            }
            assert cumulative == branchRows.getQuick(b);
        }
    }

    private int computeTargetRanges(long activeRows, int activeDriverCount, boolean isFixed) {
        if (isFixed) {
            return (int) Math.min(MAX_MERGE_RANGES, Math.max(2L, (activeRows + TARGET_RANGE_ROWS - 1) / TARGET_RANGE_ROWS));
        }
        final int minRanges = Math.min(MAX_MERGE_RANGES, Math.max(2, activeDriverCount * 2));
        return (int) Math.clamp(activeRows / TARGET_RANGE_ROWS, minRanges, MAX_MERGE_RANGES);
    }

    /**
     * Phase-1 zero-open, zero-decode bound on {@code count(rawTs <= rawThreshold)} for branch {@code branch}.
     * When {@code isUpperBound} is true returns the upper bound (counts straddling unopened partitions / Parquet
     * row groups in full); when false returns the lower bound (counts them as 0). Already-open native frames are
     * counted exactly in both modes.
     */
    private long countBranchAtMostBound(int branch, long rawThreshold, boolean isUpperBound) {
        final IntList nonEmpty = branchNonEmptyFrames.getQuick(branch);
        final int m = nonEmpty.size();
        if (m == 0) {
            return 0L;
        }
        final LongList prefix = branchPrefixRows.getQuick(branch);
        final FrameTable table = tables.getQuick(branch);
        final ConcurrentTimeFrameState frames = table.frames();
        final PageFrameAddressCache addresses = frames.getAddressCache();

        // First non-empty frame whose frameMaxBound > rawThreshold (frames < firstMaxGreater are 100% <= rawThreshold).
        int lo = 0;
        int hi = m;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final int f = nonEmpty.getQuick(mid);
            final long fRows = prefix.getQuick(mid + 1) - prefix.getQuick(mid);
            if (frameMaxBound(table, frames, addresses, f, fRows) <= rawThreshold) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int firstMaxGreater = lo;

        // First non-empty frame whose frameMinBound > rawThreshold (frames >= firstMinGreater are 0% <= rawThreshold).
        lo = firstMaxGreater;
        hi = m;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final int f = nonEmpty.getQuick(mid);
            if (frameMinBound(table, frames, addresses, f) <= rawThreshold) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int firstMinGreater = lo;

        if (firstMaxGreater >= firstMinGreater) {
            return prefix.getQuick(firstMaxGreater);
        }
        if (firstMinGreater - firstMaxGreater == 1) {
            final int f = nonEmpty.getQuick(firstMaxGreater);
            if (addresses.getFrameFormat(f) == PartitionFormat.NATIVE
                    && frames.isPartitionOpened(frames.getFramePartitionIndexes().get(f))) {
                final long page = addresses.getPageAddresses().get(
                        addresses.toColumnOffset(f) + table.getScan().getMetadata().getTimestampIndex()
                );
                final int fRows = (int) (prefix.getQuick(firstMaxGreater + 1) - prefix.getQuick(firstMaxGreater));
                if (page == 0) {
                    return prefix.getQuick(firstMaxGreater + 1);
                }
                return prefix.getQuick(firstMaxGreater) + binarySearchLongArrayLE(page, fRows, rawThreshold);
            }
        }
        return isUpperBound ? prefix.getQuick(firstMinGreater) : prefix.getQuick(firstMaxGreater);
    }

    /**
     * Exact count of rows in branch {@code branch} with {@code rawTs <= rawThreshold}. Opens at most the single
     * straddling native partition (resuming across {@link QueryPendingException}) or lazily decodes only the single
     * timestamp column of the straddling Parquet row group into the per-branch cache.
     */
    private long countBranchExactAtMost(
            int branch,
            long rawThreshold,
            @Nullable MemoryTracker tracker,
            @Nullable BatchTestHooks.PendingInjection pendingInjection
    ) {
        final IntList nonEmpty = branchNonEmptyFrames.getQuick(branch);
        final int m = nonEmpty.size();
        if (m == 0) {
            return 0L;
        }
        final LongList prefix = branchPrefixRows.getQuick(branch);
        final FrameTable table = tables.getQuick(branch);
        final ConcurrentTimeFrameState frames = table.frames();
        final PageFrameAddressCache addresses = frames.getAddressCache();
        final int tsCol = table.getScan().getMetadata().getTimestampIndex();

        // Narrow candidate frames with cheap partition/Parquet bounds first.
        int lo = 0;
        int hi = m;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final int f = nonEmpty.getQuick(mid);
            final long fRows = prefix.getQuick(mid + 1) - prefix.getQuick(mid);
            if (frameMaxBound(table, frames, addresses, f, fRows) <= rawThreshold) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int firstMaxGreater = lo;

        lo = firstMaxGreater;
        hi = m;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            final int f = nonEmpty.getQuick(mid);
            if (frameMinBound(table, frames, addresses, f) <= rawThreshold) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        final int firstMinGreater = lo;

        if (firstMaxGreater >= firstMinGreater) {
            return prefix.getQuick(firstMaxGreater);
        }

        // Binary search candidate frames [firstMaxGreater, firstMinGreater) for the last frame with firstTs <= rawThreshold.
        lo = firstMaxGreater;
        hi = firstMinGreater - 1;
        int candidate = firstMaxGreater - 1;
        while (lo <= hi) {
            final int mid = (lo + hi) >>> 1;
            final int f = nonEmpty.getQuick(mid);
            final int fRows = (int) (prefix.getQuick(mid + 1) - prefix.getQuick(mid));
            final long tsPtr = resolveFrameTimestampPtr(branch, table, frames, addresses, f, fRows, tsCol, tracker, pendingInjection);
            final long firstTs = tsPtr == 0 ? Long.MIN_VALUE : Unsafe.getLong(tsPtr);
            if (firstTs <= rawThreshold) {
                candidate = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }

        if (candidate < firstMaxGreater) {
            return prefix.getQuick(firstMaxGreater);
        }
        final int f = nonEmpty.getQuick(candidate);
        final int fRows = (int) (prefix.getQuick(candidate + 1) - prefix.getQuick(candidate));
        final long tsPtr = resolveFrameTimestampPtr(branch, table, frames, addresses, f, fRows, tsCol, tracker, pendingInjection);
        if (tsPtr == 0) {
            return prefix.getQuick(candidate + 1);
        }
        final long lastTs = Unsafe.getLong(tsPtr + ((fRows - 1L) << 3));
        if (lastTs <= rawThreshold) {
            return prefix.getQuick(candidate + 1);
        }
        return prefix.getQuick(candidate) + binarySearchLongArrayLE(tsPtr, fRows, rawThreshold);
    }

    /**
     * Phase-1 binary search finding {@code [searchLo, searchHi]} bracketing the exact output timestamp at ascending
     * rank {@code ascRank} with zero partition opens and zero Parquet decodes.
     */
    private void findRankBoundsPhase1(long ascRank, long initLo, long initHi) {
        final long targetCount = ascRank + 1L;
        long lo = initLo;
        long hi = initHi;
        while (lo < hi) {
            final long mid = lo + ((hi - lo) >>> 1);
            if (sumBranchBounds(mid, true) >= targetCount) {
                hi = mid;
            } else {
                lo = mid + 1L;
            }
        }
        final long boundLo = lo;

        lo = boundLo;
        hi = initHi;
        while (lo < hi) {
            final long mid = lo + ((hi - lo) >>> 1);
            if (sumBranchBounds(mid, false) >= targetCount) {
                hi = mid;
            } else {
                lo = mid + 1L;
            }
        }
        final long boundHi = lo;
        assert boundLo <= boundHi;
        searchLo = boundLo;
        searchHi = boundHi;
    }

    private long globalMaxBound() {
        long max = Long.MIN_VALUE;
        boolean hasAny = false;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final IntList nonEmpty = branchNonEmptyFrames.getQuick(b);
            final int m = nonEmpty.size();
            if (m == 0) {
                continue;
            }
            final FrameTable table = tables.getQuick(b);
            final ConcurrentTimeFrameState frames = table.frames();
            final LongList prefix = branchPrefixRows.getQuick(b);
            final long lastRows = prefix.getQuick(m) - prefix.getQuick(m - 1);
            final long bMax = toOutputTime(
                    frameMaxBound(table, frames, frames.getAddressCache(), nonEmpty.getQuick(m - 1), lastRows),
                    table.isNano()
            );
            if (!hasAny || bMax > max) {
                max = bMax;
                hasAny = true;
            }
        }
        return hasAny ? max : Long.MAX_VALUE;
    }

    private long globalMinBound() {
        long min = Long.MAX_VALUE;
        boolean hasAny = false;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final IntList nonEmpty = branchNonEmptyFrames.getQuick(b);
            if (nonEmpty.size() == 0) {
                continue;
            }
            final FrameTable table = tables.getQuick(b);
            final ConcurrentTimeFrameState frames = table.frames();
            final long bMin = toOutputTime(
                    frameMinBound(table, frames, frames.getAddressCache(), nonEmpty.getQuick(0)),
                    table.isNano()
            );
            if (!hasAny || bMin < min) {
                min = bMin;
                hasAny = true;
            }
        }
        return hasAny ? min : Long.MIN_VALUE;
    }

    private long frameLowerBound(
            FrameTable table,
            ConcurrentTimeFrameState frames,
            PageFrameAddressCache addresses,
            int frame,
            boolean isBranchNano
    ) {
        if (addresses.getFrameFormat(frame) == PartitionFormat.PARQUET) {
            final long rgMin = table.parquetMinTime(addresses, frame);
            if (rgMin != Numbers.LONG_NULL) {
                return toOutputTime(rgMin, isBranchNano);
            }
        }
        final int part = frames.getFramePartitionIndexes().get(frame);
        return toOutputTime(frames.getPartitionTimestamps().getQuick(part), isBranchNano);
    }

    private void initPrepare(int activeDriverCount, boolean isFixed, boolean hasRowLimit, long limitLo, long limitHi) {
        branchRows.clear();
        branchClipLo.clear();
        branchClipHi.clear();
        samples.clear();
        borders.clear();
        totalRows = 0;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final long rows = tables.getQuick(b).getRowCount();
            branchRows.add(rows);
            totalRows += rows;
        }
        this.hasRowLimit = hasRowLimit;
        this.limitLo = limitLo;
        this.residualSkip = 0;
        this.windowMinTs = Long.MIN_VALUE;
        this.windowMaxTs = Long.MAX_VALUE;
        if (totalRows == 0) {
            rangeCount = 0;
            targetRanges = 0;
            windowRows = 0;
            state = STATE_DONE;
            return;
        }
        if (!hasRowLimit) {
            windowRows = totalRows;
            if ((!isFixed && activeDriverCount <= 1) || totalRows <= PARALLEL_MERGE_MIN_ROWS) {
                rangeCount = 1;
                targetRanges = 1;
                state = STATE_DONE;
                return;
            }
            for (int b = 0, n = tables.size(); b < n; b++) {
                branchClipLo.add(0L);
                branchClipHi.add(branchRows.getQuick(b));
            }
            targetRanges = computeTargetRanges(totalRows, activeDriverCount, isFixed);
            samplingTotalRows = totalRows;
            initSamplingCursor();
            state = STATE_SAMPLE;
            return;
        }

        effectiveHi = Math.min(totalRows, Math.max(limitLo, limitHi));
        if (limitLo >= totalRows || effectiveHi <= limitLo) {
            rangeCount = 0;
            targetRanges = 0;
            windowRows = 0;
            state = STATE_DONE;
            return;
        }
        windowRows = effectiveHi - limitLo;
        buildNonEmptyFrameIndex();
        if (isAscending) {
            rankLo = limitLo;
            rankHi = effectiveHi - 1L;
        } else {
            rankLo = totalRows - 1L - limitLo;
            rankHi = totalRows - effectiveHi;
        }
        seekStep = SEEK_LO_PHASE1;
        state = STATE_SEEK;
    }

    private void initSamplingCursor() {
        totalSamples = targetRanges * SAMPLES_PER_RANGE;
        sampleBranch = 0;
        sampleIndex = 0;
        curFrame = 0;
        curFrameStart = 0;
    }

    private @Nullable Throwable releaseParquetCaches(@Nullable Throwable failure) {
        for (int b = 0, n = parquetCaches.size(); b < n; b++) {
            final ParquetTsCache cache = parquetCaches.getQuick(b);
            if (cache != null) {
                failure = cache.release(failure);
            }
        }
        return failure;
    }

    private void resetStateOnly() {
        borders.clear();
        branchRows.clear();
        branchClipLo.clear();
        branchClipHi.clear();
        samples.clear();
        for (int b = 0, n = branchNonEmptyFrames.size(); b < n; b++) {
            branchNonEmptyFrames.getQuick(b).clear();
            branchPrefixRows.getQuick(b).clear();
        }
        state = STATE_INIT;
        seekStep = SEEK_LO_PHASE1;
        hasRowLimit = false;
        limitLo = 0;
        effectiveHi = 0;
        rankLo = 0;
        rankHi = 0;
        searchLo = Long.MIN_VALUE;
        searchHi = Long.MAX_VALUE;
        tLo = Long.MIN_VALUE;
        tHi = Long.MAX_VALUE;
        windowMinTs = Long.MIN_VALUE;
        windowMaxTs = Long.MAX_VALUE;
        residualSkip = 0;
        windowRows = 0;
        rangeCount = 0;
        totalRows = 0;
        samplingTotalRows = 0;
        targetRanges = 0;
        totalSamples = 0;
        sampleBranch = 0;
        sampleIndex = 0;
        curFrame = 0;
        curFrameStart = 0;
    }

    /**
     * Returns the native pointer to the {@code fRows} 8-byte timestamps of frame {@code frame} (or {@code 0} for a
     * native column-top frame whose timestamps are all NULL). Opens native partitions lazily (resuming across
     * {@link QueryPendingException}) and caches single-column decoded Parquet timestamps per branch.
     */
    private long resolveFrameTimestampPtr(
            int branch,
            FrameTable table,
            ConcurrentTimeFrameState frames,
            PageFrameAddressCache addresses,
            int frame,
            int fRows,
            int tsCol,
            @Nullable MemoryTracker tracker,
            @Nullable BatchTestHooks.PendingInjection pendingInjection
    ) {
        if (addresses.getFrameFormat(frame) == PartitionFormat.NATIVE) {
            final int part = frames.getFramePartitionIndexes().get(frame);
            if (!frames.isPartitionOpened(part)) {
                if (pendingInjection != null) {
                    ProgressWait.injectPending(pendingInjection, null, TaskWait.current(), branch);
                }
                if (!frames.tryEnsurePartitionOpened(part)) {
                    throw QueryPendingException.INSTANCE;
                }
            }
            return addresses.getPageAddresses().get(addresses.toColumnOffset(frame) + tsCol);
        }
        assert addresses.getFrameFormat(frame) == PartitionFormat.PARQUET;
        ParquetTsCache cache = parquetCaches.getQuick(branch);
        if (cache == null) {
            cache = new ParquetTsCache();
            parquetCaches.setQuick(branch, cache);
        }
        if (cache.frame == frame) {
            return cache.dataPtr;
        }
        final ParquetPartitionDecoder decoder = (ParquetPartitionDecoder) addresses.getParquetDecoder(frame);
        final ParquetMetaFileReader meta = decoder.metadata();
        final int parquetTsIdx = meta.getDesignatedTimestampColumnIndex();
        final int rg = addresses.getParquetRowGroup(frame);
        final int rgLo = addresses.getParquetRowGroupLo(frame);
        final int rgHi = addresses.getParquetRowGroupHi(frame);
        if (parquetTsIdx < 0 || rg < 0 || rg >= meta.getRowGroupCount() || rgHi - rgLo != fRows) {
            throw CairoException.critical(0)
                    .put("invalid parquet timestamp metadata for merge seek [parquetTsIdx=").put(parquetTsIdx)
                    .put(", rowGroup=").put(rg)
                    .put(", rowGroupCount=").put(meta.getRowGroupCount())
                    .put(", rgSpan=").put(rgHi - rgLo)
                    .put(", frameRows=").put(fRows)
                    .put(']');
        }
        final int tsType = ColumnType.setDesignatedTimestampBit(meta.getColumnType(parquetTsIdx), false);
        return cache.decode(decoder, frame, parquetTsIdx, tsType, rg, rgLo, rgHi, tracker);
    }

    private int runSample(@Nullable BatchTestHooks.PendingInjection pendingInjection) {
        final int branchCount = tables.size();
        for (; sampleBranch < branchCount; sampleBranch++) {
            final long clipLo = branchClipLo.getQuick(sampleBranch);
            final long clipHi = branchClipHi.getQuick(sampleBranch);
            final long spanRows = clipHi - clipLo;
            if (spanRows <= 0) {
                continue;
            }
            final int branchSamples = (int) Math.max(1L, Math.min(spanRows, (totalSamples * spanRows + samplingTotalRows - 1) / samplingTotalRows));
            final FrameTable table = tables.getQuick(sampleBranch);
            final ConcurrentTimeFrameState frames = table.frames();
            final int frameCount = frames.getFrameCount();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            final boolean isBranchNano = table.isNano();

            while (sampleIndex < branchSamples) {
                final long targetRow = clipLo + ((sampleIndex + 1L) * spanRows) / (branchSamples + 1L);
                while (curFrame < frameCount) {
                    final long fRows = rowCounts.get(curFrame);
                    if (fRows > 0 && targetRow < curFrameStart + fRows) {
                        break;
                    }
                    curFrameStart += fRows;
                    curFrame++;
                }
                if (curFrame >= frameCount) {
                    break;
                }
                // May throw QueryPendingException while opening a native partition; cursor state resumes here.
                if (pendingInjection != null) {
                    ProgressWait.injectPending(pendingInjection, null, TaskWait.current(), sampleBranch);
                }
                final long rawTs = table.timeNear(curFrame, targetRow - curFrameStart);
                if (rawTs != Numbers.LONG_NULL) {
                    final long outTs = toOutputTime(rawTs, isBranchNano);
                    if (outTs > windowMinTs && outTs <= windowMaxTs) {
                        samples.add(outTs);
                    }
                }
                sampleIndex++;
            }
            sampleIndex = 0;
            curFrame = 0;
            curFrameStart = 0;
        }

        if (samples.size() < 2) {
            borders.clear();
            rangeCount = 1;
            state = STATE_DONE;
            return 1;
        }
        samples.sort();

        for (int i = 1; i < targetRanges; i++) {
            int idx = (int) (((long) i * samples.size()) / targetRanges);
            if (idx >= samples.size()) {
                idx = samples.size() - 1;
            }
            final long border = snapParquetBorder(samples.getQuick(idx));
            if (border <= windowMinTs || border > windowMaxTs) {
                continue;
            }
            if (borders.size() == 0 || border > borders.getLast()) {
                borders.add(border);
            }
        }
        rangeCount = borders.size() + 1;
        state = STATE_DONE;
        return rangeCount;
    }

    private void runSeek(
            int activeDriverCount,
            boolean isFixed,
            @Nullable MemoryTracker tracker,
            @Nullable BatchTestHooks.PendingInjection pendingInjection
    ) {
        if (seekStep == SEEK_LO_PHASE1) {
            final long minBound = globalMinBound();
            final long maxBound = globalMaxBound();
            final long initLo = minBound <= maxBound ? minBound : Long.MIN_VALUE;
            final long initHi = minBound <= maxBound ? maxBound : Long.MAX_VALUE;
            findRankBoundsPhase1(rankLo, initLo, initHi);
            if (searchLo == searchHi) {
                tLo = searchLo;
                seekStep = SEEK_HI_PHASE1;
            } else {
                seekStep = SEEK_LO_EXACT;
            }
        }
        if (seekStep == SEEK_LO_EXACT) {
            final long targetCount = rankLo + 1L;
            while (searchLo < searchHi) {
                final long mid = searchLo + ((searchHi - searchLo) >>> 1);
                if (sumBranchExactLE(mid, tracker, pendingInjection) >= targetCount) {
                    searchHi = mid;
                } else {
                    searchLo = mid + 1L;
                }
            }
            tLo = searchLo;
            seekStep = SEEK_HI_PHASE1;
        }
        if (seekStep == SEEK_HI_PHASE1) {
            if (rankHi == rankLo) {
                tHi = tLo;
                seekStep = SEEK_CLIP;
            } else {
                final long minBound = globalMinBound();
                final long maxBound = globalMaxBound();
                final long boundLo = minBound <= maxBound ? minBound : Long.MIN_VALUE;
                final long boundHi = minBound <= maxBound ? maxBound : Long.MAX_VALUE;
                final long initLo = isAscending ? Math.max(tLo, boundLo) : boundLo;
                final long initHi = isAscending ? boundHi : Math.min(tLo, boundHi);
                findRankBoundsPhase1(rankHi, initLo, initHi);
                if (searchLo == searchHi) {
                    tHi = searchLo;
                    seekStep = SEEK_CLIP;
                } else {
                    seekStep = SEEK_HI_EXACT;
                }
            }
        }
        if (seekStep == SEEK_HI_EXACT) {
            final long targetCount = rankHi + 1L;
            while (searchLo < searchHi) {
                final long mid = searchLo + ((searchHi - searchLo) >>> 1);
                if (sumBranchExactLE(mid, tracker, pendingInjection) >= targetCount) {
                    searchHi = mid;
                } else {
                    searchLo = mid + 1L;
                }
            }
            tHi = searchLo;
            seekStep = SEEK_CLIP;
        }
        assert seekStep == SEEK_CLIP;
        windowMinTs = isAscending ? tLo : tHi;
        windowMaxTs = isAscending ? tHi : tLo;
        assert windowMinTs <= windowMaxTs;

        final boolean needsMultiRange = (isFixed || activeDriverCount > 1)
                && windowMinTs < windowMaxTs
                && windowRows > PARALLEL_MERGE_MIN_ROWS;

        final int branchCount = tables.size();
        branchClipLo.clear();
        branchClipHi.clear();
        final long strictBefore;
        if (isAscending) {
            if (limitLo == 0 || tLo == Long.MIN_VALUE) {
                strictBefore = 0L;
                if (needsMultiRange) {
                    for (int b = 0; b < branchCount; b++) {
                        branchClipLo.add(0L);
                    }
                }
            } else {
                long sum = 0L;
                for (int b = 0; b < branchCount; b++) {
                    final long rawBefore = beforeBorder(tLo, tables.getQuick(b).isNano(), isOutputNano);
                    final long cnt = countBranchExactAtMost(b, rawBefore, tracker, pendingInjection);
                    sum += cnt;
                    if (needsMultiRange) {
                        branchClipLo.add(cnt);
                    }
                }
                strictBefore = sum;
            }
            if (needsMultiRange) {
                for (int b = 0; b < branchCount; b++) {
                    if (effectiveHi == totalRows) {
                        branchClipHi.add(branchRows.getQuick(b));
                    } else {
                        final long rawHi = atOrBelow(tHi, tables.getQuick(b).isNano(), isOutputNano);
                        branchClipHi.add(countBranchExactAtMost(b, rawHi, tracker, pendingInjection));
                    }
                }
            }
        } else {
            if (limitLo == 0) {
                strictBefore = 0L;
                if (needsMultiRange) {
                    for (int b = 0; b < branchCount; b++) {
                        branchClipHi.add(branchRows.getQuick(b));
                    }
                }
            } else {
                long leSum = 0L;
                for (int b = 0; b < branchCount; b++) {
                    final long rawLo = atOrBelow(tLo, tables.getQuick(b).isNano(), isOutputNano);
                    final long cnt = countBranchExactAtMost(b, rawLo, tracker, pendingInjection);
                    leSum += cnt;
                    if (needsMultiRange) {
                        branchClipHi.add(cnt);
                    }
                }
                strictBefore = totalRows - leSum;
            }
            if (needsMultiRange) {
                for (int b = 0; b < branchCount; b++) {
                    if (effectiveHi == totalRows || tHi == Long.MIN_VALUE) {
                        branchClipLo.add(0L);
                    } else {
                        final long rawBefore = beforeBorder(tHi, tables.getQuick(b).isNano(), isOutputNano);
                        branchClipLo.add(countBranchExactAtMost(b, rawBefore, tracker, pendingInjection));
                    }
                }
            }
        }
        assert strictBefore <= limitLo : "strictBefore=" + strictBefore + " > limitLo=" + limitLo;
        residualSkip = limitLo - strictBefore;

        // Free any temporary Parquet timestamp buffers immediately before drivers start executing.
        CairoException.rethrowCleanupFailure(releaseParquetCaches(null));

        if (!needsMultiRange) {
            borders.clear();
            rangeCount = 1;
            targetRanges = 1;
            state = STATE_DONE;
            return;
        }
        long clippedTotal = 0L;
        for (int b = 0; b < branchCount; b++) {
            final long span = branchClipHi.getQuick(b) - branchClipLo.getQuick(b);
            assert span >= 0;
            clippedTotal += span;
        }
        assert clippedTotal >= windowRows;
        targetRanges = computeTargetRanges(windowRows, activeDriverCount, isFixed);
        samplingTotalRows = clippedTotal;
        initSamplingCursor();
        state = STATE_SAMPLE;
    }

    /**
     * When {@code border} falls strictly inside a Parquet row group {@code (rgMin, rgMax]} of any branch, snaps it
     * to {@code rgMin} (when strictly past the previous border and {@code windowMinTs}) so only one driver decodes
     * that row group.
     */
    private long snapParquetBorder(long border) {
        final long prevBorder = borders.size() > 0 ? borders.getLast() : windowMinTs;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final FrameTable table = tables.getQuick(b);
            if (!table.isDesignatedTimestamp()) {
                continue;
            }
            final ConcurrentTimeFrameState frames = table.frames();
            final PageFrameAddressCache addresses = frames.getAddressCache();
            if (!addresses.hasDecodedFrames()) {
                continue;
            }
            final int frameCount = frames.getFrameCount();
            final boolean isBranchNano = table.isNano();
            // Binary search for the last frame whose partition/row-group start <= border.
            int lo = 0;
            int hi = frameCount - 1;
            int candidate = -1;
            while (lo <= hi) {
                final int mid = (lo + hi) >>> 1;
                final long frameStart = frameLowerBound(table, frames, addresses, mid, isBranchNano);
                if (frameStart <= border) {
                    candidate = mid;
                    lo = mid + 1;
                } else {
                    hi = mid - 1;
                }
            }
            if (candidate >= 0 && addresses.getFrameFormat(candidate) == PartitionFormat.PARQUET) {
                final long rgMinRaw = table.parquetMinTime(addresses, candidate);
                final long rgMaxRaw = table.parquetMaxTime(addresses, candidate);
                if (rgMinRaw != Numbers.LONG_NULL && rgMaxRaw != Long.MAX_VALUE) {
                    final long rgMin = toOutputTime(rgMinRaw, isBranchNano);
                    final long rgMax = toOutputTime(rgMaxRaw, isBranchNano);
                    if (border > rgMin && border <= rgMax && rgMin > prevBorder) {
                        return rgMin;
                    }
                }
            }
        }
        return border;
    }

    private long sumBranchBounds(long outThreshold, boolean isUpperBound) {
        long total = 0L;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final long raw = atOrBelow(outThreshold, tables.getQuick(b).isNano(), isOutputNano);
            total += countBranchAtMostBound(b, raw, isUpperBound);
        }
        return total;
    }

    private long sumBranchExactLE(
            long outThreshold,
            @Nullable MemoryTracker tracker,
            @Nullable BatchTestHooks.PendingInjection pendingInjection
    ) {
        long total = 0L;
        for (int b = 0, n = tables.size(); b < n; b++) {
            final long raw = atOrBelow(outThreshold, tables.getQuick(b).isNano(), isOutputNano);
            total += countBranchExactAtMost(b, raw, tracker, pendingInjection);
        }
        return total;
    }

    private long toOutputTime(long tableTime, boolean isBranchNano) {
        return toOutputTime(tableTime, isBranchNano, isOutputNano);
    }

    /**
     * Lazily allocated single-column Parquet timestamp decode cache for one branch during rank seeking.
     * Released immediately after {@link #runSeek} finishes and on {@link MergeRanges#release}.
     */
    private static final class ParquetTsCache {
        private @Nullable MemoryTracker boundTracker;
        private @Nullable RowGroupBuffers buffers;
        private @Nullable DirectIntList colIds;
        private long dataPtr;
        private int frame = -1;

        long decode(
                ParquetPartitionDecoder decoder,
                int targetFrame,
                int parquetColIndex,
                int columnType,
                int rowGroup,
                int rgLo,
                int rgHi,
                @Nullable MemoryTracker tracker
        ) {
            frame = -1;
            dataPtr = 0;
            if (boundTracker != tracker) {
                buffers = Misc.free(buffers);
                colIds = Misc.free(colIds);
                boundTracker = tracker;
            }
            if (buffers == null) {
                buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            }
            buffers.setMemoryTracker(tracker);
            buffers.reopen();
            if (colIds == null) {
                colIds = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT, true);
            }
            colIds.setMemoryTracker(tracker);
            colIds.reopen();
            colIds.clear();
            colIds.add(parquetColIndex);
            colIds.add(columnType);
            decoder.decodeRowGroup(buffers, colIds, rowGroup, rgLo, rgHi);
            dataPtr = buffers.getChunkDataPtr(0);
            frame = targetFrame;
            return dataPtr;
        }

        @Nullable Throwable release(@Nullable Throwable failure) {
            frame = -1;
            dataPtr = 0;
            boundTracker = null;
            failure = Misc.freeBestEffort(failure, buffers);
            buffers = null;
            failure = Misc.freeBestEffort(failure, colIds);
            colIds = null;
            return failure;
        }
    }
}
