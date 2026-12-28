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
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.nanotime.Nanos;
import org.jetbrains.annotations.Nullable;

/**
 * Multi-branch quantile range splitter for {@link ParallelMergeInput}: partitions {@code K} ordered
 * {@link FrameTable} branches into disjoint, contiguous timestamp ranges so every row with timestamp {@code T}
 * across all branches lands in the exact same range {@code r} (in ascending or descending order), with NULL
 * ({@link Long#MIN_VALUE}) timestamps placed in range {@code 0} for ASC and range {@code rangeCount - 1} for DESC.
 * <p>
 * Sampling is resumable across {@link io.questdb.griffin.QueryPendingException} when native partitions open
 * asynchronously, and never decodes Parquet frames (it reads Parquet row-group statistics via
 * {@link FrameTable#timeNear(int, long)} and snaps borders onto Parquet row-group boundaries where beneficial).
 */
final class MergeRanges {
    static final int MAX_MERGE_RANGES = 256;
    static final long PARALLEL_MERGE_MIN_ROWS = 65_536L;
    static final int SAMPLES_PER_RANGE = 16;
    static final long TARGET_RANGE_ROWS = 65_536L;

    private final LongList borders = new LongList();
    private final LongList branchRows = new LongList();
    private final boolean isAscending;
    private final boolean isOutputNano;
    private final LongList samples = new LongList();
    private final ObjList<FrameTable> tables;

    // Resumable sampling cursor state across QueryPendingException.
    private int curFrame;
    private long curFrameStart;
    private boolean hasCounted;
    private int rangeCount;
    private int sampleBranch;
    private int sampleIndex;
    private int targetRanges;
    private long totalRows;
    private int totalSamples;

    MergeRanges(ObjList<FrameTable> tables, boolean isAscending, boolean isOutputNano) {
        this.tables = tables;
        this.isAscending = isAscending;
        this.isOutputNano = isOutputNano;
    }

    /**
     * Exclusive lower bound of range {@code range} in the timestamp unit of branch {@code branch}.
     */
    long getFrom(int branch, int range) {
        if (isAscending) {
            return range == 0 ? Long.MIN_VALUE : before(branch, range - 1);
        }
        return range == rangeCount - 1 ? Long.MIN_VALUE : before(branch, rangeCount - 2 - range);
    }

    /**
     * Inclusive upper bound of range {@code range} in the timestamp unit of branch {@code branch}.
     */
    long getTo(int branch, int range) {
        if (isAscending) {
            return range == rangeCount - 1 ? Long.MAX_VALUE : before(branch, range);
        }
        return range == 0 ? Long.MAX_VALUE : before(branch, rangeCount - 1 - range);
    }

    /**
     * Whether range {@code range} owns NULL ({@link Long#MIN_VALUE}) timestamps: range {@code 0} for ASC,
     * range {@code rangeCount - 1} for DESC.
     */
    boolean hasNulls(int range) {
        return isAscending ? range == 0 : range == rangeCount - 1;
    }

    /**
     * Computes the merge ranges for the open tables, resuming seamlessly if {@link FrameTable#timeNear} suspends.
     * Returns the number of ranges ({@code 0} when all tables are empty, {@code 1} for the single-range shortcut).
     */
    int prepare(int activeDriverCount, boolean isFixed, @Nullable BatchTestHooks.PendingInjection pendingInjection) {
        if (!hasCounted) {
            branchRows.clear();
            samples.clear();
            borders.clear();
            totalRows = 0;
            for (int b = 0, n = tables.size(); b < n; b++) {
                final long rows = tables.getQuick(b).getRowCount();
                branchRows.add(rows);
                totalRows += rows;
            }
            hasCounted = true;
            if (totalRows == 0) {
                rangeCount = 0;
                targetRanges = 0;
                return 0;
            }
            if ((!isFixed && activeDriverCount <= 1) || totalRows <= PARALLEL_MERGE_MIN_ROWS) {
                rangeCount = 1;
                targetRanges = 1;
                return 1;
            }
            if (isFixed) {
                targetRanges = (int) Math.min(MAX_MERGE_RANGES, Math.max(2L, (totalRows + TARGET_RANGE_ROWS - 1) / TARGET_RANGE_ROWS));
            } else {
                final int minRanges = Math.min(MAX_MERGE_RANGES, Math.max(2, activeDriverCount * 2));
                targetRanges = (int) Math.clamp(totalRows / TARGET_RANGE_ROWS, minRanges, MAX_MERGE_RANGES);
            }
            totalSamples = targetRanges * SAMPLES_PER_RANGE;
            sampleBranch = 0;
            sampleIndex = 0;
            curFrame = 0;
            curFrameStart = 0;
        }
        if (targetRanges <= 1) {
            return rangeCount;
        }

        final int branchCount = tables.size();
        for (; sampleBranch < branchCount; sampleBranch++) {
            final long rows = branchRows.getQuick(sampleBranch);
            if (rows <= 0) {
                continue;
            }
            final int branchSamples = (int) Math.max(1L, Math.min(rows, (totalSamples * rows + totalRows - 1) / totalRows));
            final FrameTable table = tables.getQuick(sampleBranch);
            final ConcurrentTimeFrameState frames = table.frames();
            final int frameCount = frames.getFrameCount();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            final boolean isBranchNano = table.isNano();

            while (sampleIndex < branchSamples) {
                final long targetRow = ((sampleIndex + 1L) * rows) / (branchSamples + 1L);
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
                    samples.add(toOutputTime(rawTs, isBranchNano));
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
            return 1;
        }
        samples.sort();

        for (int i = 1; i < targetRanges; i++) {
            int idx = (int) (((long) i * samples.size()) / targetRanges);
            if (idx >= samples.size()) {
                idx = samples.size() - 1;
            }
            long border = snapParquetBorder(samples.getQuick(idx));
            if (border <= Long.MIN_VALUE) {
                continue;
            }
            if (borders.size() == 0 || border > borders.getLast()) {
                borders.add(border);
            }
        }
        rangeCount = borders.size() + 1;
        return rangeCount;
    }

    void reset() {
        borders.clear();
        branchRows.clear();
        samples.clear();
        hasCounted = false;
        rangeCount = 0;
        totalRows = 0;
        targetRanges = 0;
        totalSamples = 0;
        sampleBranch = 0;
        sampleIndex = 0;
        curFrame = 0;
        curFrameStart = 0;
    }

    static long toOutputTime(long tableTime, boolean isBranchNano, boolean isOutputNano) {
        if (isBranchNano == isOutputNano || tableTime == Numbers.LONG_NULL) {
            return tableTime;
        }
        assert isBranchNano && !isOutputNano : "parallel merge does not widen TIMESTAMP to TIMESTAMP_NS";
        // Narrowing TIMESTAMP_NS -> TIMESTAMP (matches CommonUtils.nanosToMicros truncation toward zero)
        return tableTime / Nanos.MICRO_NANOS;
    }

    /**
     * Largest timestamp in a branch's native unit whose converted output timestamp is strictly less than
     * {@code border}, guaranteeing every row that casts to the same output timestamp lands in the exact same merge
     * range across all branches.
     */
    static long beforeBorder(long border, boolean isBranchNano, boolean isOutputNano) {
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

    private long toOutputTime(long tableTime, boolean isBranchNano) {
        return toOutputTime(tableTime, isBranchNano, isOutputNano);
    }

    private long before(int branch, int borderIndex) {
        return beforeBorder(borders.getQuick(borderIndex), tables.getQuick(branch).isNano(), isOutputNano);
    }

    /**
     * When {@code border} falls strictly inside a Parquet row group {@code (rgMin, rgMax]} of any branch, snaps it
     * to {@code rgMin} (when strictly past the previous border) so only one driver decodes that row group.
     */
    private long snapParquetBorder(long border) {
        final long prevBorder = borders.size() > 0 ? borders.getLast() : Long.MIN_VALUE;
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

    private long frameLowerBound(FrameTable table, ConcurrentTimeFrameState frames, PageFrameAddressCache addresses, int frame, boolean isBranchNano) {
        if (addresses.getFrameFormat(frame) == PartitionFormat.PARQUET) {
            final long rgMin = table.parquetMinTime(addresses, frame);
            if (rgMin != Numbers.LONG_NULL) {
                return toOutputTime(rgMin, isBranchNano);
            }
        }
        final int part = frames.getFramePartitionIndexes().get(frame);
        return toOutputTime(frames.getPartitionTimestamps().getQuick(part), isBranchNano);
    }
}
