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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.BitSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a table that the drivers of a segment claim as morsels, in scan order, each through the
 * {@link MorselReader} the scan made for it. Claims are serialized by the caller.
 */
public interface MorselScan extends QuietCloseable {

    /**
     * Applies published dynamic runtime filters (Levels 1-2) to this open scan before drivers claim morsels.
     * Returns {@code false} if an empty filter or disjoint partition interval proves the scan produces 0 rows.
     */
    default boolean applyRuntimeFilters() {
        return true;
    }

    /**
     * The rows of the scan, counted without reading them, or -1. Call it before the first claim.
     */
    long calculateSize();

    /**
     * Whether any dynamic runtime filters are attached to this scan.
     */
    default boolean hasRuntimeFilters() {
        return false;
    }

    /**
     * Whether any still-unbuilt {@link RuntimeFilter} in {@code candidates} is attached to this scan.
     */
    default boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return false;
    }

    /**
     * The rows this scan would report before dynamic runtime filters prune it, or -1.
     */
    default long preDynamicFilterReportedSize() {
        return reportedSize();
    }

    /**
     * Attaches per-execution dynamic runtime filter bindings to this scan.
     */
    default void setRuntimeFilters(io.questdb.std.ObjList<ScanRuntimeFilter.Binding> bindings) {
    }

    /**
     * Installs or clears an immutable single-column prefilter pushed down from a terminal sink.
     */
    default void setScanPrefilter(@Nullable ScanPrefilter prefilter) {
    }

    /**
     * Marks whether a terminal sink is in its initial admission lead phase so explicit-IO scans can
     * avoid speculative multi-partition pre-opens and oversized read-ahead until admission decides.
     */
    default void setSinkAdmitting(boolean admitting) {
    }

    /**
     * About how many rows the open scan delivers, which sizes its morsels, or -1. A scan tells the same however it reads
     * them, see {@link PhysicalSegmentInput#fixMorsels}.
     */
    default long estimateRows() {
        return rowBound();
    }

    /**
     * The bits of a row id that decrease in scan order, so {@code id ^ fallingRowIdBits()} increases in scan order.
     */
    default long fallingRowIdBits() {
        return 0L;
    }

    /**
     * Reads exact column statistics across all Parquet row groups directly from metadata without
     * scanning data chunks, or returns false so the caller falls back to batch execution.
     */
    default boolean tryReadParquetColumnStats(
            ParquetStatsRequest request,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        return false;
    }

    /**
     * Reads exact row count and designated-timestamp endpoints directly without scanning interior rows.
     * Writes {@code [rowCount, minTs, maxTs, isBackward ? 1 : 0]} into {@code out} when direct access
     * succeeds, or returns false so the caller falls back to batch execution.
     */
    default boolean tryReadTimestampEndpoints(
            long[] out,
            TableScan.ParquetSliceScratch sliceScratch,
            SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable MemoryTracker tracker
    ) {
        return false;
    }

    /**
     * The scan of page frames whose frames a consumer of frames reads, valid while the scan is open: the page frames
     * that touch(), the Parquet export and COPY read, and the frames that the stages over a segment read through its
     * table scan, see {@link ReadPathPolicy.Reason#SCAN_FRAMES}, or that a join reads. Null for a scan without frames,
     * which reads the column files with explicit reads into storage of its own, see {@link IoTableScan}.
     */
    @Nullable TableScan getFrameScan();

    /**
     * The latest designated timestamp that a row of the open scan can have, {@link Long#MIN_VALUE} for a scan without rows,
     * or {@link Long#MAX_VALUE} when the scan cannot tell.
     */
    long getMaxTimestamp();

    /**
     * The earliest designated timestamp that a row of the open scan can have, {@link Long#MAX_VALUE} for a scan without
     * rows, or {@link Long#MIN_VALUE} when the scan cannot tell.
     */
    default long getMinTimestamp() {
        return Long.MIN_VALUE;
    }

    /**
     * The morsels the open scan has at most for {@code morselRowLimit}, or {@code -1} to compute from
     * {@link #workBound()} divided by {@code morselRowLimit}.
     */
    default int morselCount(int morselRowLimit) {
        return -1;
    }

    /**
     * Whether the open scan restricts rows by designated-timestamp intervals.
     */
    default boolean hasIntervals() {
        return false;
    }

    /**
     * Whether each native page of a table that the scan delivers stays mapped, at its address, until the scan is
     * released, so that a consumer can keep a reference to it rather than a copy, see
     * {@link BatchSource#retainsNativePages()}: false for a scan that reuses the storage it reads into.
     */
    boolean hasMappedPages();

    boolean isIndexed();

    /**
     * Whether {@link #calculateSize()} can count this scan's rows without reading table data.
     */
    default boolean canCountRows() {
        return !isIndexed();
    }

    /**
     * Whether the scan reads the rows of the table through its index in this execution.
     */
    boolean isUsingIndex();

    /**
     * Whether {@link #limitRows(long, long)} can skip and bound rows at the scan itself.
     */
    default boolean canLimitRows() {
        return true;
    }

    /**
     * Serves rows {@code [lo, hi)} of the scan, counted in scan order, or from the other end after {@link #openTail} where
     * {@link #calculateSize()} tells no size, until the next {@link #open}. Call it before the first claim.
     */
    void limitRows(long lo, long hi);

    /**
     * Counts partitions of {@code reader} completely pruned by {@code intervals}, using partition metadata bounds.
     */
    static long countPrunedPartitions(TableReader reader, @Nullable LongList intervals) {
        if (intervals == null || !PartitionBy.isPartitioned(reader.getPartitionedBy())) {
            return 0;
        }
        final int partitionCount = reader.getPartitionCount();
        if (partitionCount == 0) {
            return 0;
        }
        final int intervalValues = intervals.size();
        if (intervalValues == 0) {
            return partitionCount;
        }
        final long minTs = reader.getMinTimestamp();
        final long maxTs = reader.getMaxTimestamp();
        int matched = 0;
        int lastMatched = -1;
        BitSet matchedBits = null;
        for (int i = 0; i < intervalValues; i += 2) {
            final long lo = Math.max(intervals.getQuick(i), minTs);
            final long hi = Math.min(intervals.getQuick(i + 1), maxTs);
            if (lo > hi) {
                continue;
            }
            int pLo = Math.max(0, reader.getPartitionIndexByTimestamp(lo));
            final int pHi = Math.min(partitionCount - 1, reader.getPartitionIndexByTimestamp(hi));
            // Skip a lower boundary partition whose upper timestamp bound lies strictly before lo (gap between partitions).
            if (pLo <= pHi && lo > Math.min(reader.getPartitionMaxTimestampFromMetadata(pLo), maxTs)) {
                pLo++;
            }
            if (pLo > pHi) {
                continue;
            }
            if (matchedBits == null && pLo < lastMatched) {
                matchedBits = new BitSet(partitionCount);
                // Re-scan prior intervals into the BitSet when intervals are unsorted.
                matched = 0;
                for (int k = 0; k < i; k += 2) {
                    final long prevLo = Math.max(intervals.getQuick(k), minTs);
                    final long prevHi = Math.min(intervals.getQuick(k + 1), maxTs);
                    if (prevLo > prevHi) {
                        continue;
                    }
                    int prevPLo = Math.max(0, reader.getPartitionIndexByTimestamp(prevLo));
                    final int prevPHi = Math.min(partitionCount - 1, reader.getPartitionIndexByTimestamp(prevHi));
                    if (prevPLo <= prevPHi && prevLo > Math.min(reader.getPartitionMaxTimestampFromMetadata(prevPLo), maxTs)) {
                        prevPLo++;
                    }
                    for (int p = prevPLo; p <= prevPHi; p++) {
                        if (!matchedBits.getAndSet(p)) {
                            matched++;
                        }
                    }
                }
            }
            if (matchedBits == null) {
                final int start = Math.max(pLo, lastMatched + 1);
                if (start <= pHi) {
                    matched += pHi - start + 1;
                    lastMatched = pHi;
                }
            } else {
                for (int p = pLo; p <= pHi; p++) {
                    if (!matchedBits.getAndSet(p)) {
                        matched++;
                    }
                }
            }
        }
        return Math.max(0, partitionCount - matched);
    }

    /**
     * The latest timestamp that a row of {@code reader} within {@code intervals}, which are in any order, can have; null
     * intervals keep every row.
     */
    static long maxTimestamp(TableReader reader, @Nullable LongList intervals) {
        if (reader.getMetadata().getTimestampIndex() < 0) {
            return Long.MAX_VALUE;
        }
        if (intervals == null) {
            return reader.getMaxTimestamp();
        }
        long last = Long.MIN_VALUE;
        for (int i = 1, n = intervals.size(); i < n; i += 2) {
            last = Math.max(last, intervals.getQuick(i));
        }
        return Math.min(reader.getMaxTimestamp(), last);
    }

    /**
     * The earliest timestamp that a row of {@code reader} within {@code intervals}, which are in any order, can have;
     * null intervals keep every row.
     */
    static long minTimestamp(TableReader reader, @Nullable LongList intervals) {
        if (reader.getMetadata().getTimestampIndex() < 0) {
            return Long.MIN_VALUE;
        }
        final long readerMin = reader.getMinTimestamp();
        if (readerMin == Numbers.LONG_NULL || readerMin == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        if (intervals == null) {
            return readerMin;
        }
        long first = Long.MAX_VALUE;
        for (int i = 0, n = intervals.size(); i + 1 < n; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo <= hi) {
                first = Math.min(first, lo);
            }
        }
        return first == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(readerMin, first);
    }

    /**
     * The reader of one driver, which claims the morsels of this scan. Owns {@code predicate}, the candidate predicate of
     * a latest read, or null. {@code isFirst}: the driver is the consumer or the first one, which leaves the lists that a
     * query of few rows needs to the next execution, see {@link ExecutionMemory}.
     */
    MorselReader newReader(CairoConfiguration configuration, int batchRowCount, @Nullable BatchLatestPredicate predicate, boolean isFirst);

    /**
     * The start index (even) of the valid closed {@code [lo, hi]} pair in {@code intervals} ({@code lo <= hi} and
     * {@code hi >= minTimestamp}) that has the smallest {@code lo}, or {@code -1} when no valid pair reaches
     * {@code minTimestamp}.
     */
    static int firstIntervalIndexAtOrAbove(LongList intervals, long minTimestamp) {
        int bestIndex = -1;
        long bestLo = Long.MAX_VALUE;
        for (int i = 0, n = intervals.size(); i + 1 < n; i += 2) {
            final long lo = intervals.getQuick(i);
            final long hi = intervals.getQuick(i + 1);
            if (lo <= hi && hi >= minTimestamp && (bestIndex < 0 || lo < bestLo)) {
                bestIndex = i;
                bestLo = lo;
            }
        }
        return bestIndex;
    }

    /**
     * Whether {@code minTimestamp} falls in at least one valid closed {@code [lo, hi]} pair of {@code intervals}.
     */
    static boolean intervalsContainMin(LongList intervals, long minTimestamp) {
        final int index = firstIntervalIndexAtOrAbove(intervals, minTimestamp);
        return index >= 0 && intervals.getQuick(index) <= minTimestamp;
    }

    /**
     * The exact first designated timestamp of the open scan in scan order when known cheaply without scanning rows, or
     * {@link Numbers#LONG_NULL} when unknown (empty scan, backward scan, indexed/filtered scan, live view, or async IO
     * interval).
     */
    default long peekFirstTimestamp() {
        return Numbers.LONG_NULL;
    }

    public void open(SqlExecutionContext executionContext) throws SqlException;

    /**
     * Whether a cursor over the snapshot from the other end now serves the claims, see {@link DriverSegment#openTail}.
     */
    boolean openTail(SqlExecutionContext context) throws SqlException;

    void release();

    /**
     * The rows of the scan when its snapshot tells them without counting, or -1.
     */
    long reportedSize();

    void rewind();

    /**
     * The rows of the open scan at most when it tells them without reading any, or -1: an index read may count them.
     */
    default long rowBound() {
        return reportedSize();
    }

    /**
     * How a consumer retains the rows of the scan: it keeps their locators, and the scan publishes their columns when the
     * consumer emits them, see {@link RowRetention}. Null for a scan whose rows no consumer retains so: a scan of
     * explicit reads, the rows of an UPDATE and a read whose index covers the columns.
     */
    @Nullable RowRetention rowRetention();

    /**
     * Whether this scan reads column files via explicit IO with ascending table row ids.
     */
    default boolean isExplicitIo() {
        return false;
    }

    /**
     * Whether this scan can evaluate a sink-pushed single-column {@link ScanPrefilter} before
     * reading or decoding payload columns.
     */
    default boolean supportsScanPrefilter() {
        return isExplicitIo();
    }

    boolean supportsFilteredRewind();

    /**
     * Whether the scan opens in a step that can wait for WAL progress, see {@link BatchOpen#await}.
     */
    boolean waitsAtOpen();

    /**
     * The rows that the open scan has work for at most, to deliver those of {@link #rowBound()}, or -1.
     */
    default long workBound() {
        return rowBound();
    }
}
