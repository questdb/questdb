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

package io.questdb.cairo.sql;

import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Coordinates cross-worker {@code MADV_WILLNEED} read-ahead for a single {@code mmap}-backed
 * Parquet partition or file so concurrent workers advance shared per-column-set coverage bitmasks
 * up to a bounded byte budget instead of issuing overlapping {@code madvise()} syscalls on adjacent
 * row groups.
 */
public final class MmapPrefetchCoordinator {
    /**
     * Default lookahead byte budget (64 MiB) maintained ahead of the active row-group frontier
     * across projected columns on sequential scans.
     */
    public static final long DEFAULT_LOOKAHEAD_BUDGET_BYTES = 64L << 20;
    /**
     * Default upper bound on row groups prefetched ahead of the active row group when chunk
     * sizes are small (so narrow columns accumulate up to {@link #DEFAULT_LOOKAHEAD_BUDGET_BYTES}).
     */
    public static final int DEFAULT_MAX_LOOKAHEAD_RGS = 32;
    /**
     * Fallback per-RG compressed size estimate (4 MiB) when a decoder does not expose O(1)
     * in-memory chunk sizes; Rust still clamps actual {@code MADV_WILLNEED} bytes strictly to
     * {@code maxBytes}.
     */
    private static final long FALLBACK_RG_BYTES = 4L << 20;
    /**
     * Bounded number of distinct projected column sets tracked concurrently per partition so
     * alternating Phase-1 / Phase-2 column sets never wipe each other's prefetched masks.
     */
    private static final int MAX_TRACKED_COLUMN_SETS = 8;

    private static final AtomicLong GLOBAL_PREFETCH_CALLS = new AtomicLong();
    private static final AtomicLong GLOBAL_PREFETCHED_RGS = new AtomicLong();
    private static final AtomicInteger GLOBAL_MAX_LOOKAHEAD_OBSERVED = new AtomicInteger();

    private final IntList denseSparseColumnIds = new IntList();
    private final LongList prunedRgMask = new LongList();
    private final LongList slotHashes = new LongList(MAX_TRACKED_COLUMN_SETS);
    private final ObjList<LongList> slotMasks = new ObjList<>(MAX_TRACKED_COLUMN_SETS);
    private final int[] sparseFirstRg = new int[MAX_TRACKED_COLUMN_SETS];
    private final int[] sparseHitCounts = new int[MAX_TRACKED_COLUMN_SETS];
    private final ObjList<LongList> sparseHitMasks = new ObjList<>(MAX_TRACKED_COLUMN_SETS);
    private final int[] sparseLastRg = new int[MAX_TRACKED_COLUMN_SETS];
    private long denseSparseSlotHash;
    private boolean hasPrimarySlot;
    private boolean hasPrunedRgs;
    private volatile boolean hasTriggeredSparseLookahead;
    private boolean isBackward;
    private boolean isWarmSparseStart;
    private volatile long lookaheadBudgetBytes = DEFAULT_LOOKAHEAD_BUDGET_BYTES;
    private volatile int lookaheadRgs = DEFAULT_MAX_LOOKAHEAD_RGS;
    private int nextEvictSlot;
    private long primarySlotHash;
    private int rgCount;
    private int slotCount;

    @TestOnly
    public static void resetGlobalCounters() {
        GLOBAL_PREFETCH_CALLS.set(0);
        GLOBAL_PREFETCHED_RGS.set(0);
        GLOBAL_MAX_LOOKAHEAD_OBSERVED.set(0);
    }

    @TestOnly
    public static long getGlobalPrefetchCalls() {
        return GLOBAL_PREFETCH_CALLS.get();
    }

    @TestOnly
    public static long getGlobalPrefetchedRgs() {
        return GLOBAL_PREFETCHED_RGS.get();
    }

    @TestOnly
    public static int getGlobalMaxLookaheadObserved() {
        return GLOBAL_MAX_LOOKAHEAD_OBSERVED.get();
    }

    private static long hashColumns(DirectIntList parquetColumns) {
        long hash = 0xcbf2_9ce4_8422_2325L ^ (parquetColumns.size() >>> 1);
        for (long i = 0, n = parquetColumns.size(); i < n; i += 2) {
            hash ^= parquetColumns.get(i) & 0xFFFF_FFFFL;
            hash *= 0x0100_0000_01b3L;
        }
        return hash;
    }

    private static long estimateRgBytes(ParquetDecoder decoder, int rg, DirectIntList parquetColumns) {
        final long bytes = decoder.getRowGroupColumnsCompressedBytes(rg, parquetColumns);
        return bytes > 0 ? bytes : FALLBACK_RG_BYTES;
    }

    private static void clearBit(LongList mask, int rg) {
        final int word = rg >>> 6;
        if (word < mask.size()) {
            mask.setQuick(word, mask.getQuick(word) & ~(1L << (rg & 63)));
        }
    }

    private static void clearMask(LongList mask) {
        for (int i = 0, n = mask.size(); i < n; i++) {
            mask.setQuick(i, 0L);
        }
    }

    private static boolean isPrefetched(LongList mask, int rg) {
        final int word = rg >>> 6;
        return word < mask.size() && (mask.getQuick(word) & (1L << (rg & 63))) != 0L;
    }

    private static void markPrefetchedRange(LongList mask, int lo, int hi) {
        if (lo >= hi) {
            return;
        }
        final int neededWords = ((hi - 1) >>> 6) + 1;
        while (mask.size() < neededWords) {
            mask.add(0L);
        }
        for (int r = lo; r < hi; r++) {
            final int word = r >>> 6;
            mask.setQuick(word, mask.getQuick(word) | (1L << (r & 63)));
        }
    }

    public synchronized void copyDenseSparseColumnIds(IntList out) {
        out.clear();
        out.addAll(denseSparseColumnIds);
    }

    public synchronized void setWarmSparseStart(boolean isWarmSparseStart) {
        this.isWarmSparseStart = isWarmSparseStart;
    }

    public long getLookaheadBudgetBytes() {
        return lookaheadBudgetBytes;
    }

    public int getLookaheadRgs() {
        return lookaheadRgs;
    }

    public boolean hasTriggeredSparseLookahead() {
        return hasTriggeredSparseLookahead;
    }

    /**
     * Marks row group {@code rg} as statically/interval pruned so subsequent lookahead scans skip
     * it without issuing {@code MADV_WILLNEED} on pruned chunks.
     */
    public synchronized void markPrunedRowGroup(int rg) {
        if (rg >= 0 && (rgCount <= 0 || rg < rgCount)) {
            markPrefetchedRange(prunedRgMask, rg, rg + 1);
            hasPrunedRgs = true;
        }
    }

    public synchronized void reset(int rowGroupCount, boolean isBackward) {
        reset(rowGroupCount, isBackward, false);
    }

    public synchronized void reset(int rowGroupCount, boolean isBackward, boolean isWarmSparseStart) {
        this.rgCount = Math.max(0, rowGroupCount);
        this.isBackward = isBackward;
        this.isWarmSparseStart = isWarmSparseStart;
        this.hasTriggeredSparseLookahead = false;
        this.hasPrimarySlot = false;
        this.primarySlotHash = 0L;
        this.hasPrunedRgs = false;
        this.denseSparseSlotHash = 0L;
        this.denseSparseColumnIds.clear();
        clearMask(this.prunedRgMask);
        this.lookaheadRgs = DEFAULT_MAX_LOOKAHEAD_RGS;
        this.lookaheadBudgetBytes = DEFAULT_LOOKAHEAD_BUDGET_BYTES;
        this.slotCount = 0;
        this.nextEvictSlot = 0;
        for (int i = 0, n = slotMasks.size(); i < n; i++) {
            clearMask(slotMasks.getQuick(i));
        }
        for (int i = 0, n = sparseHitMasks.size(); i < n; i++) {
            clearMask(sparseHitMasks.getQuick(i));
        }
        for (int i = 0; i < MAX_TRACKED_COLUMN_SETS; i++) {
            sparseHitCounts[i] = 0;
            sparseFirstRg[i] = Integer.MAX_VALUE;
            sparseLastRg[i] = -1;
        }
    }

    /**
     * Records the Phase-1 column set so subsequent dense full-window decodes of a distinct
     * Phase-2 column set on the same partition are detected for cross-partition Phase-2 prefetch.
     */
    public synchronized void setPrimaryColumnSet(DirectIntList parquetColumns) {
        if (parquetColumns.size() > 0) {
            this.primarySlotHash = hashColumns(parquetColumns);
            this.hasPrimarySlot = true;
        }
    }

    public void setLookahead(int lookaheadRgs, long lookaheadBudgetBytes) {
        final int clampedRgs = Math.max(0, Math.min(lookaheadRgs, DEFAULT_MAX_LOOKAHEAD_RGS));
        final long clampedBudget = Math.min(Math.max(0L, lookaheadBudgetBytes), DEFAULT_LOOKAHEAD_BUDGET_BYTES);
        if (this.lookaheadRgs == clampedRgs && this.lookaheadBudgetBytes == clampedBudget) {
            return;
        }
        synchronized (this) {
            this.lookaheadRgs = clampedRgs;
            this.lookaheadBudgetBytes = clampedBudget;
        }
    }

    private int resolveSlotIndex(long hash) {
        for (int i = 0; i < slotCount; i++) {
            if (slotHashes.getQuick(i) == hash) {
                return i;
            }
        }
        if (slotCount < MAX_TRACKED_COLUMN_SETS) {
            final int idx = slotCount++;
            if (idx < slotHashes.size()) {
                slotHashes.setQuick(idx, hash);
            } else {
                slotHashes.add(hash);
            }
            if (idx < slotMasks.size()) {
                clearMask(slotMasks.getQuick(idx));
            } else {
                slotMasks.add(new LongList());
            }
            if (idx < sparseHitMasks.size()) {
                clearMask(sparseHitMasks.getQuick(idx));
            } else {
                sparseHitMasks.add(new LongList());
            }
            sparseHitCounts[idx] = 0;
            sparseFirstRg[idx] = Integer.MAX_VALUE;
            sparseLastRg[idx] = -1;
            return idx;
        }
        final int idx = nextEvictSlot;
        nextEvictSlot = (nextEvictSlot + 1) % MAX_TRACKED_COLUMN_SETS;
        slotHashes.setQuick(idx, hash);
        clearMask(slotMasks.getQuick(idx));
        clearMask(sparseHitMasks.getQuick(idx));
        sparseHitCounts[idx] = 0;
        sparseFirstRg[idx] = Integer.MAX_VALUE;
        sparseLastRg[idx] = -1;
        return idx;
    }

    private LongList resolveMask(long hash) {
        return slotMasks.getQuick(resolveSlotIndex(hash));
    }

    /**
     * Adaptively prefetches Phase-2 / sparse late-materialized columns ahead of {@code rg}.
     * Tracks distinct row-group hit density per column set so ultra-sparse point queries issue
     * zero speculative read-ahead, while queries touching late columns across &gt;= 50% of row
     * groups ramp {@code MADV_WILLNEED} lookahead smoothly without disturbing CPU late decoding.
     *
     * @return the number of newly prefetched row groups (0 when throttled or already covered)
     */
    public int prefetchForSparseDecode(ParquetDecoder decoder, DirectIntList parquetColumns, int rg) {
        return prefetchForSparseDecode(decoder, parquetColumns, rg, true);
    }

    /**
     * Adaptively prefetches sparse or packed late-materialized columns ahead of {@code rg}.
     * When {@code isPayloadDecode} is {@code false} (e.g. second-stage filter columns decoded via
     * packed dictionary rows), ramps intra-partition lookahead without promoting cross-partition
     * Phase-2 payload state.
     *
     * @return the number of newly prefetched row groups (0 when throttled or already covered)
     */
    public int prefetchForSparseDecode(ParquetDecoder decoder, DirectIntList parquetColumns, int rg, boolean isPayloadDecode) {
        if (!decoder.isMmapBacked() || parquetColumns.size() == 0 || rg < 0) {
            return 0;
        }
        final long hash = hashColumns(parquetColumns);
        final int adaptiveLookahead;
        final long budget;
        synchronized (this) {
            final int totalRgs = this.rgCount > 0 ? this.rgCount : decoder.getRowGroupCount();
            if (totalRgs <= 0 || rg >= totalRgs) {
                return 0;
            }
            if (this.rgCount <= 0) {
                this.rgCount = totalRgs;
            }
            final int maxLookahead = this.lookaheadRgs;
            budget = this.lookaheadBudgetBytes;
            if (maxLookahead <= 0 || budget <= 0L) {
                return 0;
            }
            final int slot = resolveSlotIndex(hash);
            if (!recordSparseHitAndIsDense(slot, rg)) {
                return 0;
            }
            final int hits = sparseHitCounts[slot];
            if (isWarmSparseStart && hits < 5) {
                adaptiveLookahead = Math.min(8, maxLookahead);
            } else if (hits < 5) {
                adaptiveLookahead = Math.min(4, maxLookahead);
            } else if (hits < 8) {
                adaptiveLookahead = Math.min(8, maxLookahead);
            } else {
                adaptiveLookahead = maxLookahead;
            }
            if (isPayloadDecode) {
                if (!hasTriggeredSparseLookahead || denseSparseSlotHash != hash) {
                    recordDenseSparseColumns(decoder, parquetColumns, hash);
                }
                hasTriggeredSparseLookahead = true;
            }
        }
        return prefetchForDecode0(decoder, parquetColumns, rg, false, adaptiveLookahead, budget, false);
    }

    /**
     * Prefetches up to {@code maxRgs} explicit surviving row-group indices in scan order from
     * {@code rowGroups} within {@code lookaheadBudgetBytes}, coalescing contiguous runs into
     * single {@code MADV_WILLNEED} batches and recording exact per-RG coverage in this
     * coordinator's bitmask.
     *
     * @return the number of newly prefetched row groups
     */
    public int prefetchRowGroups(
            ParquetDecoder decoder,
            DirectIntList parquetColumns,
            IntList rowGroups,
            int maxRgs,
            long lookaheadBudgetBytes
    ) {
        if (!decoder.isMmapBacked() || parquetColumns.size() == 0 || rowGroups.size() == 0 || maxRgs <= 0 || lookaheadBudgetBytes <= 0L) {
            return 0;
        }
        final long hash = hashColumns(parquetColumns);
        final long effectiveCap = Math.min(lookaheadBudgetBytes, DEFAULT_LOOKAHEAD_BUDGET_BYTES);
        final int limit = Math.min(rowGroups.size(), Math.min(maxRgs, DEFAULT_MAX_LOOKAHEAD_RGS));
        long plannedBytes = 0L;
        int totalPrefetched = 0;
        int idx = 0;
        while (idx < limit && (totalPrefetched == 0 || plannedBytes < effectiveCap)) {
            int claimLo = 0;
            int claimHi = 0;
            boolean isBackward;
            int observedLookahead;
            final long remainingCapForRun = Math.max(0L, effectiveCap - plannedBytes);
            synchronized (this) {
                final int totalRgs = this.rgCount > 0 ? this.rgCount : decoder.getRowGroupCount();
                if (totalRgs <= 0) {
                    return totalPrefetched;
                }
                if (this.rgCount <= 0) {
                    this.rgCount = totalRgs;
                }
                observedLookahead = Math.max(0, Math.min(this.lookaheadRgs, DEFAULT_MAX_LOOKAHEAD_RGS));
                isBackward = this.isBackward;
                final LongList mask = resolveMask(hash);
                while (idx < limit) {
                    final int rg = rowGroups.getQuick(idx);
                    if (rg >= 0 && rg < totalRgs && !isPrefetched(mask, rg)) {
                        break;
                    }
                    idx++;
                }
                if (idx >= limit) {
                    break;
                }
                final int firstRg = rowGroups.getQuick(idx);
                final long firstSz = estimateRgBytes(decoder, firstRg, parquetColumns);
                if (totalPrefetched > 0 && firstSz > effectiveCap - plannedBytes) {
                    break;
                }
                claimLo = firstRg;
                claimHi = firstRg + 1;
                plannedBytes = firstSz > effectiveCap - plannedBytes ? effectiveCap : plannedBytes + firstSz;
                idx++;
                while (idx < limit && plannedBytes < effectiveCap) {
                    final int nextRg = rowGroups.getQuick(idx);
                    final int expectedNext = isBackward ? claimLo - 1 : claimHi;
                    if (nextRg != expectedNext || nextRg < 0 || nextRg >= totalRgs || isPrefetched(mask, nextRg)) {
                        break;
                    }
                    final long sz = estimateRgBytes(decoder, nextRg, parquetColumns);
                    if (sz > effectiveCap - plannedBytes) {
                        break;
                    }
                    if (isBackward) {
                        claimLo = nextRg;
                    } else {
                        claimHi = nextRg + 1;
                    }
                    plannedBytes += sz;
                    idx++;
                }
                markPrefetchedRange(mask, claimLo, claimHi);
            }
            final int count = claimHi - claimLo;
            if (count <= 0) {
                break;
            }
            GLOBAL_PREFETCH_CALLS.incrementAndGet();
            GLOBAL_PREFETCHED_RGS.addAndGet(count);
            updateMaxLookahead(observedLookahead);
            final long maxBytes = count == 1 ? DEFAULT_LOOKAHEAD_BUDGET_BYTES : remainingCapForRun;
            decoder.prefetchRowGroupRange(parquetColumns, claimLo, claimHi, maxBytes, isBackward);
            totalPrefetched += count;
        }
        return totalPrefetched;
    }

    public int prefetchRowGroups(
            ParquetDecoder decoder,
            DirectIntList parquetColumns,
            IntList rowGroups,
            long lookaheadBudgetBytes
    ) {
        return prefetchRowGroups(decoder, parquetColumns, rowGroups, rowGroups.size(), lookaheadBudgetBytes);
    }

    /**
     * Claims the next unprefetched row-group range ahead of {@code rg} using the coordinator's
     * current lookahead configuration read atomically under the coordinator lock, and issues a
     * single coalesced {@code MADV_WILLNEED} batch outside the lock.
     *
     * @return the number of newly prefetched row groups (0 when already covered by a peer worker)
     */
    public int prefetchForDecode(ParquetDecoder decoder, DirectIntList parquetColumns, int rg) {
        return prefetchForDecode0(decoder, parquetColumns, rg, true, 0, 0L, false);
    }

    /**
     * Claims the next unprefetched row-group range ahead of {@code rg} up to
     * {@code lookaheadRgs} / {@code lookaheadBudgetBytes} and issues a single coalesced
     * {@code MADV_WILLNEED} batch outside the lock.
     *
     * @return the number of newly prefetched row groups (0 when already covered by a peer worker)
     */
    public int prefetchForDecode(
            ParquetDecoder decoder,
            DirectIntList parquetColumns,
            int rg,
            int lookaheadRgs,
            long lookaheadBudgetBytes
    ) {
        return prefetchForDecode0(decoder, parquetColumns, rg, false, lookaheadRgs, lookaheadBudgetBytes, false);
    }

    /**
     * Claims the next unprefetched row-group range ahead of {@code rg} for a full-window payload
     * decode and, when {@code parquetColumns} differs from the Phase-1 primary set, applies the
     * per-slot RG hit-density gate before promoting cross-partition Phase-2 payload prefetch.
     *
     * @return the number of newly prefetched row groups (0 when already covered by a peer worker)
     */
    public int prefetchForPayloadDecode(
            ParquetDecoder decoder,
            DirectIntList parquetColumns,
            int rg,
            int lookaheadRgs,
            long lookaheadBudgetBytes
    ) {
        return prefetchForDecode0(decoder, parquetColumns, rg, false, lookaheadRgs, lookaheadBudgetBytes, true);
    }

    private int prefetchForDecode0(
            ParquetDecoder decoder,
            DirectIntList parquetColumns,
            int rg,
            boolean useConfiguredLookahead,
            int explicitLookaheadRgs,
            long explicitLookaheadBudgetBytes,
            boolean isTrackPayloadDensity
    ) {
        if (!decoder.isMmapBacked() || parquetColumns.size() == 0 || rg < 0) {
            return 0;
        }
        final long hash = hashColumns(parquetColumns);

        int claimLo = 0;
        int claimHi = 0;
        boolean backward;
        final int clampedLookahead;
        final long effectiveCap;

        synchronized (this) {
            final int rawLookahead = useConfiguredLookahead ? this.lookaheadRgs : explicitLookaheadRgs;
            final long rawBudget = useConfiguredLookahead ? this.lookaheadBudgetBytes : explicitLookaheadBudgetBytes;
            clampedLookahead = Math.max(0, Math.min(rawLookahead, DEFAULT_MAX_LOOKAHEAD_RGS));
            effectiveCap = Math.min(Math.max(0L, rawBudget), DEFAULT_LOOKAHEAD_BUDGET_BYTES);
            final int totalRgs = this.rgCount > 0 ? this.rgCount : decoder.getRowGroupCount();
            if (totalRgs <= 0 || rg >= totalRgs) {
                return 0;
            }
            if (this.rgCount <= 0) {
                this.rgCount = totalRgs;
            }
            backward = this.isBackward;
            if (isTrackPayloadDensity && hasPrimarySlot && hash != primarySlotHash && clampedLookahead > 0) {
                final int slot = resolveSlotIndex(hash);
                if (recordSparseHitAndIsDense(slot, rg)) {
                    if (!hasTriggeredSparseLookahead || denseSparseSlotHash != hash) {
                        recordDenseSparseColumns(decoder, parquetColumns, hash);
                    }
                    hasTriggeredSparseLookahead = true;
                }
            }
            final LongList mask = resolveMask(hash);
            if (hasPrunedRgs) {
                clearBit(prunedRgMask, rg);
            }
            if (!backward) {
                if (!isPrefetched(mask, rg)) {
                    final int maxTargetHi = Math.min(totalRgs, rg + 1 + clampedLookahead);
                    claimLo = rg;
                    int hi = rg + 1;
                    long plannedBytes = estimateRgBytes(decoder, rg, parquetColumns);
                    while (hi < maxTargetHi && plannedBytes < effectiveCap
                            && !isPrefetched(mask, hi) && !isPruned(hi)) {
                        final long sz = estimateRgBytes(decoder, hi, parquetColumns);
                        if (sz > effectiveCap - plannedBytes) {
                            break;
                        }
                        plannedBytes += sz;
                        hi++;
                    }
                    claimHi = hi;
                } else {
                    long coveredBytes = 0L;
                    int cursor = rg + 1;
                    int lookaheadSpan = 0;
                    while (cursor < totalRgs && lookaheadSpan < clampedLookahead && coveredBytes < effectiveCap) {
                        if (isPruned(cursor)) {
                            cursor++;
                            continue;
                        }
                        if (!isPrefetched(mask, cursor)) {
                            break;
                        }
                        final long sz = estimateRgBytes(decoder, cursor, parquetColumns);
                        coveredBytes = sz > effectiveCap - coveredBytes ? effectiveCap : coveredBytes + sz;
                        cursor++;
                        lookaheadSpan++;
                    }
                    claimLo = cursor;
                    int hi = cursor;
                    while (hi < totalRgs && lookaheadSpan < clampedLookahead && coveredBytes < effectiveCap
                            && !isPrefetched(mask, hi) && !isPruned(hi)) {
                        final long sz = estimateRgBytes(decoder, hi, parquetColumns);
                        if (sz > effectiveCap - coveredBytes) {
                            break;
                        }
                        coveredBytes += sz;
                        hi++;
                        lookaheadSpan++;
                    }
                    claimHi = hi;
                }
            } else {
                if (!isPrefetched(mask, rg)) {
                    final int minTargetLo = Math.max(0, rg - clampedLookahead);
                    claimHi = rg + 1;
                    int lo = rg;
                    long plannedBytes = estimateRgBytes(decoder, rg, parquetColumns);
                    while (lo > minTargetLo && plannedBytes < effectiveCap
                            && !isPrefetched(mask, lo - 1) && !isPruned(lo - 1)) {
                        final long sz = estimateRgBytes(decoder, lo - 1, parquetColumns);
                        if (sz > effectiveCap - plannedBytes) {
                            break;
                        }
                        lo--;
                        plannedBytes += sz;
                    }
                    claimLo = lo;
                } else {
                    long coveredBytes = 0L;
                    int cursor = rg - 1;
                    int lookaheadSpan = 0;
                    while (cursor >= 0 && lookaheadSpan < clampedLookahead && coveredBytes < effectiveCap) {
                        if (isPruned(cursor)) {
                            cursor--;
                            continue;
                        }
                        if (!isPrefetched(mask, cursor)) {
                            break;
                        }
                        final long sz = estimateRgBytes(decoder, cursor, parquetColumns);
                        coveredBytes = sz > effectiveCap - coveredBytes ? effectiveCap : coveredBytes + sz;
                        cursor--;
                        lookaheadSpan++;
                    }
                    claimHi = cursor + 1;
                    int lo = claimHi;
                    while (lo > 0 && lookaheadSpan < clampedLookahead && coveredBytes < effectiveCap
                            && !isPrefetched(mask, lo - 1) && !isPruned(lo - 1)) {
                        final long sz = estimateRgBytes(decoder, lo - 1, parquetColumns);
                        if (sz > effectiveCap - coveredBytes) {
                            break;
                        }
                        lo--;
                        coveredBytes += sz;
                        lookaheadSpan++;
                    }
                    claimLo = lo;
                }
            }
            markPrefetchedRange(mask, claimLo, claimHi);
        }

        final int count = claimHi - claimLo;
        if (count <= 0) {
            return 0;
        }
        GLOBAL_PREFETCH_CALLS.incrementAndGet();
        GLOBAL_PREFETCHED_RGS.addAndGet(count);
        updateMaxLookahead(clampedLookahead);
        final long maxBytes = count == 1 ? DEFAULT_LOOKAHEAD_BUDGET_BYTES : effectiveCap;
        decoder.prefetchRowGroupRange(parquetColumns, claimLo, claimHi, maxBytes, backward);
        return count;
    }

    private boolean isPruned(int rg) {
        return hasPrunedRgs && isPrefetched(prunedRgMask, rg);
    }

    private boolean recordSparseHitAndIsDense(int slot, int rg) {
        final LongList seen = sparseHitMasks.getQuick(slot);
        if (!isPrefetched(seen, rg)) {
            markPrefetchedRange(seen, rg, rg + 1);
            sparseHitCounts[slot]++;
            if (rg < sparseFirstRg[slot]) {
                sparseFirstRg[slot] = rg;
            }
            if (rg > sparseLastRg[slot]) {
                sparseLastRg[slot] = rg;
            }
        }
        final int hits = sparseHitCounts[slot];
        final int span = sparseLastRg[slot] - sparseFirstRg[slot] + 1;
        final int minHits = isWarmSparseStart ? 1 : 3;
        return hits >= minHits && (span < 3 || hits * 2 >= span);
    }

    private void recordDenseSparseColumns(ParquetDecoder decoder, DirectIntList parquetColumns, long hash) {
        denseSparseColumnIds.clear();
        for (long i = 0, n = parquetColumns.size(); i < n; i += 2) {
            final int colId = decoder.getColumnId(parquetColumns.get(i));
            if (colId >= 0) {
                denseSparseColumnIds.add(colId);
            }
        }
        denseSparseSlotHash = hash;
    }

    private static void updateMaxLookahead(int value) {
        while (true) {
            final int cur = GLOBAL_MAX_LOOKAHEAD_OBSERVED.get();
            if (value <= cur || GLOBAL_MAX_LOOKAHEAD_OBSERVED.compareAndSet(cur, value)) {
                return;
            }
        }
    }
}
