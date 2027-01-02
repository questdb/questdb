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

package io.questdb.cairo;

import io.questdb.cairo.idx.PartitionIndexStreamBuilder;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.batch.ParquetPartitionSink;
import io.questdb.griffin.engine.table.csv.CsvNativeDecoder;
import io.questdb.mp.continuation.Fiber;
import io.questdb.std.Chars;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Shared bounded-window Parquet + symbol-index scheduler driven exclusively by Java
 * {@link BulkParallelRunner} workers over single-threaded Rust SIMD kernels (zero Rayon).
 * <p>
 * Used by both {@link ParquetPartitionSink} (on {@code sharedPoolQuery}) and
 * {@code CopySimdCsvImporter} (on {@code sharedPoolWrite}).
 */
public final class ParquetWindowEncodeScheduler {
    public static final long SMALL_PARTITION_INLINE_MAX_BYTES = 2L * 1024L * 1024L;
    public static final int SMALL_PARTITION_INLINE_ROW_THRESHOLD = 4_096;
    private static final long CURSOR_DONE = -2L;
    private static final long CURSOR_EMPTY = 0L;
    private static final long CURSOR_TRANSITIONING = -1L;
    private static final int MAX_WINDOW_RGS = 16;
    private static final long SMALL_INLINE_EST_BYTES = 4L * 1024L * 1024L;
    private static final int SMALL_PARTITION_INLINE_MIN_ROWS = 256;
    private static final int SPIN_BEFORE_PARK = 64;
    private static final long PARK_NANOS = 50_000L;

    private ParquetWindowEncodeScheduler() {
    }

    /**
     * Sorts partition indices {@code [0, partCount)} in descending Longest-Processing-Time (LPT)
     * order by {@code weights[p]}, breaking ties by ascending original partition index.
     * <p>
     * Uses an in-place primitive heapsort ({@code O(P log P)} worst-case, zero boxing).
     * Output buffers MUST still be indexed by the original partition index ({@code ascending part_ts}).
     */
    public static int[] buildLptOrder(int partCount, long[] weights) {
        final int[] order = new int[Math.max(0, partCount)];
        for (int i = 0; i < partCount; i++) {
            order[i] = i;
        }
        if (partCount <= 1) {
            return order;
        }
        // Build min-heap (with respect to LPT priority: smallest priority at root so extracting
        // to the tail leaves order[0..partCount-1] sorted descending by weight, ascending by idx).
        for (int i = (partCount >>> 1) - 1; i >= 0; i--) {
            siftDownMinPriority(order, i, partCount, weights);
        }
        for (int end = partCount - 1; end > 0; end--) {
            final int tmp = order[0];
            order[0] = order[end];
            order[end] = tmp;
            siftDownMinPriority(order, 0, end, weights);
        }
        return order;
    }

    /**
     * Computes the bounded number of concurrently active partitions for Stage-2 flat scheduling.
     * <ul>
     *   <li>Returns {@code 1} when {@code partCount <= 1 || effectiveWorkers <= 1}.</li>
     *   <li>For wide tables ({@code colCount >= effectiveWorkers}, e.g. 105 cols on 14 cores),
     *       picks {@code 2..4} active partitions so serial chunk/window transitions on one slot
     *       are hidden by parallel column work on sibling slots while keeping peak Stage-2 RAM
     *       bounded.</li>
     *   <li>For narrow tables ({@code colCount < effectiveWorkers}), scales up so
     *       {@code activePartCap * colCount >= 2 * effectiveWorkers} (capped at
     *       {@code min(partCount, effectiveWorkers)}).</li>
     *   <li>Always enforces {@code stage2WorkBudgetBytes / estPerPartBytes} when
     *       {@code stage2WorkBudgetBytes >= 0 && estPerPartBytes > 0} so tight RAM never OOMs.</li>
     * </ul>
     */
    public static int computeActivePartCap(
            int partCount,
            int effectiveWorkers,
            int colCount,
            long stage2WorkBudgetBytes,
            long estPerPartBytes
    ) {
        if (partCount <= 1 || effectiveWorkers <= 1) {
            return 1;
        }
        final int safeCols = Math.max(1, colCount);
        final int minForCols = (int) Math.min(effectiveWorkers, (2L * effectiveWorkers + safeCols - 1L) / safeCols);
        final int desired;
        if (safeCols >= effectiveWorkers) {
            // Wide table: 2 active slots for <= 11 workers, 3 for 12..19, 4 for 20+ workers.
            desired = effectiveWorkers >= 20 ? 4 : (effectiveWorkers >= 12 ? 3 : 2);
        } else {
            desired = Math.max(2, minForCols);
        }
        int cap = Math.min(partCount, Math.min(effectiveWorkers, Math.max(minForCols, desired)));
        if (estPerPartBytes > 0L) {
            if (stage2WorkBudgetBytes == 0L) {
                return 1;
            }
            if (stage2WorkBudgetBytes > 0L) {
                final long memCap = Math.max(1L, stage2WorkBudgetBytes / estPerPartBytes);
                if (cap > memCap) {
                    cap = (int) memCap;
                }
            }
        }
        return Math.max(1, cap);
    }

    /**
     * Row threshold below which a partition (that also satisfies
     * {@code estPartBytes <= SMALL_PARTITION_INLINE_MAX_BYTES}) is dispatched to the inline
     * small-partition tail instead of paying per-column atomic scheduling overhead.
     */
    public static int smallPartitionRowThreshold(int colCount) {
        final int safeCols = Math.max(1, colCount);
        final int raw = 32_768 / safeCols;
        return Math.max(SMALL_PARTITION_INLINE_MIN_ROWS, Math.min(SMALL_PARTITION_INLINE_ROW_THRESHOLD, raw));
    }

    /**
     * Translates a Rust cancellation {@link CairoException} into the caller's authentic
     * circuit-breaker / cancellation exception while preserving genuine I/O, OOM, or layout errors.
     */
    public static void checkCancelledOrRethrow(
            CairoException e,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr
    ) {
        if (breaker != null && breaker.checkIfTripped()) {
            if (cancelFlagAddr != 0L) {
                Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 1);
            }
            throwCancelled(breaker);
        }
        if (cancelFlagAddr != 0L
                && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0
                && !e.isOutOfMemory()
                && e.getErrno() == 0
                && Chars.contains(e.getFlyweightMessage(), "cancelled")) {
            throw CairoException.queryCancelled();
        }
        throw e;
    }

    /**
     * Computes bounded {@code windowRgs} for a partition: returns {@code 1} when
     * {@code colCount >= effectiveWorkers} or inline execution, otherwise
     * {@code ceil(effectiveWorkers / colCount)} capped to {@code <= 16}, total row groups,
     * and {@code maxWindowBytes}.
     */
    public static int computeWindowRgs(
            int effectiveWorkers,
            int colCount,
            long rowCount,
            long rowGroupSize,
            long maxWindowBytes
    ) {
        if (effectiveWorkers <= 1 || colCount <= 0 || rowCount <= 0L) {
            return 1;
        }
        final long safeRgSize = Math.max(1L, rowGroupSize);
        final long totalRgs = (rowCount + safeRgSize - 1L) / safeRgSize;
        if (totalRgs <= 1L || colCount >= effectiveWorkers) {
            return 1;
        }
        final long desired = ((long) effectiveWorkers + colCount - 1L) / colCount;
        long win = Math.min(totalRgs, Math.min(MAX_WINDOW_RGS, Math.max(1L, desired)));
        if (maxWindowBytes > 0L) {
            final long rowsPerRg = Math.min(rowCount, safeRgSize);
            final long bytesPerRow = (long) colCount * Long.BYTES;
            final long estRgBytes = rowsPerRg > (Long.MAX_VALUE / bytesPerRow)
                    ? Long.MAX_VALUE
                    : rowsPerRg * bytesPerRow;
            final long maxByMem = Math.max(1L, maxWindowBytes / Math.max(1L, estRgBytes));
            if (win > maxByMem) {
                win = maxByMem;
            }
        }
        return (int) Math.max(1L, win);
    }

    /**
     * Drives a {@code PartitionEncodeSession} to completion (consumes/frees {@code sessionPtr} on
     * both success and failure!), optionally overlapping per-column
     * {@link PartitionIndexStreamBuilder} single-shot dense index building on window 0.
     * <ul>
     *   <li>When {@code isInlineWorker == true} ({@code P >= W}) or {@code effectiveWorkers <= 1}
     *       or {@code (partRows < SMALL_PARTITION_INLINE_ROW_THRESHOLD && colCount <= 8)}:
     *       runs 100% inline on the caller (zero queue wakeup overhead).</li>
     *   <li>Otherwise ({@code 1 <= P < W}): fans out per-column index builds (window 0) +
     *       {@code (rgOff, colIdx)} column-chunk encodes onto {@code runner}, flushing each
     *       bounded window with {@code nativeWriteEncodedWindow} before advancing.</li>
     * </ul>
     */
    public static void runEncodeSession(
            long sessionPtr,
            int colCount,
            @Nullable LPSZ partDir,
            long partRows,
            long colDescAddr,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            boolean isInlineWorker,
            @Nullable BulkParallelRunner runner,
            int maxWorkers,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr,
            long resultOutPtr
    ) {
        boolean isFinished = false;
        try {
            final int rgCount = ParquetPartitionSink.nativeGetSessionRgCount(sessionPtr);
            final int windowRgs = Math.max(1, ParquetPartitionSink.nativeGetSessionWindowRgs(sessionPtr));
            final int idxCount = (indexFactory != null && partDir != null) ? indexFactory.getBuilderCount() : 0;
            final int effectiveWorkers = isInlineWorker
                    ? 1
                    : Math.min(Math.max(1, maxWorkers), runner != null ? runner.getMaxWorkers() : 1);
            final boolean isRunInline = isInlineWorker
                    || effectiveWorkers <= 1
                    || (partRows < SMALL_PARTITION_INLINE_ROW_THRESHOLD && colCount <= 8);

            boolean isIndexBuilt = idxCount == 0;
            if (isRunInline) {
                if (!isIndexBuilt) {
                    checkBreaker(breaker, cancelFlagAddr);
                    indexFactory.buildSingleBatch(partDir, partRows, colDescAddr, colCount);
                    isIndexBuilt = true;
                }
                for (int rgBase = 0; rgBase < rgCount; rgBase += windowRgs) {
                    final int winRgs = Math.min(windowRgs, rgCount - rgBase);
                    for (int rgOff = 0; rgOff < winRgs; rgOff++) {
                        final int rgIdx = rgBase + rgOff;
                        final int slotBase = rgOff * colCount;
                        for (int colIdx = 0; colIdx < colCount; colIdx++) {
                            checkBreaker(breaker, cancelFlagAddr);
                            ParquetPartitionSink.nativeEncodeColumnChunk(
                                    sessionPtr,
                                    rgIdx,
                                    colIdx,
                                    slotBase + colIdx,
                                    cancelFlagAddr
                            );
                        }
                    }
                    checkBreaker(breaker, cancelFlagAddr);
                    ParquetPartitionSink.nativeWriteEncodedWindow(sessionPtr, winRgs, cancelFlagAddr);
                }
            } else {
                for (int rgBase = 0; rgBase < rgCount; rgBase += windowRgs) {
                    final int winRgs = Math.min(windowRgs, rgCount - rgBase);
                    final int encodeItems = winRgs * colCount;
                    final int windowIdxCount = !isIndexBuilt ? idxCount : 0;
                    final int totalItems = windowIdxCount + encodeItems;
                    final int baseRg = rgBase;
                    runner.run(
                            totalItems,
                            effectiveWorkers,
                            itemIndex -> {
                                try {
                                    if (itemIndex < windowIdxCount) {
                                        indexFactory.buildSingleBatchForColumn(
                                                itemIndex,
                                                partDir,
                                                partRows,
                                                colDescAddr,
                                                colCount
                                        );
                                    } else {
                                        final int encIdx = itemIndex - windowIdxCount;
                                        final int rgOff = encIdx / colCount;
                                        final int colIdx = encIdx - rgOff * colCount;
                                        ParquetPartitionSink.nativeEncodeColumnChunk(
                                                sessionPtr,
                                                baseRg + rgOff,
                                                colIdx,
                                                encIdx,
                                                cancelFlagAddr
                                        );
                                    }
                                } catch (CairoException e) {
                                    checkCancelledOrRethrow(e, null, cancelFlagAddr);
                                }
                            },
                            breaker,
                            cancelFlagAddr
                    );
                    if (windowIdxCount > 0) {
                        isIndexBuilt = true;
                    }
                    checkBreaker(breaker, cancelFlagAddr);
                    ParquetPartitionSink.nativeWriteEncodedWindow(sessionPtr, winRgs, cancelFlagAddr);
                }
                if (!isIndexBuilt) {
                    // Handles 0-RG edge case (e.g. empty partition) cleanly.
                    checkBreaker(breaker, cancelFlagAddr);
                    if (idxCount > 1) {
                        runner.run(
                                idxCount,
                                effectiveWorkers,
                                bIdx -> indexFactory.buildSingleBatchForColumn(
                                        bIdx,
                                        partDir,
                                        partRows,
                                        colDescAddr,
                                        colCount
                                ),
                                breaker,
                                cancelFlagAddr
                        );
                    } else {
                        indexFactory.buildSingleBatch(partDir, partRows, colDescAddr, colCount);
                    }
                }
            }

            checkBreaker(breaker, cancelFlagAddr);
            isFinished = true;
            ParquetPartitionSink.nativeFinishEncodeSession(sessionPtr, resultOutPtr, cancelFlagAddr);
        } catch (CairoException e) {
            checkCancelledOrRethrow(e, breaker, cancelFlagAddr);
        } finally {
            if (!isFinished) {
                ParquetPartitionSink.nativeDestroyEncodeSession(sessionPtr);
            }
        }
    }

    /**
     * Drives a {@code SpilledParquetPartitionMerger} pull loop to completion (consumes/frees
     * {@code mergerPtr} on both success and failure!), building streaming indexes in lockstep with
     * each merged chunk (0x Parquet decode).
     * <ul>
     *   <li>When {@code isInlineWorker == true} ({@code P >= W}) or {@code effectiveWorkers <= 1}:
     *       runs inline on the caller.</li>
     *   <li>Otherwise ({@code 1 <= P < W}): fans out {@code nativeMaterializeSpilledParquetColumn},
     *       then {@code nativeEncodeSpilledParquetColumn} + {@code idxBuilder.pushBatchForColumn}
     *       concurrently across {@code runner} per chunk, writes each chunk with
     *       {@code nativeWriteSpilledParquetChunk}, and at EOF finishes the index builder and
     *       Parquet merger.</li>
     * </ul>
     */
    public static void runSpilledParquetMerger(
            long mergerPtr,
            int colCount,
            @Nullable LPSZ partDir,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            boolean isInlineWorker,
            @Nullable BulkParallelRunner runner,
            int maxWorkers,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr,
            long resultOutPtr,
            DirectLongList colDescScratch
    ) {
        boolean isFinished = false;
        boolean isIdxFinished = false;
        PartitionIndexStreamBuilder idxBuilder = null;
        try {
            final int idxCount = (indexFactory != null && partDir != null) ? indexFactory.getBuilderCount() : 0;
            final int effectiveWorkers = isInlineWorker
                    ? 1
                    : Math.min(Math.max(1, maxWorkers), runner != null ? runner.getMaxWorkers() : 1);
            final boolean isRunInline = isInlineWorker || effectiveWorkers <= 1;

            if (idxCount > 0) {
                final long requiredLongs = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_LONGS;
                if (requiredLongs > 0 && colDescScratch.getCapacity() < requiredLongs) {
                    colDescScratch.setCapacity(requiredLongs);
                }
                idxBuilder = indexFactory.openPartition(partDir, false);
            }

            long rowOffset = 0L;
            while (true) {
                checkBreaker(breaker, cancelFlagAddr);
                final int chunkRows = ParquetPartitionSink.nativeNextSpilledParquetChunk(mergerPtr, cancelFlagAddr);
                if (chunkRows <= 0) {
                    break;
                }

                // 1. Materialize columns into chunk buffers (parallel across columns when 1 <= P < W).
                if (isRunInline || colCount <= 1) {
                    for (int c = 0; c < colCount; c++) {
                        checkBreaker(breaker, cancelFlagAddr);
                        ParquetPartitionSink.nativeMaterializeSpilledParquetColumn(mergerPtr, c, cancelFlagAddr);
                    }
                } else {
                    runner.run(
                            colCount,
                            effectiveWorkers,
                            c -> {
                                try {
                                    ParquetPartitionSink.nativeMaterializeSpilledParquetColumn(mergerPtr, c, cancelFlagAddr);
                                } catch (CairoException e) {
                                    checkCancelledOrRethrow(e, null, cancelFlagAddr);
                                }
                            },
                            breaker,
                            cancelFlagAddr
                    );
                }

                // 2. Prepare chunk row-group encoding & fill ColBufDesc for streaming index push.
                checkBreaker(breaker, cancelFlagAddr);
                final int rgCount = ParquetPartitionSink.nativePrepareSpilledParquetChunkEncode(mergerPtr);
                final long colDescAddr;
                if (idxBuilder != null) {
                    colDescAddr = colDescScratch.getAddress();
                    ParquetPartitionSink.nativeFillSpilledParquetColDescs(mergerPtr, colDescAddr, colCount);
                } else {
                    colDescAddr = 0L;
                }

                // 3. Encode Parquet column chunks + stream-push index batch concurrently (or inline).
                final int encodeItems = rgCount * colCount;
                if (isRunInline || (idxCount + encodeItems) <= 1) {
                    if (idxBuilder != null) {
                        checkBreaker(breaker, cancelFlagAddr);
                        idxBuilder.pushBatch(rowOffset, chunkRows, colDescAddr, colCount);
                    }
                    for (int rg = 0; rg < rgCount; rg++) {
                        final int slotBase = rg * colCount;
                        for (int c = 0; c < colCount; c++) {
                            checkBreaker(breaker, cancelFlagAddr);
                            ParquetPartitionSink.nativeEncodeSpilledParquetColumn(
                                    mergerPtr,
                                    rg,
                                    c,
                                    slotBase + c,
                                    cancelFlagAddr
                            );
                        }
                    }
                } else {
                    final PartitionIndexStreamBuilder activeIdx = idxBuilder;
                    final long batchRowOffset = rowOffset;
                    final int totalItems = idxCount + encodeItems;
                    runner.run(
                            totalItems,
                            effectiveWorkers,
                            itemIndex -> {
                                try {
                                    if (itemIndex < idxCount) {
                                        activeIdx.pushBatchForColumn(
                                                itemIndex,
                                                batchRowOffset,
                                                chunkRows,
                                                colDescAddr,
                                                colCount
                                        );
                                    } else {
                                        final int encIdx = itemIndex - idxCount;
                                        final int rg = encIdx / colCount;
                                        final int c = encIdx - rg * colCount;
                                        ParquetPartitionSink.nativeEncodeSpilledParquetColumn(
                                                mergerPtr,
                                                rg,
                                                c,
                                                encIdx,
                                                cancelFlagAddr
                                        );
                                    }
                                } catch (CairoException e) {
                                    checkCancelledOrRethrow(e, null, cancelFlagAddr);
                                }
                            },
                            breaker,
                            cancelFlagAddr
                    );
                }

                // 4. Sequentially write encoded row groups and reclaim chunk memory.
                checkBreaker(breaker, cancelFlagAddr);
                ParquetPartitionSink.nativeWriteSpilledParquetChunk(mergerPtr, cancelFlagAddr);
                rowOffset += chunkRows;
            }

            final long totalRows = rowOffset;
            if (idxBuilder != null) {
                checkBreaker(breaker, cancelFlagAddr);
                if (isRunInline || idxCount <= 1) {
                    idxBuilder.finish(totalRows);
                } else {
                    final PartitionIndexStreamBuilder activeIdx = idxBuilder;
                    runner.run(
                            idxCount,
                            effectiveWorkers,
                            bIdx -> activeIdx.finishForColumn(bIdx, totalRows),
                            breaker,
                            cancelFlagAddr
                    );
                    idxBuilder.close();
                }
                isIdxFinished = true;
            }

            checkBreaker(breaker, cancelFlagAddr);
            isFinished = true;
            ParquetPartitionSink.nativeFinishSpilledParquetMerger(mergerPtr, resultOutPtr, cancelFlagAddr);
        } catch (CairoException e) {
            checkCancelledOrRethrow(e, breaker, cancelFlagAddr);
        } finally {
            if (idxBuilder != null) {
                if (!isIdxFinished) {
                    idxBuilder.abort();
                }
                idxBuilder.close();
            }
            if (!isFinished) {
                ParquetPartitionSink.nativeDestroySpilledParquetMerger(mergerPtr);
            }
        }
    }

    /**
     * Single-level flat ABA-free work-stealing scheduler over {@code partCount} partitions on ONE
     * {@link BulkParallelRunner#run} call (never nests runner calls; 100% deadlock-free even with
     * 0 background helper workers).
     * <p>
     * Sorts partitions in LPT order, bounds concurrent heavy partitions to
     * {@link #computeActivePartCap}, applies per-worker soft slot affinity, drains tiny tail
     * partitions inline under a memory-safe concurrency cap, and tears down all active slots
     * single-threaded in {@code finally} after the parallel worker barrier completes.
     */
    public static <S extends FlatSlot, W> void runFlatPartitionScheduler(
            int partCount,
            long[] partRows,
            long[] partRawBytes,
            int colCount,
            long stage2WorkBudgetBytes,
            long estPerPartBytes,
            @Nullable BulkParallelRunner runner,
            int effectiveWorkers,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr,
            FlatPartitionDriver<S, W> driver
    ) {
        if (partCount <= 0) {
            return;
        }
        final long[] weights = new long[partCount];
        for (int p = 0; p < partCount; p++) {
            final long raw = partRawBytes[p];
            weights[p] = raw > 0L ? raw : Math.max(1L, partRows[p]);
        }
        final int[] lptOrder = buildLptOrder(partCount, weights);

        final int rowThresh = smallPartitionRowThreshold(colCount);
        final int[] heavyOrder = new int[partCount];
        final int[] smallOrder = new int[partCount];
        int heavyCount = 0;
        int smallCount = 0;
        for (int i = 0; i < partCount; i++) {
            final int p = lptOrder[i];
            if (partRows[p] < rowThresh && partRawBytes[p] <= SMALL_PARTITION_INLINE_MAX_BYTES) {
                smallOrder[smallCount++] = p;
            } else {
                heavyOrder[heavyCount++] = p;
            }
        }

        final int workerCount = Math.min(
                Math.max(1, effectiveWorkers),
                runner != null ? Math.max(1, runner.getMaxWorkers()) : 1
        );
        final int activePartCap = heavyCount > 0
                ? computeActivePartCap(heavyCount, workerCount, colCount, stage2WorkBudgetBytes, estPerPartBytes)
                : 0;

        final int maxInlineTotal;
        final int maxInlineWhileHeavy;
        if (stage2WorkBudgetBytes < 0L) {
            maxInlineTotal = workerCount;
            maxInlineWhileHeavy = workerCount;
        } else {
            maxInlineTotal = (int) Math.max(1L, Math.min(workerCount, stage2WorkBudgetBytes / SMALL_INLINE_EST_BYTES));
            if (activePartCap == 0) {
                maxInlineWhileHeavy = maxInlineTotal;
            } else {
                final long safeEst = Math.max(1L, estPerPartBytes);
                final long heavyReserve = activePartCap > Long.MAX_VALUE / safeEst
                        ? Long.MAX_VALUE
                        : (long) activePartCap * safeEst;
                final long slack = stage2WorkBudgetBytes - heavyReserve;
                maxInlineWhileHeavy = slack >= SMALL_INLINE_EST_BYTES
                        ? (int) Math.min(maxInlineTotal, slack / SMALL_INLINE_EST_BYTES)
                        : 0;
            }
        }

        final ObjList<S> slots = new ObjList<>(activePartCap);
        final AtomicInteger nextHeavyPart = new AtomicInteger(0);
        final AtomicInteger nextSmallPart = new AtomicInteger(0);
        final AtomicInteger doneSlots = new AtomicInteger(0);
        final AtomicInteger activeInlineWorkers = new AtomicInteger(0);
        final AtomicBoolean isAborted = new AtomicBoolean(false);
        final Fiber callerFiber = Fiber.current();
        final Thread callerThread = Thread.currentThread();
        final int finalHeavyCount = heavyCount;
        final int finalSmallCount = smallCount;

        try {
            for (int i = 0; i < activePartCap; i++) {
                slots.add(driver.createSlot(i, activePartCap, workerCount));
            }

            final BulkParallelRunner.IndexedWork workerLoop = workerSlot -> {
                if (isAborted.get() || (doneSlots.get() >= activePartCap && nextSmallPart.get() >= finalSmallCount)) {
                    return;
                }
                final boolean isCaller = callerFiber != null
                        ? Fiber.current() == callerFiber
                        : (Fiber.current() == null && Thread.currentThread() == callerThread);
                final ExecutionCircuitBreaker workerBreaker = isCaller ? breaker : null;
                final int startSlot = activePartCap > 0 ? (workerSlot % activePartCap) : 0;
                W workerLocal = null;
                try {
                    workerLocal = driver.createWorkerLocal(workerSlot);
                    int idleSpins = 0;
                    while (!isAborted.get()) {
                        if (isCaller) {
                            checkBreaker(workerBreaker, cancelFlagAddr);
                        } else if (cancelFlagAddr != 0L
                                && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0) {
                            isAborted.set(true);
                            break;
                        }

                        boolean isWorkDone = false;

                        // 1. Scan active heavy slots with soft worker affinity starting at startSlot.
                        for (int step = 0; step < activePartCap; step++) {
                            if (isAborted.get()) {
                                break;
                            }
                            final S slot = slots.getQuick((startSlot + step) % activePartCap);
                            final long cur = slot.claimCursor.get();
                            if (cur == CURSOR_DONE || cur == CURSOR_TRANSITIONING) {
                                continue;
                            }
                            if (cur == CURSOR_EMPTY) {
                                if (slot.claimCursor.compareAndSet(CURSOR_EMPTY, CURSOR_TRANSITIONING)) {
                                    isWorkDone = true;
                                    claimNextHeavyIntoSlot(
                                            slot,
                                            heavyOrder,
                                            finalHeavyCount,
                                            nextHeavyPart,
                                            doneSlots,
                                            isAborted,
                                            workerLocal,
                                            workerBreaker,
                                            cancelFlagAddr,
                                            driver
                                    );
                                    break;
                                }
                                continue;
                            }
                            // Active epoch `(epoch << 32) | taskIdx`: CAS guarantees zero ABA and
                            // guarantees slot.phaseTaskCount belongs to this exact epoch.
                            final int taskIdx = (int) cur;
                            final int taskCount = slot.phaseTaskCount;
                            if (taskIdx < taskCount && slot.claimCursor.compareAndSet(cur, cur + 1L)) {
                                isWorkDone = true;
                                final int phase = slot.phase;
                                driver.runTask(slot, phase, taskIdx, workerLocal, workerBreaker);
                                if (slot.epochRemaining.decrementAndGet() == 0) {
                                    slot.claimCursor.set(CURSOR_TRANSITIONING);
                                    if (!isAborted.get()) {
                                        final boolean hasMorePhases = driver.onPhaseComplete(
                                                slot,
                                                phase,
                                                workerLocal,
                                                workerBreaker
                                        );
                                        if (!hasMorePhases) {
                                            claimNextHeavyIntoSlot(
                                                    slot,
                                                    heavyOrder,
                                                    finalHeavyCount,
                                                    nextHeavyPart,
                                                    doneSlots,
                                                    isAborted,
                                                    workerLocal,
                                                    workerBreaker,
                                                    cancelFlagAddr,
                                                    driver
                                            );
                                        }
                                    }
                                }
                                break;
                            }
                        }

                        if (isWorkDone) {
                            idleSpins = 0;
                            continue;
                        }
                        if (isAborted.get()) {
                            break;
                        }

                        // 2. Steal a tiny inline tail partition under the memory-safe concurrency cap.
                        final boolean isAllHeavyDone = doneSlots.get() >= activePartCap;
                        if (nextSmallPart.get() < finalSmallCount) {
                            final int inlineCap = isAllHeavyDone ? maxInlineTotal : maxInlineWhileHeavy;
                            if (inlineCap > 0 && tryAcquireInlinePermit(activeInlineWorkers, inlineCap)) {
                                try {
                                    final int smallIdx = nextSmallPart.getAndIncrement();
                                    if (smallIdx < finalSmallCount) {
                                        isWorkDone = true;
                                        driver.runSmallPartitionInline(
                                                smallOrder[smallIdx],
                                                workerLocal,
                                                workerBreaker
                                        );
                                    }
                                } finally {
                                    activeInlineWorkers.decrementAndGet();
                                }
                            }
                        }
                        if (isWorkDone) {
                            idleSpins = 0;
                            continue;
                        }

                        // 3. Exit once all heavy slots are permanently retired and small tail is claimed.
                        if (isAllHeavyDone && nextSmallPart.get() >= finalSmallCount) {
                            break;
                        }

                        // 4. Short backoff while a sibling finishes a serial transition.
                        if (idleSpins < SPIN_BEFORE_PARK) {
                            idleSpins++;
                            Thread.onSpinWait();
                        } else {
                            LockSupport.parkNanos(PARK_NANOS);
                        }
                    }
                } catch (Throwable t) {
                    final boolean isCancelFlagSet = cancelFlagAddr != 0L
                            && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0;
                    isAborted.set(true);
                    if (cancelFlagAddr != 0L) {
                        Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 1);
                    }
                    if (t instanceof CairoException ce) {
                        checkCancelledOrRethrow(ce, workerBreaker, isCancelFlagSet ? cancelFlagAddr : 0L);
                    }
                    throw t;
                } finally {
                    driver.closeWorkerLocal(workerLocal);
                }
            };

            if (workerCount <= 1 || runner == null) {
                workerLoop.run(0);
            } else {
                runner.run(workerCount, workerCount, workerLoop, breaker, cancelFlagAddr);
            }
            if (isAborted.get()) {
                checkBreaker(breaker, cancelFlagAddr);
                throw CairoException.queryCancelled();
            }
        } finally {
            for (int i = 0, n = slots.size(); i < n; i++) {
                driver.cleanupSlot(slots.getQuick(i));
            }
        }
    }

    /**
     * Drives all in-RAM partitions of a {@code PartitionMergePlan} to Parquet files + optional
     * symbol indexes using the flat single-level LPT work-stealing scheduler.
     */
    public static void runInRamParquetPartitions(
            long mergePlanPtr,
            int partCount,
            long[] partRows,
            long[] partRawBytes,
            ObjList<DirectUtf8Sink> partDirSinks,
            ObjList<DirectUtf8Sink> partParquetPathSinks,
            long resultsAddr,
            long symDescsAddr,
            int symCount,
            int colCount,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            boolean isByteStreamSplitEnabled,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int parquetVersion,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            long maxWindowBytes,
            long stage2WorkBudgetBytes,
            long estPerPartBytes,
            BulkParallelRunner runner,
            int effectiveWorkers,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr
    ) {
        final int idxCount = indexFactory != null ? indexFactory.getBuilderCount() : 0;
        final long colDescBytes = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;

        final FlatPartitionDriver<InRamParquetSlot, InRamParquetWorkerLocal> driver = new FlatPartitionDriver<>() {
            @Override
            public void cleanupSlot(InRamParquetSlot slot) {
                // Always destroy EncodeSession BEFORE releasing its backing PartitionBuffer!
                if (slot.encSessionPtr != 0L) {
                    ParquetPartitionSink.nativeDestroyEncodeSession(slot.encSessionPtr);
                    slot.encSessionPtr = 0L;
                }
                if (slot.isPartHeld && slot.partIdx >= 0) {
                    ParquetPartitionSink.nativeMergePlanReleasePartition(mergePlanPtr, slot.partIdx);
                    slot.isPartHeld = false;
                    slot.partIdx = -1;
                }
                if (slot.colDescAddr != 0L) {
                    Unsafe.free(slot.colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    slot.colDescAddr = 0L;
                }
                Misc.free(slot.partDirPath);
            }

            @Override
            public void closeWorkerLocal(@Nullable InRamParquetWorkerLocal local) {
                if (local == null) {
                    return;
                }
                if (local.colDescAddr != 0L) {
                    Unsafe.free(local.colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    local.colDescAddr = 0L;
                }
                Misc.free(local.partDirPath);
            }

            @Override
            public InRamParquetSlot createSlot(int slotIdx, int activePartCap, int workerCount) {
                final long colDescAddr = idxCount > 0
                        ? Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT)
                        : 0L;
                try {
                    final Path partDirPath = idxCount > 0 ? new Path() : null;
                    return new InRamParquetSlot(activePartCap, workerCount, colDescAddr, partDirPath);
                } catch (Throwable t) {
                    if (colDescAddr != 0L) {
                        Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    }
                    throw t;
                }
            }

            @Override
            public InRamParquetWorkerLocal createWorkerLocal(int workerSlot) {
                return new InRamParquetWorkerLocal();
            }

            @Override
            public boolean onPhaseComplete(
                    InRamParquetSlot slot,
                    int completedPhase,
                    InRamParquetWorkerLocal workerLocal,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                if (completedPhase == InRamParquetSlot.PHASE_PERMUTE) {
                    ParquetPartitionSink.nativeMergePlanFinishSort(mergePlanPtr, slot.partIdx);
                    return openSessionAndStartWindow(slot, workerBreaker);
                }
                if (slot.curWindowIdxCount > 0) {
                    slot.isIndexBuilt = true;
                }
                ParquetPartitionSink.nativeWriteEncodedWindow(slot.encSessionPtr, slot.curWinRgs, cancelFlagAddr);
                slot.rgBase += slot.curWinRgs;
                return startNextEncodeWindow(slot, workerBreaker);
            }

            @Override
            public boolean openPartitionInSlot(
                    InRamParquetSlot slot,
                    int partIdx,
                    InRamParquetWorkerLocal workerLocal,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                slot.partIdx = partIdx;
                slot.partRows = partRows[partIdx];
                slot.isPartHeld = true;
                slot.encSessionPtr = 0L;
                slot.isIndexBuilt = idxCount == 0;
                ParquetPartitionSink.nativeMergePlanMergePartition(mergePlanPtr, partIdx, false, cancelFlagAddr);
                if (ParquetPartitionSink.nativeMergePlanPrepareSort(mergePlanPtr, partIdx, cancelFlagAddr) != 0) {
                    slot.publishPhase(InRamParquetSlot.PHASE_PERMUTE, colCount);
                    return true;
                }
                return openSessionAndStartWindow(slot, workerBreaker);
            }

            @Override
            public void runSmallPartitionInline(
                    int partIdx,
                    InRamParquetWorkerLocal local,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                final long rows = partRows[partIdx];
                long encSessionPtr = 0L;
                boolean isSessionConsumed = false;
                try {
                    ParquetPartitionSink.nativeMergePlanMergePartition(mergePlanPtr, partIdx, true, cancelFlagAddr);
                    final LPSZ partDirLpsz;
                    if (idxCount > 0) {
                        if (local.colDescAddr == 0L) {
                            local.colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                        }
                        if (local.partDirPath == null) {
                            local.partDirPath = new Path();
                        }
                        ParquetPartitionSink.nativeMergePlanFillColDescs(mergePlanPtr, partIdx, local.colDescAddr, colCount);
                        local.partDirPath.of(partDirSinks.getQuick(partIdx));
                        partDirLpsz = local.partDirPath.$();
                    } else {
                        partDirLpsz = null;
                    }
                    final DirectUtf8Sink pqPathSink = partParquetPathSinks.getQuick(partIdx);
                    encSessionPtr = ParquetPartitionSink.nativeMergePlanOpenEncodeSession(
                            mergePlanPtr,
                            partIdx,
                            pqPathSink.ptr(),
                            pqPathSink.size(),
                            CsvNativeDecoder.META_FD_CREATE_BESIDE_DATA,
                            symDescsAddr,
                            symCount,
                            compressionCodec,
                            isStatisticsEnabled,
                            isRawArrayEncoding,
                            rowGroupSize,
                            rowGroupMaxBytes,
                            dataPageSize,
                            parquetVersion,
                            bloomFilterFpp,
                            minCompressionRatio,
                            seqTxn,
                            1,
                            isByteStreamSplitEnabled
                    );
                    isSessionConsumed = true;
                    runEncodeSession(
                            encSessionPtr,
                            colCount,
                            partDirLpsz,
                            rows,
                            local.colDescAddr,
                            indexFactory,
                            true,
                            null,
                            1,
                            workerBreaker,
                            cancelFlagAddr,
                            resultsAddr + (long) partIdx * CsvNativeDecoder.COPY_PARTITION_RESULT_BYTES
                    );
                } finally {
                    if (encSessionPtr != 0L && !isSessionConsumed) {
                        ParquetPartitionSink.nativeDestroyEncodeSession(encSessionPtr);
                    }
                    ParquetPartitionSink.nativeMergePlanReleasePartition(mergePlanPtr, partIdx);
                }
            }

            @Override
            public void runTask(
                    InRamParquetSlot slot,
                    int phase,
                    int taskIdx,
                    InRamParquetWorkerLocal workerLocal,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                if (phase == InRamParquetSlot.PHASE_PERMUTE) {
                    ParquetPartitionSink.nativeMergePlanPermuteColumn(
                            mergePlanPtr,
                            slot.partIdx,
                            taskIdx,
                            cancelFlagAddr
                    );
                } else if (taskIdx < slot.curWindowIdxCount) {
                    indexFactory.buildSingleBatchForColumn(
                            taskIdx,
                            slot.partDirLpsz,
                            slot.partRows,
                            slot.colDescAddr,
                            colCount
                    );
                } else {
                    final int encIdx = taskIdx - slot.curWindowIdxCount;
                    final int rgOff = encIdx / colCount;
                    final int c = encIdx - rgOff * colCount;
                    ParquetPartitionSink.nativeEncodeColumnChunk(
                            slot.encSessionPtr,
                            slot.rgBase + rgOff,
                            c,
                            encIdx,
                            cancelFlagAddr
                    );
                }
            }

            private boolean openSessionAndStartWindow(
                    InRamParquetSlot slot,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                if (idxCount > 0) {
                    ParquetPartitionSink.nativeMergePlanFillColDescs(
                            mergePlanPtr,
                            slot.partIdx,
                            slot.colDescAddr,
                            colCount
                    );
                    slot.partDirPath.of(partDirSinks.getQuick(slot.partIdx));
                    // Materialize null-terminated LPSZ once single-threaded before concurrent reads!
                    slot.partDirLpsz = slot.partDirPath.$();
                } else {
                    slot.partDirLpsz = null;
                }
                final int windowWorkers = Math.max(1, slot.workerCount / Math.max(1, slot.activePartCap));
                final long perSlotMaxWinBytes = maxWindowBytes > 0L
                        ? Math.max(1L, maxWindowBytes / Math.max(1, slot.activePartCap))
                        : 0L;
                final int reqWindowRgs = computeWindowRgs(
                        windowWorkers,
                        colCount,
                        slot.partRows,
                        rowGroupSize,
                        perSlotMaxWinBytes
                );
                final DirectUtf8Sink pqPathSink = partParquetPathSinks.getQuick(slot.partIdx);
                slot.encSessionPtr = ParquetPartitionSink.nativeMergePlanOpenEncodeSession(
                        mergePlanPtr,
                        slot.partIdx,
                        pqPathSink.ptr(),
                        pqPathSink.size(),
                        CsvNativeDecoder.META_FD_CREATE_BESIDE_DATA,
                        symDescsAddr,
                        symCount,
                        compressionCodec,
                        isStatisticsEnabled,
                        isRawArrayEncoding,
                        rowGroupSize,
                        rowGroupMaxBytes,
                        dataPageSize,
                        parquetVersion,
                        bloomFilterFpp,
                        minCompressionRatio,
                        seqTxn,
                        reqWindowRgs,
                        isByteStreamSplitEnabled
                );
                slot.rgCount = ParquetPartitionSink.nativeGetSessionRgCount(slot.encSessionPtr);
                slot.windowRgs = Math.max(1, ParquetPartitionSink.nativeGetSessionWindowRgs(slot.encSessionPtr));
                slot.rgBase = 0;
                return startNextEncodeWindow(slot, workerBreaker);
            }

            private boolean startNextEncodeWindow(
                    InRamParquetSlot slot,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                if (slot.rgBase < slot.rgCount) {
                    final int winRgs = Math.min(slot.windowRgs, slot.rgCount - slot.rgBase);
                    final int winIdxCount = !slot.isIndexBuilt ? idxCount : 0;
                    slot.curWinRgs = winRgs;
                    slot.curWindowIdxCount = winIdxCount;
                    slot.publishPhase(InRamParquetSlot.PHASE_ENCODE, winIdxCount + winRgs * colCount);
                    return true;
                }
                if (!slot.isIndexBuilt) {
                    indexFactory.buildSingleBatch(slot.partDirLpsz, slot.partRows, slot.colDescAddr, colCount);
                    slot.isIndexBuilt = true;
                }
                final long sessionPtr = slot.encSessionPtr;
                slot.encSessionPtr = 0L;
                ParquetPartitionSink.nativeFinishEncodeSession(
                        sessionPtr,
                        resultsAddr + (long) slot.partIdx * CsvNativeDecoder.COPY_PARTITION_RESULT_BYTES,
                        cancelFlagAddr
                );
                final int finishedPartIdx = slot.partIdx;
                slot.isPartHeld = false;
                slot.partIdx = -1;
                ParquetPartitionSink.nativeMergePlanReleasePartition(mergePlanPtr, finishedPartIdx);
                return false;
            }
        };

        runFlatPartitionScheduler(
                partCount,
                partRows,
                partRawBytes,
                colCount,
                stage2WorkBudgetBytes,
                estPerPartBytes,
                runner,
                effectiveWorkers,
                breaker,
                cancelFlagAddr,
                driver
        );
    }

    /**
     * Drives all spilled partitions of a {@code SpillRunSet} to Parquet files + optional streaming
     * symbol indexes using the flat single-level LPT work-stealing scheduler.
     */
    public static void runSpilledParquetPartitions(
            long runSetPtr,
            int partCount,
            long partsAddr,
            long[] partRows,
            long[] partRawBytes,
            ObjList<DirectUtf8Sink> partDirSinks,
            ObjList<DirectUtf8Sink> partParquetPathSinks,
            long resultsAddr,
            long symDescsAddr,
            int symCount,
            int colCount,
            @Nullable PartitionIndexStreamBuilder.Factory indexFactory,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            boolean isByteStreamSplitEnabled,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int parquetVersion,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            long stage2WorkBudgetBytes,
            long estPerPartBytes,
            BulkParallelRunner runner,
            int effectiveWorkers,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr
    ) {
        final int idxCount = indexFactory != null ? indexFactory.getBuilderCount() : 0;
        final long colDescLongs = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_LONGS;
        final long colDescBytes = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;

        final FlatPartitionDriver<SpilledParquetSlot, SpilledParquetWorkerLocal> driver = new FlatPartitionDriver<>() {
            @Override
            public void cleanupSlot(SpilledParquetSlot slot) {
                if (slot.idxBuilder != null) {
                    if (!slot.isIdxFinished) {
                        slot.idxBuilder.abort();
                    }
                    slot.idxBuilder.close();
                    slot.idxBuilder = null;
                }
                if (slot.mergerPtr != 0L) {
                    ParquetPartitionSink.nativeDestroySpilledParquetMerger(slot.mergerPtr);
                    slot.mergerPtr = 0L;
                }
                if (slot.colDescAddr != 0L) {
                    Unsafe.free(slot.colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    slot.colDescAddr = 0L;
                }
                Misc.free(slot.partDirPath);
            }

            @Override
            public void closeWorkerLocal(@Nullable SpilledParquetWorkerLocal local) {
                if (local == null) {
                    return;
                }
                Misc.free(local.colDescScratch);
                Misc.free(local.partDirPath);
            }

            @Override
            public SpilledParquetSlot createSlot(int slotIdx, int activePartCap, int workerCount) {
                final long colDescAddr = idxCount > 0
                        ? Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT)
                        : 0L;
                try {
                    final Path partDirPath = idxCount > 0 ? new Path() : null;
                    return new SpilledParquetSlot(colDescAddr, partDirPath);
                } catch (Throwable t) {
                    if (colDescAddr != 0L) {
                        Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_PARALLEL_IMPORT);
                    }
                    throw t;
                }
            }

            @Override
            public SpilledParquetWorkerLocal createWorkerLocal(int workerSlot) {
                return new SpilledParquetWorkerLocal();
            }

            @Override
            public boolean onPhaseComplete(
                    SpilledParquetSlot slot,
                    int completedPhase,
                    SpilledParquetWorkerLocal workerLocal,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                if (completedPhase == SpilledParquetSlot.PHASE_MATERIALIZE) {
                    final int rgCount = ParquetPartitionSink.nativePrepareSpilledParquetChunkEncode(slot.mergerPtr);
                    slot.rgCount = rgCount;
                    if (slot.idxBuilder != null) {
                        ParquetPartitionSink.nativeFillSpilledParquetColDescs(
                                slot.mergerPtr,
                                slot.colDescAddr,
                                colCount
                        );
                    }
                    final int encodeTasks = idxCount + rgCount * colCount;
                    if (encodeTasks > 0) {
                        slot.publishPhase(SpilledParquetSlot.PHASE_ENCODE, encodeTasks);
                        return true;
                    }
                    ParquetPartitionSink.nativeWriteSpilledParquetChunk(slot.mergerPtr, cancelFlagAddr);
                    slot.rowOffset += slot.chunkRows;
                    return advanceChunk(slot, workerBreaker);
                }
                if (completedPhase == SpilledParquetSlot.PHASE_ENCODE) {
                    ParquetPartitionSink.nativeWriteSpilledParquetChunk(slot.mergerPtr, cancelFlagAddr);
                    slot.rowOffset += slot.chunkRows;
                    return advanceChunk(slot, workerBreaker);
                }
                // PHASE_IDX_FINISH complete: close index builder and finish Parquet merger.
                slot.idxBuilder.close();
                slot.idxBuilder = null;
                slot.isIdxFinished = true;
                final long ptr = slot.mergerPtr;
                slot.mergerPtr = 0L;
                ParquetPartitionSink.nativeFinishSpilledParquetMerger(
                        ptr,
                        resultsAddr + (long) slot.partIdx * CsvNativeDecoder.COPY_PARTITION_RESULT_BYTES,
                        cancelFlagAddr
                );
                slot.partIdx = -1;
                return false;
            }

            @Override
            public boolean openPartitionInSlot(
                    SpilledParquetSlot slot,
                    int partIdx,
                    SpilledParquetWorkerLocal workerLocal,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                slot.partIdx = partIdx;
                slot.mergerPtr = 0L;
                slot.idxBuilder = null;
                slot.isIdxFinished = false;
                slot.rowOffset = 0L;
                slot.chunkRows = 0;
                slot.rgCount = 0;

                final long partTs = Unsafe.getLong(partsAddr + (long) partIdx * 16L);
                final DirectUtf8Sink pqPathSink = partParquetPathSinks.getQuick(partIdx);
                slot.mergerPtr = ParquetPartitionSink.nativeOpenSpilledParquetMerger(
                        runSetPtr,
                        partTs,
                        pqPathSink.ptr(),
                        pqPathSink.size(),
                        CsvNativeDecoder.META_FD_CREATE_BESIDE_DATA,
                        symDescsAddr,
                        symCount,
                        compressionCodec,
                        isStatisticsEnabled,
                        isRawArrayEncoding,
                        rowGroupSize,
                        rowGroupMaxBytes,
                        dataPageSize,
                        parquetVersion,
                        bloomFilterFpp,
                        minCompressionRatio,
                        seqTxn,
                        cancelFlagAddr,
                        isByteStreamSplitEnabled
                );
                if (idxCount > 0) {
                    slot.partDirPath.of(partDirSinks.getQuick(partIdx));
                    slot.idxBuilder = indexFactory.openPartition(slot.partDirPath.$(), false);
                }
                return advanceChunk(slot, workerBreaker);
            }

            @Override
            public void runSmallPartitionInline(
                    int partIdx,
                    SpilledParquetWorkerLocal local,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                final long partTs = Unsafe.getLong(partsAddr + (long) partIdx * 16L);
                final DirectUtf8Sink pqPathSink = partParquetPathSinks.getQuick(partIdx);
                long mergerPtr = 0L;
                boolean isMergerConsumed = false;
                try {
                    final LPSZ partDirLpsz;
                    if (idxCount > 0) {
                        if (local.colDescScratch == null) {
                            local.colDescScratch = new DirectLongList(colDescLongs, MemoryTag.NATIVE_PARALLEL_IMPORT, true);
                            local.colDescScratch.reopen();
                            local.colDescScratch.setPos(colDescLongs);
                        }
                        if (local.partDirPath == null) {
                            local.partDirPath = new Path();
                        }
                        local.partDirPath.of(partDirSinks.getQuick(partIdx));
                        partDirLpsz = local.partDirPath.$();
                    } else {
                        partDirLpsz = null;
                    }
                    mergerPtr = ParquetPartitionSink.nativeOpenSpilledParquetMerger(
                            runSetPtr,
                            partTs,
                            pqPathSink.ptr(),
                            pqPathSink.size(),
                            CsvNativeDecoder.META_FD_CREATE_BESIDE_DATA,
                            symDescsAddr,
                            symCount,
                            compressionCodec,
                            isStatisticsEnabled,
                            isRawArrayEncoding,
                            rowGroupSize,
                            rowGroupMaxBytes,
                            dataPageSize,
                            parquetVersion,
                            bloomFilterFpp,
                            minCompressionRatio,
                            seqTxn,
                            cancelFlagAddr,
                            isByteStreamSplitEnabled
                    );
                    isMergerConsumed = true;
                    runSpilledParquetMerger(
                            mergerPtr,
                            colCount,
                            partDirLpsz,
                            indexFactory,
                            true,
                            null,
                            1,
                            workerBreaker,
                            cancelFlagAddr,
                            resultsAddr + (long) partIdx * CsvNativeDecoder.COPY_PARTITION_RESULT_BYTES,
                            local.colDescScratch
                    );
                } finally {
                    if (mergerPtr != 0L && !isMergerConsumed) {
                        ParquetPartitionSink.nativeDestroySpilledParquetMerger(mergerPtr);
                    }
                }
            }

            @Override
            public void runTask(
                    SpilledParquetSlot slot,
                    int phase,
                    int taskIdx,
                    SpilledParquetWorkerLocal workerLocal,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                if (phase == SpilledParquetSlot.PHASE_MATERIALIZE) {
                    ParquetPartitionSink.nativeMaterializeSpilledParquetColumn(
                            slot.mergerPtr,
                            taskIdx,
                            cancelFlagAddr
                    );
                } else if (phase == SpilledParquetSlot.PHASE_ENCODE) {
                    if (taskIdx < idxCount) {
                        slot.idxBuilder.pushBatchForColumn(
                                taskIdx,
                                slot.rowOffset,
                                slot.chunkRows,
                                slot.colDescAddr,
                                colCount
                        );
                    } else {
                        final int encIdx = taskIdx - idxCount;
                        final int rg = encIdx / colCount;
                        final int c = encIdx - rg * colCount;
                        ParquetPartitionSink.nativeEncodeSpilledParquetColumn(
                                slot.mergerPtr,
                                rg,
                                c,
                                encIdx,
                                cancelFlagAddr
                        );
                    }
                } else {
                    slot.idxBuilder.finishForColumn(taskIdx, slot.rowOffset);
                }
            }

            private boolean advanceChunk(
                    SpilledParquetSlot slot,
                    @Nullable ExecutionCircuitBreaker workerBreaker
            ) {
                checkBreaker(workerBreaker, cancelFlagAddr);
                final int chunkRows = ParquetPartitionSink.nativeNextSpilledParquetChunk(slot.mergerPtr, cancelFlagAddr);
                if (chunkRows > 0) {
                    slot.chunkRows = chunkRows;
                    slot.publishPhase(SpilledParquetSlot.PHASE_MATERIALIZE, colCount);
                    return true;
                }
                if (slot.idxBuilder != null) {
                    if (idxCount > 1) {
                        slot.publishPhase(SpilledParquetSlot.PHASE_IDX_FINISH, idxCount);
                        return true;
                    }
                    slot.idxBuilder.finish(slot.rowOffset);
                    slot.idxBuilder.close();
                    slot.idxBuilder = null;
                    slot.isIdxFinished = true;
                }
                final long ptr = slot.mergerPtr;
                slot.mergerPtr = 0L;
                ParquetPartitionSink.nativeFinishSpilledParquetMerger(
                        ptr,
                        resultsAddr + (long) slot.partIdx * CsvNativeDecoder.COPY_PARTITION_RESULT_BYTES,
                        cancelFlagAddr
                );
                slot.partIdx = -1;
                return false;
            }
        };

        runFlatPartitionScheduler(
                partCount,
                partRows,
                partRawBytes,
                colCount,
                stage2WorkBudgetBytes,
                estPerPartBytes,
                runner,
                effectiveWorkers,
                breaker,
                cancelFlagAddr,
                driver
        );
    }

    public static void checkBreaker(@Nullable ExecutionCircuitBreaker breaker, long cancelFlagAddr) {
        if (breaker != null && breaker.checkIfTripped()) {
            if (cancelFlagAddr != 0L) {
                Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, (byte) 1);
            }
            throwCancelled(breaker);
        }
        if (cancelFlagAddr != 0L && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0) {
            if (breaker != null) {
                throwCancelled(breaker);
            }
            throw CairoException.queryCancelled();
        }
    }

    private static <S extends FlatSlot, W> void claimNextHeavyIntoSlot(
            S slot,
            int[] heavyOrder,
            int heavyCount,
            AtomicInteger nextHeavyPart,
            AtomicInteger doneSlots,
            AtomicBoolean isAborted,
            W workerLocal,
            @Nullable ExecutionCircuitBreaker workerBreaker,
            long cancelFlagAddr,
            FlatPartitionDriver<S, W> driver
    ) {
        while (!isAborted.get()) {
            if (workerBreaker != null) {
                checkBreaker(workerBreaker, cancelFlagAddr);
            } else if (cancelFlagAddr != 0L
                    && Unsafe.getUnsafe().getByteVolatile(null, cancelFlagAddr) != 0) {
                isAborted.set(true);
                return;
            }
            final int idx = nextHeavyPart.getAndIncrement();
            if (idx >= heavyCount) {
                slot.claimCursor.set(CURSOR_DONE);
                doneSlots.incrementAndGet();
                return;
            }
            if (driver.openPartitionInSlot(slot, heavyOrder[idx], workerLocal, workerBreaker)) {
                return;
            }
        }
    }

    private static boolean isLowerPriority(int idxA, int idxB, long[] weights) {
        final long wa = weights[idxA];
        final long wb = weights[idxB];
        return wa != wb ? wa < wb : idxA > idxB;
    }

    private static void siftDownMinPriority(int[] order, int root, int heapSize, long[] weights) {
        int i = root;
        while (true) {
            final int left = (i << 1) + 1;
            if (left >= heapSize) {
                return;
            }
            int smallest = left;
            final int right = left + 1;
            if (right < heapSize && isLowerPriority(order[right], order[left], weights)) {
                smallest = right;
            }
            if (!isLowerPriority(order[smallest], order[i], weights)) {
                return;
            }
            final int tmp = order[i];
            order[i] = order[smallest];
            order[smallest] = tmp;
            i = smallest;
        }
    }

    private static void throwCancelled(ExecutionCircuitBreaker breaker) {
        if (breaker instanceof SqlExecutionCircuitBreaker sqlBreaker) {
            sqlBreaker.statefulThrowExceptionIfTripped();
            sqlBreaker.statefulThrowExceptionIfTrippedNoThrottle();
        }
        throw CairoException.queryCancelled();
    }

    private static boolean tryAcquireInlinePermit(AtomicInteger activeInlineWorkers, int cap) {
        while (true) {
            final int cur = activeInlineWorkers.get();
            if (cur >= cap) {
                return false;
            }
            if (activeInlineWorkers.compareAndSet(cur, cur + 1)) {
                return true;
            }
        }
    }

    /**
     * Driver callbacks for {@link #runFlatPartitionScheduler}.
     */
    public interface FlatPartitionDriver<S extends FlatSlot, W> {
        void cleanupSlot(S slot);

        void closeWorkerLocal(@Nullable W workerLocal);

        S createSlot(int slotIdx, int activePartCap, int workerCount);

        W createWorkerLocal(int workerSlot);

        /**
         * Invoked exclusively by the last worker completing {@code completedPhase} while the slot
         * is held in {@code CURSOR_TRANSITIONING}. Returns {@code true} if the slot published a
         * new parallel phase for the same partition, or {@code false} if the partition finished.
         */
        boolean onPhaseComplete(
                S slot,
                int completedPhase,
                W workerLocal,
                @Nullable ExecutionCircuitBreaker workerBreaker
        );

        /**
         * Invoked exclusively while the slot is held in {@code CURSOR_TRANSITIONING} to attach
         * {@code partIdx} to {@code slot}. Returns {@code true} if a parallel phase was published,
         * or {@code false} if the partition completed inline.
         */
        boolean openPartitionInSlot(
                S slot,
                int partIdx,
                W workerLocal,
                @Nullable ExecutionCircuitBreaker workerBreaker
        );

        void runSmallPartitionInline(
                int partIdx,
                W workerLocal,
                @Nullable ExecutionCircuitBreaker workerBreaker
        );

        void runTask(
                S slot,
                int phase,
                int taskIdx,
                W workerLocal,
                @Nullable ExecutionCircuitBreaker workerBreaker
        );
    }

    /**
     * ABA-free per-active-partition scheduling state shared across flat workers.
     */
    public static class FlatSlot {
        final AtomicLong claimCursor = new AtomicLong(CURSOR_EMPTY);
        final AtomicInteger epochRemaining = new AtomicInteger();
        int nextEpoch;
        volatile int phase;
        volatile int phaseTaskCount;

        public void publishPhase(int phase, int taskCount) {
            if (taskCount <= 0) {
                throw CairoException.critical(0)
                        .put("FlatSlot.publishPhase requires taskCount > 0 [taskCount=").put(taskCount).put(']');
            }
            this.phase = phase;
            this.phaseTaskCount = taskCount;
            this.epochRemaining.set(taskCount);
            int ep = this.nextEpoch + 1;
            if (ep <= 0 || ep >= 0x7FFF_FFFE) {
                ep = 1;
            }
            this.nextEpoch = ep;
            this.claimCursor.set(((long) ep) << 32);
        }
    }

    private static final class InRamParquetSlot extends FlatSlot {
        static final int PHASE_ENCODE = 2;
        static final int PHASE_PERMUTE = 1;

        final int activePartCap;
        final Path partDirPath;
        final int workerCount;
        long colDescAddr;
        int curWinRgs;
        int curWindowIdxCount;
        long encSessionPtr;
        boolean isIndexBuilt;
        boolean isPartHeld;
        LPSZ partDirLpsz;
        int partIdx = -1;
        long partRows;
        int rgBase;
        int rgCount;
        int windowRgs = 1;

        InRamParquetSlot(int activePartCap, int workerCount, long colDescAddr, @Nullable Path partDirPath) {
            this.activePartCap = activePartCap;
            this.workerCount = workerCount;
            this.colDescAddr = colDescAddr;
            this.partDirPath = partDirPath;
        }
    }

    private static final class InRamParquetWorkerLocal {
        long colDescAddr;
        Path partDirPath;
    }

    private static final class SpilledParquetSlot extends FlatSlot {
        static final int PHASE_ENCODE = 2;
        static final int PHASE_IDX_FINISH = 3;
        static final int PHASE_MATERIALIZE = 1;

        final Path partDirPath;
        int chunkRows;
        long colDescAddr;
        PartitionIndexStreamBuilder idxBuilder;
        boolean isIdxFinished;
        long mergerPtr;
        int partIdx = -1;
        int rgCount;
        long rowOffset;

        SpilledParquetSlot(long colDescAddr, @Nullable Path partDirPath) {
            this.colDescAddr = colDescAddr;
            this.partDirPath = partDirPath;
        }
    }

    private static final class SpilledParquetWorkerLocal {
        DirectLongList colDescScratch;
        Path partDirPath;
    }
}
