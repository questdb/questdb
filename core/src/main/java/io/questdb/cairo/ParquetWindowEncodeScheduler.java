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
import io.questdb.std.Chars;
import io.questdb.std.DirectLongList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import org.jetbrains.annotations.Nullable;

/**
 * Shared bounded-window Parquet + symbol-index scheduler driven exclusively by Java
 * {@link BulkParallelRunner} workers over single-threaded Rust SIMD kernels (zero Rayon).
 * <p>
 * Used by both {@link ParquetPartitionSink} (on {@code sharedPoolQuery}) and
 * {@code CopySimdCsvImporter} (on {@code sharedPoolWrite}).
 */
public final class ParquetWindowEncodeScheduler {
    public static final int SMALL_PARTITION_INLINE_ROW_THRESHOLD = 4_096;
    private static final int MAX_WINDOW_RGS = 16;

    private ParquetWindowEncodeScheduler() {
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
            BulkParallelRunner runner,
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
            BulkParallelRunner runner,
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

    private static void throwCancelled(ExecutionCircuitBreaker breaker) {
        if (breaker instanceof SqlExecutionCircuitBreaker sqlBreaker) {
            sqlBreaker.statefulThrowExceptionIfTripped();
            sqlBreaker.statefulThrowExceptionIfTrippedNoThrottle();
        }
        throw CairoException.queryCancelled();
    }
}
