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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.kernel.NativeEncode;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Per-driver scratch state for parallel batch protocol encoding on {@link BatchDriver} threads.
 * <p>
 * Owned exclusively by one driver thread at a time (zero sharing/locking across drivers). Encodes
 * eligible {@link BatchView}s into pooled {@link EncodedBlock}s via
 * {@link NativeEncode#encodeBatchIndexed} and attaches them to {@link BatchLease}, falling back
 * cleanly to raw {@link BatchView} delivery on unsupported layouts, row errors, oversized blocks,
 * or memory-limit pressure.
 */
final class DriverProtocolEncoder implements QuietCloseable {
    private static final long DEFAULT_BYTES_PER_ROW = 64L;

    private final ProtocolEncoderScratch scratch = new ProtocolEncoderScratch();
    private long configuredSpecGeneration = -1;
    private long estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;

    @Override
    public void close() {
        configuredSpecGeneration = -1;
        estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;
        scratch.close();
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        configuredSpecGeneration = -1;
        estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;
        return scratch.releaseDictionaries(failure);
    }

    /**
     * Attempts to encode all rows of {@code result} into a pooled {@link EncodedBlock} and attach
     * it to {@code lease}. Returns {@code true} on success; returns {@code false} leaving
     * {@code lease} untouched when the batch must fall back to consumer-side encoding.
     */
    boolean tryEncode(
            ParallelEncodeContext ctx,
            BatchView result,
            BatchLease lease,
            @Nullable MemoryTracker tracker
    ) {
        final int rowCount = result.getRowCount();
        if (rowCount <= 0 || !ctx.isActive() || result.deferredProjection != null || result.hasRowErrors()) {
            return false;
        }
        final RecordMetadata metadata = ctx.getMetadata();
        if (metadata == null) {
            return false;
        }
        final int metaCount = metadata.getColumnCount();
        final int specCount = ctx.getSpecCount();
        if (specCount <= 0) {
            return false;
        }
        final long specGen = ctx.getSpecGeneration();
        try {
            if (configuredSpecGeneration != specGen) {
                scratch.ensureBuffers(metaCount, specCount);
                for (int i = 0; i < specCount; i++) {
                    scratch.putColSpec(i, ctx.getSpecColIndex(i), ctx.getSpecColFlag(i));
                }
                configuredSpecGeneration = specGen;
                estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;
            }

            for (int i = 0; i < specCount; i++) {
                final int srcIndex = ctx.getSpecColIndex(i);
                if (!scratch.describeColumn(result, metadata, rowCount, srcIndex, tracker)) {
                    return false;
                }
            }
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                return false;
            }
            throw e;
        }

        final long maxBlockBytes = ctx.getMaxBlockBytes();
        long initialCap = Math.max(EncodedBlock.INITIAL_DATA_CAPACITY, (long) rowCount * estimatedBytesPerRow);
        initialCap = initialCap + (initialCap >>> 2);
        if (initialCap > maxBlockBytes) {
            initialCap = maxBlockBytes;
        }
        final EncodedBlock block = ctx.takeBlock(rowCount, initialCap);
        if (block == null) {
            return false;
        }

        final int format = ctx.getFormat();
        final int flags = ctx.getFlags();
        int rowsDone = 0;
        int bytesDone = 0;
        boolean isAdopted = false;
        Throwable primary = null;
        try {
            while (rowsDone < rowCount) {
                if (!ctx.isActive()) {
                    return false;
                }
                final long remainingCap = block.getDataCapacity() - bytesDone;
                final long resultAddr = scratch.getResultAddress();
                NativeEncode.encodeBatchIndexed(
                        scratch.getDescriptorsAddress(),
                        metaCount,
                        scratch.getSpecsAddress(),
                        specCount,
                        format,
                        flags,
                        rowsDone,
                        rowCount - rowsDone,
                        block.getDataAddress() + bytesDone,
                        remainingCap,
                        block.getOffsetsAddress() + (long) rowsDone * Integer.BYTES,
                        bytesDone,
                        resultAddr
                );
                final int writtenRows = NativeEncode.resultRowsWritten(resultAddr);
                final long writtenBytes = NativeEncode.resultBytesWritten(resultAddr);
                final int status = NativeEncode.resultStatus(resultAddr);
                rowsDone += writtenRows;
                bytesDone += (int) writtenBytes;
                if (status == NativeEncode.STATUS_OK) {
                    break;
                }
                if (status == NativeEncode.STATUS_FALLBACK) {
                    return false;
                }
                // STATUS_BUFFER_FULL: grow the block without re-encoding already completed rows.
                final long curCap = block.getDataCapacity();
                if (curCap >= maxBlockBytes) {
                    return false;
                }
                long nextCap = curCap << 1;
                if (rowsDone > 0) {
                    final long projected = (long) bytesDone * rowCount / rowsDone;
                    nextCap = Math.max(nextCap, projected + (projected >>> 2) + 4096L);
                }
                if (nextCap > maxBlockBytes || nextCap <= 0) {
                    nextCap = maxBlockBytes;
                }
                if (nextCap <= curCap || !ctx.canGrowBlock(nextCap - curCap)) {
                    return false;
                }
                block.growData(nextCap);
            }
            final long avg = Math.max(16L, ((long) bytesDone + rowCount - 1L) / rowCount);
            estimatedBytesPerRow = Math.max(avg, (estimatedBytesPerRow * 3L + avg) >>> 2);
            block.finishWrite(rowCount, bytesDone);
            lease.adoptEncodedBlock(block, rowCount);
            isAdopted = true;
            return true;
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                return false;
            }
            primary = e;
            throw e;
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            if (!isAdopted) {
                final Throwable cleanup = block.release(primary);
                if (primary == null) {
                    CairoException.rethrowCleanupFailure(cleanup);
                }
            }
        }
    }
}
