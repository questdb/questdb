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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.kernel.NativeEncode;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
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

    private final ObjList<NativeDictionary> dictionaries = new ObjList<>();
    private long configuredSpecGeneration = -1;
    private long descriptorsAddress;
    private int descriptorsCapacity;
    private long estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;
    private long resultAddress;
    private long specsAddress;
    private int specsCapacity;

    @Override
    public void close() {
        Throwable failure = NativeDictionary.releaseAll(dictionaries, null);
        failure = Misc.freeObjListBestEffort(failure, dictionaries);
        dictionaries.clear();
        try {
            if (descriptorsAddress != 0) {
                descriptorsAddress = Unsafe.free(
                        descriptorsAddress,
                        (long) descriptorsCapacity * NativeExpressions.COLUMN_DESC_SIZE,
                        MemoryTag.NATIVE_DEFAULT
                );
                descriptorsCapacity = 0;
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        } finally {
            try {
                if (specsAddress != 0) {
                    specsAddress = Unsafe.free(
                            specsAddress,
                            (long) specsCapacity * NativeEncode.COL_SPEC_SIZE,
                            MemoryTag.NATIVE_DEFAULT
                    );
                    specsCapacity = 0;
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            } finally {
                try {
                    if (resultAddress != 0) {
                        resultAddress = Unsafe.free(resultAddress, NativeEncode.RESULT_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
                    }
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        configuredSpecGeneration = -1;
        estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;
        CairoException.rethrowCleanupFailure(failure);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        configuredSpecGeneration = -1;
        estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;
        return NativeDictionary.releaseAll(dictionaries, failure);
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
        if (configuredSpecGeneration != specGen) {
            ensureDescriptors(metaCount);
            ensureResultBuffer();
            ensureSpecs(specCount);
            for (int i = 0; i < specCount; i++) {
                NativeEncode.putColSpec(
                        specsAddress + (long) i * NativeEncode.COL_SPEC_SIZE,
                        ctx.getSpecColIndex(i),
                        ctx.getSpecColFlag(i)
                );
            }
            configuredSpecGeneration = specGen;
            estimatedBytesPerRow = DEFAULT_BYTES_PER_ROW;
        }

        try {
            for (int i = 0; i < specCount; i++) {
                final int srcIndex = ctx.getSpecColIndex(i);
                if (!describeColumn(result, metadata, rowCount, srcIndex, tracker)) {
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
                NativeEncode.encodeBatchIndexed(
                        descriptorsAddress,
                        metaCount,
                        specsAddress,
                        specCount,
                        format,
                        flags,
                        rowsDone,
                        rowCount - rowsDone,
                        block.getDataAddress() + bytesDone,
                        remainingCap,
                        block.getOffsetsAddress() + (long) rowsDone * Integer.BYTES,
                        bytesDone,
                        resultAddress
                );
                final int writtenRows = NativeEncode.resultRowsWritten(resultAddress);
                final long writtenBytes = NativeEncode.resultBytesWritten(resultAddress);
                final int status = NativeEncode.resultStatus(resultAddress);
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

    private boolean describeColumn(
            BatchView batch,
            RecordMetadata metadata,
            int rowCount,
            int colIndex,
            @Nullable MemoryTracker tracker
    ) {
        final ColumnView column = batch.getColumn(colIndex);
        final int type = metadata.getColumnType(colIndex);
        final long desc = descriptorsAddress + (long) colIndex * NativeExpressions.COLUMN_DESC_SIZE;
        column.describe(desc, type);
        if (ColumnType.isSymbol(type) && column.getLayout() != ColumnView.LAYOUT_ABSENT) {
            if (column.getSymbolTable() == null) {
                return false;
            }
            final NativeDictionary dict = getOrCreateDictionary(colIndex);
            final long symbolsAddr = dict.describe(column, rowCount, tracker);
            if (symbolsAddr == 0) {
                return false;
            }
            Unsafe.putLong(desc + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, symbolsAddr);
        }
        return true;
    }

    private void ensureDescriptors(int count) {
        final int needed = Math.max(1, count);
        if (descriptorsCapacity >= needed) {
            return;
        }
        final long newSize = (long) needed * NativeExpressions.COLUMN_DESC_SIZE;
        if (descriptorsAddress == 0) {
            descriptorsAddress = Unsafe.calloc(newSize, MemoryTag.NATIVE_DEFAULT);
        } else {
            final long oldSize = (long) descriptorsCapacity * NativeExpressions.COLUMN_DESC_SIZE;
            descriptorsAddress = Unsafe.realloc(
                    descriptorsAddress,
                    oldSize,
                    newSize,
                    MemoryTag.NATIVE_DEFAULT
            );
            Vect.memset(descriptorsAddress + oldSize, newSize - oldSize, 0);
        }
        descriptorsCapacity = needed;
    }

    private void ensureResultBuffer() {
        if (resultAddress == 0) {
            resultAddress = Unsafe.malloc(NativeEncode.RESULT_DESC_SIZE, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void ensureSpecs(int count) {
        final int needed = Math.max(1, count);
        if (specsCapacity >= needed) {
            return;
        }
        final long newSize = (long) needed * NativeEncode.COL_SPEC_SIZE;
        if (specsAddress == 0) {
            specsAddress = Unsafe.malloc(newSize, MemoryTag.NATIVE_DEFAULT);
        } else {
            specsAddress = Unsafe.realloc(
                    specsAddress,
                    (long) specsCapacity * NativeEncode.COL_SPEC_SIZE,
                    newSize,
                    MemoryTag.NATIVE_DEFAULT
            );
        }
        specsCapacity = needed;
    }

    private NativeDictionary getOrCreateDictionary(int columnIndex) {
        while (dictionaries.size() <= columnIndex) {
            dictionaries.add(null);
        }
        NativeDictionary dict = dictionaries.getQuick(columnIndex);
        if (dict == null) {
            dict = new NativeDictionary();
            dictionaries.setQuick(columnIndex, dict);
        }
        return dict;
    }
}
