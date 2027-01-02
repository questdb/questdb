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
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Per-execution parallel protocol encoding configuration and bounded native {@link EncodedBlock}
 * pool attached to a parallel {@link SegmentDelivery} ({@link OrderedGather} or multi-driver
 * {@link ReadyGather}).
 * <p>
 * Configured by the protocol consumer before drivers start, read lock-free on the hot path by
 * drivers via {@link #isActive()}, and drained/freed on delivery {@link #release(Throwable)}.
 */
final class ParallelEncodeContext {
    private static final int MAX_POOLED_BLOCKS_UNLIMITED = 256;
    private static final long MAX_POOLED_BYTES_UNLIMITED = 128L * 1024 * 1024;
    private static final long MIN_LIMITED_BLOCK_BYTES = 64L * 1024;

    private final ObjList<EncodedBlock> freeBlocks = new ObjList<>(0);
    private final ObjList<EncodedBlock> releasedBlocks = new ObjList<>(0);
    private final IntList specColFlags = new IntList(0);
    private final IntList specColIndexes = new IntList(0);
    private final ObjList<EncodedBlock> spentBlocks = new ObjList<>(0);
    private int flags;
    private int format;
    private volatile long generation;
    private volatile boolean isActive;
    private long maxBlockBytes = EncodedBlock.MAX_BLOCK_BYTES;
    private int maxPooledBlocks;
    private long maxPooledBytes;
    private @Nullable RecordMetadata metadata;
    private long pooledBytes;
    private long specGeneration;
    private @Nullable MemoryTracker tracker;

    boolean canGrowBlock(long extraBytes) {
        final MemoryTracker activeTracker = tracker;
        if (activeTracker == null || !activeTracker.hasLimit()) {
            return true;
        }
        final long limit = activeTracker.getEffectiveLimit();
        return limit == 0 || activeTracker.getAvailableBytes() >= (limit >>> 2) + extraBytes;
    }

    boolean configureCsv(RecordMetadata metadata, char delimiter) {
        if (delimiter == 0 || delimiter >= 0x80) {
            return false;
        }
        final int columnCount = metadata.getColumnCount();
        if (columnCount <= 0) {
            return false;
        }
        for (int i = 0; i < columnCount; i++) {
            if (!BatchProtocolEncoder.isSupportedType(metadata.getColumnType(i), false)) {
                return false;
            }
        }
        synchronized (this) {
            specColIndexes.clear();
            specColFlags.clear();
            for (int i = 0; i < columnCount; i++) {
                specColIndexes.add(i);
                specColFlags.add(0);
            }
            this.metadata = metadata;
            this.format = NativeEncode.FORMAT_CSV;
            this.flags = NativeEncode.csvFlags(delimiter);
            this.specGeneration++;
            this.isActive = true;
        }
        return true;
    }

    boolean configureJson(
            RecordMetadata metadata,
            IntList columnSkewList,
            int columnCount,
            boolean isQuoteLargeNum
    ) {
        if (columnCount <= 0) {
            return false;
        }
        final boolean isSkewed = columnSkewList.size() > 0;
        for (int i = 0; i < columnCount; i++) {
            final int srcIndex = isSkewed ? columnSkewList.getQuick(i) : i;
            if (!BatchProtocolEncoder.isSupportedType(metadata.getColumnType(srcIndex), false)) {
                return false;
            }
        }
        synchronized (this) {
            specColIndexes.clear();
            specColFlags.clear();
            for (int i = 0; i < columnCount; i++) {
                final int srcIndex = isSkewed ? columnSkewList.getQuick(i) : i;
                specColIndexes.add(srcIndex);
                specColFlags.add(0);
            }
            this.metadata = metadata;
            this.format = NativeEncode.FORMAT_JSON;
            // Every pre-encoded JSON row carries a leading comma (`,[...]`), so parallel drivers
            // encode morsels independently of order and the consumer strips byte 0 on the very
            // first emitted row of the dataset.
            this.flags = NativeEncode.jsonFlags(isQuoteLargeNum, true);
            this.specGeneration++;
            this.isActive = true;
        }
        return true;
    }

    boolean configurePg(
            RecordMetadata metadata,
            int columnCount,
            int formatCodeCount,
            @Nullable BitSet formatCodes
    ) {
        if (columnCount <= 0 || columnCount > Short.MAX_VALUE) {
            return false;
        }
        for (int i = 0; i < columnCount; i++) {
            if (!BatchProtocolEncoder.isSupportedType(metadata.getColumnType(i), true)) {
                return false;
            }
        }
        synchronized (this) {
            specColIndexes.clear();
            specColFlags.clear();
            for (int i = 0; i < columnCount; i++) {
                int colFlags = 0;
                if (formatCodes != null && formatCodeCount > 0) {
                    final boolean isBinary = formatCodeCount > 1 ? formatCodes.get(i) : formatCodes.get(0);
                    if (isBinary) {
                        colFlags = NativeEncode.COL_FLAG_PG_BINARY;
                    }
                }
                specColIndexes.add(i);
                specColFlags.add(colFlags);
            }
            this.metadata = metadata;
            this.format = NativeEncode.FORMAT_PG;
            this.flags = 0;
            this.specGeneration++;
            this.isActive = true;
        }
        return true;
    }

    void disable() {
        isActive = false;
    }

    int getFlags() {
        return flags;
    }

    int getFormat() {
        return format;
    }

    long getMaxBlockBytes() {
        return maxBlockBytes;
    }

    @Nullable RecordMetadata getMetadata() {
        return metadata;
    }

    int getSpecColFlag(int specIndex) {
        return specColFlags.getQuick(specIndex);
    }

    int getSpecColIndex(int specIndex) {
        return specColIndexes.getQuick(specIndex);
    }

    int getSpecCount() {
        return specColIndexes.size();
    }

    long getSpecGeneration() {
        return specGeneration;
    }

    boolean isActive() {
        return isActive;
    }

    @Nullable Throwable recycleBlock(EncodedBlock block, @Nullable Throwable failure) {
        final long blockCap = block.getCapacity();
        synchronized (this) {
            if (block.getGeneration() == generation && isActive && hasPoolRoom(blockCap)) {
                freeBlocks.add(block);
                pooledBytes += blockCap;
                return failure;
            }
        }
        return freeAndParkShell(block, failure);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        synchronized (this) {
            isActive = false;
            generation++;
            releasedBlocks.addAll(freeBlocks);
            freeBlocks.clear();
            pooledBytes = 0;
            metadata = null;
            tracker = null;
        }
        for (int i = 0, n = releasedBlocks.size(); i < n; i++) {
            final EncodedBlock block = releasedBlocks.getQuick(i);
            try {
                block.freeMemory();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
                releasedBlocks.setQuick(i, null);
            }
        }
        synchronized (this) {
            for (int i = 0, n = releasedBlocks.size(); i < n; i++) {
                final EncodedBlock block = releasedBlocks.getQuick(i);
                releasedBlocks.setQuick(i, null);
                if (block != null) {
                    spentBlocks.add(block);
                }
            }
        }
        releasedBlocks.clear();
        return failure;
    }

    void reset(@Nullable MemoryTracker tracker, int driverCount) {
        synchronized (this) {
            assert freeBlocks.size() == 0 && pooledBytes == 0 : "parallel encode pool not released [blocks=" + freeBlocks.size() + ", bytes=" + pooledBytes + ']';
            this.isActive = false;
            this.metadata = null;
            this.tracker = tracker;
            final int writers = Math.max(1, driverCount);
            if (tracker != null && tracker.hasLimit()) {
                final long limit = tracker.getEffectiveLimit();
                if (limit > 0) {
                    final long share = Math.max(MIN_LIMITED_BLOCK_BYTES, limit / 8 / (writers + 1L));
                    this.maxBlockBytes = Math.min(EncodedBlock.MAX_BLOCK_BYTES, share);
                    this.maxPooledBlocks = Math.min(writers * 4, 32);
                    this.maxPooledBytes = Math.min(limit / 8, (long) (writers + 1) * share);
                } else {
                    setUnlimitedBounds(writers);
                }
            } else {
                setUnlimitedBounds(writers);
            }
        }
    }

    @Nullable EncodedBlock takeBlock(int rowCount, long initialDataCap) {
        if (!isActive) {
            return null;
        }
        EncodedBlock block;
        final long openGeneration;
        final MemoryTracker openTracker;
        synchronized (this) {
            if (!isActive) {
                return null;
            }
            openGeneration = generation;
            openTracker = tracker;
            if (freeBlocks.size() > 0) {
                block = freeBlocks.popLast();
                pooledBytes -= block.getCapacity();
                assert pooledBytes >= 0;
            } else if (spentBlocks.size() > 0) {
                block = spentBlocks.popLast();
                assert block.getCapacity() == 0;
            } else {
                block = null;
            }
        }
        final long extraBytes = block != null
                ? block.growthNeeded(rowCount, initialDataCap, openTracker)
                : initialDataCap + (long) Math.max(rowCount, BatchRuntime.BATCH_ROW_COUNT) * Integer.BYTES;
        if (extraBytes > 0 && !canGrowBlock(extraBytes)) {
            if (block != null) {
                CairoException.rethrowCleanupFailure(freeAndParkShell(block, null));
            }
            return null;
        }
        if (block == null) {
            block = new EncodedBlock(this);
        }
        try {
            block.openForWrite(openGeneration, openTracker, rowCount, initialDataCap);
        } catch (CairoException e) {
            final Throwable cleanup = freeAndParkShell(block, null);
            if (e.isOutOfMemory()) {
                CairoException.rethrowCleanupFailure(cleanup);
                return null;
            }
            if (cleanup != null) {
                Misc.foldCleanupFailure(e, cleanup);
            }
            throw e;
        } catch (Throwable th) {
            final Throwable cleanup = freeAndParkShell(block, null);
            if (cleanup != null) {
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
        if (!isActive || generation != openGeneration) {
            CairoException.rethrowCleanupFailure(freeAndParkShell(block, null));
            return null;
        }
        block.acquire();
        return block;
    }

    private @Nullable Throwable freeAndParkShell(EncodedBlock block, @Nullable Throwable failure) {
        boolean isFreed = false;
        try {
            block.freeMemory();
            isFreed = true;
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (isFreed) {
            synchronized (this) {
                spentBlocks.add(block);
            }
        }
        return failure;
    }

    private boolean hasPoolRoom(long blockCap) {
        if (freeBlocks.size() >= maxPooledBlocks || pooledBytes + blockCap > maxPooledBytes) {
            return false;
        }
        if (tracker != null && tracker.hasLimit()) {
            final long limit = tracker.getEffectiveLimit();
            return limit == 0 || tracker.getAvailableBytes() >= (limit >>> 2);
        }
        return true;
    }

    private void setUnlimitedBounds(int writers) {
        this.maxBlockBytes = EncodedBlock.MAX_BLOCK_BYTES;
        this.maxPooledBlocks = Math.min(writers * 16, MAX_POOLED_BLOCKS_UNLIMITED);
        this.maxPooledBytes = Math.min(MAX_POOLED_BYTES_UNLIMITED, (long) (writers + 1) * EncodedBlock.MAX_BLOCK_BYTES);
    }
}
