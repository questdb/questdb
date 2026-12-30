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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.engine.table.csv.CsvNativeDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * One driver's reader of morsels claimed from a {@link CsvMorselScan}.
 * <p>
 * Parses claimed byte chunks directly into pooled native Rust columnar buffers
 * ({@link CsvBatchStorage}), pinning the backing mapped file or aligned disk
 * chunk via {@link BufferOwner#getPages()} so zero-copy {@code LAYOUT_VARCHAR_SLICE}
 * pointers stay valid for as long as any downstream batch lease reads them.
 */
final class CsvMorselReader implements MorselReader, LateFilterSource {
    private static final long DEFAULT_WARM_BYTE_LIMIT = 64L << 20;

    private final BatchView batch;
    private final int[] columnLayouts;
    private final int defaultBatchRows;
    private final DirectLongList outDesc;
    private final ExplicitReadWait readWait = new ExplicitReadWait();
    private final CsvMorselScan scan;
    private final MorselStoragePool<CsvBatchStorage> storages;

    private @Nullable CsvBatchStorage activeStorage;
    private int batchRows;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private int claimedBoundaryGen;
    private int claimedBoundarySlot = -1;
    private long claimedEnd;
    private long claimedInputAddr;
    private boolean isClaimedEof;
    private boolean isOpen;
    private @Nullable BufferOwner claimedOwner;
    private @Nullable SqlExecutionContext context;
    private long cursorOffset;
    private @Nullable MemoryTracker tracker;

    CsvMorselReader(CsvMorselScan scan, int batchRowCount) {
        this.scan = scan;
        this.defaultBatchRows = batchRowCount;
        this.batchRows = batchRowCount;
        final RecordMetadata meta = scan.getProjectedMetadata();
        final int colCount = meta.getColumnCount();
        this.batch = new BatchView(colCount);
        this.columnLayouts = new int[colCount];
        for (int i = 0; i < colCount; i++) {
            this.columnLayouts[i] = ColumnView.layoutOf(meta.getColumnType(i), true);
        }
        final long descLen = Math.max(3L, 2L + 4L * colCount);
        this.outDesc = new DirectLongList(descLen, MemoryTag.NATIVE_TEXT_PARSER_RSS);
        this.outDesc.setPos(descLen);
        this.storages = new MorselStoragePool<>(this::newStorage);
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) throws SqlException {
        if (!isOpen) {
            isOpen = true;
            scan.onReaderOpened();
        }
        context = batchOpen.getExecutionContext();
        circuitBreaker = context.getCircuitBreaker();
        tracker = context.getMemoryTracker();
        batchRows = defaultBatchRows;
        storages.open(tracker);
        final long limit = tracker != null && tracker.getEffectiveLimit() > 0
                ? Math.min(DEFAULT_WARM_BYTE_LIMIT, tracker.getEffectiveLimit() / 4)
                : DEFAULT_WARM_BYTE_LIMIT;
        storages.setByteLimit(limit);
    }

    @Override
    public boolean claimNext(int phase, int maxRows) {
        readWait.endPending();
        releaseClaimed(null);
        return scan.nextMorsel(this);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, batch);
        failure = Misc.freeBestEffort(failure, outDesc);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void closeLateFilter() {
        // CsvMorselReader does not use late filter materialization.
    }

    @Override
    public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
        throw new UnsupportedOperationException("CsvMorselReader does not perform two-phase late filtering");
    }

    @Override
    public void finishFrame() {
        CairoException.rethrowCleanupFailure(releaseActiveAndClaimed(null));
    }

    @Override
    public void freeWarmStorages() {
        CairoException.rethrowCleanupFailure(storages.freeWarm(null));
    }

    @Override
    public int getBatchRows() {
        return batchRows;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public boolean hasSpareMemory() {
        return true;
    }

    @Override
    public boolean isHeld() {
        return activeStorage != null;
    }

    @Override
    public boolean isLastFilterInput() {
        return false;
    }

    @Override
    public boolean isSamplingFilterRows() {
        return false;
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        return releaseActiveAndClaimed(failure);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public @Nullable BatchView next() {
        readWait.endPending();
        if (circuitBreaker != null) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        releaseActiveStorage(null);
        if (claimedBoundarySlot >= 0) {
            final int gen = claimedBoundaryGen;
            final int slot = claimedBoundarySlot;
            final long descAddr = outDesc.getAddress();
            CsvNativeDecoder.scanMappedChunkBoundary(claimedInputAddr, claimedEnd, scan.getDelimiter(), descAddr);
            final byte parity = (byte) Unsafe.getLong(descAddr);
            final long firstEvenNl = Unsafe.getLong(descAddr + 8L);
            final long firstOddNl = Unsafe.getLong(descAddr + 16L);
            scan.completeBoundaryChunk(gen, slot, parity, firstEvenNl, firstOddNl);
            claimedBoundarySlot = -1;
            return null;
        }
        if (claimedOwner == null || cursorOffset >= claimedEnd) {
            return null;
        }

        final CsvBatchStorage storage = storages.take(true);
        storage.acquire();
        try {
            storage.open(tracker, claimedOwner);
            final int rowsParsed = CsvNativeDecoder.parseBatch(
                    storage.buffersPtr,
                    claimedInputAddr,
                    cursorOffset,
                    claimedEnd,
                    isClaimedEof,
                    scan.getDelimiter(),
                    scan.hasQuotes(),
                    scan.getFileColumnCount(),
                    batchRows,
                    outDesc.getAddress()
            );
            final long descAddr = outDesc.getAddress();
            cursorOffset = Unsafe.getLong(descAddr);
            if (rowsParsed <= 0) {
                CairoException.rethrowCleanupFailure(storage.release(null));
                return null;
            }

            for (int i = 0, n = columnLayouts.length; i < n; i++) {
                final long base = descAddr + 16L + (long) i * 32L;
                final long dataPtr = Unsafe.getLong(base);
                final long dataLen = Unsafe.getLong(base + 8L);
                final long auxPtr = Unsafe.getLong(base + 16L);
                final long auxLen = Unsafe.getLong(base + 24L);
                final ColumnView col = batch.getColumn(i);
                col.of(columnLayouts[i], dataPtr, dataLen, auxPtr, auxLen, null);
                col.setDataOwner(storage);
                col.mapIdentity(0);
            }
            batch.clearRowIds();
            batch.setRowCount(rowsParsed);
            activeStorage = storage;
            return batch;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(storage.release(th));
            throw th;
        }
    }

    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        // Leave filter.isCollecting = false so BatchFilter evaluates directly over full batches.
        filter.open(this, memoryTracker);
    }

    @Override
    public void readFilterPayload(DirectLongList rows) {
        throw new UnsupportedOperationException("CsvMorselReader does not perform two-phase late filtering");
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (isOpen) {
            isOpen = false;
            scan.onReaderReleased();
        }
        failure = releaseActiveAndClaimed(failure);
        failure = storages.release(failure);
        try {
            readWait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        circuitBreaker = null;
        context = null;
        tracker = null;
        return failure;
    }

    @Override
    public void releaseSpareMemory() {
        CairoException.rethrowCleanupFailure(storages.stopKeepingMemory(null));
    }

    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        // No-op: CsvMorselReader does not sample for two-phase late materialization.
    }

    @Override
    public void setBatchRows(int rows) {
        this.batchRows = Math.min(defaultBatchRows, Math.max(1, rows));
    }

    @Override
    public boolean trySampleAllFilterRows(BatchView input) {
        return false;
    }

    void awaitReads() {
        readWait.await(context);
    }

    void claimBoundaryScan(BufferOwner owner, int gen, int slot, long inputAddr, long byteLen) {
        assert claimedOwner == null && claimedBoundarySlot < 0;
        claimedOwner = owner;
        claimedInputAddr = inputAddr;
        cursorOffset = 0;
        claimedEnd = byteLen;
        isClaimedEof = false;
        claimedBoundaryGen = gen;
        claimedBoundarySlot = slot;
    }

    void claimBuffer(BufferOwner owner, long inputAddr, long startOffset, long endOffset, boolean isEof) {
        assert claimedOwner == null && claimedBoundarySlot < 0;
        claimedOwner = owner;
        claimedInputAddr = inputAddr;
        cursorOffset = startOffset;
        claimedEnd = endOffset;
        isClaimedEof = isEof;
    }

    void observeReads() {
        readWait.observe();
    }

    QueryPendingException suspend() {
        return readWait.suspend(context);
    }

    void wake() {
        readWait.wake();
    }

    private CsvBatchStorage newStorage() {
        return new CsvBatchStorage(scan, storages);
    }

    private @Nullable Throwable releaseActiveAndClaimed(@Nullable Throwable failure) {
        failure = releaseActiveStorage(failure);
        return releaseClaimed(failure);
    }

    private @Nullable Throwable releaseActiveStorage(@Nullable Throwable failure) {
        final CsvBatchStorage s = activeStorage;
        if (s != null) {
            activeStorage = null;
            failure = s.release(failure);
        }
        return failure;
    }

    private @Nullable Throwable releaseClaimed(@Nullable Throwable failure) {
        if (claimedBoundarySlot >= 0) {
            final int gen = claimedBoundaryGen;
            claimedBoundarySlot = -1;
            scan.abortBoundaryWave(gen);
        }
        final BufferOwner owner = claimedOwner;
        if (owner != null) {
            claimedOwner = null;
            claimedInputAddr = 0;
            cursorOffset = 0;
            claimedEnd = 0;
            failure = owner.release(failure);
        }
        return failure;
    }

    /**
     * Pooled owner of native Rust {@code CsvBatchBuffers} for one parsed batch.
     * Exposes its backing file/chunk owner through {@link #getPages()} so
     * {@code BatchLease} keeps zero-copy {@code LAYOUT_VARCHAR_SLICE} targets
     * alive until downstream consumers release the batch.
     */
    private static final class CsvBatchStorage extends PooledStorage {
        private final MorselStoragePool<CsvBatchStorage> pool;
        private final CsvMorselScan scan;
        private @Nullable BufferOwner backingChunk;
        long buffersPtr;
        private long keptBytes;

        CsvBatchStorage(CsvMorselScan scan, MorselStoragePool<CsvBatchStorage> pool) {
            this.scan = scan;
            this.pool = pool;
        }

        @Override
        public long getCapacity() {
            return buffersPtr != 0 ? CsvNativeDecoder.retainedCapacity(buffersPtr) : 0L;
        }

        @Override
        public @Nullable BufferOwner getPages() {
            return backingChunk;
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            return pool.recycle(this, failure);
        }

        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            resetCopiedBytes();
            if (buffersPtr != 0) {
                final long ptr = buffersPtr;
                buffersPtr = 0;
                keptBytes = 0;
                CsvNativeDecoder.destroyBatchBuffers(ptr);
            }
            if (backingChunk != null) {
                final BufferOwner chunk = backingChunk;
                backingChunk = null;
                failure = chunk.release(failure);
            }
            return failure;
        }

        @Override
        @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
            failure = clear(failure);
            tracker = null;
            return failure;
        }

        @Override
        long getKeptBytes() {
            return keptBytes;
        }

        @Override
        boolean isParkable() {
            return buffersPtr != 0;
        }

        void open(@Nullable MemoryTracker executionTracker, BufferOwner chunkOwner) {
            resetCopiedBytes();
            if (this.tracker != executionTracker) {
                CairoException.rethrowCleanupFailure(clear(null));
                this.tracker = executionTracker;
            }
            if (buffersPtr == 0) {
                final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_TEXT_PARSER_RSS, executionTracker);
                buffersPtr = CsvNativeDecoder.createBatchBuffers(
                        allocator,
                        scan.getProjFileColsAddr(),
                        scan.getProjColTypesAddr(),
                        scan.getProjectedMetadata().getColumnCount()
                );
            }
            chunkOwner.retain();
            backingChunk = chunkOwner;
        }

        @Override
        @Nullable Throwable park(@Nullable Throwable failure) {
            resetCopiedBytes();
            if (backingChunk != null) {
                final BufferOwner chunk = backingChunk;
                backingChunk = null;
                failure = chunk.release(failure);
            }
            keptBytes = buffersPtr != 0 ? CsvNativeDecoder.retainedCapacity(buffersPtr) : 0L;
            return failure;
        }
    }
}
