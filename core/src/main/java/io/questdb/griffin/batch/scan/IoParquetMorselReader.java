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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * One driver's reader of row groups claimed from an {@link IoParquetScan}. Wraps {@link MorselSource}
 * with {@link ChunkReads} and {@link ExplicitReadWait} so row-group pages are read on demand into
 * pooled aligned {@code FileExtents} and decoded directly in place without intermediate copies.
 */
final class IoParquetMorselReader implements MorselReader, LateFilterSource {
    private final ChunkReads chunkReads;
    private final long maxWindowBytes;
    private final ExplicitReadWait readWait = new ExplicitReadWait();
    private final MorselSource rowGroupSource;
    private final IoParquetScan scan;
    private int claimedRowGroup = -1;
    private SqlExecutionContext context;
    private long enoughRows = Long.MAX_VALUE;
    private boolean hadAnyBatch;
    private boolean hadLateFilterCollect;
    private boolean hadLatePayloadRead;
    private boolean isClaimedFullRowGroup;
    private boolean isLateFilterCounted;
    private boolean isLateFilterDetached;
    private boolean isWaitingRowGroupMemory;
    private @Nullable LateFilterRows lateFilter;
    private @Nullable MemoryTracker lateFilterTracker;
    private long prevChunkReadBytes;
    private int rowGroupSerial;

    IoParquetMorselReader(CairoConfiguration configuration, IoParquetScan scan, int batchRowCount, boolean isFirst) {
        this.scan = scan;
        this.maxWindowBytes = configuration.getBatchReadWindowByteLimit();
        this.chunkReads = new ChunkReads(scan, readWait);
        this.rowGroupSource = new MorselSource(configuration, scan, batchRowCount, chunkReads, isFirst);
    }

    @Override
    public long aheadWindowBytes() {
        return rowGroupSource.aheadWindowBytes();
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) throws SqlException {
        context = batchOpen.getExecutionContext();
        enoughRows = Long.MAX_VALUE;
        markLateFilterInactive();
        lateFilter = null;
        lateFilterTracker = null;
        isLateFilterDetached = false;
        claimedRowGroup = -1;
        isClaimedFullRowGroup = false;
        hadAnyBatch = false;
        hadLateFilterCollect = false;
        hadLatePayloadRead = false;
        prevChunkReadBytes = 0;
        chunkReads.open(context);
        rowGroupSource.beginOpen(batchOpen);
        scan.addOpenReader();
    }

    @Override
    public boolean claimNext(int phase, int maxRows) {
        readWait.endPending();
        return scan.nextMorsel(this, maxRows);
    }

    @Override
    public int claimedRows() {
        return rowGroupSource.claimedRows();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, rowGroupSource);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void closeLateFilter() {
        markLateFilterInactive();
        lateFilter = null;
        lateFilterTracker = null;
        isLateFilterDetached = false;
        rowGroupSource.closeLateFilter();
    }

    @Override
    public void demand(long rows, long enoughRows) {
        this.enoughRows = enoughRows;
        rowGroupSource.demand(rows, enoughRows);
    }

    @Override
    public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
        readWait.endPending();
        return rowGroupSource.emitFilterRows(output, rows, offset);
    }

    @Override
    public void finishFrame() {
        rowGroupSource.finishFrame();
        if (chunkReads.isMemoryTight()) {
            rowGroupSource.freeSpareMemory();
        }
        CairoException.rethrowCleanupFailure(chunkReads.finish(null));
        if (isClaimedFullRowGroup) {
            final long rgReadBytes = chunkReads.getReadBytes() - prevChunkReadBytes;
            if (lateFilter != null && !isLateFilterDetached) {
                scan.recordLateReadSample(
                        claimedRowGroup,
                        lateFilter.columns,
                        rgReadBytes,
                        hadAnyBatch,
                        hadLateFilterCollect,
                        hadLatePayloadRead
                );
            }
            if (rgReadBytes > 0) {
                scan.recordFullRowGroupFallbackPrefetch(
                        claimedRowGroup,
                        rgReadBytes,
                        lateFilter != null ? lateFilter.columns : null
                );
            }
        }
        claimedRowGroup = -1;
        isClaimedFullRowGroup = false;
    }

    @Override
    public void forgetPages() {
        rowGroupSource.forgetPages();
    }

    @Override
    public void freeWarmStorages() {
        rowGroupSource.freeWarmStorages();
    }

    @Override
    public int getBatchRows() {
        return rowGroupSource.getBatchRows();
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
        return rowGroupSource.isHeld();
    }

    @Override
    public boolean isLastFilterInput() {
        return rowGroupSource.isLastFilterInput();
    }

    @Override
    public boolean isSamplingFilterRows() {
        return rowGroupSource.isSamplingFilterRows();
    }

    @Override
    public void limitWindow(int rows) {
        rowGroupSource.limitWindow(rows);
    }

    @Override
    public void limitWindowBytes(long bytes) {
        rowGroupSource.limitWindowBytes(bytes);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public @Nullable BatchView next() {
        readWait.endPending();
        final BatchView batch = rowGroupSource.next();
        if (batch != null) {
            hadAnyBatch = true;
            if (lateFilter != null && !isLateFilterDetached && lateFilter.isCollecting) {
                hadLateFilterCollect = true;
            }
        }
        return batch;
    }

    @Override
    public void openDictionaries(DictionaryConjuncts conjuncts) {
        rowGroupSource.openDictionaries(conjuncts);
    }

    @Override
    public void openSecondaryDictionaries(@Nullable DictionaryConjuncts conjuncts) {
        rowGroupSource.openSecondaryDictionaries(conjuncts);
    }

    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        this.lateFilter = filter;
        this.lateFilterTracker = memoryTracker;
        if (scan.isLateRead() && !scan.isLateReadCollapsed()) {
            isLateFilterDetached = false;
            rowGroupSource.openLateFilter(filter, memoryTracker);
            markLateFilterActive();
        } else {
            isLateFilterDetached = true;
            markLateFilterInactive();
        }
        filter.open(this, memoryTracker);
    }

    @Override
    public void openMorsel(int ordinal) {
        rowGroupSource.openMorsel(ordinal);
    }

    @Override
    public long pendingDictionaryPageBytes() {
        readWait.endPending();
        return rowGroupSource.pendingDictionaryPageBytes();
    }

    @Override
    public long pendingPageBytes(int rows) {
        readWait.endPending();
        return rowGroupSource.pendingPageBytes(rows);
    }

    @Override
    public int pendingWindowRows() {
        readWait.endPending();
        return rowGroupSource.pendingWindowRows();
    }

    @Override
    public void readFilterPayload(DirectLongList rows) {
        hadLatePayloadRead = true;
        rowGroupSource.readFilterPayload(rows);
    }

    @Override
    public long readWindowBytes(long windowBytes) {
        return -1;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        scan.cancelRowGroupMemoryWait(this);
        failure = rowGroupSource.release(failure);
        failure = chunkReads.release(failure);
        try {
            readWait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        markLateFilterInactive();
        context = null;
        enoughRows = Long.MAX_VALUE;
        lateFilter = null;
        lateFilterTracker = null;
        isLateFilterDetached = false;
        claimedRowGroup = -1;
        isClaimedFullRowGroup = false;
        hadAnyBatch = false;
        hadLateFilterCollect = false;
        hadLatePayloadRead = false;
        prevChunkReadBytes = 0;
        return failure;
    }

    @Override
    public void releaseSpareMemory() {
        rowGroupSource.releaseSpareMemory();
        chunkReads.releaseSpareMemory();
    }

    @Override
    public void rewindFilter() {
        if (lateFilter != null && isLateFilterDetached && scan.isLateRead() && !scan.isLateReadCollapsed()) {
            isLateFilterDetached = false;
            rowGroupSource.openLateFilter(lateFilter, lateFilterTracker);
            lateFilter.open(this, lateFilterTracker);
            markLateFilterActive();
        }
        rowGroupSource.rewindFilter();
        if (lateFilter != null) {
            lateFilter.reset();
        }
    }

    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        rowGroupSource.sampleFilterRows(input, selection, isFailed);
    }

    @Override
    public void setBatchRows(int rows) {
        rowGroupSource.setBatchRows(rows);
    }

    @Override
    public void setWindowByteLimit(long bytes) {
        final long effective = bytes > 0 ? bytes : maxWindowBytes > 0 ? maxWindowBytes : Long.MAX_VALUE;
        rowGroupSource.setWindowByteLimit(effective);
    }

    @Override
    public boolean trySampleAllFilterRows(BatchView input) {
        return rowGroupSource.trySampleAllFilterRows(input);
    }

    @Override
    public long windowByteLimit(BufferOwner owner) {
        return rowGroupSource.windowByteLimit(owner);
    }

    @Override
    public long windowRowBytes() {
        return rowGroupSource.windowRowBytes();
    }

    void claimRowGroup(
            IoParquetFile file,
            int rowGroup,
            @Nullable ChunkStorage prefetched,
            int sliceLo,
            int sliceHi,
            long rowIdOffset
    ) {
        if (lateFilter != null && !isLateFilterDetached && scan.isLateReadCollapsed()) {
            rowGroupSource.rewindFilter();
            rowGroupSource.closeLateFilter();
            lateFilter.reset();
            isLateFilterDetached = true;
            markLateFilterInactive();
        }
        claimedRowGroup = rowGroup;
        isClaimedFullRowGroup = sliceLo == 0 && sliceHi == file.getDecoder().metadata().getRowGroupSize(rowGroup);
        prevChunkReadBytes = chunkReads.getReadBytes();
        hadAnyBatch = false;
        hadLateFilterCollect = false;
        hadLatePayloadRead = false;
        rowGroupSource.claimRowGroup(
                chunkReads.claim(file, rowGroup, prefetched, getColumnResolver()),
                rowGroup,
                sliceLo,
                sliceHi,
                rowIdOffset,
                ++rowGroupSerial
        );
    }

    void countReads(ChunkStorage storage) {
        chunkReads.countReads(storage);
    }

    void freeSpareMemory() {
        rowGroupSource.freeSpareMemory();
        chunkReads.releaseSpareMemory();
    }

    ParquetColumnResolver getColumnResolver() {
        return rowGroupSource.windows.getColumnResolver();
    }

    long getReadBytes() {
        return chunkReads.getReadBytes();
    }

    boolean isBriefConsumer() {
        return enoughRows != Long.MAX_VALUE;
    }

    boolean isWaitingRowGroupMemory() {
        return isWaitingRowGroupMemory;
    }

    void observeReads() {
        readWait.observe();
    }

    void setWaitingRowGroupMemory(boolean waiting) {
        isWaitingRowGroupMemory = waiting;
    }

    QueryPendingException suspend() {
        return readWait.suspend(context);
    }

    void wake() {
        readWait.wake();
    }

    private void markLateFilterActive() {
        if (!isLateFilterCounted) {
            isLateFilterCounted = true;
            scan.incrementActiveLateFilter();
        }
    }

    private void markLateFilterInactive() {
        if (isLateFilterCounted) {
            isLateFilterCounted = false;
            scan.decrementActiveLateFilter();
        }
    }
}
