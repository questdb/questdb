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
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * The reader of one driver of an {@link IoTableScan}. A morsel it claims is rows of a native partition, which an
 * {@link IoMorselSource} reads column by column, or a row group of a Parquet one, which a {@link MorselSource} decodes,
 * as it decodes those of a mapped file, from the pages that {@link ChunkReads} reads for it. The reader has the wait of
 * the driver for all of these reads, and the source of the morsel does the rest.
 */
final class IoMorselReader implements MorselReader, LateFilterSource {
    private final ChunkReads chunkReads;
    private final IoMorselSource columnSource;
    private final CairoConfiguration configuration;
    // the window budget at most, 0 for none, see CairoConfiguration#getBatchReadWindowByteLimit
    private final long maxWindowBytes;
    private final ExplicitReadWait readWait = new ExplicitReadWait();
    private final MorselSource rowGroupSource;
    private final IoTableScan scan;
    private final int batchRowCount;
    private SqlExecutionContext context;
    private @Nullable IoDeltaMorselSource deltaSource;
    private @Nullable DictionaryConjuncts dictionaries;
    private @Nullable DictionaryConjuncts secondaryDictionaries;
    private long enoughRows = Long.MAX_VALUE;
    // whether the table of the execution has Delta partitions
    private boolean isDeltaRead;
    // whether the table of the execution has Parquet partitions
    private boolean isParquetRead;
    // whether this reader is currently counted in IoTableScan.waitingClaims
    private boolean isWaitingRowGroupMemory;
    private @Nullable LateFilterRows lateFilter;
    // the row groups the reader claimed, which tells one apart from those before it
    private int rowGroupSerial;
    // the source of the morsel the reader claimed last
    private MorselReaderBase source;
    private long windowByteLimit;

    IoMorselReader(CairoConfiguration configuration, IoTableScan scan, int batchRowCount, boolean isFirst) {
        this.configuration = configuration;
        this.scan = scan;
        this.batchRowCount = batchRowCount;
        this.maxWindowBytes = configuration.getBatchReadWindowByteLimit();
        this.columnSource = new IoMorselSource(scan, readWait, batchRowCount, maxWindowBytes, configuration.getBatchReadLateFractionLimit());
        this.chunkReads = new ChunkReads(scan, readWait);
        this.rowGroupSource = new MorselSource(configuration, scan, batchRowCount, chunkReads, isFirst);
        this.source = columnSource;
    }

    @Override
    public long aheadWindowBytes() {
        return source.aheadWindowBytes();
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) throws SqlException {
        context = batchOpen.getExecutionContext();
        enoughRows = Long.MAX_VALUE;
        source = columnSource;
        isParquetRead = scan.getTableReader().hasParquetPartitions();
        isDeltaRead = scan.getTableReader().getTxFile().hasDeltaState();
        columnSource.beginOpen(batchOpen);
        if (isParquetRead) {
            chunkReads.open(context);
            rowGroupSource.beginOpen(batchOpen);
        }
        if (isDeltaRead) {
            if (deltaSource == null) {
                deltaSource = new IoDeltaMorselSource(configuration, scan, readWait, batchRowCount);
                if (windowByteLimit > 0) {
                    deltaSource.setWindowByteLimit(windowByteLimit);
                }
                if (dictionaries != null) {
                    deltaSource.openDictionaries(dictionaries);
                }
            }
            deltaSource.beginOpen(batchOpen);
        }
        if (isParquetRead || isDeltaRead) {
            scan.addOpenReader();
        }
    }

    @Override
    public boolean claimNext(int phase, int maxRows) {
        readWait.endPending();
        return scan.nextMorsel(this, maxRows);
    }

    @Override
    public int claimedRows() {
        return source.claimedRows();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, columnSource);
        failure = Misc.freeBestEffort(failure, rowGroupSource);
        failure = Misc.freeBestEffort(failure, deltaSource);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void closeLateFilter() {
        lateFilter = null;
        columnSource.closeLateFilter();
        rowGroupSource.closeLateFilter();
        if (deltaSource != null) {
            deltaSource.closeLateFilter();
        }
    }

    @Override
    public void demand(long rows, long enoughRows) {
        this.enoughRows = enoughRows;
        source.demand(rows, enoughRows);
    }

    boolean isBriefConsumer() {
        return enoughRows != Long.MAX_VALUE;
    }

    @Override
    public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
        readWait.endPending();
        return source.emitFilterRows(output, rows, offset);
    }

    @Override
    public void finishFrame() {
        source.finishFrame();
        if (chunkReads.isMemoryTight()) {
            rowGroupSource.freeSpareMemory();
            columnSource.freeSpareMemory();
        }
        CairoException.rethrowCleanupFailure(chunkReads.finish(null));
    }

    @Override
    public void forgetMorselPages() {
        source.forgetMorselPages();
    }

    @Override
    public void forgetPages() {
        source.forgetPages();
    }

    @Override
    public int getBatchRows() {
        return source.getBatchRows();
    }

    long getReadBytes() {
        return columnSource.getReadBytes()
                + (isParquetRead ? chunkReads.getReadBytes() : 0)
                + (isDeltaRead && deltaSource != null ? deltaSource.getReadBytes() : 0);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return columnSource.getSymbolTable(columnIndex);
    }

    @Override
    public boolean isHeld() {
        return source.isHeld();
    }

    @Override
    public boolean isLastFilterInput() {
        return source.isLastFilterInput();
    }

    @Override
    public boolean isSamplingFilterRows() {
        return source.isSamplingFilterRows();
    }

    @Override
    public void limitWindow(int rows) {
        source.limitWindow(rows);
    }

    @Override
    public void limitWindowBytes(long bytes) {
        columnSource.limitWindowBytes(bytes);
        rowGroupSource.limitWindowBytes(bytes);
        if (deltaSource != null) {
            deltaSource.limitWindowBytes(bytes);
        }
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return scan.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        readWait.endPending();
        return source.next();
    }

    @Override
    public void openDictionaries(DictionaryConjuncts conjuncts) {
        dictionaries = conjuncts;
        rowGroupSource.openDictionaries(conjuncts);
        if (deltaSource != null) {
            deltaSource.openDictionaries(conjuncts);
        }
    }

    @Override
    public void openSecondaryDictionaries(@Nullable DictionaryConjuncts conjuncts) {
        secondaryDictionaries = conjuncts;
        rowGroupSource.openSecondaryDictionaries(conjuncts);
    }

    /**
     * Binds the filter, whose windows the sources read in two phases when the scan is planned to read late; the filter
     * collects no rows of a window a source reads at once.
     */
    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        if (scan.isLateRead()) {
            lateFilter = filter;
            columnSource.openLateFilter(filter, memoryTracker);
            rowGroupSource.openLateFilter(filter, memoryTracker);
            if (isDeltaRead && deltaSource != null) {
                deltaSource.openLateFilter(filter, memoryTracker);
            }
        }
        // the filter asks the source of the morsel through the reader
        filter.open(this, memoryTracker);
    }

    @Override
    public void openMorsel(int ordinal) {
        source.openMorsel(ordinal);
    }

    @Override
    public long pendingDictionaryPageBytes() {
        readWait.endPending();
        return source.pendingDictionaryPageBytes();
    }

    @Override
    public long pendingPageBytes(int rows) {
        readWait.endPending();
        return source.pendingPageBytes(rows);
    }

    @Override
    public int pendingWindowRows() {
        readWait.endPending();
        return source.pendingWindowRows();
    }

    @Override
    public void readFilterPayload(DirectLongList rows) {
        source.readFilterPayload(rows);
    }

    /**
     * What {@link IoMorselSource#readWindowBytes} tells, but unknown for a table with Parquet partitions: the chunks of a
     * row group have the size their writer gave them.
     */
    @Override
    public long readWindowBytes(long windowBytes) {
        final TableReader reader = scan.getTableReader();
        return reader == null || reader.hasParquetPartitions() || reader.getTxFile().hasDeltaState()
                ? -1
                : columnSource.readWindowBytes(windowBytes);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        scan.cancelRowGroupMemoryWait(this);
        failure = columnSource.release(failure);
        failure = rowGroupSource.release(failure);
        if (deltaSource != null) {
            failure = deltaSource.release(failure);
        }
        failure = chunkReads.release(failure);
        try {
            readWait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        context = null;
        dictionaries = null;
        secondaryDictionaries = null;
        enoughRows = Long.MAX_VALUE;
        return failure;
    }

    boolean isWaitingRowGroupMemory() {
        return isWaitingRowGroupMemory;
    }

    void setWaitingRowGroupMemory(boolean waiting) {
        isWaitingRowGroupMemory = waiting;
    }

    /**
     * Frees the memory the driver keeps for its next morsels, as it waits for one.
     */
    void freeSpareMemory() {
        columnSource.freeSpareMemory();
        rowGroupSource.freeSpareMemory();
        chunkReads.releaseSpareMemory();
        if (deltaSource != null) {
            deltaSource.freeSpareMemory();
        }
    }

    @Override
    public void freeWarmStorages() {
        columnSource.freeWarmStorages();
        rowGroupSource.freeWarmStorages();
        if (deltaSource != null) {
            deltaSource.freeWarmStorages();
        }
    }

    @Override
    public boolean hasSpareMemory() {
        return true;
    }

    @Override
    public void releaseSpareMemory() {
        columnSource.releaseSpareMemory();
        if (isParquetRead) {
            rowGroupSource.releaseSpareMemory();
            chunkReads.releaseSpareMemory();
        }
        if (isDeltaRead && deltaSource != null) {
            deltaSource.releaseSpareMemory();
        }
    }

    @Override
    public void rewindFilter() {
        columnSource.rewindFilter();
        if (isParquetRead) {
            rowGroupSource.rewindFilter();
        }
        if (isDeltaRead && deltaSource != null) {
            deltaSource.rewindFilter();
        }
    }

    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        source.sampleFilterRows(input, selection, isFailed);
    }

    @Override
    public void setBatchRows(int rows) {
        columnSource.setBatchRows(rows);
        rowGroupSource.setBatchRows(rows);
        if (deltaSource != null) {
            deltaSource.setBatchRows(rows);
        }
    }

    @Override
    public void setWindowByteLimit(long bytes) {
        windowByteLimit = bytes;
        columnSource.setWindowByteLimit(bytes);
        // a row group decodes in windows, whose bytes the driver waits for, also without a budget
        final long effective = bytes > 0 ? bytes : maxWindowBytes > 0 ? maxWindowBytes : Long.MAX_VALUE;
        rowGroupSource.setWindowByteLimit(effective);
        if (deltaSource != null) {
            deltaSource.setWindowByteLimit(bytes);
        }
    }

    @Override
    public long windowByteLimit(BufferOwner owner) {
        return source.windowByteLimit(owner);
    }

    @Override
    public long windowRowBytes() {
        return source.windowRowBytes();
    }

    /**
     * Waits for {@code task} of the scan with saved state, unless it completed; its completion wakes the reader, see
     * {@link #wake()}.
     */
    void await(FileTask task) {
        readWait.await(task, context);
    }

    /**
     * Takes one logical Delta window of {@code partition}, whose reference the morsel now holds.
     */
    void claimDeltaWindow(IoPartition partition, long state, int windowIndex, long baseRowOffset, long intervalLo, long intervalHi) {
        assert deltaSource != null;
        source = deltaSource;
        if (lateFilter != null) {
            lateFilter.beginWindow(false, 0);
        }
        if (dictionaries != null) {
            dictionaries.forget();
        }
        if (secondaryDictionaries != null) {
            secondaryDictionaries.forget();
        }
        deltaSource.claim(partition, state, windowIndex, baseRowOffset, intervalLo, intervalHi);
    }

    /**
     * Takes rows {@code [lo, hi)} of {@code partition}, a Parquet one, whose reference the morsel now holds: those of the
     * row group that {@code rowGroups} found last. Claims are serialized by the caller.
     */
    void claimRowGroup(IoPartition partition, IoRowGroups rowGroups, long lo, long hi) {
        source = rowGroupSource;
        final long rowGroupLo = rowGroups.getRowGroupLo();
        final int sliceLo = (int) (lo - rowGroupLo);
        final int sliceHi = (int) (hi - rowGroupLo);
        rowGroupSource.claimRowGroup(chunkReads.claim(partition, rowGroups.getRowGroup(), rowGroups.takePrepared(), getColumnResolver()),
                rowGroups.getRowGroup(), sliceLo, sliceHi, Rows.toRowID(partition.getPartitionIndex() + 1, lo), ++rowGroupSerial);
    }

    /**
     * Takes rows {@code [lo, hi)} of {@code partition}, a native one, whose reference the morsel now holds. Claims are
     * serialized by the caller.
     */
    void claimRows(IoPartition partition, long lo, long hi, long claimOrder) {
        source = columnSource;
        // the filter and the tests on dictionaries know the last morsel, which may have been a row group
        if (lateFilter != null) {
            lateFilter.beginWindow(false, 0);
        }
        if (dictionaries != null) {
            dictionaries.forget();
        }
        if (secondaryDictionaries != null) {
            secondaryDictionaries.forget();
        }
        columnSource.claim(partition, lo, hi, claimOrder);
    }

    long getActiveClaimOrder() {
        return columnSource.getActiveClaimOrder();
    }

    void resetOversizedWait() {
        columnSource.resetOversizedWait();
    }

    /**
     * Counts what the reads of {@code storage}, which a claim lets go of, took.
     */
    void countReads(ChunkStorage storage) {
        chunkReads.countReads(storage);
    }

    /**
     * Maps the columns of the scan in the file of a Parquet partition.
     */
    ParquetColumnResolver getColumnResolver() {
        return rowGroupSource.windows.getColumnResolver();
    }

    /**
     * Observes the completions so far, before a claim checks whether what it waits for is ready.
     */
    void observeReads() {
        readWait.observe();
    }

    /**
     * Has the claim wait with saved state for a completion after {@link #observeReads()}.
     */
    QueryPendingException suspend() {
        return readWait.suspend(context);
    }

    /**
     * Wakes the driver if it waits with saved state, which then checks whether what it waits for is ready.
     */
    void wake() {
        readWait.wake();
    }
}
