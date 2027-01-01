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
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.SourceRowCursor;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

/**
 * One driver's reader of the morsels it claims. It copies the frame of a morsel as it claims it and keeps no other,
 * since the batches of a morsel copy the addresses they read, and its symbol tables are its own, because a symbol
 * table's values are flyweights that one thread at a time may read. Which rows of a morsel it reads, and how, is the
 * {@link RowSelection} that the claim or the index read that claims the morsel chooses; a Parquet morsel decodes into
 * storage of the {@link FrameStorages}, whole or in {@link DecodeWindows}. The source publishes the rows of the morsel
 * into its batch: views of the columns of the frame or of the decoded storage, which the storage's owner keeps
 * readable, and the ids the scan gives the rows. A source of the frames an operator views by index reads them through
 * a pool of its own over the operator's address cache instead.
 */
public final class MorselSource extends MorselReaderBase {
    final BatchView batch;
    // the explicit reads of the row groups the source decodes, or null when their files are mapped
    final @Nullable ChunkReads chunks;
    final CairoConfiguration configuration;
    // the frame of the claimed morsel, the one frame whose addresses the source keeps while it reads morsels
    final MorselFrame morselFrame;
    final MorselFrames scan;
    final FrameStorages storages;
    final DecodeWindows windows;
    // the frames an operator views by index, which it shares with the source; null for a source that claims morsels
    private final @Nullable PageFrameAddressCache addressCache;
    // the query columns of the scan of the execution and their types, which the decoders of Parquet frames map
    private final ColumnMapping columnMapping = new ColumnMapping();
    private final IntList columnTypes = new IntList();
    // see MorselScan#newReader
    private final boolean isFirst;
    // true only when the segment delivers directly to a synchronous local sink with zero intervening stages
    private boolean isDirectLocal;
    private final RangeSelection range;
    int claimedRowHi;
    int claimedRowLo;
    int claimedSerial;
    // the conjuncts of the filter that the dictionaries of a decoded frame decide, or null
    @Nullable DictionaryConjuncts dictionaries;
    // the conjuncts of a Stage-1 filter chained after Stage 0 on the same Parquet morsel, or null
    @Nullable DictionaryConjuncts secondaryDictionaries;
    // the decoded window or frame of the morsel, or the mapped pages of a native frame, whose columns batches publish
    PageFrameMemory frameMemory;
    // see serveLongBatches
    boolean hasLongBatches;
    boolean isDecoded;
    RowSelection selection;
    MemoryTracker tracker;
    private static final int COAL_DEFERRED_INDEX_ROWS = 2;
    private static final int COAL_DEFERRED_PARTITIONS = 1;
    private static final int COAL_NONE = 0;
    private int deferredIndexPos;
    private boolean isCoalBackward;
    private @Nullable IntList coalColumnIndexes;
    private @Nullable IntList coalColumnSizeShifts;
    private int coalCount;
    private int coalIndex;
    private int coalMode = COAL_NONE;
    private final LongList coalPartHis = new LongList(0);
    private int coalPartIndexCur;
    private final IntList coalPartIndexes = new IntList(0);
    private final LongList coalPartLos = new LongList(0);
    private long coalPartScanOffset = -1;
    private int coalPartSerialCur;
    private @Nullable Path coalPath;
    private @Nullable TableReader coalPathReader;
    private int coalPathRootLen;
    private @Nullable TableReader coalReader;
    private final LongList coalScanOffsets = new LongList(0);
    private final IntList coalSerials = new IntList(0);
    private long coalSubHi;
    private long coalSubLo;
    private int coalTotalRows;
    private SqlExecutionContext executionContext;
    private long frameScanOffset = -1;
    private boolean hasReportedStoredFrame;
    private boolean hasStorageValues;
    // whether the source reads a morsel it claimed, whose batches may outlive it, or frames an operator views by index
    private boolean isMorsel;
    // whether the source bound a single native mapped frame directly via tryBindSingleFrame()
    private boolean isSingleFrame;
    private boolean isSingleFrameRead;
    // whether storages.open() ran in the current execution (deferred until a decoded/indexed/covered/latest frame needs it)
    private boolean isStoragesOpen;
    // whether the view pool views the address cache in this execution
    private boolean isViewPoolOpen;
    // the selections of the reads that choose their rows by key, or null before the first of them, see keySelections()
    private @Nullable KeySelections keySelections;
    private @Nullable PlanAnalysis metrics;
    private long pendingWarmByteLimit = -1;
    // the pool through which the source views the frames of the address cache, built with the first view and kept for
    // the views of later executions
    private @Nullable PageFrameMemoryPool viewPool;

    /**
     * Owns {@code predicate}, the candidate predicate of a latest read, or null.
     */
    public MorselSource(CairoConfiguration configuration, TableScan scan, int batchRowCount, @Nullable BatchLatestPredicate predicate, boolean isFirst) {
        this(configuration, scan, batchRowCount, predicate, null, null, isFirst);
    }

    /**
     * {@code shared}: the address cache of the frames an operator views by index, which the source reads.
     */
    public MorselSource(CairoConfiguration configuration, TableScan scan, int batchRowCount, PageFrameAddressCache shared, boolean isFirst) {
        this(configuration, scan, batchRowCount, null, shared, null, isFirst);
    }

    /**
     * A source of the row groups of {@code scan} whose pages {@code chunks} reads.
     */
    MorselSource(CairoConfiguration configuration, MorselFrames scan, int batchRowCount, ChunkReads chunks, boolean isFirst) {
        this(configuration, scan, batchRowCount, null, null, chunks, isFirst);
    }

    private MorselSource(CairoConfiguration configuration, MorselFrames scan, int batchRowCount, @Nullable BatchLatestPredicate predicate,
                         @Nullable PageFrameAddressCache shared, @Nullable ChunkReads chunks, boolean isFirst) {
        super(scan.getMetadata(), batchRowCount);
        addressCache = shared;
        this.scan = scan;
        this.chunks = chunks;
        this.isFirst = isFirst;
        this.morselFrame = new MorselFrame(metadata);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            columnTypes.add(metadata.getColumnType(i));
        }
        this.batch = new BatchView(metadata.getColumnCount());
        this.configuration = configuration;
        this.storages = new FrameStorages(configuration, columnMapping, columnTypes);
        this.windows = new DecodeWindows(this, columnMapping, columnTypes);
        this.range = new RangeSelection(this);
        this.keySelections = predicate != null ? new KeySelections(this, predicate) : null;
        this.selection = range;
    }

    ColumnMapping columnMapping() {
        return columnMapping;
    }

    long getPendingWarmByteLimit() {
        return pendingWarmByteLimit;
    }

    boolean isMorsel() {
        return isMorsel;
    }

    boolean isStoragesOpen() {
        return isStoragesOpen;
    }

    @Override
    public boolean canClaimAtOnce(int phase) {
        return scan.canClaimAtOnce(this);
    }

    @Override
    public void claimAtomicSlice(AtomicFrameSlice atomic, int slice) {
        assert addressCache == null : "a source that views the frames of an operator's address cache claims no morsel";
        clearCoalesced();
        morselFrame.copyFromAtomic(atomic);
        claimed(atomic.getSerial(), false, atomic.sliceLo(slice), atomic.sliceHi(slice), atomic.getBaseScanOffset());
    }

    @Override
    public @Nullable AtomicFrameSlice tryPublishAtomicFrame(int phase, int maxRows, int baseOrdinal) {
        if (isSingleFrame || coalMode != COAL_NONE || !(scan instanceof TableScan tableScan)) {
            return null;
        }
        return tableScan.tryPublishAtomicFrame(this, maxRows, baseOrdinal);
    }

    @Override
    public boolean claimNext(int phase, int maxRows) {
        if (isSingleFrame) {
            if (isSingleFrameRead) {
                return false;
            }
            claimedRowLo = 0;
            claimedRowHi = batch.getRowCount();
            return true;
        }
        return scan.nextMorsel(this, maxRows);
    }

    @Override
    public int claimedRows() {
        return coalMode != COAL_NONE ? coalTotalRows : claimedRowHi - claimedRowLo;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        if (keySelections != null) {
            failure = keySelections.close(failure);
            keySelections = null;
        }
        failure = Misc.freeBestEffort(failure, viewPool);
        viewPool = null;
        failure = Misc.freeBestEffort(failure, coalPath);
        coalPath = null;
        coalPathReader = null;
        windows.close();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
        return range.emitFilterRows(output, rows, offset);
    }

    /**
     * Ends the current morsel. Storage that published batches still read stays with them while the source goes on with
     * a spare, so ending a morsel copies nothing.
     */
    @Override
    public void finishFrame() {
        if (isSingleFrame) {
            return;
        }
        frameMemory = null;
        range.finishNativeLate();
        final boolean isWindowed = windows.end();
        CairoException.rethrowCleanupFailure(releaseCandidates(windows.releasePayload(null)));
        final boolean isDeferredIndex = coalMode == COAL_DEFERRED_INDEX_ROWS;
        if (isStoragesOpen && (isDecoded || selection != range || isDeferredIndex)) {
            storages.finish(
                    isWindowed || isDeferredIndex || selection instanceof StreamedRowsSelection || selection instanceof CoveredSelection,
                    windows.getProgress()
            );
        }
        if (isDeferredIndex) {
            clearCoalesced();
        }
    }

    /**
     * Lets go of the per-morsel progress state while keeping warm spare page buffers reusable across
     * row groups for unbounded queries.
     */
    @Override
    public void forgetMorselPages() {
        windows.forgetMorselPages();
    }

    /**
     * Lets go of the decompressed pages the progress of the morsel keeps: the next window of the morsel decompresses
     * the pages it reads again.
     */
    @Override
    public void forgetPages() {
        windows.forgetPages();
    }

    @Override
    public boolean isHeld() {
        return coalMode == COAL_DEFERRED_INDEX_ROWS || selection.isHeld();
    }

    @Override
    public boolean isLastFilterInput() {
        return range.isLastFilterInput();
    }

    @Override
    public @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        return keySelections != null ? keySelections.leaveMorsel(failure) : failure;
    }

    /**
     * Lowers the rows of the next window to {@code rows}, at least a batch, before it decodes. The window still takes
     * the rows after them when those would not fill a batch.
     */
    @Override
    public void limitWindow(int rows) {
        windows.limit(rows);
    }

    @Override
    public void limitWindowBytes(long bytes) {
        if (!isSingleFrame && windows.isLimited()) {
            windows.setEffectiveByteLimit(bytes);
            pendingWarmByteLimit = bytes;
            if (isStoragesOpen) {
                storages.setWarmByteLimit(bytes);
            }
        }
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return scan.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        if (isSingleFrame) {
            if (isSingleFrameRead) {
                return null;
            }
            isSingleFrameRead = true;
            return batch;
        }
        if (coalMode == COAL_DEFERRED_INDEX_ROWS) {
            final FrameStorages.FrameStorage storage = storages.storage();
            final DirectLongList rowIds = storage.deferredRowIds;
            assert rowIds != null;
            final int total = (int) rowIds.size();
            final int remaining = total - deferredIndexPos;
            if (remaining <= 0) {
                return null;
            }
            final int count = Math.min(remaining, batchRowCount);
            for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
                batch.getColumn(i).ofUnread();
            }
            final ColumnView ids = batch.setRowIds(0, -1);
            ids.of(ColumnView.LAYOUT_FIXED, rowIds.getAddress(), (long) total * Long.BYTES, 0, 0, null);
            ids.setDataOwner(storage);
            ids.mapIdentity(deferredIndexPos);
            batch.setRowCount(count);
            deferredIndexPos += count;
            return batch;
        }
        BatchView view = selection.next();
        while (view == null && coalMode != COAL_NONE) {
            if (!advanceCoalesced()) {
                return null;
            }
            view = selection.next();
        }
        return view;
    }

    /**
     * Binds a single mapped native frame fitting in one batch directly into {@link #batch}, skipping
     * {@link MorselFrame}, {@link DecodeWindows}, {@link SnapshotPages}, and symbol-table cloning.
     */
    public boolean tryBindSingleFrame(TableScan table) {
        if (addressCache != null || chunks != null) {
            return false;
        }
        final PageFrame frame = table.trySingleFrame();
        if (frame == null) {
            return false;
        }
        symbolTables.clear();
        final PageFrameCursor cursor = table.getPageFrameCursor();
        try {
            for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
                final int type = metadata.getColumnType(i);
                final SymbolTable symbols = ColumnType.isSymbol(type) ? cursor.getSymbolTable(i) : null;
                symbolTables.add(symbols);
                final ColumnView column = batch.getColumn(i);
                column.isNativePage = column.ofPage(frame, i, type, symbols);
                if (column.isNativePage) {
                    column.markLasting();
                }
                column.mapIdentity(0);
            }
            batch.setRowCount((int) (frame.getPartitionHi() - frame.getPartitionLo()));
            switch (table.rowIds()) {
                case FRAME -> batch.setRowIds(Rows.toRowID(1, 0), -1).mapIdentity(0);
                case ORDINAL -> batch.setRowIds(0, -1).mapIdentity(0);
                default -> batch.clearRowIds();
            }
            cursor.toTop();
        } catch (Throwable th) {
            symbolTables.clear();
            throw th;
        }
        isSingleFrame = true;
        isSingleFrameRead = false;
        isMorsel = false;
        isDecoded = false;
        isStoragesOpen = false;
        return true;
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) throws SqlException {
        metrics = PlanAnalysis.metricsOf(batchOpen.getExecutionContext());
        hasReportedStoredFrame = false;
        if (metrics != null && addressCache == null && chunks == null) {
            metrics.addMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES, morselFrame.getAddressBytes());
        }
        if (isSingleFrame) {
            return;
        }
        executionContext = batchOpen.getExecutionContext();
        tracker = executionContext.getMemoryTracker();
        windows.open(tracker, addressCache == null ? metrics : null);
        columnMapping.copyFrom(scan.getColumnMapping());
        range.openExecution(tracker);
        if (keySelections != null) {
            keySelections.open(executionContext);
        }
        openReader(scan.getSnapshot(), scan.getExternalPages());
        final int[] coveringMapping = scan.getCoveringMapping();
        if (coveringMapping != null) {
            keySelections().covered.openRows(coveringMapping, symbolTables, snapshotPages, isFirst && isDirectLocal ? ExecutionMemory.of(executionContext) : null, tracker, isDirectLocal);
        }
        hasStorageValues = coveringMapping != null || candidateColumns() != null;
        isStoragesOpen = false;
        pendingWarmByteLimit = -1;
        resetFrames();
        if (keySelections != null) {
            keySelections.openPredicate(executionContext);
        }
    }

    @Override
    public void openDictionaries(DictionaryConjuncts conjuncts) {
        dictionaries = conjuncts;
    }

    @Override
    public void openSecondaryDictionaries(@Nullable DictionaryConjuncts conjuncts) {
        secondaryDictionaries = conjuncts;
    }

    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        lateFilter = filter;
        filter.open(this, memoryTracker);
        range.joinFilter();
    }

    @Override
    public void openMorsel(int ordinal) {
        if (!isSingleFrame) {
            if (coalMode == COAL_DEFERRED_INDEX_ROWS) {
                deferredIndexPos = 0;
                return;
            }
            if (coalMode == COAL_DEFERRED_PARTITIONS) {
                coalIndex = 0;
                coalSubLo = coalSubHi = 0;
                if (!advanceDeferredPartitionSlice()) {
                    claimedRowLo = claimedRowHi = 0;
                    range.claim();
                }
                return;
            }
            selection.open();
        }
    }

    /**
     * The bytes of the decompressed pages that the next window of the claimed morsel holds while it decodes, which its
     * driver reserves before the decode, see {@link io.questdb.cairo.sql.ParquetColumnResolver#windowPageBytes}: of the
     * rows the window takes before an admission shortens it, {@code rows}, the {@link #pendingWindowRows()} of a read
     * that decodes a window, or, for the first window of an index read, of every row of the morsel.
     */
    @Override
    public long pendingDictionaryPageBytes() {
        return coalMode == COAL_DEFERRED_INDEX_ROWS ? 0 : selection.pendingDictionaryPageBytes();
    }

    @Override
    public long pendingPageBytes(int rows) {
        return selection.pendingPageBytes(rows);
    }

    /**
     * The rows the next read of the morsel decodes into new storage: those of the first window of a claimed morsel the
     * source decodes in windows, or of the next window once the rows of a window are read; 0 when it decodes none.
     */
    @Override
    public int pendingWindowRows() {
        return coalMode == COAL_DEFERRED_INDEX_ROWS ? 0 : selection.pendingWindowRows();
    }

    /**
     * Prepares the payload of {@code rows}, the rows the filter keeps, see {@link RangeSelection#readFilterPayload}.
     */
    @Override
    public void readFilterPayload(DirectLongList rows) {
        range.readFilterPayload(rows);
    }

    /**
     * None: the source maps the native pages it reads, and reserves the pages it decompresses from Parquet frames before
     * each window, see {@link #pendingPageBytes}.
     */
    @Override
    public long readWindowBytes(long windowBytes) {
        return 0;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (isSingleFrame) {
            isSingleFrame = false;
            isSingleFrameRead = false;
            dictionaries = null;
            secondaryDictionaries = null;
            // tryBindSingleFrame() borrows cursor-owned symbol tables without cloning; clear without closing.
            symbolTables.clear();
            tracker = null;
            return failure;
        }
        if (keySelections != null) {
            failure = keySelections.release(failure);
        }
        frameMemory = null;
        failure = range.release(failure);
        dictionaries = null;
        secondaryDictionaries = null;
        selection = range;
        // the measures and the view pool let go of the decoders of the frames of the execution
        failure = windows.release(failure);
        if (isViewPoolOpen) {
            isViewPoolOpen = false;
            try {
                viewPool.releaseQueryResources();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        failure = releaseReader(failure);
        failure = releaseCandidates(failure);
        if (isStoragesOpen) {
            isStoragesOpen = false;
            failure = storages.release(failure);
        }
        reportStoredFrame();
        metrics = null;
        executionContext = null;
        tracker = null;
        failure = Misc.freeBestEffort(failure, coalPath);
        coalPath = null;
        coalPathReader = null;
        clearCoalesced();
        morselFrame.forget();
        return failure;
    }

    /**
     * Frees the memory the source keeps for its next decodes, see {@link FrameStorages#freeSpareMemory()}.
     */
    void freeSpareMemory() {
        windows.releaseSparePages();
        if (isStoragesOpen) {
            storages.freeSpareMemory();
        }
        range.freeNativeSparseMemory();
    }

    @Override
    public void freeWarmStorages() {
        windows.releaseSparePages();
        if (isStoragesOpen) {
            storages.freeWarmStorages();
        }
        range.freeNativeSparseWarm();
    }

    @Override
    public boolean hasSpareMemory() {
        return isStoragesOpen || windows.hasProgress() || range.hasNativeSparseMemory();
    }

    /**
     * Frees the memory the source keeps for its next decodes once it has no more morsels to read: the warm storages and
     * the storage of the last morsel when no batch reads it.
     */
    @Override
    public void releaseSpareMemory() {
        windows.releaseSparePages();
        if (isStoragesOpen) {
            storages.releaseSpareMemory();
        }
        range.releaseNativeSparseMemory();
    }

    @Override
    public boolean isSamplingFilterRows() {
        return !isSingleFrame && range.isSamplingFilterRows();
    }

    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        range.sampleFilterRows(input, selection, isFailed);
    }

    @Override
    public boolean trySampleAllFilterRows(BatchView input) {
        return range.sampleAllFilterRows(input);
    }

    @Override
    public void serveLongBatches() {
        hasLongBatches = true;
    }

    @Override
    public void serveNormalBatches() {
        hasLongBatches = false;
    }

    /**
     * A source that serves whole frames keeps serving them.
     */
    @Override
    public void setBatchRows(int rows) {
        assert rows > 0;
        batchRows = isWholeFrameRequired() ? batchRowCount : Math.min(rows, batchRowCount);
    }

    /**
     * Sets the decoded storage a window may take in this execution, 0 to decode each frame whole.
     */
    @Override
    public void setWindowByteLimit(long bytes) {
        if (isSingleFrame) {
            return;
        }
        windows.setByteLimit(bytes);
        pendingWarmByteLimit = bytes;
        if (isStoragesOpen) {
            storages.setWarmByteLimit(bytes);
        }
    }

    /**
     * The decoded bytes a row of the next window is expected to take.
     */
    @Override
    public long windowRowBytes() {
        return windows.rowBytes();
    }

    /**
     * Forgets the selectivity the count sampled, and the decode the filter read, which goes with the storage's memory.
     */
    @Override
    protected void forgetLateDecision() {
        range.resetPrefilterExecution();
        range.finishNativeLate();
        if (lateFilter != null) {
            frameMemory = null;
            if (isStoragesOpen) {
                storages.ensureWritable();
                storages.storage().forgetDecodes();
            }
            range.resetFilterSamples();
        }
    }

    @Override
    protected void onLateFilterClosed() {
        range.finishNativeLate();
    }

    /**
     * Checks the execution circuit breaker during internal loops that skip zero-match windows.
     */
    void checkCircuitBreaker() {
        if (executionContext != null) {
            executionContext.getCircuitBreaker().statefulThrowExceptionIfTripped();
        }
    }

    /**
     * The columns the decode of the morsel holds, or null for every column: those that window functions over the scan read
     * first, see {@link TableScan#earlyColumns()}.
     */
    @Nullable IntHashSet decodedColumns() {
        return isDecoded ? scan.earlyColumns() : null;
    }

    /**
     * The columns the candidate predicate of a latest read reads, or null.
     */
    @Nullable IntHashSet candidateColumns() {
        return keySelections != null ? keySelections.latest.candidateColumns() : null;
    }

    /**
     * Takes rows {@code [rowLo, rowHi)} of {@code frame}, which is valid only during this call, as a range of the frame
     * unless the index read that claims it chooses its rows. A read in key order claims the frame of a serial once for
     * each key.
     */
    void claim(PageFrame frame, int serial, boolean isDecoded, int rowLo, int rowHi, long frameScanOffset) {
        claim(frame, serial, isDecoded, rowLo, rowHi, frameScanOffset, null);
    }

    void claim(
            PageFrame frame,
            int serial,
            boolean isDecoded,
            int rowLo,
            int rowHi,
            long frameScanOffset,
            @Nullable MmapPrefetchCoordinator prefetchCoordinator
    ) {
        claim(frame, serial, isDecoded, rowLo, rowHi, frameScanOffset, prefetchCoordinator, false);
    }

    void claim(
            PageFrame frame,
            int serial,
            boolean isDecoded,
            int rowLo,
            int rowHi,
            long frameScanOffset,
            @Nullable MmapPrefetchCoordinator prefetchCoordinator,
            boolean skipNativeAddresses
    ) {
        // the decoders of the storages and the measures of windows map the columns that open() copies from the scan
        assert addressCache == null : "a source that views the frames of an operator's address cache claims no morsel";
        clearCoalesced();
        morselFrame.of(frame, serial, skipNativeAddresses);
        morselFrame.setPrefetchCoordinator(prefetchCoordinator);
        claimed(serial, isDecoded, rowLo, rowHi, frameScanOffset);
    }

    DirectLongList beginDeferredIndexRows() {
        assert addressCache == null;
        clearCoalesced();
        ensureStoragesOpen();
        storages.ensureWritable();
        final DirectLongList rowIds = storages.storage().deferredRowIds();
        rowIds.clear();
        coalMode = COAL_DEFERRED_INDEX_ROWS;
        deferredIndexPos = 0;
        return rowIds;
    }

    void abortDeferredIndexRows() {
        assert coalMode == COAL_DEFERRED_INDEX_ROWS;
        if (isStoragesOpen && storages.storage() != null && storages.storage().deferredRowIds != null) {
            storages.storage().deferredRowIds.clear();
        }
        clearCoalesced();
    }

    void finishDeferredIndexRows() {
        assert coalMode == COAL_DEFERRED_INDEX_ROWS;
        final DirectLongList rowIds = storages.storage().deferredRowIds;
        assert rowIds != null;
        final int count = (int) rowIds.size();
        assert count > 0;
        isMorsel = true;
        isDecoded = false;
        frameScanOffset = -1;
        claimedSerial = 0;
        claimedRowLo = 0;
        claimedRowHi = count;
        coalTotalRows = count;
        deferredIndexPos = 0;
        selection = range;
        range.claim();
        windows.claim();
        morselFrame.forget();
    }

    /**
     * Begins a coalesced morsel of unopened or already-open small native partitions whose files open in parallel
     * outside the scan claim lock during {@link #openMorsel(int)} and {@link #next()}.
     */
    void beginCoalescedPartitions(TableReader reader, IntList columnIndexes, IntList columnSizeShifts, boolean isBackward) {
        assert addressCache == null;
        clearCoalesced();
        coalMode = COAL_DEFERRED_PARTITIONS;
        coalReader = reader;
        coalColumnIndexes = columnIndexes;
        coalColumnSizeShifts = columnSizeShifts;
        isCoalBackward = isBackward;
    }

    void addCoalescedPartition(int partitionIndex, long lo, long hi, int serial, long scanOffset) {
        assert coalMode == COAL_DEFERRED_PARTITIONS && lo < hi;
        coalPartIndexes.add(partitionIndex);
        coalPartLos.add(lo);
        coalPartHis.add(hi);
        coalSerials.add(serial);
        coalScanOffsets.add(scanOffset);
        coalCount++;
        coalTotalRows += (int) (hi - lo);
    }

    void finishCoalescedPartitions() {
        assert coalMode == COAL_DEFERRED_PARTITIONS && coalCount > 0;
        if (isStoragesOpen) {
            storages.ensureWritable();
        }
        isMorsel = true;
        isDecoded = false;
        frameScanOffset = -1;
        claimedSerial = coalSerials.getQuick(0);
        claimedRowLo = 0;
        claimedRowHi = coalTotalRows;
        selection = range;
        range.claim();
        windows.claim();
        morselFrame.forget();
    }

    /**
     * Takes slice {@code [rowGroupLo, rowGroupHi)} of row group {@code rowGroup}, whose ids start at
     * {@code rowIdOffset}, of the file of {@code decoder}, whose pages the {@link #chunks} read. {@code serial} tells the
     * claim from the others of the source.
     */
    void claimRowGroup(ParquetDecoder decoder, int rowGroup, int rowGroupLo, int rowGroupHi, long rowIdOffset, int serial) {
        clearCoalesced();
        morselFrame.of(decoder, rowGroup, rowGroupLo, rowGroupHi, rowIdOffset, serial);
        claimed(serial, true, 0, rowGroupHi - rowGroupLo, -1);
    }

    /**
     * Whether the source holds the addresses of the native frame {@code frame}, that of {@code serial}.
     */
    boolean holdsFrame(PageFrame frame, int serial) {
        return morselFrame.isOf(frame, serial);
    }

    /**
     * Whether the source publishes the row ids of the rows an index read selected in a decoded frame, which a fetch
     * reads in key order, rather than their values.
     */
    boolean isDeferredRows() {
        return scan.isIndexRowsDeferred() && isDecoded;
    }

    /**
     * The selections of the reads that choose their rows by key, which the first such read of the source builds.
     */
    private KeySelections keySelections() {
        if (keySelections == null) {
            keySelections = new KeySelections(this, null);
            keySelections.open(executionContext);
        }
        return keySelections;
    }

    private @Nullable Throwable releaseCandidates(@Nullable Throwable failure) {
        return keySelections != null ? keySelections.latest.releaseCandidates(failure) : failure;
    }

    boolean isWholeFrame() {
        return claimedRowLo == 0 && claimedRowHi == morselFrame.getFrameSize();
    }

    boolean isWholeFrameRequired() {
        return batchRowCount == Integer.MAX_VALUE;
    }

    /**
     * Whether the source decodes the claimed morsel in windows, through a decoder that resumes the frame's row group: a
     * read of a Parquet frame whose selection reads in windows, see {@link RowSelection#isWindowable()}. A row group whose
     * pages the source reads itself does so also as one window, as its driver waits for the reads of a window.
     */
    boolean isWindowedMorsel() {
        return isDecoded && windows.isLimited() && isMorsel && (chunks != null || !isWholeFrameRequired()) && selection.isWindowable()
                && morselFrame.isDecodeProgressSupported();
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} from the published bitmap index snapshot
     * at {@code slot} of {@code snapshots} when the morsel opens.
     */
    void ofBitmap(LongList snapshots, int slot, DirectIntList keys, int keyLo, int keyHi, long indexRowLo) {
        selection = keySelections().indexKeys.ofBitmap(snapshots, slot, keys, keyLo, keyHi, indexRowLo);
    }

    /**
     * Drains up to {@code maxRows} covered rows from a residual Delta {@link SourceRowCursor} under the scan claim
     * lock into this source's writable storage. Returns true when {@code cursor} holds another hit for the next chunk.
     */
    boolean ofDeltaCovered(SourceRowCursor cursor, int maxRows, boolean isPositioned, @Nullable SqlExecutionCircuitBreaker cb) {
        ensureStoragesOpen();
        storages.ensureWritable();
        final CoveredSelection coveredSelection = keySelections().covered;
        selection = coveredSelection;
        return coveredSelection.drainSourceCursor(cursor, maxRows, isPositioned, cb);
    }

    /**
     * Drains up to {@code maxRows} latest covered rows from a residual Delta {@link SourceRowCursor} under the scan
     * claim lock into this source's writable storage. Returns true when {@code cursor} holds another hit for the next
     * chunk and {@code latest} is not complete.
     */
    boolean ofDeltaCoveredLatest(SourceRowCursor cursor, int maxRows, boolean isPositioned, @Nullable SqlExecutionCircuitBreaker cb, IndexScan latest) {
        ensureStoragesOpen();
        storages.ensureWritable();
        final KeySelections ks = keySelections();
        final CoveredSelection coveredSelection = ks.covered;
        selection = coveredSelection;
        return coveredSelection.drainSourceCursorLatest(cursor, maxRows, isPositioned, cb, latest, claimedSerial, ks.latest.predicate() != null);
    }

    /**
     * Selects the claimed rows whose value of SYMBOL column {@code keyColumnIndex} is one of {@code keys}, when the morsel
     * opens, see {@link KeyFilterSelection#of}.
     */
    void ofKeyFilter(int keyColumnIndex, DirectIntList keys, DirectLongList keyBits) {
        ensureStoragesOpen();
        selection = keySelections().keyFilter.of(keyColumnIndex, keys, keyBits);
    }

    void ofKeyFilter(int keyColumnIndex, DirectIntList keys, int keyLo, int keyHi, DirectLongList keyBits) {
        ensureStoragesOpen();
        selection = keySelections().keyFilter.of(keyColumnIndex, keys, keyLo, keyHi, keyBits);
    }

    /**
     * Reads the latest candidates of the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys}, the keys of the
     * latest read {@code latest}, from the published bitmap index snapshot at {@code slot} of {@code snapshots} when the
     * morsel opens.
     */
    void ofLatestBitmap(LongList snapshots, int slot, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, IndexScan latest) {
        ensureStoragesOpen();
        selection = keySelections().latest.ofBitmap(snapshots, slot, keys, keyLo, keyHi, indexRowLo, latest);
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys}, or the latest candidates of the latest read
     * {@code latest} unless null, through the frozen posting reader {@code reader} when the morsel opens, and the values of
     * {@code requiredIncludes} from its covering sidecar unless null.
     */
    void ofPosting(AbstractPostingIndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo, @Nullable int[] requiredIncludes, @Nullable IndexScan latest) {
        if (latest != null || requiredIncludes != null) {
            ensureStoragesOpen();
            selection = latest != null
                    ? keySelections().latest.ofPosting(reader, keys, keyLo, keyHi, indexRowLo, requiredIncludes, latest)
                    : keySelections().covered.of(reader, keys, keyLo, keyHi, indexRowLo, requiredIncludes);
        } else {
            selection = keySelections().indexKeys.ofPosting(reader, keys, keyLo, keyHi, indexRowLo);
        }
    }

    @Override
    public boolean isDirectMorselSource() {
        return true;
    }

    boolean isDirectLocal() {
        return isDirectLocal;
    }

    @Override
    public void setDirectLocal() {
        isDirectLocal = true;
    }

    void ofPosting(AbstractPostingIndexReader reader, int[] heapKeys, int keyLo, int keyHi, long indexRowLo, @Nullable int[] requiredIncludes, IndexScan latest) {
        ensureStoragesOpen();
        selection = keySelections().latest.ofPosting(reader, heapKeys, keyLo, keyHi, indexRowLo, requiredIncludes, latest);
    }

    /**
     * Publishes column {@code columnIndex} of {@code memory}, decoded rows up to {@code decodedRowHi}, which
     * {@code source} converts and {@code owner} keeps readable.
     */
    void publish(int columnIndex, int decodedRowHi, ColumnView view, PageFrameMemory memory, FrameStorages.FrameStorage source, @Nullable BufferOwner owner) {
        final int type = metadata.getColumnType(columnIndex);
        if (!isDecoded) {
            final @Nullable IntHashSet scanAuxOnly = scan.auxOnlyColumns();
            if (scanAuxOnly != null && scanAuxOnly.contains(columnIndex)) {
                publishNativeAuxOnly(columnIndex, view, memory);
                return;
            }
        }
        if (isDecoded) {
            final ConvertedColumns converted = source.convertedColumns;
            final long conversions = converted.getConversionCount();
            if (converted.publish(memory, decodedRowHi, columnIndex, type, view)) {
                final long delta = converted.getConversionCount() - conversions;
                if (delta > 0 && metrics != null && addressCache == null) {
                    metrics.addMetric(PlanAnalysis.Metric.CONVERTED_COLUMNS, delta);
                }
                view.setDataOwner(view.getLayout() == ColumnView.LAYOUT_ABSENT ? null : owner);
                return;
            }
            if (ColumnType.tagOf(type) == ColumnType.VARCHAR) {
                final long dictId = memory.getDictId(columnIndex);
                if (dictId != 0) {
                    view.ofDict(
                            memory.getPageAddress(columnIndex),
                            memory.getPageSize(columnIndex),
                            memory.getAuxPageAddress(columnIndex),
                            memory.getAuxPageSize(columnIndex),
                            dictId
                    );
                    view.isNativePage = false;
                    view.setDataOwner(owner);
                    if (metrics != null && addressCache == null) {
                        metrics.addMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS, 1);
                    }
                    return;
                }
            }
        }
        if (view.ofPage(memory, columnIndex, type, isDecoded, symbolTables.getQuick(columnIndex))) {
            view.isNativePage = !isDecoded;
            if (isDecoded) {
                if (memory.isAuxOnly(columnIndex)) {
                    view.markAuxOnly();
                }
                view.setDataOwner(owner);
            } else if (snapshotPages != null) {
                view.setDataOwner(snapshotPages);
            } else {
                view.markLasting();
            }
            // the reader the snapshot holds keeps the table's dictionaries
            view.setSymbolOwner(ColumnType.isSymbol(type) ? snapshotPages : null);
        }
    }

    /**
     * Publishes rows {@code [row, row + rowCount)} of a covering index read, which the storage of the morsel lists, with
     * their values at {@code places} of those it holds, see {@link CoveredIndexRows#publish}.
     */
    void publishCovered(CoveredIndexRows covered, long places, int row, int rowCount) {
        assert isMorsel : "a covering index read publishes the rows of a claimed morsel";
        assert isStoragesOpen;
        final FrameStorages.FrameStorage storage = storages.storage();
        covered.publish(storage.values, batch, places, places == 0 ? row : 0, rowCount, storage);
        mapRowIds(storage.rows.getAddress() + ((long) row << 2), morselFrame.getRowIdOffset());
    }

    void publishCoveredSlab(CoveredIndexRows covered, int row, int rowCount) {
        assert isMorsel : "a covering index read publishes the rows of a claimed morsel";
        covered.publishLatestSlab(batch, row, rowCount);
        final ColumnView ids = setRowIds(batch, morselFrame.getRowIdOffset());
        if (ids != null) {
            ids.mapIndexed(covered.latestRowsAddress() + ((long) row << 2), null);
        }
    }

    /**
     * Publishes {@code rowCount} rows of the packed window the frame memory holds, decoded rows up to
     * {@code decodedRowHi}, from packed row {@code first} on by {@code step}, whose frame rows the storage lists at
     * {@code rowsAddress} for their ids; the values of {@code copiedColumns}, unless null, are copies the storage holds.
     * The window holds the {@code columns} alone, unless null.
     */
    void publishPacked(int first, int step, long rowsAddress, int rowCount, int decodedRowHi, @Nullable IntHashSet copiedColumns,
                       @Nullable IntHashSet columns) {
        final PageFrameMemory memory = frameMemory;
        assert isStoragesOpen;
        final FrameStorages.FrameStorage storage = storages.storage();
        final BufferOwner owner = storageOwner();
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (columns != null && !columns.contains(i)) {
                view.ofUnread();
                continue;
            } else if (copiedColumns != null && copiedColumns.contains(i)) {
                publishCopy(i, view, storage);
            } else {
                publish(i, decodedRowHi, view, memory, storage, owner);
            }
            view.mapIdentity(first, step);
        }
        mapRowIds(rowsAddress, memory.getRowIdOffset());
        batch.setRowCount(rowCount);
    }

    /**
     * Publishes {@code rowCount} rows of the frame memory, decoded rows up to {@code decodedRowHi}, from frame row
     * {@code first} on by {@code step}. The frame memory holds the {@code columns} alone, unless null.
     */
    void publishRange(int first, int step, int rowCount, int decodedRowHi, @Nullable IntHashSet columns) {
        publishRange(first, step, rowCount, decodedRowHi, columns, false);
    }

    void publishRange(int first, int step, int rowCount, int decodedRowHi, @Nullable IntHashSet columns, boolean isPredicateOnly) {
        final PageFrameMemory memory = frameMemory;
        final FrameStorages.FrameStorage storage = isStoragesOpen ? storages.storage() : null;
        final BufferOwner owner = isMorsel ? storage : null;
        final boolean hasNativeAuxOnly = !isDecoded && isPredicateOnly && lateFilter != null && lateFilter.auxOnlyColumns != null;
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (columns != null && !columns.contains(i)) {
                view.ofUnread();
                continue;
            } else if (hasNativeAuxOnly && lateFilter.isAuxOnly(i)) {
                publishNativeAuxOnly(i, view, memory);
            } else {
                publish(i, decodedRowHi, view, memory, storage, owner);
            }
            view.mapIdentity(first, step);
        }
        final ColumnView ids = setRowIds(batch, memory.getRowIdOffset());
        if (ids != null) {
            ids.mapIdentity(first, step);
        }
        batch.setRowCount(rowCount);
    }

    private void publishNativeAuxOnly(int columnIndex, ColumnView view, PageFrameMemory memory) {
        final long auxAddress = memory.getAuxPageAddress(columnIndex);
        if (auxAddress == 0) {
            view.ofAbsent();
            return;
        }
        view.of(ColumnView.LAYOUT_VARCHAR, 0, 0, auxAddress, memory.getAuxPageSize(columnIndex), null);
        view.isNativePage = true;
        view.markAuxOnly();
        if (snapshotPages != null) {
            view.setDataOwner(snapshotPages);
        } else {
            view.markLasting();
        }
    }

    /**
     * Publishes {@code rowCount} rows with no columns and no row ids (used when a dictionary
     * filter fully decided a zero-column query such as {@code SELECT COUNT(*) WHERE ...}).
     */
    void publishAbsent(int rowCount) {
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            batch.getColumn(i).ofUnread();
        }
        batch.clearRowIds();
        batch.setRowCount(rowCount);
    }

    /**
     * Publishes the ids of {@code rowCount} frame rows of a deferred read, which the storage lists at
     * {@code rowsAddress}, and no column: its fetch reads the rows in key order.
     */
    void publishRowIds(long rowsAddress, int rowCount) {
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            batch.getColumn(i).ofUnread();
        }
        mapRowIds(rowsAddress, morselFrame.getRowIdOffset());
        batch.setRowCount(rowCount);
    }

    /**
     * Publishes {@code rowCount} rows of the frame memory, decoded rows up to {@code decodedRowHi}, the frame rows the
     * storage lists at {@code rowsAddress}.
     */
    void publishRows(long rowsAddress, int rowCount, int decodedRowHi) {
        final PageFrameMemory memory = frameMemory;
        final IntHashSet earlyColumns = isDecoded ? scan.earlyColumns() : null;
        assert isStoragesOpen;
        final FrameStorages.FrameStorage storage = storages.storage();
        final BufferOwner owner = storageOwner();
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (earlyColumns != null && !earlyColumns.contains(i)) {
                view.ofUnread();
                continue;
            }
            publish(i, decodedRowHi, view, memory, storage, owner);
            view.mapIndexed(rowsAddress, owner);
        }
        mapRowIds(rowsAddress, memory.getRowIdOffset());
        batch.setRowCount(rowCount);
    }

    /**
     * Delivers the rows that {@link KeySelections#keyRows} began: the selection of the source from now on.
     */
    void readKeyRows() {
        ensureStoragesOpen();
        selection = !isDecoded || isDeferredRows() ? keySelections.streamed : keySelections.listed;
        selection.open();
    }

    /**
     * Reads the latest candidates of the claimed rows of {@code keys}, the keys of the latest read {@code latest},
     * through {@code reader}, which reads backward, now.
     */
    void readLatest(IndexReader reader, DirectIntList keys, long indexRowLo, IndexScan latest) {
        ensureStoragesOpen();
        selection = keySelections().latest.readNow(reader, keys, indexRowLo, latest);
    }

    void readLatest(IndexReader reader, int[] heapKeys, int keyCount, long indexRowLo, IndexScan latest) {
        ensureStoragesOpen();
        selection = keySelections().latest.readNow(reader, heapKeys, keyCount, indexRowLo, latest);
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through {@code reader} now.
     */
    void readRows(IndexReader reader, DirectIntList keys, int keyLo, int keyHi, long indexRowLo) {
        selection = keySelections().indexKeys.readNow(reader, keys, keyLo, keyHi, indexRowLo);
    }

    /**
     * Forgets the frames read so far, and what the storage the source writes decoded of them.
     */
    void resetFrames() {
        clearCoalesced();
        if (isStoragesOpen) {
            storages.keepMemory();
        }
        range.keepNativeSparseMemory();
        frameMemory = null;
        morselFrame.forget();
        range.reset();
        range.resetPrefilterExecution();
        selection = range;
        if (isStoragesOpen) {
            storages.ensureWritable();
            storages.storage().forgetDecodes();
        }
    }

    /**
     * Gives the rows of {@code view}, rows of the claimed frame, the ids the scan gives its rows, see
     * {@link TableScan#rowIds()}, and returns the column of the ids, for the caller to map onto the frame rows, or null
     * for rows without ids. {@code tableRowIdOffset}: the table row id of the frame's first row.
     */
    @Nullable ColumnView setRowIds(BatchView view, long tableRowIdOffset) {
        switch (scan.rowIds()) {
            case TABLE -> {
                return view.setRowIds(tableRowIdOffset, scan.getUpdateTxn());
            }
            case FRAME -> {
                return view.setRowIds(Rows.toRowID(claimedSerial, 0), -1);
            }
            case ORDINAL -> {
                // a claim from the end of a frame tells no ordinal
                if (frameScanOffset >= 0) {
                    return view.setRowIds(frameScanOffset, -1);
                }
            }
        }
        view.clearRowIds();
        return null;
    }

    /**
     * The owner of the storage of the morsel the source reads, or null for the frames an operator views by index: the
     * operator reuses their storage for the next frame it views, so a reader that keeps such a batch copies it.
     */
    @Nullable BufferOwner storageOwner() {
        return isMorsel && isStoragesOpen ? storages.storage() : null;
    }

    /**
     * Tests the rows of frame {@code index} of the frames of the address cache on the dictionaries of its columns, for the
     * conjuncts that {@link #openDictionaries} named, and returns whether that dropped a row or proved a conjunct. It
     * leaves a frame that {@link #viewFrame} need not decode: a native one, and one that the pool still has.
     */
    public boolean testFrame(int index) {
        if (dictionaries == null) {
            return false;
        }
        dictionaries.forget();
        if (addressCache.getFrameFormat(index) != PartitionFormat.PARQUET || addressCache.getPartitionFrameState(index) != 0
                || viewPool().getFrameRetainedBytes(index) >= 0) {
            return false;
        }
        morselFrame.of(addressCache, index);
        try {
            if (!morselFrame.isDecodeProgressSupported()) {
                return false;
            }
            windows.claim();
            windows.beginProgress(false);
            return windows.testDictionaries(dictionaries, 0, (int) morselFrame.getFrameSize());
        } finally {
            windows.forgetPages();
            morselFrame.forget();
        }
    }

    public BatchView viewFrame(int index, int lo, int hi) {
        assert !scan.isBackward() && !scan.isIndexed() && addressCache != null;
        isMorsel = false;
        isDecoded = addressCache.getFrameFormat(index) == PartitionFormat.PARQUET;
        if (isDecoded) {
            ensureStoragesOpen();
        }
        frameMemory = viewPool().navigateTo(index, lo, hi);
        publishRange(lo, 1, hi - lo, hi, decodedColumns());
        return batch;
    }

    /**
     * Decodes a non-windowed range of the claimed Parquet frame into the active storage, pinning {@link #backingPages()}
     * whenever the decode borrows zero-copy pointers from the mapped file.
     */
    PageFrameMemory decodeNonWindowed(@Nullable IntHashSet columns, int lo, int hi) {
        assert isStoragesOpen;
        final FrameStorages.FrameStorage storage = storages.storage();
        final ParquetMorselDecoder decoder = storage.decoder();
        final long genBefore = decoder.getGeneration();
        final BufferOwner pages = backingPages();
        final boolean allowBorrowed = chunks == null && pages != null;
        final PageFrameMemory memory = decoder.decode(
                morselFrame,
                columns,
                lo,
                hi,
                null,
                allowBorrowed,
                scan.prefetchLookaheadRgs(),
                scan.prefetchLookaheadBudgetBytes()
        );
        if (decoder.getGeneration() != genBefore) {
            storage.retainPages(pages != null && decoder.isMmapReferenced() ? pages : null);
        }
        return memory;
    }

    /**
     * Updates the backing-page pin on the active storage after an in-place {@code populateRemainingColumns} decode.
     */
    void retainDecodedPages() {
        assert isStoragesOpen;
        final FrameStorages.FrameStorage storage = storages.storage();
        final ParquetMorselDecoder decoder = storage.decoder();
        final BufferOwner pages = backingPages();
        if (chunks == null && pages != null && decoder.isMmapReferenced()) {
            storage.retainPages(pages);
        }
    }

    /**
     * The memory of the whole claimed frame: the pages of a native frame, or the Parquet frame decoded into the storage
     * the source writes.
     */
    PageFrameMemory wholeFrameMemory() {
        return isDecoded ? decodeNonWindowed(null, 0, Integer.MAX_VALUE) : morselFrame;
    }

    /**
     * Makes the claimed frame the morsel the source reads.
     */
    private boolean advanceCoalesced() {
        return coalMode == COAL_DEFERRED_PARTITIONS && advanceDeferredPartitionSlice();
    }

    private boolean advanceDeferredPartitionSlice() {
        if (coalSubLo == coalSubHi) {
            if (coalIndex >= coalCount) {
                return false;
            }
            final int idx = coalIndex++;
            coalPartIndexCur = coalPartIndexes.getQuick(idx);
            coalSubLo = coalPartLos.getQuick(idx);
            coalSubHi = coalPartHis.getQuick(idx);
            coalPartSerialCur = coalSerials.getQuick(idx);
            coalPartScanOffset = coalScanOffsets.getQuick(idx);
            if (coalPath == null) {
                coalPath = new Path();
                coalPathReader = null;
            }
            if (coalPathReader != coalReader) {
                coalPathRootLen = coalReader.initWorkerPath(coalPath);
                coalPathReader = coalReader;
            }
            coalReader.openPartitionNativeParallel(coalPartIndexCur, coalPath, coalPathRootLen);
        }
        final int base = coalReader.getColumnBase(coalPartIndexCur);
        final int colCount = coalColumnIndexes.size();
        long sliceLo = coalSubLo;
        long sliceHi = coalSubHi;
        if (isCoalBackward) {
            for (int i = 0; i < colCount; i++) {
                final long top = coalReader.getColumnTop(base, coalColumnIndexes.getQuick(i));
                if (top > sliceLo && top < sliceHi) {
                    sliceLo = top;
                }
            }
            coalSubHi = sliceLo;
        } else {
            for (int i = 0; i < colCount; i++) {
                final long top = coalReader.getColumnTop(base, coalColumnIndexes.getQuick(i));
                if (top > sliceLo && top < sliceHi) {
                    sliceHi = top;
                }
            }
            coalSubLo = sliceHi;
        }
        morselFrame.ofNativePartitionSlice(
                coalReader,
                coalColumnIndexes,
                coalColumnSizeShifts,
                coalPartIndexCur,
                sliceLo,
                sliceHi,
                coalPartSerialCur
        );
        claimedSerial = coalPartSerialCur;
        claimedRowLo = 0;
        claimedRowHi = (int) (sliceHi - sliceLo);
        frameScanOffset = coalPartScanOffset >= 0 ? coalPartScanOffset + sliceLo : -1;
        range.claim();
        selection.open();
        return true;
    }

    private void clearCoalesced() {
        if (coalMode != COAL_NONE) {
            coalMode = COAL_NONE;
            deferredIndexPos = 0;
            coalCount = 0;
            coalIndex = 0;
            coalTotalRows = 0;
            coalSubLo = 0;
            coalSubHi = 0;
            coalReader = null;
            coalColumnIndexes = null;
            coalColumnSizeShifts = null;
            coalPartIndexes.clear();
            coalPartLos.clear();
            coalPartHis.clear();
            coalSerials.clear();
            coalScanOffsets.clear();
        }
    }

    private void claimed(int serial, boolean isDecoded, int rowLo, int rowHi, long frameScanOffset) {
        reportStoredFrame();
        if (isDecoded) {
            ensureStoragesOpen();
            storages.ensureWritable();
        } else if (isStoragesOpen) {
            storages.ensureWritable();
        }
        isMorsel = true;
        this.isDecoded = isDecoded;
        this.frameScanOffset = frameScanOffset;
        claimedSerial = serial;
        claimedRowLo = rowLo;
        claimedRowHi = rowHi;
        selection = range;
        range.claim();
        windows.claim();
    }

    void ensureStoragesOpen() {
        if (!isStoragesOpen) {
            isStoragesOpen = true;
            storages.open(tracker, hasStorageValues, scan.isExternal(), scan.dictColumns(), scan.auxOnlyColumns(), addressCache == null ? metrics : null);
            if (pendingWarmByteLimit >= 0) {
                storages.setWarmByteLimit(pendingWarmByteLimit);
            }
        }
    }

    private void reportStoredFrame() {
        if (!hasReportedStoredFrame && metrics != null && addressCache == null && morselFrame.isClaimed()) {
            hasReportedStoredFrame = true;
            metrics.addMetric(PlanAnalysis.Metric.STORED_FRAMES, 1);
            if (chunks != null) {
                metrics.addMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES, morselFrame.getAddressBytes());
            }
        }
    }

    /**
     * Gives the rows of the batch the ids its consumers read, see {@link #setRowIds}, the frame rows the storage lists
     * at {@code rowsAddress}.
     */
    private void mapRowIds(long rowsAddress, long tableRowIdOffset) {
        final ColumnView ids = setRowIds(batch, tableRowIdOffset);
        if (ids != null) {
            ids.mapIndexed(rowsAddress, storageOwner());
        }
    }

    /**
     * Publishes the copies of the values of column {@code columnIndex} that {@code storage}, of a packed window, holds.
     */
    private void publishCopy(int columnIndex, ColumnView view, FrameStorages.FrameStorage storage) {
        final int type = metadata.getColumnType(columnIndex);
        storage.values.getBuffer(columnIndex, type).publish(view, symbolTables.getQuick(columnIndex));
        view.setDataOwner(storage);
        // the reader the snapshot holds keeps the table's dictionaries
        view.setSymbolOwner(ColumnType.isSymbol(type) ? snapshotPages : null);
    }

    /**
     * The pool through which the source views the frames of the address cache, built with the first view.
     */
    public PageFrameMemoryPool viewPool() {
        if (viewPool == null) {
            viewPool = new PageFrameMemoryPool(configuration);
            viewPool.releaseUnreadFrames();
            if (metrics != null && addressCache == null) {
                metrics.addMetric(PlanAnalysis.Metric.FRAME_POOLS, 1);
            }
        }
        if (!isViewPoolOpen) {
            viewPool.setMemoryTracker(tracker);
            viewPool.of(addressCache);
            isViewPoolOpen = true;
        }
        return viewPool;
    }
}
