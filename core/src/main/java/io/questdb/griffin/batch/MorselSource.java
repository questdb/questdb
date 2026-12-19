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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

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
    final CairoConfiguration configuration;
    final CoveredSelection covered;
    final LatestSelection latest;
    final MergedRowsSelection merged;
    // the frame of the claimed morsel, the one frame whose addresses the source keeps while it reads morsels
    final MorselFrame morselFrame;
    final TableScan scan;
    final FrameStorages storages;
    final DecodeWindows windows;
    // the frames an operator views by index, which it shares with the source; null for a source that claims morsels
    private final @Nullable PageFrameAddressCache addressCache;
    // the query columns of the scan of the execution and their types, which the decoders of Parquet frames map
    private final ColumnMapping columnMapping = new ColumnMapping();
    private final IntList columnTypes = new IntList();
    private final IndexKeySelection indexKeys;
    private final ImplicitNullSelection implicitNulls;
    private final KeyCursorSelection keyCursor;
    private final KeyFilterSelection keyFilter;
    private final RangeSelection range;
    int claimedRowHi;
    int claimedRowLo;
    int claimedSerial;
    // the decoded window or frame of the morsel, or the mapped pages of a native frame, whose columns batches publish
    PageFrameMemory frameMemory;
    boolean isDecoded;
    RowSelection selection;
    MemoryTracker tracker;
    // the pools the source built in this execution to view the frames of the address cache
    private long builtPools;
    // the columns of decoded frames the storages of the source converted to their current type in this execution, which
    // only the thread that reads the source converts
    private volatile long convertedColumnCount;
    private long frameScanOffset = -1;
    // whether the source reads a morsel it claimed, whose batches may outlive it, or frames an operator views by index
    private boolean isMorsel;
    // whether the view pool views the address cache in this execution
    private boolean isViewPoolOpen;
    // the pool through which the source views the frames of the address cache, built with the first view and kept for
    // the views of later executions
    private @Nullable PageFrameMemoryPool viewPool;

    /**
     * Owns {@code predicate}, the candidate predicate of a latest read, or null.
     */
    MorselSource(CairoConfiguration configuration, TableScan scan, int batchRowCount, @Nullable BatchLatestPredicate predicate) {
        this(configuration, scan, batchRowCount, predicate, null);
    }

    /**
     * {@code shared}: the address cache of the frames an operator views by index, which the source reads, or null for a
     * source that claims morsels.
     */
    MorselSource(CairoConfiguration configuration, TableScan scan, int batchRowCount, @Nullable BatchLatestPredicate predicate, @Nullable PageFrameAddressCache shared) {
        super(scan.getMetadata(), batchRowCount);
        addressCache = shared;
        this.scan = scan;
        this.morselFrame = new MorselFrame(metadata);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            columnTypes.add(metadata.getColumnType(i));
        }
        this.batch = new BatchView(scan.getColumnCount());
        this.configuration = configuration;
        this.storages = new FrameStorages(configuration, columnMapping, columnTypes);
        this.windows = new DecodeWindows(this, columnMapping, columnTypes);
        this.range = new RangeSelection(this);
        this.keyFilter = new KeyFilterSelection(this);
        this.indexKeys = new IndexKeySelection(this);
        this.latest = new LatestSelection(this, predicate);
        this.covered = new CoveredSelection(this);
        this.implicitNulls = new ImplicitNullSelection(this);
        this.keyCursor = new KeyCursorSelection(this);
        this.merged = new MergedRowsSelection(this);
        this.selection = range;
    }

    @Override
    @TestOnly
    public void addDecodeEvidence(ExchangeEvidence sink) {
        windows.addDecodeEvidence(sink, storages.freshStorages(), storages.builtStorages());
        // the source holds the addresses of the frame it claimed last
        sink.addFrameStore(builtPools, storages.builtDecoders(), morselFrame.isClaimed() ? 1 : 0, morselFrame.getAllocatedBytes());
        sink.addConvertedColumns(convertedColumnCount);
    }

    @Override
    public boolean claimNext(int maxRows) {
        return scan.nextMorsel(this, maxRows);
    }

    @Override
    public int claimedRows() {
        return claimedRowHi - claimedRowLo;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = latest.closePredicate(failure);
        failure = Misc.freeBestEffort(failure, viewPool);
        viewPool = null;
        covered.close();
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
        frameMemory = null;
        final boolean isWindowed = windows.end();
        CairoException.rethrowCleanupFailure(latest.releaseCandidates(windows.releasePayload(null)));
        storages.finish(isWindowed);
    }

    /**
     * Lets go of the decompressed pages the progress of the morsel keeps: the next window of the morsel decompresses
     * the pages it reads again.
     */
    @Override
    public void forgetPages() {
        windows.forgetPages();
    }

    /**
     * The dictionaries of the scan, which the drivers of the scan share, see {@link ScanSymbols}.
     */
    @Override
    public SymbolTableSource getScanSymbols() {
        return scan.getPageFrameCursor();
    }

    @Override
    public boolean isHeld() {
        return selection.isHeld();
    }

    @Override
    public boolean isLastFilterInput() {
        return range.isLastFilterInput();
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
    public SymbolTable newSymbolTable(int columnIndex) {
        return scan.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        return selection.next();
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        tracker = executionContext.getMemoryTracker();
        builtPools = 0;
        convertedColumnCount = 0;
        windows.open(tracker);
        morselFrame.open(tracker);
        if (addressCache == null) {
            columnMapping.copyFrom(scan.getColumnMapping());
        }
        merged.setMemoryTracker(tracker);
        final TableReader reader = scan.getPageFrameCursor() instanceof TablePageFrameCursor table ? table.getTableReader() : null;
        openReader(reader != null ? reader.getSharedPartitions() : null);
        final int[] coveringMapping = scan.getCoveringMapping();
        if (coveringMapping != null) {
            covered.openRows(coveringMapping, symbolTables, tracker);
        }
        storages.open(tracker, coveringMapping != null || latest.candidateColumns() != null, scan.isExternal());
        resetFrames();
        latest.openPredicate(executionContext);
    }

    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        lateFilter = filter;
        filter.open(this, memoryTracker);
        range.resetFilterSamples();
    }

    @Override
    public void openMorsel() {
        selection.open();
    }

    /**
     * The bytes of the decompressed pages that the next window of the claimed morsel holds while it decodes, which its
     * driver reserves before the decode, see {@link io.questdb.cairo.sql.ParquetColumnResolver#windowPageBytes}: of the
     * rows the window takes before an admission shortens it, {@code rows}, the {@link #pendingWindowRows()} of a read
     * that decodes a window, or, for the first window of an index read, of every row of the morsel.
     */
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
        return selection.pendingWindowRows();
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
        failure = latest.release(failure);
        failure = latest.releasePredicate(failure);
        failure = covered.release(failure);
        frameMemory = null;
        failure = keyCursor.release(failure);
        failure = indexKeys.release(failure);
        failure = implicitNulls.release(failure);
        range.reset();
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
        failure = latest.releaseCandidates(failure);
        failure = storages.release(failure);
        failure = merged.release(failure);
        tracker = null;
        morselFrame.close();
        return failure;
    }

    /**
     * Frees the memory the source keeps for its next decodes once it has no more morsels to read: the warm storages and
     * the storage of the last morsel when no batch reads it.
     */
    @Override
    public void releaseSpareMemory() {
        storages.releaseSpareMemory();
    }

    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
        range.sampleFilterRows(input, selection, isFailed);
    }

    /**
     * Sets the rows of the batches the source serves next, at most the plan's batch row count; a source that serves
     * whole frames keeps serving them.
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
        windows.setByteLimit(bytes);
        storages.setWarmByteLimit(bytes);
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
        if (lateFilter != null) {
            frameMemory = null;
            storages.ensureWritable();
            storages.storage().forgetDecodes();
            range.resetFilterSamples();
        }
    }

    /**
     * The columns the candidate predicate of a latest read reads, or null.
     */
    @Nullable IntHashSet candidateColumns() {
        return latest.candidateColumns();
    }

    /**
     * Takes rows {@code [rowLo, rowHi)} of {@code frame}, which is valid only during this call, as a range of the frame
     * unless the index read that claims it chooses its rows. A read in key order claims the frame of a serial once for
     * each key.
     */
    void claim(PageFrame frame, int serial, boolean isDecoded, int rowLo, int rowHi, long frameScanOffset) {
        // the decoders of the storages and the measures of windows map the columns that open() copies from the scan
        assert addressCache == null : "a source that views the frames of an operator's address cache claims no morsel";
        storages.ensureWritable();
        isMorsel = true;
        morselFrame.of(frame, serial);
        this.isDecoded = isDecoded;
        this.frameScanOffset = frameScanOffset;
        claimedSerial = serial;
        claimedRowLo = rowLo;
        claimedRowHi = rowHi;
        selection = range;
        windows.claim();
    }

    /**
     * Whether the source publishes the row ids of the rows an index read selected in a decoded frame, which a fetch
     * reads in key order, rather than their values.
     */
    boolean isDeferredRows() {
        return scan.isIndexRowsDeferred() && isDecoded;
    }

    boolean isWholeFrame() {
        return claimedRowLo == 0 && claimedRowHi == morselFrame.getFrameSize();
    }

    boolean isWholeFrameRequired() {
        return batchRowCount == Integer.MAX_VALUE;
    }

    /**
     * Whether the source decodes the claimed morsel in windows, through a decoder that resumes the frame's row group: a
     * read of a Parquet frame whose selection reads in windows, see {@link RowSelection#isWindowable()}.
     */
    boolean isWindowedMorsel() {
        return isDecoded && windows.isLimited() && isMorsel && !isWholeFrameRequired() && selection.isWindowable()
                && morselFrame.isDecodeProgressSupported();
    }

    /**
     * Reads the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} from the published bitmap index snapshot
     * at {@code slot} of {@code snapshots} when the morsel opens.
     */
    void ofBitmap(LongList snapshots, int slot, IntList keys, int keyLo, int keyHi, long indexRowLo) {
        selection = indexKeys.ofBitmap(snapshots, slot, keys, keyLo, keyHi, indexRowLo);
    }

    void ofImplicitNulls(IntList keys, int lo, int hi, @Nullable IndexScan latest) {
        selection = latest != null ? this.latest.ofImplicitNulls(keys, lo, hi, latest) : implicitNulls.of(keys, lo, hi);
    }

    void ofKeyCursor(IndexReader reader, int key, long indexRowLo) {
        selection = keyCursor.of(reader, key, indexRowLo);
    }

    /**
     * Selects the claimed rows whose value of SYMBOL column {@code keyColumnIndex} has its index key in the bit set at
     * {@code keyBits}, when the morsel opens.
     */
    void ofKeyFilter(int keyColumnIndex, long keyBits, int keyBitCount) {
        selection = keyFilter.of(keyColumnIndex, keyBits, keyBitCount);
    }

    /**
     * Reads the latest candidates of the claimed rows of {@code keys}, the keys of the latest read {@code latest}, from
     * the published bitmap index snapshot at {@code slot} of {@code snapshots} when the morsel opens.
     */
    void ofLatestBitmap(LongList snapshots, int slot, IntList keys, long indexRowLo, IndexScan latest) {
        selection = this.latest.ofBitmap(snapshots, slot, keys, indexRowLo, latest);
    }

    void ofPosting(IndexReader reader, IntList keys, int keyLo, int keyHi, long indexRowLo, @Nullable int[] requiredIncludes, @Nullable IndexScan latest) {
        if (latest != null) {
            selection = this.latest.ofPosting(reader, keys, keyLo, keyHi, indexRowLo, requiredIncludes, latest);
        } else if (requiredIncludes != null) {
            selection = covered.of(reader, keys, keyLo, keyHi, indexRowLo, requiredIncludes);
        } else {
            selection = indexKeys.ofPosting(reader, keys, keyLo, keyHi, indexRowLo);
        }
    }

    /**
     * Publishes column {@code columnIndex} of {@code memory}, decoded rows up to {@code decodedRowHi}, which
     * {@code source} converts and {@code owner} keeps readable.
     */
    void publish(int columnIndex, int decodedRowHi, ColumnView view, PageFrameMemory memory, FrameStorages.FrameStorage source, @Nullable BufferOwner owner) {
        final int type = metadata.getColumnType(columnIndex);
        if (isDecoded) {
            final ConvertedColumns converted = source.convertedColumns;
            final long conversions = converted.getConversionCount();
            if (converted.publish(memory, decodedRowHi, columnIndex, type, view)) {
                convertedColumnCount += converted.getConversionCount() - conversions;
                view.setDataOwner(view.getLayout() == ColumnView.LAYOUT_ABSENT ? null : owner);
                return;
            }
        }
        final int layout = ColumnView.layoutOf(type, isDecoded);
        final long auxAddress = memory.getAuxPageAddress(columnIndex);
        final long dataAddress = memory.getPageAddress(columnIndex);
        final boolean isAbsent = switch (layout) {
            case ColumnView.LAYOUT_VARCHAR, ColumnView.LAYOUT_VARCHAR_SLICE, ColumnView.LAYOUT_ARRAY -> auxAddress == 0;
            default -> dataAddress == 0;
        };
        if (isAbsent) {
            view.ofAbsent();
        } else {
            view.of(
                    layout,
                    dataAddress,
                    memory.getPageSize(columnIndex),
                    auxAddress,
                    memory.getAuxPageSizes().get(memory.getColumnOffset() + columnIndex),
                    symbolTables.getQuick(columnIndex)
            );
            view.isNativePage = !isDecoded;
            view.setDataOwner(isDecoded ? owner : snapshotPages);
            // the reader the snapshot holds keeps the table's dictionaries
            view.setSymbolOwner(ColumnType.isSymbol(type) ? snapshotPages : null);
        }
    }

    /**
     * Publishes rows {@code [row, row + rowCount)} of the covered values of the morsel, whose frame rows the storage of
     * the morsel lists from position 0.
     */
    void publishCovered(CoveredIndexRows covered, int row, int rowCount) {
        assert isMorsel : "a covering index read publishes the rows of a claimed morsel";
        covered.publish(batch, row, rowCount, storageOwner());
        mapRowIds(storages.storage().rows.getAddress() + (long) row * Integer.BYTES, morselFrame.getRowIdOffset());
    }

    /**
     * Publishes {@code rowCount} rows of the packed window the frame memory holds, decoded rows up to
     * {@code decodedRowHi}, from packed row {@code first} on by {@code step}, whose frame rows the storage lists at
     * {@code rowsAddress} for their ids; the values of {@code copiedColumns}, unless null, are copies the storage holds.
     */
    void publishPacked(int first, int step, long rowsAddress, int rowCount, int decodedRowHi, @Nullable IntHashSet copiedColumns) {
        final PageFrameMemory memory = frameMemory;
        final IntHashSet earlyColumns = isDecoded ? scan.earlyColumns() : null;
        final boolean canUseJit = !memory.hasColumnTypeCasts() && !memory.hasColumnTops();
        final FrameStorages.FrameStorage storage = storages.storage();
        final BufferOwner owner = storageOwner();
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (earlyColumns != null && !earlyColumns.contains(i)) {
                view.ofAbsent();
            } else if (copiedColumns != null && copiedColumns.contains(i)) {
                publishCopy(i, view, storage);
            } else {
                publish(i, decodedRowHi, view, memory, storage, owner);
            }
            view.jitIneligible = !canUseJit || view.getLayout() == ColumnView.LAYOUT_ABSENT;
            view.mapIdentity(first, step);
        }
        mapRowIds(rowsAddress, memory.getRowIdOffset());
        batch.setRowCount(rowCount);
    }

    /**
     * Publishes {@code rowCount} rows of the frame memory, decoded rows up to {@code decodedRowHi}, from frame row
     * {@code first} on by {@code step}; when {@code isPredicateOnly}, the frame memory holds the columns of a filter
     * that reads them first alone.
     */
    void publishRange(int first, int step, int rowCount, int decodedRowHi, boolean isPredicateOnly) {
        final PageFrameMemory memory = frameMemory;
        final IntHashSet filterColumns = isPredicateOnly ? lateFilter.columns : null;
        final IntHashSet earlyColumns = isDecoded ? scan.earlyColumns() : null;
        final boolean canUseJit = !memory.hasColumnTypeCasts() && (isPredicateOnly || !memory.hasColumnTops());
        final FrameStorages.FrameStorage storage = storages.storage();
        final BufferOwner owner = storageOwner();
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (filterColumns != null && !filterColumns.contains(i) || earlyColumns != null && !earlyColumns.contains(i)) {
                view.ofAbsent();
            } else {
                publish(i, decodedRowHi, view, memory, storage, owner);
            }
            view.jitIneligible = !canUseJit || view.getLayout() == ColumnView.LAYOUT_ABSENT;
            view.mapIdentity(first, step);
        }
        final ColumnView ids = setRowIds(batch, memory.getRowIdOffset());
        if (ids != null) {
            ids.mapIdentity(first, step);
        }
        batch.setRowCount(rowCount);
    }

    /**
     * Publishes the ids of {@code rowCount} frame rows of a deferred read, which the storage lists at
     * {@code rowsAddress}, and no column: its fetch reads the rows in key order.
     */
    void publishRowIds(long rowsAddress, int rowCount) {
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            batch.getColumn(i).ofAbsent();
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
        final boolean canUseJit = !memory.hasColumnTypeCasts() && !memory.hasColumnTops();
        final FrameStorages.FrameStorage storage = storages.storage();
        final BufferOwner owner = storageOwner();
        for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
            final ColumnView view = batch.getColumn(i);
            if (earlyColumns != null && !earlyColumns.contains(i)) {
                view.ofAbsent();
            } else {
                publish(i, decodedRowHi, view, memory, storage, owner);
            }
            view.jitIneligible = !canUseJit || view.getLayout() == ColumnView.LAYOUT_ABSENT;
            view.mapIndexed(rowsAddress, owner);
        }
        mapRowIds(rowsAddress, memory.getRowIdOffset());
        batch.setRowCount(rowCount);
    }

    /**
     * Reads the latest candidates of the claimed rows of {@code keys}, the keys of the latest read {@code latest},
     * through {@code reader}, which reads backward, now.
     */
    void readLatest(IndexReader reader, IntList keys, long indexRowLo, IndexScan latest) {
        selection = this.latest.readNow(reader, keys, indexRowLo, latest);
    }

    /**
     * Lists the claimed rows of keys {@code [keyLo, keyHi)} of {@code keys} through {@code reader} now.
     */
    void readRows(IndexReader reader, IntList keys, int keyLo, int keyHi, long indexRowLo) {
        selection = merged.readRows(reader, keys, keyLo, keyHi, indexRowLo);
    }

    /**
     * Forgets the frames read so far, and what the storage the source writes decoded of them.
     */
    void resetFrames() {
        storages.keepMemory();
        CairoException.rethrowCleanupFailure(keyCursor.release(null));
        frameMemory = null;
        morselFrame.forget();
        range.reset();
        selection = range;
        storages.ensureWritable();
        storages.storage().forgetDecodes();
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
        return isMorsel ? storages.storage() : null;
    }

    /**
     * Streams the rows of {@code cursor}, which the source owns from now on: the selection of the source from now on.
     */
    void streamRows(RowCursor cursor) {
        selection = keyCursor.of(cursor);
    }

    BatchView viewFrame(int index, int lo, int hi) {
        assert !scan.isBackward() && !scan.isIndexed() && addressCache != null;
        isMorsel = false;
        isDecoded = addressCache.getFrameFormat(index) == PartitionFormat.PARQUET;
        frameMemory = viewPool().navigateTo(index, lo, hi);
        publishRange(lo, 1, hi - lo, hi, false);
        return batch;
    }

    /**
     * The memory of the whole claimed frame: the pages of a native frame, or the Parquet frame decoded into the storage
     * the source writes.
     */
    PageFrameMemory wholeFrameMemory() {
        return isDecoded ? storages.storage().decoder().decode(morselFrame, null, 0, Integer.MAX_VALUE, null) : morselFrame;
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
    private PageFrameMemoryPool viewPool() {
        if (viewPool == null) {
            viewPool = new PageFrameMemoryPool(configuration);
            viewPool.releaseUnreadFrames();
            builtPools++;
        }
        if (!isViewPoolOpen) {
            viewPool.setMemoryTracker(tracker);
            viewPool.of(addressCache);
            isViewPoolOpen = true;
        }
        return viewPool;
    }
}
