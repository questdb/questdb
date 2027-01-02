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

import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The decode windows of the Parquet morsels of one driver's {@link MorselSource}. A morsel whose rows its batches read
 * straight from the decoded columns decodes in windows of rows whose storage the window's batches own, so the storage
 * a consumer holds stays bounded however wide the frame: ascending windows for a forward read, descending ones for a
 * backward read, each resuming the decode of the frame's row group where the previous one stopped, through the
 * progress of the morsel, so each page decompresses once. The rows an index read selects decode packed, in windows of
 * the selection; a window whose rows are sparse among the frame rows they span, see {@link LateFilterRows#isSparseWindow},
 * copies its VARCHAR values out of their pages, a denser one keeps the pages they point into. The payload of the
 * rows a filter window keeps decodes packed too, in parts. The progress of the morsel serves whatever reads its
 * columns, the test of the rows on the dictionaries too. Each window takes the rows that the bytes a row of the window
 * before it took allow, and its driver reserves the pages it holds while it decodes, which the windows measure, before
 * the decode.
 */
final class DecodeWindows {
    // the bytes of decoded storage a window may take, 0 when the source decodes each frame whole
    private final WindowBudget budget = new WindowBudget(1L);
    // the query columns of the scan and their types, which the column resolver maps, borrowed from the source
    private final ColumnMapping columnMapping;
    private final IntList columnTypes;
    // the frame rows of a packed decode, ascending
    private final DirectLongList packedRows = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final MorselSource source;
    // resolves the columns of a frame for the measures of the pages of windows, for the test of the rows on the
    // dictionaries and for explicit reads, apart from the decoders of the storages, whose remaining columns of the rows a
    // filter keeps extend the mapping of their last decode; null until one of them needs it
    private @Nullable ParquetColumnResolver columnResolver;
    private volatile long decodedWindows;
    // the decoded window of the morsel, [lo, hi) of its frame rows or of its selection; hi is -1 for a morsel the source
    // decodes whole
    private int hi = -1;
    // whether the explicit reads of the source have read the payload of the rows the filter window kept
    private boolean isPayloadRead;
    // whether the progress began the windows of the claimed morsel, in the direction isProgressDescending tells
    private boolean isProgressBegun;
    private boolean isProgressDescending;
    // whether the filter window is sparse, see LateFilterRows#isSparseWindow
    private boolean isSparsePayload;
    private int lo;
    // the windows decoded when the source last measured the bytes of a row of a window
    private long measuredWindows;
    private @Nullable PlanAnalysis metrics;
    // the payload of a part of the rows a filter window keeps, packed, and its storage, which the batches of the part
    // read: the rows [payloadLo, payloadHi) of the window in the order it emits them
    private int payloadHi;
    private int payloadLo;
    private @Nullable PageFrameMemory payloadMemory;
    // the decoded bytes the payload of a row a filter keeps takes, which the last part measured; 0 before a part
    private long payloadRowBytes;
    private @Nullable FrameStorages.FrameStorage payloadStorage;
    private @Nullable ParquetDecodeProgress progress;
    private long progressFileAddr;
    private long progressFileId;
    private long progressFileSize;
    private long progressMetaAddr;
    private int progressRowGroup = -1;
    // the decompressed page count last reported to metrics (excluding dictionary tests and prior executions)
    private long reportedDecompressedPages;
    // the decoded bytes a row of a window takes, which the last decoded window measured
    private long rowBytes;
    // the rows of the next window, which admission may lower
    private int rows;

    DecodeWindows(MorselSource source, ColumnMapping columnMapping, IntList columnTypes) {
        this.source = source;
        this.columnMapping = columnMapping;
        this.columnTypes = columnTypes;
    }

    void addCopiedBytes(long bytes) {
        if (bytes != 0 && metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES, bytes);
        }
    }

    /**
     * Begins the windows at {@code row}: the first read of the morsel decodes the first window.
     */
    void begin(int row) {
        lo = hi = row;
    }

    /**
     * Begins the payload of the rows a filter window kept, {@code keptRows} of the {@code spannedRows} frame rows it
     * spans, which its parts decode packed.
     */
    void beginPayload(long keptRows, long spannedRows) {
        isPayloadRead = false;
        isSparsePayload = LateFilterRows.isSparseWindow(keptRows, spannedRows);
        payloadLo = payloadHi = 0;
    }

    /**
     * Begins a full-range payload decode alongside an already-decoded key column window.
     */
    void beginFullPayload() {
        isPayloadRead = false;
        isSparsePayload = false;
        payloadLo = payloadHi = 0;
    }

    /**
     * Begins the windows of the claimed morsel through the progress, descending when {@code isDescending}, unless they
     * began in that direction, as the measure of the pages of the morsel's first window begins them.
     */
    void beginProgress(boolean isDescending) {
        if (progress == null) {
            progress = new ParquetDecodeProgress();
        }
        final MorselFrame frame = source.morselFrame;
        final ParquetDecoder decoder = frame.getParquetDecoder();
        final long fileAddr = decoder != null ? decoder.getFileAddr() : 0;
        final long fileSize = decoder != null ? decoder.getFileSize() : 0;
        final long metaAddr = decoder instanceof ParquetPartitionDecoder pd
                ? pd.getParquetMetaAddr()
                : (decoder != null ? decoder.getExtentsAddr() : 0);
        final long fileId = decoder != null ? decoder.getPageFrameFileId() : 0;
        final int rg = frame.getParquetRowGroup();
        final boolean isSameRg = progressRowGroup >= 0
                && progressRowGroup == rg
                && progressFileAddr == fileAddr
                && progressFileSize == fileSize
                && progressMetaAddr == metaAddr
                && progressFileId == fileId
                && isProgressDescending == isDescending;
        if (!isProgressBegun && isSameRg) {
            isProgressBegun = true;
            return;
        }
        if (!isProgressBegun || isProgressDescending != isDescending || !isSameRg) {
            progress.begin(isDescending);
            isProgressBegun = true;
            isProgressDescending = isDescending;
            progressRowGroup = rg;
            progressFileAddr = fileAddr;
            progressFileSize = fileSize;
            progressMetaAddr = metaAddr;
            progressFileId = fileId;
        }
    }

    /**
     * Forgets the windows of the morsel before the source claims the next one.
     */
    void claim() {
        hi = -1;
        isProgressBegun = false;
    }

    void close() {
        progress = Misc.free(progress);
        columnResolver = Misc.free(columnResolver);
    }

    /**
     * Counts the next window as one that decodes the columns of a filter first.
     */
    void countLate() {
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.LATE_WINDOWS, 1);
        }
    }

    /**
     * Decodes rows {@code [lo, hi)} of the claimed frame into storage no batch reads, the {@code columns} alone unless
     * null, through the progress of the morsel: the batches of the window before it keep its storage.
     */
    PageFrameMemory decode(@Nullable IntHashSet columns, int lo, int hi) {
        return decode(columns, lo, hi, false);
    }

    PageFrameMemory decode(@Nullable IntHashSet columns, int lo, int hi, boolean isPayloadDecode) {
        final FrameStorages.FrameStorage storage = source.storages.takeWindow();
        final ParquetMorselDecoder decoder = storage.decoder();
        final long genBefore = decoder.getGeneration();
        final boolean allowBorrowed = source.chunks != null || source.backingPages() != null;
        final int lookaheadRgs = source.scan.prefetchLookaheadRgs();
        final long budgetBytes = source.scan.prefetchLookaheadBudgetBytes();
        beginDecode();
        PageFrameMemory memory;
        try {
            memory = decoder.decode(source.morselFrame, columns, lo, hi, progress, allowBorrowed, lookaheadRgs, budgetBytes, isPayloadDecode);
        } catch (CairoException e) {
            forgetPagesOver(e);
            beginDecode();
            memory = decoder.decode(source.morselFrame, columns, lo, hi, progress, allowBorrowed, lookaheadRgs, budgetBytes, isPayloadDecode);
        }
        if (decoder.getGeneration() != genBefore) {
            retainPages(storage);
        }
        reportDecompressedPages();
        decoded(lo, hi);
        return memory;
    }

    /**
     * Decodes the {@code columns} of rows {@code [lo, hi)} of the claimed frame into {@code storage} through the
     * progress of the morsel.
     */
    PageFrameMemory decodeColumns(FrameStorages.FrameStorage storage, IntHashSet columns, int lo, int hi) {
        final ParquetMorselDecoder decoder = storage.decoder();
        final long genBefore = decoder.getGeneration();
        final boolean allowBorrowed = source.chunks != null || source.backingPages() != null;
        beginDecode();
        final PageFrameMemory memory = decoder.decode(
                source.morselFrame,
                columns,
                lo,
                hi,
                progress,
                allowBorrowed,
                source.scan.prefetchLookaheadRgs(),
                source.scan.prefetchLookaheadBudgetBytes()
        );
        if (decoder.getGeneration() != genBefore) {
            retainPages(storage);
        }
        reportDecompressedPages();
        return memory;
    }

    /**
     * Decodes the frame rows of positions {@code [lo, hi)} of {@code selection} packed into storage no batch reads,
     * through the progress of the morsel, every column but the {@code copiedColumns} unless null: their values are copies
     * the caller makes. The storage keeps the frame rows of the window, in the order of the selection, for the row ids of
     * its batches.
     */
    PageFrameMemory decodePacked(DirectIntList selection, int lo, int hi, @Nullable IntHashSet copiedColumns) {
        return decodePacked(selection, lo, hi, copiedColumns, false, false, true);
    }

    /**
     * Decodes the {@code columns} alone, unless null, of the frame rows of positions {@code [lo, hi)} of
     * {@code selection}, as {@link #decodePacked(DirectIntList, int, int, IntHashSet)} decodes every column.
     * {@code isLastWindow} tells that the morsel has no window after this one.
     */
    PageFrameMemory decodePackedColumns(DirectIntList selection, int lo, int hi, @Nullable IntHashSet columns, boolean isLastWindow) {
        return decodePacked(selection, lo, hi, columns, true, isLastWindow, true);
    }

    PageFrameMemory decodePackedColumns(
            DirectIntList selection,
            int lo,
            int hi,
            @Nullable IntHashSet columns,
            boolean isLastWindow,
            boolean isPayloadDecode
    ) {
        return decodePacked(selection, lo, hi, columns, true, isLastWindow, isPayloadDecode);
    }

    /**
     * Decodes the frame rows that the storage the source writes lists, rows of the claimed frame, into the storage: those
     * rows alone, ascending, when they are fewer than half the rows of the frame, the whole frame otherwise.
     */
    PageFrameMemory decodeSelected() {
        final FrameStorages.FrameStorage storage = source.storages.storage();
        final DirectIntList rows = storage.rows;
        final int count = (int) rows.size();
        if (2L * count < source.morselFrame.getFrameSize()) {
            packAscending(rows, 0, count);
            final ParquetMorselDecoder decoder = storage.decoder();
            final long genBefore = decoder.getGeneration();
            final boolean allowBorrowed = source.chunks != null || source.backingPages() != null;
            beginDecode();
            final PageFrameMemory memory = decoder.decodeRows(source.morselFrame, packedRows, allowBorrowed);
            if (decoder.getGeneration() != genBefore) {
                retainPages(storage);
            }
            reportDecompressedPages();
            return memory;
        }
        return source.wholeFrameMemory();
    }

    /**
     * Decodes the payload of the next part of the rows the window keeps, those from {@code offset} on in the order
     * the window emits them, the last first when {@code isBackward}, packed into storage no batch reads: every column
     * but the {@code filterColumns} the window decoded. The part of a sparse window copies its VARCHAR values out of
     * their pages; that of a dense one keeps the pages they point into. A source of explicit reads waits for the pages of
     * the part before anything changes: the first part of an execution reads its own, as the consumer may stop there, and
     * the later ones those of all rows that the window keeps. {@code keptRows} are places in the storage of a window that
     * {@code isPacked}, and frame rows otherwise. {@code isLastWindow} tells that the morsel has no window after this one.
     */
    void decodePayload(DirectLongList keptRows, int offset, boolean isBackward, boolean isPacked, IntHashSet columns, boolean isInclude, boolean isLastWindow) {
        final int size = (int) keptRows.size();
        final int partRows = Math.min(size - offset, payloadPartRows());
        if (source.chunks != null && !isPayloadRead) {
            final boolean isWindowRead = payloadRowBytes > 0;
            final int count = isWindowRead ? size - offset : partRows;
            readRows(columns, isInclude, payloadRows(keptRows, offset, count, isBackward, isPacked), count);
            isPayloadRead = isWindowRead;
        }
        final long rows = payloadRows(keptRows, offset, partRows, isBackward, isPacked);
        CairoException.rethrowCleanupFailure(releasePayload(null));
        // the payload of a sparse window takes storage without the memory of a window, which its rows would keep
        final FrameStorages.FrameStorage packed = source.storages.takeSpare(!isSparsePayload);
        packed.isWindow = true;
        final boolean allowBorrowed = source.chunks != null || source.backingPages() != null;
        beginDecode();
        endProgress(isLastWindow && offset + partRows == size);
        try {
            try {
                payloadMemory = packed.decoder().decodePacked(source.morselFrame, columns, isInclude, rows, partRows, isSparsePayload, progress, allowBorrowed);
            } catch (CairoException e) {
                forgetPagesOver(e);
                beginDecode();
                payloadMemory = packed.decoder().decodePacked(source.morselFrame, columns, isInclude, rows, partRows, isSparsePayload, progress, allowBorrowed);
            }
            retainPages(packed);
        } catch (Throwable th) {
            payloadMemory = null;
            final Throwable cleanup = packed.release(null);
            if (cleanup != null) {
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
        payloadStorage = packed;
        reportDecompressedPages();
        if (isSparsePayload) {
            addCopiedBytes(copiedBytes(payloadMemory));
        }
        payloadLo = offset;
        payloadHi = offset + partRows;
        payloadRowBytes = Math.max(1, packed.getRowBytes() / partRows);
    }

    /**
     * Decodes the next budget-sized part of the full row range {@code [windowLo, windowHi)} of {@code columns} from
     * {@code offset} on (in scan order) into a separate payload storage alongside the active key window storage,
     * waiting for explicit-IO extents first when backed by {@link ChunkReads}.
     */
    void decodeFullPayload(int windowLo, int windowHi, int offset, boolean isBackward, IntHashSet columns, boolean isLastWindow) {
        final int windowRows = windowHi - windowLo;
        final int partRows = Math.min(windowRows - offset, payloadPartRows());
        final int partLo = isBackward ? windowHi - offset - partRows : windowLo + offset;
        final int partHi = partLo + partRows;
        if (source.chunks != null && !isPayloadRead) {
            final boolean isWindowRead = payloadRowBytes > 0;
            final int readLo = isWindowRead && isBackward ? windowLo : partLo;
            final int readHi = isWindowRead && !isBackward ? windowHi : partHi;
            read(columns, readLo, readHi);
            isPayloadRead = isWindowRead;
        }
        CairoException.rethrowCleanupFailure(releasePayload(null));
        final FrameStorages.FrameStorage full = source.storages.takeSpare(true);
        full.isWindow = true;
        final boolean allowBorrowed = source.chunks != null || source.backingPages() != null;
        beginDecode();
        endProgress(isLastWindow && offset + partRows == windowRows);
        try {
            try {
                // Only prefetch the active row group's payload on a dense-window fallback; never
                // pull 32 upcoming RGs of wide skipped payload columns ahead of Phase-1 filtering.
                payloadMemory = full.decoder().decode(source.morselFrame, columns, partLo, partHi, progress, allowBorrowed, 0, 0L);
            } catch (CairoException e) {
                forgetPagesOver(e);
                beginDecode();
                payloadMemory = full.decoder().decode(source.morselFrame, columns, partLo, partHi, progress, allowBorrowed, 0, 0L);
            }
            retainPages(full);
        } catch (Throwable th) {
            payloadMemory = null;
            final Throwable cleanup = full.release(null);
            if (cleanup != null) {
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
        payloadStorage = full;
        reportDecompressedPages();
        payloadLo = offset;
        payloadHi = offset + partRows;
        payloadRowBytes = Math.max(1, full.getRowBytes() / partRows);
    }

    /**
     * Ends the windows of the morsel, and returns whether they had begun.
     */
    boolean end() {
        final boolean isOpen = hi >= 0;
        hi = -1;
        return isOpen;
    }

    /**
     * Lets go of the decompressed pages the progress of the morsel keeps: the next window of the morsel decompresses
     * the pages it reads again.
     */
    void forgetPages() {
        progressRowGroup = -1;
        isProgressBegun = false;
        if (progress != null) {
            progress.forget();
        }
    }

    void forgetMorselPages() {
        progressRowGroup = -1;
        isProgressBegun = false;
        if (progress != null) {
            progress.forgetMorsel();
        }
    }

    @Nullable ParquetDecodeProgress getProgress() {
        return progress;
    }

    boolean hasProgress() {
        return progress != null;
    }

    void releaseSparePages() {
        if (progress != null) {
            progress.releaseSparePages();
        }
    }

    /**
     * Resolves the columns of the frames of the source for whatever the storages do not decode.
     */
    ParquetColumnResolver getColumnResolver() {
        if (columnResolver == null) {
            columnResolver = new ParquetColumnResolver(source.configuration);
            columnResolver.of(columnMapping, columnTypes, null, source.scan.isExternal());
        }
        columnResolver.setAuxOnlyColumns(source.storages.getAuxOnlyColumns());
        return columnResolver;
    }

    /**
     * The frame rows of the last packed decode, ascending.
     */
    DirectLongList getPackedRows() {
        return packedRows;
    }

    int getPayloadHi() {
        return payloadHi;
    }

    int getPayloadLo() {
        return payloadLo;
    }

    @Nullable PageFrameMemory getPayloadMemory() {
        return payloadMemory;
    }

    @Nullable FrameStorages.FrameStorage getPayloadStorage() {
        return payloadStorage;
    }

    /**
     * The end of the decoded window, where the windows of the morsel begin before the first decodes, or -1.
     */
    int hi() {
        return hi;
    }

    boolean isLimited() {
        return budget.isLimited();
    }

    /**
     * Whether the windows of the claimed morsel began, see {@link #begin}.
     */
    boolean isOpen() {
        return hi >= 0;
    }

    boolean isSparsePayload() {
        return isSparsePayload;
    }

    /**
     * Lowers the rows of the next window to {@code rows}, at least a batch, before it decodes. The window still takes
     * the rows after them when those would not fill a batch.
     */
    void limit(int rows) {
        final int batchRows = source.batchRows;
        this.rows = Math.max(batchRows, rows / batchRows * batchRows);
    }

    int lo() {
        return lo;
    }

    void open(MemoryTracker tracker, @Nullable PlanAnalysis metrics) {
        this.metrics = metrics;
        rowBytes = 0;
        payloadRowBytes = 0;
        decodedWindows = 0;
        measuredWindows = 0;
        progressRowGroup = -1;
        isProgressBegun = false;
        reportedDecompressedPages = decompressedPageCount();
        packedRows.setMemoryTracker(tracker);
    }

    /**
     * Returns the sum of compressed bytes of {@code columns} (or every projected column when null) in the claimed
     * Parquet row group without performing I/O, or {@code -1} when unavailable.
     */
    long compressedColumnBytes(@Nullable IntHashSet columns) {
        final MorselFrame frame = source.morselFrame;
        final ParquetDecoder decoder = frame.getParquetDecoder();
        if (decoder == null) {
            return -1L;
        }
        return getColumnResolver().compressedColumnBytes(decoder, columns, frame.getParquetRowGroup());
    }

    /**
     * The bytes of the decompressed pages that the window of frame rows {@code [lo, hi)} of the claimed frame holds
     * while it decodes the {@code columns}, or every column when null, which its driver reserves before the decode, see
     * {@link ParquetColumnResolver#windowPageBytes}.
     */
    long pageBytes(@Nullable IntHashSet columns, int lo, int hi) {
        final MorselFrame frame = source.morselFrame;
        return getColumnResolver().windowPageBytes(frame.getParquetDecoder(), columns, frame.getParquetRowGroup(), frame.toRowGroupRow(lo),
                frame.toRowGroupRow(hi), progress, source.tracker);
    }

    /**
     * Has the source, which reads the pages of its frames itself, wait until those that a decode of the {@code columns},
     * or of every column when null, of rows {@code [lo, hi)} of the claimed frame needs are read.
     */
    void read(@Nullable IntHashSet columns, int lo, int hi) {
        final MorselFrame frame = source.morselFrame;
        source.chunks.read(getColumnResolver(), columns, true, frame.toRowGroupRow(lo), frame.toRowGroupRow(hi), 0, 0, progress, true);
    }

    /**
     * Reads only the page headers / metadata extents needed to measure {@link #pageBytes} before a dictionary test
     * without counting the columns as decoded data ranges.
     */
    void readProbe(@Nullable IntHashSet columns, int lo, int hi) {
        final MorselFrame frame = source.morselFrame;
        source.chunks.read(getColumnResolver(), columns, true, frame.toRowGroupRow(lo), frame.toRowGroupRow(hi), 0, 0, progress, false);
    }

    /**
     * As {@link #read}, of the frame rows of positions {@code [lo, hi)} of {@code selection}.
     */
    void readPacked(DirectIntList selection, int lo, int hi, @Nullable IntHashSet columns) {
        packAscending(selection, lo, hi);
        readRows(columns, true, packedRows.getAddress(), hi - lo);
    }

    /**
     * Lets go of the decoders of the frames of the execution and of what the windows hold.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        hi = -1;
        budget.reset();
        forgetPages();
        // the resolver lets go of the decoders of the frames of the execution
        failure = Misc.freeBestEffort(failure, columnResolver);
        columnResolver = null;
        failure = releasePayload(failure);
        packedRows.close();
        return failure;
    }

    /**
     * Lets go of the storage of the payload part of the last filter window, which its batches keep.
     */
    @Nullable Throwable releasePayload(@Nullable Throwable failure) {
        payloadMemory = null;
        if (payloadStorage != null) {
            final FrameStorages.FrameStorage released = payloadStorage;
            payloadStorage = null;
            return released.release(failure);
        }
        return failure;
    }

    /**
     * The decoded bytes a row of the next window is expected to take.
     */
    long rowBytes() {
        return rowBytes > 0 ? rowBytes : estimateRowBytes(null);
    }

    /**
     * The rows of the window that starts {@code rest} rows before the end of the morsel: the rows the limit on its
     * storage allows, or the rest when the rows after those would not fill a batch, which a window of their own would
     * decode again from the pages of the window before them.
     */
    int rowsOf(int rest) {
        return rest - rows < source.batchRows ? rest : rows;
    }

    /**
     * Sets the decoded storage a window may take in this execution, 0 to decode each frame whole.
     */
    void setByteLimit(long bytes) {
        budget.setBase(bytes);
        rows = budget.isLimited() ? nextRows() : 0;
    }

    /**
     * Adjusts the effective window byte limit while the driver holds large decompressed pages under a memory limit;
     * never disables windowing once enabled.
     */
    void setEffectiveByteLimit(long bytes) {
        final long prev = budget.effective();
        if (budget.limit(bytes) >= 0L && budget.effective() != prev) {
            rows = nextRows();
        }
    }

    /**
     * The rows of the window after the one the source has read, {@code rest} rows before the end of the morsel, which
     * both its admission and its decode ask for. The first to ask measures the bytes a row of the window read takes,
     * once, and sizes the window from them: of a window that held the {@code columns} alone, unless null, those
     * of the other columns of a row too. Admission may lower the size before the decode asks.
     */
    int sizeNext(int rest, @Nullable IntHashSet columns) {
        if (hi > lo && measuredWindows != decodedWindows) {
            measuredWindows = decodedWindows;
            rowBytes = Math.max(1, source.storages.storage().getRowBytes() / (hi - lo));
            if (columns != null) {
                // a window takes the rows its budget holds were each kept; a collecting late filter also keeps 8 B/row
                // in LateFilterRows.rows
                final boolean isPayload = source.lateFilter != null && source.lateFilter.isCollecting;
                final boolean isPrefilter = !isPayload && (source.scan.getScanPrefilter() != null || source.scan.getTopKOrderBy() != 0);
                rowBytes += ((isPayload || isPrefilter) && payloadRowBytes > 0 ? payloadRowBytes : estimateRowBytes(columns))
                        + (isPayload ? Long.BYTES : 0);
            }
            rows = nextRows();
        }
        return rowsOf(rest);
    }

    /**
     * Tests rows {@code [lo, hi)} of the claimed frame on its dictionaries, see {@link DictionaryConjuncts#test}, through
     * the progress of the morsel, whose windows find the pages the test read.
     */
    boolean testDictionaries(DictionaryConjuncts conjuncts, int lo, int hi) {
        return testDictionaries(conjuncts, lo, hi, conjuncts.getConsumedColumns());
    }

    boolean testDictionaries(DictionaryConjuncts conjuncts, int lo, int hi, @Nullable IntHashSet effectiveConsumedColumns) {
        return testDictionaries(conjuncts, lo, hi, effectiveConsumedColumns, 0, -1, true);
    }

    boolean testDictionaries(DictionaryConjuncts conjuncts, int lo, int hi, @Nullable IntHashSet effectiveConsumedColumns,
                             long initialKeptAddr, int initialKeptCount, boolean isRecordingMetrics) {
        try {
            return conjuncts.test(getColumnResolver(), source.morselFrame, lo, hi, progress, source.chunks,
                    effectiveConsumedColumns, initialKeptAddr, initialKeptCount, isRecordingMetrics);
        } finally {
            reportedDecompressedPages = decompressedPageCount();
        }
    }

    /**
     * The frame row at {@code place} of the decoded window of a selection, whose storage lists its rows in the order of the
     * selection, the last first when {@code isBackward}, and holds their values in ascending order.
     */
    int windowRow(int place, boolean isBackward) {
        return source.storages.storage().rows.get(isBackward ? hi - lo - 1 - place : place);
    }

    private static void copyRows(long address, int count, DirectIntList target) {
        target.clear();
        if (target.getCapacity() < count) {
            target.setCapacity(count);
        }
        Vect.memcpy(target.getAddress(), address, (long) count * Integer.BYTES);
        target.setPos(count);
    }

    /**
     * Has {@link #retainPages} tell of the decode that follows.
     */
    private void beginDecode() {
        if (source.chunks != null) {
            source.chunks.beginDecode();
        }
    }

    /**
     * The bytes of VARCHAR values the packed rows copied out of their pages, which the batches of a dense window read
     * in the pages. Columns that read the same values count once, and those that came as codes of a dictionary do not.
     */
    private long copiedBytes(PageFrameMemory packed) {
        final RecordMetadata metadata = source.metadata;
        long bytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final long address = packed.getPageAddress(i);
            if (address == 0 || packed.getDictId(i) != 0 || !isVarcharSliceDecode(metadata, packed, i)) {
                continue;
            }
            boolean isCounted = false;
            for (int j = 0; j < i && !isCounted; j++) {
                isCounted = packed.getPageAddress(j) == address;
            }
            if (!isCounted) {
                bytes += packed.getPageSize(i);
            }
        }
        return bytes;
    }

    /**
     * Decodes the frame rows of positions {@code [lo, hi)} of {@code selection} packed: the {@code columns} alone when
     * {@code isInclude}, otherwise the others, or every column when null. {@code isLastWindow} tells that the morsel has no
     * window after this one.
     */
    private PageFrameMemory decodePacked(
            DirectIntList selection,
            int lo,
            int hi,
            @Nullable IntHashSet columns,
            boolean isInclude,
            boolean isLastWindow,
            boolean isPayloadDecode
    ) {
        final int count = hi - lo;
        final FrameStorages.FrameStorage storage = source.storages.takeWindow();
        copyRows(selection.getAddress() + (long) lo * Integer.BYTES, count, storage.rows);
        packAscending(storage.rows, 0, count);
        final boolean allowBorrowed = source.chunks != null || source.backingPages() != null;
        beginDecode();
        endProgress(isLastWindow);
        final boolean isSparse = LateFilterRows.isSparseWindow(count, packedRows.get(count - 1) - packedRows.get(0) + 1);
        PageFrameMemory memory;
        try {
            memory = storage.decoder().decodePacked(source.morselFrame, columns, isInclude, packedRows.getAddress(), count, isSparse, progress, allowBorrowed, isPayloadDecode);
        } catch (CairoException e) {
            forgetPagesOver(e);
            beginDecode();
            memory = storage.decoder().decodePacked(source.morselFrame, columns, isInclude, packedRows.getAddress(), count, isSparse, progress, allowBorrowed, isPayloadDecode);
        }
        retainPages(storage);
        reportDecompressedPages();
        if (isSparse) {
            addCopiedBytes(copiedBytes(memory));
        }
        decoded(lo, hi);
        return memory;
    }

    private long decompressedPageCount() {
        return progress != null ? progress.getDecompressedPageCount() : 0;
    }

    private void decoded(int lo, int hi) {
        this.lo = lo;
        this.hi = hi;
        decodedWindows++;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.DECODE_WINDOWS, 1);
        }
        // a limit its admission set applies to this window alone
        rows = nextRows();
    }

    private void reportDecompressedPages() {
        if (metrics != null && progress != null) {
            final long count = progress.getDecompressedPageCount();
            final long delta = count - reportedDecompressedPages;
            if (delta > 0) {
                reportedDecompressedPages = count;
                metrics.addMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES, delta);
            }
        }
    }

    /**
     * Tells the progress when the decode that follows is the last one of its columns in the row group: {@code isLast} tells
     * that it is the last one in the morsel, and no other morsel has the rows after it. The page of a packed window
     * has rows behind the last one that the filter keeps, for which it would stay otherwise.
     */
    private void endProgress(boolean isLast) {
        if (!isLast || progress == null) {
            return;
        }
        final MorselFrame frame = source.morselFrame;
        final boolean isEnd = isProgressDescending
                ? source.claimedRowLo == 0 && frame.getParquetRowGroupLo() == 0
                : source.claimedRowHi == frame.getFrameSize()
                  && frame.getParquetRowGroupHi() == frame.getParquetDecoder().getRowGroupRows(frame.getParquetRowGroup());
        if (isEnd) {
            progress.endWithNext();
        }
    }

    /**
     * The decoded bytes a row takes before a window has measured them: the widths of the columns the scan decodes but
     * {@code excluded}, the early columns alone when window functions read them first, and a guess for each
     * variable-width one.
     */
    private long estimateRowBytes(@Nullable IntHashSet excluded) {
        final RecordMetadata metadata = source.metadata;
        final IntHashSet earlyColumns = source.scan.earlyColumns();
        long bytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if ((earlyColumns == null || earlyColumns.contains(i)) && (excluded == null || !excluded.contains(i))) {
                final int size = ColumnType.sizeOf(metadata.getColumnType(i));
                bytes += size > 0 ? size : MorselReaderBase.VAR_VALUE_BYTES;
            }
        }
        return Math.max(1, bytes);
    }

    /**
     * Lets go of the pages the progress keeps for the windows after the one whose decode went over the memory limit of the
     * query with {@code e}, for the decode to run again, and has it keep none for the rest of the frame; throws any other
     * failure.
     */
    private void forgetPagesOver(CairoException e) {
        if (!e.isOutOfMemory() || progress == null) {
            throw e;
        }
        progressRowGroup = -1;
        isProgressBegun = false;
        progress.keepNoPages();
    }

    /**
     * Whether Parquet column {@code columnIndex} of {@code memory} decodes as VARCHAR slices: a VARCHAR column, or one
     * converted from VARCHAR values.
     */
    private static boolean isVarcharSliceDecode(RecordMetadata metadata, PageFrameMemory memory, int columnIndex) {
        final int sourceType = memory.getSourceColumnType(columnIndex);
        return sourceType == -1 ? ColumnType.tagOf(metadata.getColumnType(columnIndex)) == ColumnType.VARCHAR
                : sourceType < -1 && ((-sourceType) & 0xFF) == ColumnType.VARCHAR;
    }

    /**
     * The rows of a window that the limit on its storage allows, in whole batches. Until a decoded window has measured
     * the storage a row takes, which the widths of variable-width values decide, a window takes one batch, so the
     * first batch comes soon, unless a filter that may read its columns first takes the rows: a batch of rows brings
     * no batch of output sooner, and the window takes the rows that the estimate of a row allows.
     */
    private int nextRows() {
        final int batchRows = source.batchRows;
        if (rowBytes == 0 && source.lateFilter == null && source.scan.getScanPrefilter() == null) {
            return batchRows;
        }
        return budget.alignedRows(rowBytes > 0 ? rowBytes : estimateRowBytes(null), batchRows);
    }

    /**
     * Lists the frame rows of positions {@code [lo, hi)} of {@code rows}, which ascend or descend, in ascending order.
     */
    private void packAscending(DirectIntList rows, int lo, int hi) {
        packedRows.clear();
        packedRows.ensureCapacity(hi - lo);
        final boolean isDescending = rows.get(lo) > rows.get(hi - 1);
        for (int i = lo; i < hi; i++) {
            packedRows.add(rows.get(isDescending ? lo + hi - 1 - i : i));
        }
    }

    /**
     * The kept rows whose payload a part decodes: those the budget of a window holds beside the filter columns the
     * window decoded, in whole batches, and a batch until a part has measured the bytes the payload of a row takes.
     */
    private int payloadPartRows() {
        final int batchRows = source.batchRows;
        if (payloadRowBytes == 0) {
            return batchRows;
        }
        return WindowBudget.alignedRows(budget.effective() - source.storages.storage().getRowBytes(), payloadRowBytes, batchRows);
    }

    /**
     * The address of the frame rows, ascending, of {@code count} of the rows the filter window keeps, from {@code offset} on
     * in the order the window emits them, see {@link #decodePayload}. The rows of a window that {@code isPacked} get a list of
     * their own.
     */
    private long payloadRows(DirectLongList keptRows, int offset, int count, boolean isBackward, boolean isPacked) {
        final long first = isBackward ? keptRows.size() - offset - count : offset;
        if (!isPacked) {
            return keptRows.getAddress() + first * Long.BYTES;
        }
        packedRows.clear();
        packedRows.ensureCapacity(count);
        for (long i = first, n = first + count; i < n; i++) {
            packedRows.add(windowRow((int) keptRows.get(i), isBackward));
        }
        return packedRows.getAddress();
    }

    /**
     * As {@link #read}, of the {@code rowCount} frame rows at {@code rowsAddr}, which ascend: of the {@code columns}, or of
     * the others unless {@code isInclude}.
     */
    private void readRows(@Nullable IntHashSet columns, boolean isInclude, long rowsAddr, int rowCount) {
        final MorselFrame frame = source.morselFrame;
        source.chunks.read(getColumnResolver(), columns, isInclude, frame.getParquetRowGroupLo(), frame.getParquetRowGroupHi(), rowsAddr, rowCount, progress, true);
    }

    /**
     * Has {@code storage} keep the pages that the values it decoded point into, those that a read of the source left among
     * them, and no longer those of the decode before.
     */
    private void retainPages(FrameStorages.FrameStorage storage) {
        final BufferOwner pages = source.chunks != null
                ? source.chunks.takeReferenced()
                : (storage.decoder().isMmapReferenced() ? source.backingPages() : null);
        storage.retainPages(pages);
    }
}
