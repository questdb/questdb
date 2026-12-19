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
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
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
 * rows a filter window keeps decodes packed too, in parts, through a progress of its own. Each window takes the rows
 * that the bytes a row of the window before it took allow, and its driver reserves the pages it holds while it decodes,
 * which the windows measure, before the decode.
 */
final class DecodeWindows {
    // the query columns of the scan and their types, which the measures map, borrowed from the source
    private final ColumnMapping columnMapping;
    private final IntList columnTypes;
    // the frame rows of a packed decode, ascending
    private final DirectLongList packedRows = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final MorselSource source;
    // the bytes of decoded storage a window may take, 0 when the source decodes each frame whole
    private long byteLimit;
    private volatile long decodedWindows;
    // the pages the progresses had decompressed when the execution opened
    private long decompressedPagesAtOpen;
    // the decoded window of the morsel, [lo, hi) of its frame rows or of its selection; hi is -1 for a morsel the source
    // decodes whole
    private int hi = -1;
    // whether the progress began the windows of the claimed morsel, in the direction isProgressDescending tells
    private boolean isProgressBegun;
    private boolean isProgressDescending;
    // whether the filter window is sparse, see LateFilterRows#isSparseWindow
    private boolean isSparsePayload;
    private int lo;
    // resolves the columns of a frame for the measures of the pages of windows apart from the decoders of the storages,
    // whose remaining columns of the rows a filter keeps extend the mapping of their last decode; null until a measure
    private @Nullable ParquetColumnResolver measure;
    // the windows decoded when the source last measured the bytes of a row of a window
    private long measuredWindows;
    // the bytes packed rows copied: the filter values of the batches of sparse windows, the VARCHAR values of sparse
    // packed rows and the values of the candidate columns of the winners of a latest read
    private volatile long packedCopiedBytes;
    // the payload of a part of the rows a filter window keeps, packed, and its storage, which the batches of the part
    // read: the rows [payloadLo, payloadHi) of the window in the order it emits them
    private int payloadHi;
    private int payloadLo;
    private @Nullable PageFrameMemory payloadMemory;
    // the progress of the payload of the windows of a filter that reads its columns first, which the rows it keeps
    // decode apart from the window's filter columns; null until such a window
    private @Nullable ParquetDecodeProgress payloadProgress;
    // the decoded bytes the payload of a row a filter keeps takes, which the last part measured; 0 before a part
    private long payloadRowBytes;
    private @Nullable FrameStorages.FrameStorage payloadStorage;
    private @Nullable ParquetDecodeProgress progress;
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
        packedCopiedBytes += bytes;
    }

    void addDecodeEvidence(ExchangeEvidence sink, long freshStorages, long builtStorages) {
        sink.addDecode(decodedWindows, decompressedPageCount() - decompressedPagesAtOpen, packedCopiedBytes, freshStorages, builtStorages);
    }

    /**
     * Begins the windows at {@code row}: the first read of the morsel decodes the first window.
     */
    void begin(int row) {
        lo = hi = row;
    }

    /**
     * Begins the payload of the rows a filter window kept, {@code keptRows} of them, which its parts decode packed.
     */
    void beginPayload(long keptRows) {
        isSparsePayload = LateFilterRows.isSparseWindow(keptRows, hi - lo);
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
        if (!isProgressBegun || isProgressDescending != isDescending) {
            progress.begin(isDescending);
            if (payloadProgress != null) {
                payloadProgress.begin(isDescending);
            }
            isProgressBegun = true;
            isProgressDescending = isDescending;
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
        payloadProgress = Misc.free(payloadProgress);
        measure = Misc.free(measure);
    }

    /**
     * Decodes rows {@code [lo, hi)} of the claimed frame into storage no batch reads, the {@code columns} alone unless
     * null, through the progress of the morsel: the batches of the window before it keep its storage.
     */
    PageFrameMemory decode(@Nullable IntHashSet columns, int lo, int hi) {
        final FrameStorages.FrameStorage storage = source.storages.takeWindow();
        PageFrameMemory memory;
        try {
            memory = storage.decoder().decode(source.morselFrame, columns, lo, hi, progress);
        } catch (CairoException e) {
            if (!e.isOutOfMemory() || payloadProgress == null) {
                throw e;
            }
            // Under a tight query memory limit, release the payload column's cached pages before retrying.
            payloadProgress.forget();
            memory = storage.decoder().decode(source.morselFrame, columns, lo, hi, progress);
        }
        decoded(lo, hi);
        return memory;
    }

    /**
     * Decodes the {@code columns} of rows {@code [lo, hi)} of the claimed frame into {@code storage} through the
     * progress of the morsel.
     */
    PageFrameMemory decodeColumns(FrameStorages.FrameStorage storage, IntHashSet columns, int lo, int hi) {
        return storage.decoder().decode(source.morselFrame, columns, lo, hi, progress);
    }

    /**
     * Decodes the frame rows of positions {@code [lo, hi)} of {@code selection} packed into storage no batch reads,
     * through the progress of the morsel, the {@code copiedColumns} apart, unless null, through the progress of the
     * payload: their values are copies the caller makes. The storage keeps the frame rows of the window, in the order
     * of the selection, for the row ids of its batches.
     */
    PageFrameMemory decodePacked(DirectIntList selection, int lo, int hi, @Nullable IntHashSet copiedColumns) {
        final int count = hi - lo;
        final FrameStorages.FrameStorage storage = source.storages.takeWindow();
        copyRows(selection.getAddress() + (long) lo * Integer.BYTES, count, storage.rows);
        packAscending(storage.rows, count);
        final long span = packedRows.get(count - 1) - packedRows.get(0) + 1;
        final boolean isSparse = LateFilterRows.isSparseWindow(count, span);
        final ParquetDecodeProgress decodeProgress = copiedColumns != null ? payloadProgress() : progress;
        PageFrameMemory memory;
        try {
            memory = storage.decoder().decodePacked(source.morselFrame, copiedColumns, packedRows, isSparse, decodeProgress);
        } catch (CairoException e) {
            if (!e.isOutOfMemory() || copiedColumns == null || progress == null) {
                throw e;
            }
            progress.forget();
            memory = storage.decoder().decodePacked(source.morselFrame, copiedColumns, packedRows, isSparse, decodeProgress);
        }
        if (isSparse) {
            packedCopiedBytes += copiedBytes(memory);
        }
        decoded(lo, hi);
        return memory;
    }

    /**
     * Decodes the frame rows of {@code selection} of the claimed frame into the storage the source writes, which keeps
     * them in the order of the selection for the batches that read them: those rows alone, ascending, when they are
     * fewer than half the rows of the frame, the whole frame otherwise.
     */
    PageFrameMemory decodeSelected(DirectIntList selection) {
        final FrameStorages.FrameStorage storage = source.storages.storage();
        final int count = (int) selection.size();
        final DirectIntList rows = storage.rows;
        copyRows(selection.getAddress(), count, rows);
        if (2L * count < source.morselFrame.getFrameSize()) {
            packAscending(rows, count);
            return storage.decoder().decodeRows(source.morselFrame, packedRows);
        }
        return source.wholeFrameMemory();
    }

    /**
     * Decodes the payload of the next part of the rows the window keeps, those from {@code offset} on in the order
     * the window emits them, the last first when {@code isBackward}, packed into storage no batch reads: every column
     * but the {@code filterColumns} the window decoded. The part of a sparse window copies its VARCHAR values out of
     * their pages; that of a dense one keeps the pages they point into.
     */
    void decodePayload(DirectLongList keptRows, int offset, boolean isBackward, IntHashSet filterColumns) {
        final int size = (int) keptRows.size();
        final int partRows = Math.min(size - offset, payloadPartRows());
        final int first = isBackward ? size - offset - partRows : offset;
        packedRows.clear();
        packedRows.ensureCapacity(partRows);
        for (int i = first, n = first + partRows; i < n; i++) {
            packedRows.add(keptRows.get(i));
        }
        CairoException.rethrowCleanupFailure(releasePayload(null));
        // the payload of a sparse window takes storage without the memory of a window, which its rows would keep
        final FrameStorages.FrameStorage packed = source.storages.takeSpare(!isSparsePayload);
        packed.isWindow = true;
        try {
            try {
                payloadMemory = packed.decoder().decodePacked(source.morselFrame, filterColumns, packedRows, isSparsePayload, payloadProgress());
            } catch (CairoException e) {
                if (!e.isOutOfMemory() || progress == null) {
                    throw e;
                }
                // Under a tight query memory limit, release the filter column's cached pages before decoding the payload.
                progress.forget();
                payloadMemory = packed.decoder().decodePacked(source.morselFrame, filterColumns, packedRows, isSparsePayload, payloadProgress());
            }
        } catch (Throwable th) {
            payloadMemory = null;
            final Throwable cleanup = packed.release(null);
            if (cleanup != null) {
                Misc.foldCleanupFailure(th, cleanup);
            }
            throw th;
        }
        payloadStorage = packed;
        if (isSparsePayload) {
            packedCopiedBytes += copiedBytes(payloadMemory);
        }
        payloadLo = offset;
        payloadHi = offset + partRows;
        payloadRowBytes = Math.max(1, packed.getRowBytes() / partRows);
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
        if (progress != null) {
            progress.forget();
        }
        if (payloadProgress != null) {
            payloadProgress.forget();
        }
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
        return byteLimit > 0;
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

    void open(MemoryTracker tracker) {
        rowBytes = 0;
        payloadRowBytes = 0;
        decodedWindows = 0;
        measuredWindows = 0;
        packedCopiedBytes = 0;
        decompressedPagesAtOpen = decompressedPageCount();
        packedRows.setMemoryTracker(tracker);
    }

    /**
     * The bytes of the decompressed pages that the window of frame rows {@code [lo, hi)} of the claimed frame holds
     * while it decodes, which its driver reserves before the decode, see {@link ParquetColumnResolver#windowPageBytes}:
     * the {@code columns} alone unless null through the progress of the morsel, and when {@code isPayloadMeasured}
     * the others through the progress of the payload, which resumes the chunks the measure begins.
     */
    long pageBytes(@Nullable IntHashSet columns, int lo, int hi, boolean isPayloadMeasured) {
        if (measure == null) {
            measure = new ParquetColumnResolver(source.configuration);
            measure.of(columnMapping, columnTypes, null, source.scan.isExternal());
        }
        final MorselFrame frame = source.morselFrame;
        return measure.windowPageBytes(frame.getParquetDecoder(), columns, frame.getParquetRowGroup(), frame.toRowGroupRow(lo),
                frame.toRowGroupRow(hi), progress, isPayloadMeasured ? payloadProgress() : null, source.tracker);
    }

    /**
     * Lets go of the decoders of the frames of the execution and of what the windows hold.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        hi = -1;
        byteLimit = 0;
        forgetPages();
        // the resolver lets go of the decoders of the frames of the execution
        failure = Misc.freeBestEffort(failure, measure);
        measure = null;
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
        byteLimit = bytes;
        rows = bytes > 0 ? nextRows() : 0;
    }

    /**
     * The rows of the window after the one the source has read, {@code rest} rows before the end of the morsel, which
     * both its admission and its decode ask for. The first to ask measures the bytes a row of the window read takes,
     * once, and sizes the window from them: of a window that held the {@code filterColumns} alone, unless null, those
     * of the payload of a row too. Admission may lower the size before the decode asks.
     */
    int sizeNext(int rest, @Nullable IntHashSet filterColumns) {
        if (hi > lo && measuredWindows != decodedWindows) {
            measuredWindows = decodedWindows;
            rowBytes = Math.max(1, source.storages.storage().getRowBytes() / (hi - lo));
            if (filterColumns != null) {
                // a window takes the rows its budget holds were each kept
                rowBytes += payloadRowBytes > 0 ? payloadRowBytes : estimateRowBytes(filterColumns);
            }
            rows = nextRows();
        }
        return rowsOf(rest);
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
     * The bytes of VARCHAR values the packed rows copied out of their pages, which the batches of a dense window read
     * in the pages. Columns that read the same values count once.
     */
    private long copiedBytes(PageFrameMemory packed) {
        final RecordMetadata metadata = source.metadata;
        long bytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final long address = packed.getPageAddress(i);
            if (address == 0 || !isVarcharSliceDecode(metadata, packed, i)) {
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

    private long decompressedPageCount() {
        return (progress != null ? progress.getDecompressedPageCount() : 0)
                + (payloadProgress != null ? payloadProgress.getDecompressedPageCount() : 0);
    }

    private void decoded(int lo, int hi) {
        this.lo = lo;
        this.hi = hi;
        decodedWindows++;
        // a limit its admission set applies to this window alone
        rows = nextRows();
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
        if (rowBytes == 0 && source.lateFilter == null) {
            return batchRows;
        }
        final long rows = Math.min(Integer.MAX_VALUE, byteLimit / (rowBytes > 0 ? rowBytes : estimateRowBytes(null)));
        return (int) Math.max(batchRows, rows / batchRows * batchRows);
    }

    /**
     * Lists the first {@code count} frame rows of {@code rows}, which ascend or descend, in ascending order.
     */
    private void packAscending(DirectIntList rows, int count) {
        packedRows.clear();
        packedRows.ensureCapacity(count);
        final boolean isDescending = rows.get(0) > rows.get(count - 1);
        for (int i = 0; i < count; i++) {
            packedRows.add(rows.get(isDescending ? count - 1 - i : i));
        }
    }

    /**
     * The progress of the payload of the windows of the morsel, which begins in the direction of its windows.
     */
    private ParquetDecodeProgress payloadProgress() {
        if (payloadProgress == null) {
            payloadProgress = new ParquetDecodeProgress();
            payloadProgress.begin(isProgressDescending);
        }
        return payloadProgress;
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
        final long rows = Math.min(Integer.MAX_VALUE, Math.max(0, byteLimit - source.storages.storage().getRowBytes()) / payloadRowBytes);
        return (int) Math.max(batchRows, rows / batchRows * batchRows);
    }
}
