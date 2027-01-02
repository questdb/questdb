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
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.ParquetFrameBuffers;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Decodes the Parquet frame of a morsel into buffers of its own, for the storage of a {@link MorselSource} that owns
 * it: a window of the frame's rows, which a decode progress of the morsel resumes from the pages of the windows before
 * it, the whole frame or some of its columns, chosen rows packed or among NULLs, and the other columns of the rows a
 * filter keeps. It decodes through decoders of its own, which it opens on the file of each frame, and serves a request
 * that its last decode covers without decoding again. As a {@link PageFrameMemory} it publishes its last decode, with
 * frame-row addresses and a column offset of 0.
 */
final class ParquetMorselDecoder implements PageFrameMemory, QuietCloseable {
    private final ParquetFrameBuffers buffers;
    // per column, the decode that wrote the values its buffers hold
    private final LongList columnGenerations = new LongList();
    private final ParquetColumnResolver resolver;
    private final IntList sourceColumnTypes = new IntList();
    private boolean isBorrowedDataAllowed;
    // the claim of the frame whose decode a request may reuse, -1 when no request may reuse the decode
    private long claim = -1;
    // the columns of the decode a request may reuse, null for every column, and its rows of the row group
    private @Nullable IntHashSet decodedColumns;
    private int decodedRowHi;
    private int decodedRowLo;
    private @Nullable ParquetDecoder frameDecoder;
    private @Nullable MmapPrefetchCoordinator framePrefetchCoordinator;
    // the serial of the frame of the decode
    private int frameSerial;
    // counts the decodes, each of which writes the values of the columns it decodes
    private long generation;
    private boolean hasDecode;
    private boolean hasTypeCasts;
    private boolean isOpen;
    // the row group of the decode, which the remaining columns of the rows a filter keeps decode from
    private long rowCount;
    private int rowGroup;
    private int rowGroupHi;
    private int rowGroupLo;
    private long rowIdOffset;
    private @Nullable MemoryTracker tracker;

    /**
     * A decoder of the query columns of {@code columnMapping}, of types {@code columnTypes}, which it borrows, into
     * buffers {@code tracker} charges.
     */
    ParquetMorselDecoder(CairoConfiguration configuration, ColumnMapping columnMapping, IntList columnTypes, @Nullable MemoryTracker tracker, boolean isExternal) {
        this(configuration, columnMapping, columnTypes, tracker, isExternal, null);
    }

    ParquetMorselDecoder(CairoConfiguration configuration, ColumnMapping columnMapping, IntList columnTypes, @Nullable MemoryTracker tracker, boolean isExternal, @Nullable IntHashSet dictColumns) {
        this(configuration, columnMapping, columnTypes, tracker, isExternal, dictColumns, null);
    }

    ParquetMorselDecoder(
            CairoConfiguration configuration,
            ColumnMapping columnMapping,
            IntList columnTypes,
            @Nullable MemoryTracker tracker,
            boolean isExternal,
            @Nullable IntHashSet dictColumns,
            @Nullable IntHashSet auxOnlyColumns
    ) {
        resolver = new ParquetColumnResolver(configuration);
        resolver.of(columnMapping, columnTypes, null, isExternal);
        resolver.setAuxOnlyColumns(auxOnlyColumns);
        resolver.setDictColumns(dictColumns);
        buffers = new ParquetFrameBuffers(resolver);
        this.tracker = tracker;
    }

    @Override
    public void close() {
        forget();
        hasDecode = false;
        isOpen = false;
        Misc.free(buffers);
        Misc.free(resolver);
        tracker = null;
    }

    @Override
    public long getAuxPageAddress(int columnIndex) {
        return buffers.getAuxPageAddresses().get(columnIndex);
    }

    @Override
    public DirectLongList getAuxPageAddresses() {
        return buffers.getAuxPageAddresses();
    }

    @Override
    public DirectLongList getAuxPageSizes() {
        return buffers.getAuxPageSizes();
    }

    @Override
    public int getColumnCount() {
        return resolver.getColumnCount();
    }

    @Override
    public int getColumnOffset() {
        return 0;
    }

    @Override
    public DirectLongList getColumnTopRows() {
        return buffers.getColumnTopRows();
    }

    /**
     * The decode that wrote the values of column {@code columnIndex}: a later decode of the same frame and rows writes
     * other buffers, and the remaining columns of the rows a filter keeps change the columns they decode alone.
     */
    @Override
    public long getDecodeGeneration(int columnIndex) {
        return columnGenerations.getQuick(columnIndex);
    }

    @Override
    public long getDictId(int columnIndex) {
        return hasDecode ? buffers.getDictId(columnIndex) : 0;
    }

    @Override
    public long getSlicePagesAddress(int columnIndex) {
        return hasDecode ? buffers.getSlicePagesAddress(columnIndex) : 0;
    }

    @Override
    public long getSlicePagesCount(int columnIndex) {
        return hasDecode ? buffers.getSlicePagesCount(columnIndex) : 0;
    }

    @Override
    public boolean isAuxOnly(int columnIndex) {
        return hasDecode && buffers.isAuxOnly(columnIndex);
    }

    @Override
    public byte getFrameFormat() {
        return PartitionFormat.PARQUET;
    }

    @Override
    public int getFrameIndex() {
        return frameSerial;
    }

    @Override
    public long getPageAddress(int columnIndex) {
        return buffers.getPageAddresses().get(columnIndex);
    }

    @Override
    public DirectLongList getPageAddresses() {
        return buffers.getPageAddresses();
    }

    @Override
    public long getPageSize(int columnIndex) {
        return buffers.getPageSizes().get(columnIndex);
    }

    @Override
    public DirectLongList getPageSizes() {
        return buffers.getPageSizes();
    }

    @Override
    public PageFrameMemoryPool getPool() {
        return null;
    }

    @Override
    public long getRowCount() {
        return rowCount;
    }

    @Override
    public long getRowIdOffset() {
        return rowIdOffset;
    }

    @Override
    public int getSourceColumnType(int columnIndex) {
        return hasTypeCasts ? sourceColumnTypes.getQuick(columnIndex) : -1;
    }

    @Override
    public boolean hasColumnTypeCasts() {
        return hasTypeCasts;
    }

    /**
     * Decodes the columns other than {@code filterColumnIndexes}, which the decode holds, for rows {@code filteredRows}
     * of it: packed, or among NULLs for the other rows with {@code fillWithNulls}, and returns true. Unlike other
     * {@link PageFrameMemory} implementations it never has nothing to do: its source asks only for the remaining
     * columns of the rows its filter keeps, see {@code BatchSegmentPlanner#lateFilterColumns}.
     */
    @Override
    public boolean populateRemainingColumns(IntHashSet filterColumnIndexes, DirectLongList filteredRows, boolean fillWithNulls) {
        assert hasDecode;
        assert filteredRows.size() > 0 : "a source decodes the remaining columns of the rows a filter keeps only when it keeps one";
        assert filterColumnIndexes.size() < resolver.getColumnCount() : "a filter that reads every column of a scan leaves none to decode";
        // the decode no longer holds the columns of a frame alone
        claim = -1;
        try {
            resolver.openParquet(frameDecoder, filterColumnIndexes, false, false);
            snapshotTypes();
            buffers.decodeRemainingColumns(filterColumnIndexes, rowGroup, rowGroupLo, rowGroupHi, filteredRows, fillWithNulls, isBorrowedDataAllowed, framePrefetchCoordinator);
        } catch (Throwable th) {
            fail(th);
            throw th;
        }
        // the filter columns keep the values, and the conversions, they had
        generation++;
        for (int i = 0, n = columnGenerations.size(); i < n; i++) {
            if (!filterColumnIndexes.contains(i)) {
                columnGenerations.setQuick(i, generation);
            }
        }
        return true;
    }

    /**
     * Decodes only {@code includedColumns} (which must be disjoint from {@code filterColumnIndexes}) for rows
     * {@code filteredRows} of the decode, beside the filter columns it holds.
     */
    void populateIncludedColumns(IntHashSet filterColumnIndexes, IntHashSet includedColumns, DirectLongList filteredRows, boolean fillWithNulls) {
        assert hasDecode;
        assert filteredRows.size() > 0 : "a source decodes the included payload columns only when the filter kept a row";
        assert includedColumns.size() > 0 : "included payload column set must be non-empty";
        claim = -1;
        try {
            resolver.openParquet(frameDecoder, includedColumns, true, false);
            snapshotTypes();
            buffers.decodeRemainingColumns(filterColumnIndexes, rowGroup, rowGroupLo, rowGroupHi, filteredRows, fillWithNulls, isBorrowedDataAllowed, framePrefetchCoordinator);
        } catch (Throwable th) {
            fail(th);
            throw th;
        }
        generation++;
        for (int i = 0, n = columnGenerations.size(); i < n; i++) {
            if (includedColumns.contains(i)) {
                columnGenerations.setQuick(i, generation);
            }
        }
    }

    /**
     * Frees the buffers and forgets the decode.
     */
    void clear() {
        forget();
        hasDecode = false;
        if (isOpen) {
            isOpen = false;
            buffers.close();
        }
    }

    /**
     * Decodes rows {@code [frameRowLo, frameRowHi)} of {@code frame}, of its columns {@code columns}, or every column when
     * null, through {@code progress} when the morsel decodes in windows. A decode of the frame that covers the rows and
     * columns serves the request as it is.
     */
    PageFrameMemory decode(MorselFrame frame, @Nullable IntHashSet columns, int frameRowLo, int frameRowHi, @Nullable ParquetDecodeProgress progress) {
        return decode(frame, columns, frameRowLo, frameRowHi, progress, false);
    }

    /**
     * Decodes rows {@code [frameRowLo, frameRowHi)} like
     * {@link #decode(MorselFrame, IntHashSet, int, int, ParquetDecodeProgress)}, enabling zero-copy borrowing of
     * uncompressed fixed-width PLAIN pages when {@code allowBorrowedData} is true and the caller pins the backing pages.
     */
    PageFrameMemory decode(MorselFrame frame, @Nullable IntHashSet columns, int frameRowLo, int frameRowHi, @Nullable ParquetDecodeProgress progress, boolean allowBorrowedData) {
        return decode(frame, columns, frameRowLo, frameRowHi, progress, allowBorrowedData, false);
    }

    PageFrameMemory decode(
            MorselFrame frame,
            @Nullable IntHashSet columns,
            int frameRowLo,
            int frameRowHi,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean isBriefScan
    ) {
        return decode(
                frame,
                columns,
                frameRowLo,
                frameRowHi,
                progress,
                allowBorrowedData,
                isBriefScan ? 0 : ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS,
                MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES
        );
    }

    PageFrameMemory decode(
            MorselFrame frame,
            @Nullable IntHashSet columns,
            int frameRowLo,
            int frameRowHi,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            int prefetchLookaheadRgs,
            long prefetchBudgetBytes
    ) {
        return decode(frame, columns, frameRowLo, frameRowHi, progress, allowBorrowedData, prefetchLookaheadRgs, prefetchBudgetBytes, false);
    }

    PageFrameMemory decode(
            MorselFrame frame,
            @Nullable IntHashSet columns,
            int frameRowLo,
            int frameRowHi,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            int prefetchLookaheadRgs,
            long prefetchBudgetBytes,
            boolean isPayloadDecode
    ) {
        final int decodeLo = frame.toRowGroupRow(frameRowLo);
        final int decodeHi = frame.toRowGroupRow(frameRowHi);
        assert decodeLo < decodeHi;
        if (claim == frame.getClaim() && decodedRowLo <= decodeLo && decodedRowHi >= decodeHi
                && (decodedColumns == null || decodedColumns == columns)) {
            return this;
        }
        forget();
        try {
            resolver.openParquet(frame.getParquetDecoder(), columns);
            openBuffers();
            buffers.decode(
                    frame.getParquetRowGroup(),
                    decodeLo,
                    decodeHi,
                    decodeLo - frame.getParquetRowGroupLo(),
                    progress,
                    allowBorrowedData,
                    allowBorrowedData,
                    prefetchLookaheadRgs,
                    prefetchBudgetBytes,
                    frame.getPrefetchCoordinator(),
                    isPayloadDecode
            );
        } catch (Throwable th) {
            fail(th);
            throw th;
        }
        this.isBorrowedDataAllowed = allowBorrowedData;
        decoded(frame, frame.getFrameSize());
        claim = frame.getClaim();
        decodedColumns = columns;
        decodedRowLo = decodeLo;
        decodedRowHi = decodeHi;
        return this;
    }

    /**
     * Decodes the {@code sortedRowCount} rows at {@code sortedRowsAddr}, a LONG each, of {@code frame} packed: row i of the
     * decode is the i-th of the rows. The decode holds every column when {@code columns} is null, and otherwise those alone,
     * or the others unless {@code isInclude}. A {@code progress} resumes the pages of the windows of the frame's rows decoded
     * through it. With {@code isCopyingVarchars} the decode holds its VARCHAR values itself, not the pages they came from.
     */
    PageFrameMemory decodePacked(
            MorselFrame frame,
            @Nullable IntHashSet columns,
            boolean isInclude,
            long sortedRowsAddr,
            int sortedRowCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress
    ) {
        return decodePacked(frame, columns, isInclude, sortedRowsAddr, sortedRowCount, isCopyingVarchars, progress, false);
    }

    PageFrameMemory decodePacked(
            MorselFrame frame,
            @Nullable IntHashSet columns,
            boolean isInclude,
            long sortedRowsAddr,
            int sortedRowCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData
    ) {
        return decodePacked(frame, columns, isInclude, sortedRowsAddr, sortedRowCount, isCopyingVarchars, progress, allowBorrowedData, true);
    }

    PageFrameMemory decodePacked(
            MorselFrame frame,
            @Nullable IntHashSet columns,
            boolean isInclude,
            long sortedRowsAddr,
            int sortedRowCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean isPayloadDecode
    ) {
        forget();
        try {
            if (columns == null) {
                resolver.openParquet(frame.getParquetDecoder());
            } else {
                resolver.openParquet(frame.getParquetDecoder(), columns, isInclude, true);
            }
            openBuffers();
            buffers.decodePacked(frame.getParquetRowGroup(), frame.getParquetRowGroupLo(), frame.getParquetRowGroupHi(), sortedRowsAddr, sortedRowCount,
                    isCopyingVarchars, progress, allowBorrowedData, frame.getPrefetchCoordinator(), isPayloadDecode);
        } catch (Throwable th) {
            fail(th);
            throw th;
        }
        this.isBorrowedDataAllowed = allowBorrowedData;
        decoded(frame, sortedRowCount);
        return this;
    }

    /**
     * Decodes the whole of {@code frame} for rows {@code sortedRows}, which ascend and are fewer than half the frame's
     * rows: their values among NULLs for the other rows.
     */
    PageFrameMemory decodeRows(MorselFrame frame, DirectLongList sortedRows, boolean allowBorrowedData) {
        final int rowGroupLo = frame.getParquetRowGroupLo();
        final int rowGroupHi = frame.getParquetRowGroupHi();
        assert sortedRows.size() * 2 < rowGroupHi - rowGroupLo;
        if (claim == frame.getClaim() && decodedRowLo <= rowGroupLo && decodedRowHi >= rowGroupHi && decodedColumns == null) {
            return this;
        }
        forget();
        try {
            resolver.openParquet(frame.getParquetDecoder());
            openBuffers();
            buffers.decodeRowFiltered(frame.getParquetRowGroup(), rowGroupLo, rowGroupHi, sortedRows.getAddress(), sortedRows.size(), allowBorrowedData);
        } catch (Throwable th) {
            fail(th);
            throw th;
        }
        this.isBorrowedDataAllowed = allowBorrowedData;
        decoded(frame, frame.getFrameSize());
        return this;
    }

    /**
     * The capacity of the buffers of the decode, see {@link ParquetFrameBuffers#getRetainedCapacity(boolean)}, 0 without a
     * decode.
     */
    long getCapacity(boolean includeDescriptors) {
        return hasDecode ? buffers.getRetainedCapacity(includeDescriptors) : 0;
    }

    long getGeneration() {
        return generation;
    }

    /**
     * Whether any column in the current decode borrowed a zero-copy pointer from the backing file or extents.
     */
    boolean isMmapReferenced() {
        return hasDecode && buffers.isMmapReferenced();
    }

    /**
     * Whether the current decode packed or filtered a subset of rows rather than a contiguous range.
     */
    boolean isRowFiltered() {
        return hasDecode && buffers.isRowFiltered();
    }

    /**
     * The bytes the rows of the decode take, see {@link ParquetFrameBuffers#getRowBytes()}, 0 without a decode.
     */
    long getRowBytes() {
        return hasDecode ? buffers.getRowBytes() : 0;
    }

    /**
     * Adds to {@code pages} those of the decode that other windows of the frame may hold as well, see
     * {@link ParquetFrameBuffers#listSharedPages}.
     */
    void listSharedPages(LongList pages) {
        if (hasDecode) {
            buffers.listSharedPages(pages);
        }
    }

    /**
     * Forgets the decode and keeps the memory of the buffers for the next one; returns the memory of the decode it
     * forgot, 0 without one.
     */
    long park() {
        return park(null);
    }

    long park(@Nullable ParquetDecodeProgress progress) {
        forget();
        final boolean hadDecode = hasDecode;
        hasDecode = false;
        if (!isOpen) {
            return 0;
        }
        buffers.park(progress);
        return hadDecode ? buffers.getRetainedCapacity(true) : 0;
    }

    /**
     * Frees the buffers, forgets the decode and closes the decoders of the files the decoder read, keeping it for the
     * storage of a later execution, see {@link #setMemoryTracker}: the resolver opens its decoders again with the next
     * decode.
     */
    void releaseQueryResources() {
        forget();
        hasDecode = false;
        // the buffers hold what they allocated as the decoder was built until their first open, which a decoder whose
        // first mapping failed never reached
        isOpen = false;
        buffers.close();
        resolver.close();
        tracker = null;
    }

    void setAuxOnlyColumns(@Nullable IntHashSet auxOnlyColumns) {
        resolver.setAuxOnlyColumns(auxOnlyColumns);
    }

    void setDictColumns(@Nullable IntHashSet dictColumns) {
        resolver.setDictColumns(dictColumns);
    }

    void setExternal(boolean isExternal) {
        resolver.setExternal(isExternal);
    }

    /**
     * Charges the buffers of the next decodes to {@code tracker}: those of an execution that reuses the decoder.
     */
    void setMemoryTracker(@Nullable MemoryTracker tracker) {
        this.tracker = tracker;
    }

    private void decoded(MorselFrame frame, long rowCount) {
        hasDecode = true;
        this.rowCount = rowCount;
        frameDecoder = frame.getParquetDecoder();
        framePrefetchCoordinator = frame.getPrefetchCoordinator();
        rowGroup = frame.getParquetRowGroup();
        rowGroupLo = frame.getParquetRowGroupLo();
        rowGroupHi = frame.getParquetRowGroupHi();
        rowIdOffset = frame.getRowIdOffset();
        frameSerial = frame.getFrameIndex();
        snapshotTypes();
        columnGenerations.setAll(resolver.getColumnCount(), ++generation);
    }

    private void fail(Throwable failure) {
        resolver.classifyReadFailure(failure);
        clear();
    }

    private void forget() {
        claim = -1;
        decodedColumns = null;
        framePrefetchCoordinator = null;
        rowCount = 0;
        isBorrowedDataAllowed = false;
    }

    private void openBuffers() {
        if (!isOpen) {
            try {
                buffers.reopen(tracker);
            } catch (Throwable th) {
                // what the reopen allocated before it failed
                buffers.close();
                throw th;
            }
            isOpen = true;
        }
    }

    // the source types of the mapping the decode used, which the resolver forgets as it maps the next decode
    private void snapshotTypes() {
        hasTypeCasts = resolver.hasTypeCasts();
        sourceColumnTypes.clear();
        if (hasTypeCasts) {
            sourceColumnTypes.addAll(resolver.getSourceColumnTypes());
        }
    }
}
