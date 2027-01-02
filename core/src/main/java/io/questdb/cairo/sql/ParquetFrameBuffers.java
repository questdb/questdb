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

package io.questdb.cairo.sql;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The decoded columns of a row group of a Parquet frame, or of chosen rows of it, in buffers of its own, and the
 * addresses, sizes and column tops of each query column of the decode, which {@link #getPageAddresses()} and the other
 * lists publish with a column offset of 0. It decodes through the decoder and the column mapping of its
 * {@link ParquetColumnResolver}, which the caller sets up for the frame before each decode, and holds the chunk leases
 * of the decode until the next one, {@link #park()} or {@link #close()}.
 */
public class ParquetFrameBuffers implements QuietCloseable {
    // Per query column, non-zero when decoded as aux-only VARCHAR_SLICE, or 0 otherwise.
    private final DirectLongList auxOnlyFlags;
    private final DirectLongList auxPageAddresses;
    private final DirectLongList auxPageSizes;
    // Per query column, PageFrameMemory.COLUMN_TOP_ROWS_STRIDE longs: the address and count of
    // the column-top runs of its decode slot and the frame row of their buffer row 0. Lets a
    // lazy fixed->var conversion surface NULL for column-top rows (decoded as an in-band 0).
    private final DirectLongList columnTopRows;
    private final DirectLongList decodeResources;
    // Per query column, non-zero dictionary ID when decoded as LAYOUT_DICT, or 0 otherwise.
    private final DirectLongList dictIds;
    private final DirectLongList pageAddresses;
    private final DirectLongList pageSizes;
    private final ParquetColumnResolver resolver;
    private final RowGroupBuffers rowGroupBuffers;
    // Per query column, 2 longs: [slicePagesPtr, slicePagesCount] for VARCHAR_SLICE SIMD buffer scans.
    private final DirectLongList slicePages;
    private long decodedBytes;
    // decoded window bounds (row group coordinates); a cached buffer serves a
    // request only when its window covers the requested [lo, hi)
    private int decodedRowHi = -1;
    private int decodedRowLo = -1;
    private boolean isRowFiltered;
    private int slotCount;

    public ParquetFrameBuffers(ParquetColumnResolver resolver) {
        // Each buffer below allocates native memory eagerly. If any allocation
        // throws (native OOM or RSS limit exceeded), free the ones already
        // allocated so the half-built object does not leak: the caller never
        // assigns the throwing ctor to a tracked reference, so close() would
        // never reach it.
        DirectLongList auxOnlyFlags = null;
        DirectLongList auxPageAddresses = null;
        DirectLongList auxPageSizes = null;
        DirectLongList columnTopRows = null;
        DirectLongList dictIds = null;
        DirectLongList pageAddresses = null;
        DirectLongList decodeResources = null;
        DirectLongList pageSizes = null;
        DirectLongList slicePages = null;
        RowGroupBuffers rowGroupBuffers;
        try {
            auxOnlyFlags = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            auxPageAddresses = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            auxPageSizes = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            columnTopRows = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            dictIds = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            pageAddresses = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            pageSizes = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            slicePages = new DirectLongList(32, MemoryTag.NATIVE_DEFAULT);
            // keepClosed: defer the native buffer allocation to the first
            // reopen(), which binds the owner's per-query tracker before
            // RowGroupBuffers.create() captures the native allocator. The other
            // DirectLongLists above are tiny and tracker-agnostic, so they stay eager.
            rowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            decodeResources = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
        } catch (Throwable th) {
            Misc.free(auxOnlyFlags);
            Misc.free(auxPageAddresses);
            Misc.free(auxPageSizes);
            Misc.free(columnTopRows);
            Misc.free(dictIds);
            Misc.free(pageAddresses);
            Misc.free(decodeResources);
            Misc.free(pageSizes);
            Misc.free(slicePages);
            throw th;
        }
        this.auxOnlyFlags = auxOnlyFlags;
        this.auxPageAddresses = auxPageAddresses;
        this.auxPageSizes = auxPageSizes;
        this.columnTopRows = columnTopRows;
        this.dictIds = dictIds;
        this.pageAddresses = pageAddresses;
        this.pageSizes = pageSizes;
        this.slicePages = slicePages;
        this.rowGroupBuffers = rowGroupBuffers;
        this.decodeResources = decodeResources;
        this.resolver = resolver;
    }

    @Override
    public void close() {
        releaseDecodeResources();
        Misc.free(decodeResources);
        Misc.free(pageAddresses);
        Misc.free(pageSizes);
        Misc.free(auxPageAddresses);
        Misc.free(auxPageSizes);
        Misc.free(auxOnlyFlags);
        Misc.free(columnTopRows);
        Misc.free(dictIds);
        Misc.free(slicePages);
        Misc.free(rowGroupBuffers);
        forgetDecode();
    }

    /**
     * Decodes rows {@code [rowLo, rowHi)} of row group {@code rowGroup} in the columns of the resolver's mapping. The
     * published addresses stay frame-row addressable: they shift back by {@code frameRowLo} rows, the frame row of row
     * {@code rowLo}. With a {@code progress}, the decode resumes the pages of the windows decoded through it before.
     */
    public void decode(int rowGroup, int rowLo, int rowHi, int frameRowLo, @Nullable ParquetDecodeProgress progress) {
        decode(rowGroup, rowLo, rowHi, frameRowLo, progress, false);
    }

    /**
     * Decodes rows {@code [rowLo, rowHi)} like {@link #decode(int, int, int, int, ParquetDecodeProgress)}, optionally
     * allowing zero-copy borrows of uncompressed fixed-width PLAIN pages when {@code allowBorrowedData} is true and the
     * caller pins the backing storage for the lifetime of these buffers.
     */
    public void decode(int rowGroup, int rowLo, int rowHi, int frameRowLo, @Nullable ParquetDecodeProgress progress, boolean allowBorrowedData) {
        decode(rowGroup, rowLo, rowHi, frameRowLo, progress, allowBorrowedData, false);
    }

    /**
     * Decodes rows {@code [rowLo, rowHi)} like {@link #decode(int, int, int, int, ParquetDecodeProgress, boolean)},
     * optionally permitting unaligned borrowed fixed-width PLAIN slices when {@code allowUnalignedBorrowedData} is true.
     */
    public void decode(
            int rowGroup,
            int rowLo,
            int rowHi,
            int frameRowLo,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean allowUnalignedBorrowedData
    ) {
        decode(rowGroup, rowLo, rowHi, frameRowLo, progress, allowBorrowedData, allowUnalignedBorrowedData, false);
    }

    public void decode(
            int rowGroup,
            int rowLo,
            int rowHi,
            int frameRowLo,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean allowUnalignedBorrowedData,
            boolean isBriefScan
    ) {
        decode(
                rowGroup,
                rowLo,
                rowHi,
                frameRowLo,
                progress,
                allowBorrowedData,
                allowUnalignedBorrowedData,
                isBriefScan ? 0 : ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS,
                MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES,
                null
        );
    }

    public void decode(
            int rowGroup,
            int rowLo,
            int rowHi,
            int frameRowLo,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean allowUnalignedBorrowedData,
            int prefetchLookaheadRgs,
            long prefetchBudgetBytes,
            @Nullable MmapPrefetchCoordinator prefetchCoordinator
    ) {
        decode(
                rowGroup,
                rowLo,
                rowHi,
                frameRowLo,
                progress,
                allowBorrowedData,
                allowUnalignedBorrowedData,
                prefetchLookaheadRgs,
                prefetchBudgetBytes,
                prefetchCoordinator,
                false
        );
    }

    public void decode(
            int rowGroup,
            int rowLo,
            int rowHi,
            int frameRowLo,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean allowUnalignedBorrowedData,
            int prefetchLookaheadRgs,
            long prefetchBudgetBytes,
            @Nullable MmapPrefetchCoordinator prefetchCoordinator,
            boolean isPayloadDecode
    ) {
        if (rowLo < 0 || rowHi < rowLo) {
            throw CairoException.nonCritical()
                    .put("invalid parquet decode row range [rowGroup=").put(rowGroup)
                    .put(", rowLo=").put(rowLo)
                    .put(", rowHi=").put(rowHi)
                    .put(']');
        }
        // This buffer is being repurposed for a new frame; drop the prior frame's pins.
        releaseDecodeResources();
        clearAddresses();
        final DirectIntList parquetColumns = resolver.getParquetColumns();
        if (parquetColumns.size() > 0) {
            final ParquetDecoder decoder = resolver.getActiveDecoder();
            final DirectLongList auxOnlyWords = resolver.getAuxOnlyColumnWords();
            final DirectLongList dictWords = resolver.getDictColumnWords();
            if (auxOnlyWords != null) {
                decoder.setAuxOnlyColumns(auxOnlyWords);
            }
            if (dictWords != null) {
                decoder.setDictColumns(dictWords);
            }
            final boolean isCoordinated = prefetchCoordinator != null && decoder.isMmapBacked();
            if (isCoordinated) {
                if (isPayloadDecode) {
                    prefetchCoordinator.prefetchForPayloadDecode(decoder, parquetColumns, rowGroup, prefetchLookaheadRgs, prefetchBudgetBytes);
                } else {
                    prefetchCoordinator.prefetchForDecode(decoder, parquetColumns, rowGroup, prefetchLookaheadRgs, prefetchBudgetBytes);
                }
            }
            final int effectiveLookahead = isCoordinated
                    ? ParquetPartitionDecoder.PREFETCH_LOOKAHEAD_SUPPRESSED
                    : prefetchLookaheadRgs;
            final boolean isLookaheadOverridden = effectiveLookahead != ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS;
            if (isLookaheadOverridden) {
                decoder.setPrefetchLookaheadRgs(effectiveLookahead);
            }
            try {
                if (allowBorrowedData) {
                    decoder.decodeRowGroup(rowGroupBuffers, parquetColumns, rowGroup, rowLo, rowHi, progress, true, allowUnalignedBorrowedData);
                } else if (progress != null) {
                    decoder.decodeRowGroup(rowGroupBuffers, parquetColumns, rowGroup, rowLo, rowHi, progress);
                } else {
                    final int decoded = decoder.decodeRowGroup(rowGroupBuffers, parquetColumns, rowGroup, rowLo, rowHi);
                    final int expectedRows = rowHi - rowLo;
                    if (decoded < expectedRows) {
                        throw CairoException.nonCritical()
                                .put("parquet row group decoded fewer rows than requested [rowGroup=").put(rowGroup)
                                .put(", rowLo=").put(rowLo)
                                .put(", rowHi=").put(rowHi)
                                .put(", decoded=").put(decoded)
                                .put(']');
                    }
                }
            } finally {
                if (isLookaheadOverridden) {
                    decoder.setPrefetchLookaheadRgs(ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS);
                }
                if (dictWords != null) {
                    decoder.setDictColumns(null);
                }
                if (auxOnlyWords != null) {
                    decoder.setAuxOnlyColumns(null);
                }
            }
            retainDecodeResource(decoder);
            slotCount = (int) (parquetColumns.size() / 2);
            decodedBytes = isAccounting() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
        } else {
            rowGroupBuffers.reset();
            slotCount = 0;
            decodedBytes = 0;
        }
        decodedRowLo = rowLo;
        decodedRowHi = rowHi;
        isRowFiltered = false;
        remapColumns(frameRowLo);
    }

    /**
     * Decodes the {@code sortedRowCount} rows at {@code sortedRowsAddr} of row group {@code rowGroup}, which spans rows
     * {@code [rowLo, rowHi)} of the file, packed: row i of the buffers is the i-th of the rows. With
     * {@code isCopyingVarchars} the buffers hold their VARCHAR values themselves, not the pages they came from, or codes of
     * a dictionary when the rows are as many as its entries.
     */
    public void decodePacked(
            int rowGroup,
            int rowLo,
            int rowHi,
            long sortedRowsAddr,
            long sortedRowCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress
    ) {
        decodePacked(rowGroup, rowLo, rowHi, sortedRowsAddr, sortedRowCount, isCopyingVarchars, progress, false);
    }

    public void decodePacked(
            int rowGroup,
            int rowLo,
            int rowHi,
            long sortedRowsAddr,
            long sortedRowCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData
    ) {
        decodePacked(rowGroup, rowLo, rowHi, sortedRowsAddr, sortedRowCount, isCopyingVarchars, progress, allowBorrowedData, null);
    }

    public void decodePacked(
            int rowGroup,
            int rowLo,
            int rowHi,
            long sortedRowsAddr,
            long sortedRowCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            @Nullable MmapPrefetchCoordinator prefetchCoordinator
    ) {
        decodePacked(rowGroup, rowLo, rowHi, sortedRowsAddr, sortedRowCount, isCopyingVarchars, progress, allowBorrowedData, prefetchCoordinator, true);
    }

    public void decodePacked(
            int rowGroup,
            int rowLo,
            int rowHi,
            long sortedRowsAddr,
            long sortedRowCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            @Nullable MmapPrefetchCoordinator prefetchCoordinator,
            boolean isPayloadDecode
    ) {
        // This buffer is being repurposed for a new frame; drop the prior frame's pins.
        releaseDecodeResources();
        clearAddresses();
        final DirectIntList parquetColumns = resolver.getParquetColumns();
        if (parquetColumns.size() > 0) {
            final ParquetDecoder decoder = resolver.getActiveDecoder();
            if (prefetchCoordinator != null && decoder.isMmapBacked()) {
                prefetchCoordinator.prefetchForSparseDecode(decoder, parquetColumns, rowGroup, isPayloadDecode);
            }
            final DirectLongList auxOnlyWords = resolver.getAuxOnlyColumnWords();
            final DirectLongList dictWords = resolver.getDictColumnWords();
            if (auxOnlyWords != null) {
                decoder.setAuxOnlyColumns(auxOnlyWords);
            }
            if (dictWords != null) {
                decoder.setDictColumns(dictWords);
            }
            try {
                decoder.decodeRowGroupPacked(rowGroupBuffers, 0, parquetColumns, rowGroup, rowLo, rowHi, sortedRowsAddr, sortedRowCount,
                        isCopyingVarchars, progress, allowBorrowedData);
            } finally {
                if (dictWords != null) {
                    decoder.setDictColumns(null);
                }
                if (auxOnlyWords != null) {
                    decoder.setAuxOnlyColumns(null);
                }
            }
            retainDecodeResource(decoder);
            slotCount = (int) (parquetColumns.size() / 2);
            decodedBytes = isAccounting() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
        } else {
            rowGroupBuffers.reset();
            slotCount = 0;
            decodedBytes = 0;
        }
        // row i of the buffers is the i-th sorted row, which no window of the frame covers
        decodedRowLo = rowLo;
        decodedRowHi = rowHi;
        isRowFiltered = true;
        remapColumns(0);
    }

    /**
     * Decodes the columns of the resolver's mapping, those {@code filterColumnIndexes} leaves out, for rows
     * {@code filteredRows} of the decode, beside the columns it holds.
     */
    public void decodeRemainingColumns(
            IntHashSet filterColumnIndexes,
            int rowGroup,
            int rowLo,
            int rowHi,
            DirectLongList filteredRows,
            boolean fillWithNulls
    ) {
        decodeRemainingColumns(filterColumnIndexes, rowGroup, rowLo, rowHi, filteredRows, fillWithNulls, false);
    }

    public void decodeRemainingColumns(
            IntHashSet filterColumnIndexes,
            int rowGroup,
            int rowLo,
            int rowHi,
            DirectLongList filteredRows,
            boolean fillWithNulls,
            boolean allowBorrowedData
    ) {
        decodeRemainingColumns(filterColumnIndexes, rowGroup, rowLo, rowHi, filteredRows, fillWithNulls, allowBorrowedData, null);
    }

    public void decodeRemainingColumns(
            IntHashSet filterColumnIndexes,
            int rowGroup,
            int rowLo,
            int rowHi,
            DirectLongList filteredRows,
            boolean fillWithNulls,
            boolean allowBorrowedData,
            @Nullable MmapPrefetchCoordinator prefetchCoordinator
    ) {
        final DirectIntList parquetColumns = resolver.getParquetColumns();
        if (parquetColumns.size() == 0) {
            return;
        }
        final ParquetDecoder decoder = resolver.getActiveDecoder();
        if (prefetchCoordinator != null && decoder.isMmapBacked()) {
            prefetchCoordinator.prefetchForSparseDecode(decoder, parquetColumns, rowGroup);
        }
        final int columnOffset = slotCount;
        final DirectLongList auxOnlyWords = resolver.getAuxOnlyColumnWords();
        final DirectLongList dictWords = resolver.getDictColumnWords();
        if (auxOnlyWords != null) {
            decoder.setAuxOnlyColumns(auxOnlyWords);
        }
        if (dictWords != null) {
            decoder.setDictColumns(dictWords);
        }
        try {
            if (fillWithNulls) {
                decoder.decodeRowGroupWithRowFilterFillNulls(rowGroupBuffers, columnOffset, parquetColumns, rowGroup, rowLo, rowHi,
                        filteredRows.getAddress(), filteredRows.size(), allowBorrowedData);
            } else {
                decoder.decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, parquetColumns, rowGroup, rowLo, rowHi,
                        filteredRows.getAddress(), filteredRows.size(), allowBorrowedData);
            }
        } finally {
            if (dictWords != null) {
                decoder.setDictColumns(null);
            }
            if (auxOnlyWords != null) {
                decoder.setAuxOnlyColumns(null);
            }
        }
        final int extraSlots = (int) (parquetColumns.size() / 2);
        if (isAccounting()) {
            decodedBytes += rowGroupBuffers.sumChunkBytes(columnOffset, extraSlots);
        }
        if (extraSlots > 0) {
            slotCount += extraSlots;
        }
        retainDecodeResource(decoder);
        remapRemainingColumns(columnOffset, filterColumnIndexes);
    }

    /**
     * Decodes rows {@code [rowLo, rowHi)} of row group {@code rowGroup}, the {@code localRowCount} rows at
     * {@code localRowsAddr} with their values and the others as NULLs.
     */
    public void decodeRowFiltered(
            int rowGroup,
            int rowLo,
            int rowHi,
            long localRowsAddr,
            long localRowCount
    ) {
        decodeRowFiltered(rowGroup, rowLo, rowHi, localRowsAddr, localRowCount, false);
    }

    public void decodeRowFiltered(
            int rowGroup,
            int rowLo,
            int rowHi,
            long localRowsAddr,
            long localRowCount,
            boolean allowBorrowedData
    ) {
        // This buffer is being repurposed for a new frame; drop the prior frame's pins.
        releaseDecodeResources();
        clearAddresses();
        final DirectIntList parquetColumns = resolver.getParquetColumns();
        if (parquetColumns.size() > 0) {
            final ParquetDecoder decoder = resolver.getActiveDecoder();
            final DirectLongList auxOnlyWords = resolver.getAuxOnlyColumnWords();
            final DirectLongList dictWords = resolver.getDictColumnWords();
            if (auxOnlyWords != null) {
                decoder.setAuxOnlyColumns(auxOnlyWords);
            }
            if (dictWords != null) {
                decoder.setDictColumns(dictWords);
            }
            try {
                decoder.decodeRowGroupWithRowFilterFillNulls(rowGroupBuffers, 0, parquetColumns, rowGroup, rowLo, rowHi,
                        localRowsAddr, localRowCount, allowBorrowedData);
            } finally {
                if (dictWords != null) {
                    decoder.setDictColumns(null);
                }
                if (auxOnlyWords != null) {
                    decoder.setAuxOnlyColumns(null);
                }
            }
            retainDecodeResource(decoder);
            slotCount = (int) (parquetColumns.size() / 2);
            decodedBytes = isAccounting() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
        } else {
            rowGroupBuffers.reset();
            slotCount = 0;
            decodedBytes = 0;
        }
        // The buffer's addresses span the full [rowLo, rowHi) range (undeclared
        // rows read as NULLs), so the record path's window-coverage check must
        // not trigger a full re-decode; the frame paths reject row-filtered
        // buffers via isRowFiltered before consulting the window.
        decodedRowLo = rowLo;
        decodedRowHi = rowHi;
        isRowFiltered = true;
        remapColumns(0);
    }

    public DirectLongList getAuxPageAddresses() {
        return auxPageAddresses;
    }

    public DirectLongList getAuxPageSizes() {
        return auxPageSizes;
    }

    public DirectLongList getColumnTopRows() {
        return columnTopRows;
    }

    public long getDictId(int columnIndex) {
        return dictIds.size() > columnIndex ? dictIds.get(columnIndex) : 0;
    }

    public long getSlicePagesAddress(int columnIndex) {
        final long base = (long) columnIndex << 1;
        return slicePages.size() > base + 1 ? slicePages.get(base) : 0;
    }

    public long getSlicePagesCount(int columnIndex) {
        final long base = (long) columnIndex << 1;
        return slicePages.size() > base + 1 ? slicePages.get(base + 1) : 0;
    }

    public boolean isAuxOnly(int columnIndex) {
        return auxOnlyFlags.size() > columnIndex && auxOnlyFlags.get(columnIndex) != 0;
    }

    public DirectLongList getPageAddresses() {
        return pageAddresses;
    }

    public DirectLongList getPageSizes() {
        return pageSizes;
    }

    /**
     * The capacity the buffers keep, see {@link RowGroupBuffers#getRetainedCapacity(boolean)}.
     */
    public long getRetainedCapacity(boolean includeDescriptors) {
        return rowGroupBuffers.getRetainedCapacity(includeDescriptors);
    }

    /**
     * The bytes the decoded rows take, see {@link RowGroupBuffers#getRowBytes()}.
     */
    public long getRowBytes() {
        return rowGroupBuffers.getRowBytes();
    }

    /**
     * Whether any column chunk in the last decode borrowed a zero-copy pointer directly from the backing file or extents.
     */
    public boolean isMmapReferenced() {
        return rowGroupBuffers.isMmapReferenced();
    }

    /**
     * See {@link RowGroupBuffers#listSharedPages(LongList)}.
     */
    public void listSharedPages(LongList pages) {
        rowGroupBuffers.listSharedPages(pages);
    }

    /**
     * Forgets the frame like {@link #close()}, keeping the native memory of the buffers for the next frame.
     */
    public void park() {
        park(null);
    }

    /**
     * Like {@link #park()}, recycling unique decompressed page buffers into {@code progress}'s warm pool when
     * {@code progress} is non-null.
     */
    public void park(@Nullable ParquetDecodeProgress progress) {
        releaseDecodeResources();
        clearAddresses();
        rowGroupBuffers.reset(progress);
        forgetDecode();
    }

    /**
     * Allocates what {@link #close()} freed, charging the buffers of the decodes to {@code memoryTracker}, or to the
     * global counters alone when null.
     */
    public void reopen(@Nullable MemoryTracker memoryTracker) {
        pageAddresses.reopen();
        pageSizes.reopen();
        auxPageAddresses.reopen();
        auxPageSizes.reopen();
        auxOnlyFlags.reopen();
        columnTopRows.reopen();
        dictIds.reopen();
        slicePages.reopen();
        // Bind the per-query tracker before the lazy create() inside
        // reopen() captures the native allocator into the Rust struct.
        rowGroupBuffers.setMemoryTracker(memoryTracker);
        decodeResources.reopen();
        rowGroupBuffers.reopen();
    }

    /**
     * Whether a decode sums the bytes of the chunks it decoded into {@code decodedBytes}.
     */
    protected boolean isAccounting() {
        return false;
    }

    /**
     * Forgets the rows and columns of the decode, as the next decode does, keeping the buffers and the chunk leases,
     * which the next decode reuses and releases.
     */
    void forgetDecode() {
        slotCount = 0;
        decodedBytes = 0;
        decodedRowHi = -1;
        decodedRowLo = -1;
        isRowFiltered = false;
    }

    /**
     * The bytes of the chunks the decode holds, which a decode sums only when it accounts, see {@link #isAccounting()}.
     */
    long getDecodedBytes() {
        return decodedBytes;
    }

    /**
     * The row of the row group after the last row of the decode, -1 without a decode.
     */
    int getDecodedRowHi() {
        return decodedRowHi;
    }

    /**
     * The row of the row group of the first row of the decode, -1 without a decode.
     */
    int getDecodedRowLo() {
        return decodedRowLo;
    }

    /**
     * The decode slots the decode holds, a column chunk descriptor each.
     */
    int getSlotCount() {
        return slotCount;
    }

    /**
     * Whether the decode holds chosen rows of the row group, packed or among NULLs, rather than a window of its rows.
     */
    public boolean isRowFiltered() {
        return isRowFiltered;
    }

    private void clearAddresses() {
        pageAddresses.clear();
        pageSizes.clear();
        auxPageAddresses.clear();
        auxPageSizes.clear();
        auxOnlyFlags.clear();
        columnTopRows.clear();
        dictIds.clear();
        slicePages.clear();
    }

    private void ensureCapacityAndZero(DirectLongList list, int size) {
        list.setCapacity(size);
        list.zero();
        list.setPos(size);
    }

    // Releases the chunk leases this buffer holds via the remote-aware decoder
    // (a no-op for the legacy/OSS decoders, which hold no per-decode resource).
    private void releaseDecodeResources() {
        for (long i = 0, n = decodeResources.size(); i < n; i++) {
            resolver.releaseDecodeResource(decodeResources.get(i));
        }
        decodeResources.clear();
    }

    // Fan the decoded buffers out to query columns. parquetColumns is
    // deduplicated, so when several query columns reference the same
    // parquet column they share one decode slot and copy the same
    // address pair into their respective query slots.
    //
    // frameRowLo > 0 means the decode dropped the first frameRowLo frame rows,
    // yet readers keep addressing rows by absolute frame-relative index. The
    // remap shifts the published base pointer back by frameRowLo entries so that
    // index arithmetic lands on the right decoded row, and grows the published
    // size by the same amount so addr+size still marks the buffer end. Fixed-size
    // columns shift the data base pointer; var-size columns shift only the aux
    // base pointer -- the data base is left as is because the offset values
    // stored inside the aux entries (or absolute pointers, for varchar slices)
    // index the compacted data and need no adjustment.
    private void remapColumns(int frameRowLo) {
        final int columnCount = resolver.getColumnCount();
        if (columnCount == 0) {
            // The query reads no columns (e.g. count(*)). clearAddresses() already
            // left the lists empty, which is the correct state; there is nothing to
            // remap. Sizing them to 0 would trip DirectLongList.setCapacity()'s
            // assert capacity > 0.
            return;
        }
        ensureCapacityAndZero(pageAddresses, columnCount);
        ensureCapacityAndZero(pageSizes, columnCount);
        ensureCapacityAndZero(auxPageAddresses, columnCount);
        ensureCapacityAndZero(auxPageSizes, columnCount);
        ensureCapacityAndZero(auxOnlyFlags, columnCount);
        ensureCapacityAndZero(columnTopRows, PageFrameMemory.COLUMN_TOP_ROWS_STRIDE * columnCount);
        ensureCapacityAndZero(dictIds, columnCount);
        ensureCapacityAndZero(slicePages, 2 * columnCount);

        final DirectIntList parquetColumns = resolver.getParquetColumns();
        if (parquetColumns.size() == 0) {
            // No parquet column was decoded (every projected column was added
            // after this partition became parquet). openParquet() only adds a
            // column to parquetColumns when columnIdToParquetIdx maps it to a
            // present parquet column, so an empty parquetColumns means every
            // column below would resolve to parquetIdx < 0 and continue. The
            // zeroing above already left them all at address 0 (NULL), so skip
            // the dead remap loop.
            return;
        }

        final int readParquetColumnCount = resolver.getQueryToSlotCount();
        for (int q = 0; q < readParquetColumnCount; q++) {
            final int slot = resolver.getQueryToSlot(q);
            if (slot < 0) {
                // ADD COLUMN / outside the projection / not part of this decode pass: stays at
                // address 0 (NULL).
                continue;
            }
            // Use the decode type rather than the target type: type-converted
            // columns may decode as a fixed source even though the target is
            // var-size (or vice versa), and the aux pointers (and the row stride
            // for the frameRowLo shift) only exist on the side the rust decoder
            // actually produced.
            final int decodeType = parquetColumns.get(2L * slot + 1);
            long dataAddr = rowGroupBuffers.getChunkDataPtr(slot);
            long dataSize = rowGroupBuffers.getChunkDataSize(slot);
            final long dictId = rowGroupBuffers.getChunkDictId(slot);
            dictIds.set(q, dictId);
            final boolean isAuxOnly = rowGroupBuffers.isChunkAuxOnly(slot);
            auxOnlyFlags.set(q, isAuxOnly ? 1L : 0L);
            if (isAuxOnly) {
                dataAddr = 0;
                dataSize = 0;
            }
            setColumnTopRows(q, slot, frameRowLo);
            if (dictId != 0) {
                // LAYOUT_DICT: data holds i32 codes per row (shift by frameRowLo * 4);
                // aux holds dict_aux entries indexed by code (must NOT be shifted by frameRowLo).
                if (frameRowLo > 0 && dataAddr != 0) {
                    final long dataShift = (long) frameRowLo << 2;
                    dataAddr -= dataShift;
                    dataSize += dataShift;
                }
                auxPageAddresses.set(q, rowGroupBuffers.getChunkAuxPtr(slot));
                auxPageSizes.set(q, rowGroupBuffers.getChunkAuxSize(slot));
            } else if (ColumnType.isVarSize(decodeType)) {
                long auxAddr = rowGroupBuffers.getChunkAuxPtr(slot);
                long auxSize = rowGroupBuffers.getChunkAuxSize(slot);
                if (frameRowLo > 0 && auxAddr != 0) {
                    final long auxShift = ColumnType.getDriver(decodeType).getAuxVectorOffset(frameRowLo);
                    auxAddr -= auxShift;
                    auxSize += auxShift;
                }
                auxPageAddresses.set(q, auxAddr);
                auxPageSizes.set(q, auxSize);
                if (!isAuxOnly && ColumnType.tagOf(decodeType) == ColumnType.VARCHAR_SLICE) {
                    final long base = (long) q << 1;
                    slicePages.set(base, rowGroupBuffers.getChunkSlicePagesPtr(slot));
                    slicePages.set(base + 1, rowGroupBuffers.getChunkSlicePagesCount(slot));
                }
            } else if (frameRowLo > 0 && dataAddr != 0) {
                final long dataShift = (long) frameRowLo << ColumnType.pow2SizeOf(decodeType);
                dataAddr -= dataShift;
                dataSize += dataShift;
            }
            pageAddresses.set(q, dataAddr);
            pageSizes.set(q, dataSize);
        }
    }

    private void remapRemainingColumns(int columnOffset, IntHashSet filterColumnIndexes) {
        final DirectIntList parquetColumns = resolver.getParquetColumns();
        final int readParquetColumnCount = resolver.getQueryToSlotCount();
        for (int q = 0; q < readParquetColumnCount; q++) {
            // Filter columns hold full data read by absolute index; never overwrite
            // them with the compacted buffer when a remaining column shares their
            // parquet column. Guard only: the optimizer keeps filters below
            // duplicating projections, so the late-mat frame has no duplicate today.
            if (filterColumnIndexes.contains(q)) {
                continue;
            }
            final int slot = resolver.getQueryToSlot(q);
            if (slot < 0) {
                continue; // Excluded from this decode pass; the previous decode set its address.
            }
            final int decodeType = parquetColumns.get(2L * slot + 1);
            final long dictId = rowGroupBuffers.getChunkDictId(columnOffset + slot);
            dictIds.set(q, dictId);
            final boolean isAuxOnly = rowGroupBuffers.isChunkAuxOnly(columnOffset + slot);
            auxOnlyFlags.set(q, isAuxOnly ? 1L : 0L);
            pageAddresses.set(q, isAuxOnly ? 0 : rowGroupBuffers.getChunkDataPtr(columnOffset + slot));
            pageSizes.set(q, isAuxOnly ? 0 : rowGroupBuffers.getChunkDataSize(columnOffset + slot));
            // A compacted column is read at the index of the filtered row, the row of its buffer.
            setColumnTopRows(q, columnOffset + slot, 0);
            if (dictId != 0 || ColumnType.isVarSize(decodeType)) {
                auxPageAddresses.set(q, rowGroupBuffers.getChunkAuxPtr(columnOffset + slot));
                auxPageSizes.set(q, rowGroupBuffers.getChunkAuxSize(columnOffset + slot));
                final long base = (long) q << 1;
                if (dictId == 0 && !isAuxOnly && ColumnType.tagOf(decodeType) == ColumnType.VARCHAR_SLICE) {
                    slicePages.set(base, rowGroupBuffers.getChunkSlicePagesPtr(columnOffset + slot));
                    slicePages.set(base + 1, rowGroupBuffers.getChunkSlicePagesCount(columnOffset + slot));
                } else {
                    slicePages.set(base, 0);
                    slicePages.set(base + 1, 0);
                }
            }
        }
    }

    // Takes ownership of the lease the just-completed decode acquired, if any.
    private void retainDecodeResource(ParquetDecoder decoder) {
        final long resource = decoder.takeDecodeResource();
        if (resource != 0) {
            decodeResources.add(resource);
        }
    }

    // Points query column q at the column-top runs of decode slot `slot`, whose buffer row 0
    // is frame row `frameRowLo`.
    private void setColumnTopRows(int q, int slot, int frameRowLo) {
        final long base = (long) PageFrameMemory.COLUMN_TOP_ROWS_STRIDE * q;
        columnTopRows.set(base, rowGroupBuffers.getChunkTopRowsPtr(slot));
        columnTopRows.set(base + 1, rowGroupBuffers.getChunkTopRowCount(slot));
        columnTopRows.set(base + 2, frameRowLo);
    }
}
