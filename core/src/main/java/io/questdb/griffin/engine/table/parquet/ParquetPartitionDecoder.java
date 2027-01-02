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

package io.questdb.griffin.engine.table.parquet;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.read.ExtentPlan;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Parquet partition decoder that decode row-groups from `data.parquet`
 * but relies on the {@code _pm} sidecar file for metadata.
 * <p>
 * Java owns all metadata via {@link ParquetMetaFileReader}. Rust is a stateless
 * decode engine that receives explicit parameters per decode call. This is the
 * table partition path — the {@code read_parquet()} SQL function uses the
 * separate {@link ParquetFileDecoder} which parses the parquet footer.
 */
public class ParquetPartitionDecoder implements ParquetDecoder, QuietCloseable {
    /**
     * Bit tag set on decode resource handles allocated by this class for local explicit-IO reads.
     * Bit 63 is guaranteed 0 on both 64-bit user-space {@link Unsafe#malloc} pointers and Enterprise
     * cold-storage {@code LeaseId} handles, so negative handles unambiguously identify local
     * explicit-IO resources that subclasses delegate to {@link #releaseDecodeResource(long)}.
     */
    public static final long LOCAL_RESOURCE_TAG = Long.MIN_VALUE;
    public static final int DEFAULT_PREFETCH_LOOKAHEAD_RGS = 2;
    public static final int PREFETCH_LOOKAHEAD_SUPPRESSED = -1;
    private static final AtomicLong GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_BYTES = new AtomicLong();
    private static final AtomicLong GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_CALLS = new AtomicLong();
    private static final AtomicLong GLOBAL_PAGE_INDEX_TAIL_PREFETCH_BYTES = new AtomicLong();
    private static final AtomicLong GLOBAL_PAGE_INDEX_TAIL_PREFETCH_CALLS = new AtomicLong();
    private static final long LOCAL_READ_GAP_BYTES = 64L * 1024;
    private static final long LOCAL_RESOURCE_HEADER_BYTES = 16;
    // Cap per-partition footer and page-index tail MADV_WILLNEED to avoid over-reading pathological/corrupt gaps.
    private static final long MAX_PAGE_INDEX_TAIL_PREFETCH_BYTES = 16L << 20;
    // 4 KiB-aligned < 2 GiB cap matching Files_read on POSIX/Windows so O_DIRECT stays aligned.
    private static final long MAX_READ_CHUNK_BYTES = 0x7FFF_F000L;
    private static final AtomicLong NEXT_LOCAL_FILE_ID = new AtomicLong(1);
    protected final ParquetMetaFileReader parquetMetaReader = new ParquetMetaFileReader();
    protected long allocator;
    protected long decodeContextPtr;
    // what a reader of the file has read of it and where that is, 0 for a mapped file
    protected long extentsAddr;
    protected long parquetAddr;
    protected long parquetMetaAddr;
    protected long parquetMetaSize;
    protected long parquetSize;
    private long boundPageIndexPtr;
    // tells a file that is not mapped from the one whose metadata had the same place in memory before
    private long fileId;
    private final Object handedLocalResourcesLock = new Object();
    private @Nullable LongList handedLocalResources;
    private @Nullable ObjList<MemoryTracker> handedLocalTrackers;
    private boolean isDecodeContextStale;
    private volatile boolean isFooterPrefetched;
    private boolean isLocalDirectIo;
    private @Nullable DirectLongList localChunks;
    private @Nullable LongList localExtentAddrs;
    private @Nullable ExtentPlan localExtentPlan;
    private long localFd = -1;
    private @Nullable FilesFacade localFilesFacade;
    private @Nullable Path localPath;
    private @Nullable LongList localRanges;
    private @Nullable LocalRangesView localRangesView;
    private long pendingLocalResource;
    private @Nullable MemoryTracker pendingLocalTracker;
    private int prefetchLookaheadRgs = DEFAULT_PREFETCH_LOOKAHEAD_RGS;

    public static boolean decodeNoNeedToDecodeFlag(long encodedIndex) {
        return (encodedIndex & 1) == 1;
    }

    public static int decodeRowGroupIndex(long encodedIndex) {
        return (int) ((encodedIndex >> 1) - 1);
    }

    public void classifyReadFailure(Throwable failure) {
        if (!isLocal() && !hasLocalFile() && parquetMetaAddr != 0 && failure instanceof CairoException e && Files.isErrnoFileDoesNotExist(e.getErrno())) {
            e.setSourceRetentionExpired(true);
        }
    }

    @Override
    public void close() {
        destroy();
    }

    /**
     * Decodes a row group. The {@code columns} list uses the same
     * {@code [parquet_column_index, column_type]} pair format as
     * {@link ParquetFileDecoder#decodeRowGroup(RowGroupBuffers, DirectIntList, int, int, int)} for compatibility with
     * {@code PageFrameMemoryPool}. The column type from Java is used for
     * Symbol->Varchar and Varchar->VarcharSlice overrides; the base type
     * comes from the {@code _pm} file.
     *
     * @param rowGroupBuffers output buffers
     * @param columns         [parquet_column_index, column_type] pairs
     * @param rowGroupIndex   row group to decode
     * @param rowLo           first row (inclusive) within the row group
     * @param rowHi           last row (exclusive) within the row group
     * @return decoded row count
     */
    public int decodeRowGroup(
            RowGroupBuffers rowGroupBuffers,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi
    ) {
        ensureDecodeContext();
        final int columnsSize = (int) (columns.size() >>> 1);
        if (hasLocalFile()) {
            final MemoryTracker tracker = rowGroupBuffers.getMemoryTracker();
            clearPendingLocalResource();
            final long rawResource = readLocalChunks(columns, columnsSize, rowGroupIndex, tracker);
            try {
                final int decoded = decodeRowGroupFromBuffersShim(
                        decodeContextPtr,
                        parquetMetaReader.getOrCreateNativeReaderPtr(),
                        rowGroupBuffers.ptr(),
                        columnsSize == 0 ? 0 : columns.getAddress(),
                        columnsSize,
                        rowGroupIndex,
                        columnsSize == 0 ? 0 : localChunks.getAddress(),
                        rowLo,
                        rowHi
                );
                pendingLocalResource = rawResource;
                pendingLocalTracker = rawResource != 0 ? tracker : null;
                return decoded;
            } catch (Throwable th) {
                freeLocalResource(rawResource, tracker);
                throw th;
            } finally {
                releaseLocalChunks();
            }
        }
        return decodeRowGroup(
                decodeContextPtr,
                parquetAddr,
                parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                rowGroupBuffers.ptr(),
                columns.getAddress(),
                columnsSize,
                rowGroupIndex,
                rowLo,
                rowHi
        );
    }

    /**
     * Decodes the row range through {@code progress}, which the decode context holds for the duration of the
     * decode, whatever source of column chunks the decode reads.
     */
    @Override
    public void decodeRowGroup(
            RowGroupBuffers rowGroupBuffers,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress
    ) {
        ensureDecodeContext();
        final long context = decodeContextPtr;
        progress.bind(context);
        try {
            decodeRowGroup(rowGroupBuffers, columns, rowGroupIndex, rowLo, rowHi);
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
    }

    @Override
    public void decodeRowGroup(
            RowGroupBuffers rowGroupBuffers,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData
    ) {
        decodeRowGroup(rowGroupBuffers, columns, rowGroupIndex, rowLo, rowHi, progress, allowBorrowedData, false);
    }

    @Override
    public void decodeRowGroup(
            RowGroupBuffers rowGroupBuffers,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean allowUnalignedBorrowedData
    ) {
        ensureDecodeContext();
        final long context = decodeContextPtr;
        final boolean isBorrowEnabled = allowBorrowedData && isLocal();
        final boolean isUnalignedEnabled = isBorrowEnabled && allowUnalignedBorrowedData;
        if (progress != null) {
            progress.bind(context);
        }
        try {
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, true);
            }
            if (isUnalignedEnabled) {
                setAllowUnalignedBorrowedData(context, true);
            }
            decodeRowGroup(rowGroupBuffers, columns, rowGroupIndex, rowLo, rowHi);
        } finally {
            if (isUnalignedEnabled) {
                setAllowUnalignedBorrowedData(context, false);
            }
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, false);
            }
            if (progress != null) {
                ParquetDecodeProgress.unbind(context);
            }
        }
    }

    /**
     * Measures the pages of the rows in the parquet file, see {@link ParquetDecoder#windowPageBytes}, as far as it has
     * read their headers; 0 for a decoder that fetches the column chunks as it decodes them.
     */
    @Override
    public long windowPageBytes(
            long allocator,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress
    ) {
        if (!isLocal()) {
            return 0;
        }
        ensureDecodeContext();
        final long context = decodeContextPtr;
        progress.bind(context);
        try {
            return windowPageBytes(
                    context,
                    parquetAddr,
                    parquetSize,
                    parquetMetaReader.getOrCreateNativeReaderPtr(),
                    allocator,
                    columns.getAddress(),
                    (int) (columns.size() >>> 1),
                    rowGroupIndex,
                    rowLo,
                    rowHi
            );
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
    }

    /**
     * Decode a contiguous run of whole row groups [rowGroupLo, rowGroupHi] (both
     * inclusive) into a single set of column buffers, as if they were one row group.
     * Used by the O3 parquet merge to deduplicate row groups joined by a shared
     * boundary timestamp together. Returns the total number of decoded rows.
     */
    public int decodeRowGroupRange(
            RowGroupBuffers rowGroupBuffers,
            DirectIntList columns,
            int rowGroupLo,
            int rowGroupHi
    ) {
        ensureDecodeContext();
        if (hasLocalFile()) {
            return decodeRowGroupRangeLocalFile(rowGroupBuffers, columns, rowGroupLo, rowGroupHi);
        }
        return decodeRowGroupRange(
                decodeContextPtr,
                parquetAddr,
                parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                rowGroupBuffers.ptr(),
                columns.getAddress(),
                (int) (columns.size() >>> 1),
                rowGroupLo,
                rowGroupHi
        );
    }

    public void decodeRowGroupWithRowFilter(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            DirectLongList filteredRows
    ) {
        decodeRowGroupWithRowFilter0(
                rowGroupBuffers,
                columnOffset,
                columns,
                rowGroupIndex,
                rowLo,
                rowHi,
                filteredRows.getAddress(),
                filteredRows.size()
        );
    }

    public void decodeRowGroupWithRowFilter(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount
    ) {
        decodeRowGroupWithRowFilter0(
                rowGroupBuffers,
                columnOffset,
                columns,
                rowGroupIndex,
                rowLo,
                rowHi,
                filteredRowsAddr,
                filteredRowsCount
        );
    }

    @Override
    public void decodeRowGroupWithRowFilter(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean allowBorrowedData
    ) {
        ensureDecodeContext();
        final long context = decodeContextPtr;
        final boolean isBorrowEnabled = allowBorrowedData && isLocal();
        try {
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, true);
            }
            decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, filteredRowsAddr, filteredRowsCount);
        } finally {
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, false);
            }
        }
    }

    /**
     * Decodes the filtered rows with the decode context set to copy their VARCHAR values out of the pages, and to
     * decode through {@code progress}, whatever source of column chunks the decode reads.
     */
    @Override
    public void decodeRowGroupPacked(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress
    ) {
        decodeRowGroupPacked(
                rowGroupBuffers,
                columnOffset,
                columns,
                rowGroupIndex,
                rowLo,
                rowHi,
                filteredRowsAddr,
                filteredRowsCount,
                isCopyingVarchars,
                progress,
                false
        );
    }

    @Override
    public void decodeRowGroupPacked(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData
    ) {
        ensureDecodeContext();
        final long context = decodeContextPtr;
        final boolean isBorrowEnabled = allowBorrowedData && isLocal();
        setCopiesVarcharSlices(context, isCopyingVarchars);
        if (progress != null) {
            progress.bind(context);
        }
        try {
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, true);
            }
            decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, filteredRowsAddr, filteredRowsCount);
        } finally {
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, false);
            }
            ParquetDecodeProgress.unbind(context);
            setCopiesVarcharSlices(context, false);
        }
    }

    public void decodeRowGroupWithRowFilterFillNulls(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            DirectLongList filteredRows
    ) {
        decodeRowGroupWithRowFilterFillNulls(
                rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi,
                filteredRows.getAddress(), filteredRows.size()
        );
    }

    public void decodeRowGroupWithRowFilterFillNulls(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount
    ) {
        ensureDecodeContext();
        final int columnsSize = (int) (columns.size() >>> 1);
        if (hasLocalFile()) {
            final MemoryTracker tracker = rowGroupBuffers.getMemoryTracker();
            clearPendingLocalResource();
            final long rawResource = readLocalChunks(columns, columnsSize, rowGroupIndex, tracker);
            try {
                decodeRowGroupWithRowFilterFillNullsFromBuffersShim(
                        decodeContextPtr,
                        parquetMetaReader.getOrCreateNativeReaderPtr(),
                        rowGroupBuffers.ptr(),
                        columnOffset,
                        columnsSize == 0 ? 0 : columns.getAddress(),
                        columnsSize,
                        rowGroupIndex,
                        columnsSize == 0 ? 0 : localChunks.getAddress(),
                        rowLo,
                        rowHi,
                        filteredRowsAddr,
                        filteredRowsCount
                );
                pendingLocalResource = rawResource;
                pendingLocalTracker = rawResource != 0 ? tracker : null;
            } catch (Throwable th) {
                freeLocalResource(rawResource, tracker);
                throw th;
            } finally {
                releaseLocalChunks();
            }
            return;
        }
        decodeRowGroupWithRowFilterFillNulls(
                decodeContextPtr, parquetAddr, parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                rowGroupBuffers.ptr(), columnOffset,
                columns.getAddress(), columnsSize,
                rowGroupIndex, rowLo, rowHi,
                filteredRowsAddr, filteredRowsCount
        );
    }

    @Override
    public void decodeRowGroupWithRowFilterFillNulls(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean allowBorrowedData
    ) {
        ensureDecodeContext();
        final long context = decodeContextPtr;
        final boolean isBorrowEnabled = allowBorrowedData && isLocal();
        try {
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, true);
            }
            decodeRowGroupWithRowFilterFillNulls(
                    rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi,
                    filteredRowsAddr, filteredRowsCount
            );
        } finally {
            if (isBorrowEnabled) {
                setAllowBorrowedData(context, false);
            }
        }
    }

    /**
     * Tests the rows on the dictionaries of the parquet file, see {@link ParquetDecoder#filterByDictionaries}; false for a
     * decoder that fetches the column chunks as it decodes them.
     */
    @Override
    public boolean filterByDictionaries(ParquetDictionaryFilter filter, long state, long share, int rowGroup, int rowLo, int rowHi,
                                        ParquetDecodeProgress progress, long initialKeptAddr, int initialKeptCount) {
        if (!isLocal()) {
            return false;
        }
        ensureDecodeContext();
        final long context = decodeContextPtr;
        progress.bind(context);
        try {
            filter.applyPartition(context, parquetAddr, parquetSize, parquetMetaReader.getOrCreateNativeReaderPtr(),
                    state, share, rowGroup, rowLo, rowHi, initialKeptAddr, initialKeptCount);
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
        return true;
    }

    @Override
    public boolean filterByDictionariesRf(ParquetDictionaryFilter filter, int rowGroup, int rowLo, int rowHi,
                                          ParquetDecodeProgress progress) {
        if (!isLocal()) {
            return false;
        }
        ensureDecodeContext();
        final long context = decodeContextPtr;
        progress.bind(context);
        try {
            filter.applyPartitionRf(context, parquetAddr, parquetSize, parquetMetaReader.getOrCreateNativeReaderPtr(), rowGroup, rowLo, rowHi);
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
        return true;
    }

    public long findRowGroupByTimestamp(
            long timestamp,
            long rowLo,
            long rowHi,
            int timestampColumnIndex
    ) {
        if (hasLocalFile()) {
            return findRowGroupByTimestampLocalFile(timestamp, rowLo, rowHi, timestampColumnIndex);
        }
        return findRowGroupByTimestamp(
                allocator,
                parquetAddr,
                parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                timestamp,
                rowLo,
                rowHi,
                timestampColumnIndex
        );
    }

    @Override
    public int getColumnCount() {
        return parquetMetaReader.getColumnCount();
    }

    @Override
    public int getColumnId(int columnIndex) {
        return parquetMetaReader.getColumnId(columnIndex);
    }

    @Override
    public int getColumnType(int columnIndex) {
        return parquetMetaReader.getColumnType(columnIndex);
    }

    /**
     * Returns the parquet file address (for cache invalidation and export).
     * Equivalent to {@link ParquetFileDecoder#getFileAddr()}.
     */
    public long getFileAddr() {
        return parquetAddr;
    }

    /**
     * Returns the parquet file size.
     * Equivalent to {@link ParquetFileDecoder#getFileSize()}.
     */
    public long getFileSize() {
        return parquetSize;
    }

    public long getParquetAddr() {
        return parquetAddr;
    }

    public long getParquetMetaAddr() {
        return parquetMetaAddr;
    }

    public long getParquetMetaSize() {
        return parquetMetaSize;
    }

    public long getParquetSize() {
        return parquetSize;
    }

    public boolean hasSymbolNulls(RowGroupBuffers rowGroupBuffers, DirectIntList columnIdsAndTypes, int parquetColumnIndex) {
        columnIdsAndTypes.clear();
        columnIdsAndTypes.add(parquetColumnIndex);
        columnIdsAndTypes.add(ColumnType.SYMBOL);
        for (int rowGroupIndex = 0, n = parquetMetaReader.getRowGroupCount(); rowGroupIndex < n; rowGroupIndex++) {
            if (parquetMetaReader.hasChunkNullCount(rowGroupIndex, parquetColumnIndex)) {
                if (parquetMetaReader.getChunkNullCount(rowGroupIndex, parquetColumnIndex) > 0) {
                    return true;
                }
                continue;
            }
            final long rowGroupSize = parquetMetaReader.getRowGroupSize(rowGroupIndex);
            decodeRowGroup(rowGroupBuffers, columnIdsAndTypes, rowGroupIndex, 0, (int) rowGroupSize);
            final long decodedRowCount = rowGroupBuffers.getChunkDataSize(0) / Integer.BYTES;
            if (decodedRowCount < rowGroupSize || Vect.countInt(rowGroupBuffers.getChunkDataPtr(0), decodedRowCount) < decodedRowCount) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isDecodeProgressSupported() {
        // Local explicit-file mode (ofLocalFile) fetches full column chunks per call without
        // DecodeProgress caching, so returning false prevents O(W) full row-group disk re-reads
        // while preserving DecodeProgress for mmap, FileExtents, and remote cold-storage subclasses.
        return !hasLocalFile();
    }

    /**
     * Has the reader of a file that is not mapped learn which bytes of it a decode of rows {@code [rowLo, rowHi)} of the
     * columns needs that it has not read, see {@link io.questdb.cairo.read.ChunkWindow}, or a decode of the
     * {@code rowCount} rows among them at {@code rowsAddr}, ascending offsets from {@code rowLo}, unless 0. The decode,
     * through {@code progress}, may start once none is missing; to tell the pages of the rows, their headers may have to be
     * read first. {@code allocator}: see
     * {@link #windowPageBytes(long, DirectIntList, int, int, int, ParquetDecodeProgress)}.
     */
    public void listMissing(
            long allocator,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long rowsAddr,
            long rowCount,
            ParquetDecodeProgress progress
    ) {
        assert extentsAddr != 0 : "a decoder of a mapped file misses nothing";
        ensureDecodeContext();
        final long context = decodeContextPtr;
        progress.bind(context);
        try {
            listMissing(
                    context,
                    parquetMetaReader.getOrCreateNativeReaderPtr(),
                    allocator,
                    columns.getAddress(),
                    (int) (columns.size() >>> 1),
                    rowGroupIndex,
                    rowLo,
                    rowHi,
                    rowsAddr,
                    rowCount
            );
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
    }

    @Override
    public long getRowGroupRows(int rowGroup) {
        return parquetMetaReader.getRowGroupSize(rowGroup);
    }

    public ParquetMetaFileReader metadata() {
        return parquetMetaReader;
    }

    public long getPageFrameFileId() {
        return fileId;
    }

    /**
     * Issues a non-blocking {@code MADV_WILLNEED} hint for the Parquet Thrift footer region
     * without parsing Thrift so a subsequent {@link #ensureMmapPageIndex()} hits warm OS page
     * cache without duplicating the footer {@code madvise()} call.
     *
     * @return {@code true} if a new footer prefetch hint was issued
     */
    public boolean prefetchMmapFooterOnly() {
        if (isFooterPrefetched || parquetMetaReader.hasAttemptedPageIndex()
                || !isMmapBacked() || parquetSize <= 0 || !parquetMetaReader.isOpen()) {
            return false;
        }
        synchronized (parquetMetaReader) {
            if (isFooterPrefetched || parquetMetaReader.hasAttemptedPageIndex()
                    || !isMmapBacked() || parquetSize <= 0 || !parquetMetaReader.isOpen()) {
                return false;
            }
            final long footerOff = parquetMetaReader.getParquetFooterOffset();
            final long footerLen = parquetMetaReader.getParquetFooterLength();
            if (footerOff < 0 || footerLen <= 0 || footerOff > parquetSize - footerLen) {
                return false;
            }
            isFooterPrefetched = true;
            prefetchMmapFooter(parquetAddr + footerOff, Math.min(footerLen, MAX_PAGE_INDEX_TAIL_PREFETCH_BYTES));
            return true;
        }
    }

    /**
     * Lazily parses the Parquet Thrift footer from the mmapped {@code data.parquet} region once
     * per partition decoder and attaches the shared {@code FilePageIndex} directory to
     * {@link #parquetMetaReader}. Returns the native pointer, or {@code 0} when absent/invalid.
     */
    public long ensureMmapPageIndex() {
        if (parquetMetaReader.hasAttemptedPageIndex()) {
            return parquetMetaReader.getPageIndexPtr();
        }
        if (!isMmapBacked() || parquetSize <= 0 || !parquetMetaReader.isOpen()) {
            return 0;
        }
        synchronized (parquetMetaReader) {
            if (parquetMetaReader.hasAttemptedPageIndex()) {
                return parquetMetaReader.getPageIndexPtr();
            }
            if (!isMmapBacked() || parquetSize <= 0 || !parquetMetaReader.isOpen()) {
                return 0;
            }
            final long footerOff = parquetMetaReader.getParquetFooterOffset();
            final long footerLen = parquetMetaReader.getParquetFooterLength();
            if (footerOff < 0 || footerLen <= 0 || footerOff > parquetSize - footerLen) {
                parquetMetaReader.markPageIndexAttempted();
                return 0;
            }
            if (!isFooterPrefetched) {
                isFooterPrefetched = true;
                prefetchMmapFooter(parquetAddr + footerOff, Math.min(footerLen, MAX_PAGE_INDEX_TAIL_PREFETCH_BYTES));
            }
            // TableReader owns this mmap decoder and caches the parsed FilePageIndex across queries until the reader
            // closes, so charge it under NATIVE_TABLE_READER rather than query-scoped NATIVE_PARQUET_PARTITION_DECODER.
            final long ptr = parquetMetaReader.createPageIndexFromFooter(
                    Unsafe.getNativeAllocator(MemoryTag.NATIVE_TABLE_READER),
                    parquetAddr + footerOff,
                    footerLen
            );
            if (ptr != 0) {
                try {
                    prefetchMmapPageIndexTail(footerOff);
                } finally {
                    parquetMetaReader.attachPageIndex(ptr);
                }
            } else {
                parquetMetaReader.markPageIndexAttempted();
            }
            return parquetMetaReader.getPageIndexPtr();
        }
    }

    public int pruneRowGroupPages(
            int rowGroupIndex,
            DirectLongList filters,
            long filterBufEnd,
            DirectLongList outRanges
    ) {
        return pruneRowGroupPagesWithRf(rowGroupIndex, filters, filterBufEnd, null, null, outRanges);
    }

    public int pruneRowGroupPagesWithRf(
            int rowGroupIndex,
            @Nullable DirectLongList filters,
            long filterBufEnd,
            @Nullable DirectLongList rfFilters,
            @Nullable DirectLongList outRfStats,
            DirectLongList outRanges
    ) {
        if (parquetAddr == 0 || parquetSize <= 0) {
            if (outRfStats != null) {
                outRfStats.clear();
            }
            return -1;
        }
        if (ensureMmapPageIndex() == 0) {
            if (outRfStats != null) {
                outRfStats.clear();
            }
            return -1;
        }
        return parquetMetaReader.pruneRowGroupPagesWithRf(
                rowGroupIndex,
                parquetSize,
                parquetAddr,
                null,
                0,
                filters,
                filterBufEnd,
                rfFilters,
                outRfStats,
                outRanges
        );
    }

    public int computeRgPageSlices(
            int rowGroupIndex,
            @Nullable DirectIntList projectedCols,
            int rowLo,
            int rowHi,
            int targetSlices,
            int minSliceRows,
            DirectLongList outRanges
    ) {
        if (parquetAddr == 0 || parquetSize <= 0 || ensureMmapPageIndex() == 0) {
            outRanges.clear();
            if (rowLo < rowHi) {
                outRanges.add(rowLo);
                outRanges.add(rowHi);
                return 1;
            }
            return 0;
        }
        return parquetMetaReader.computeRgPageSlices(
                rowGroupIndex,
                parquetSize,
                parquetAddr,
                projectedCols,
                rowLo,
                rowHi,
                targetSlices,
                minSliceRows,
                outRanges
        );
    }

    public boolean isSamePageFrameBinding(ParquetPartitionDecoder other) {
        return parquetMetaAddr == other.parquetMetaAddr && parquetMetaSize == other.parquetMetaSize
                && parquetAddr == other.parquetAddr && parquetSize == other.parquetSize
                && parquetMetaReader.getResolvedFileSize() == other.parquetMetaReader.getResolvedFileSize()
                && extentsAddr == other.extentsAddr && fileId == other.fileId
                && parquetMetaReader.getPageIndexPtr() == other.parquetMetaReader.getPageIndexPtr();
    }

    /**
     * Hot-path-only initialization. Use when the parquet file is mmapped
     * locally (write/restore/index/O3 callers).
     */
    public void of(long parquetMetaAddr, long parquetMetaSize, long parquetAddr, long parquetSize, int memoryTag) {
        destroy();
        try {
            this.parquetMetaAddr = parquetMetaAddr;
            this.parquetMetaSize = parquetMetaSize;
            this.parquetAddr = parquetAddr;
            this.parquetSize = parquetSize;
            this.allocator = Unsafe.getNativeAllocator(memoryTag);
            this.parquetMetaReader.of(parquetMetaAddr, parquetMetaSize);
            if (!this.parquetMetaReader.resolveFooter(parquetSize)) {
                throw CairoException.critical(0).put("could not resolve _pm footer");
            }
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    public void of(long parquetMetaAddr, long parquetMetaSize, long parquetAddr, long parquetSize, TableToken table, int partitionBy, int timestampType, long timestamp, int memoryTag) {
        of(parquetMetaAddr, parquetMetaSize, parquetAddr, parquetSize, table, partitionBy, timestampType, timestamp, memoryTag, 0);
    }

    /**
     * Borrows the pinned partition state for the same lifetime as the metadata mapping.
     */
    public void of(long parquetMetaAddr, long parquetMetaSize, long parquetAddr, long parquetSize, TableToken table, int partitionBy, int timestampType, long timestamp, int memoryTag, long partitionState) {
        of(parquetMetaAddr, parquetMetaSize, parquetAddr, parquetSize, memoryTag);
    }

    /**
     * Initializes the decoder with {@code ParquetMetaFileReader} and parquet file regions.
     *
     * @param reader      parquet metadata file reader with the footer already resolved
     * @param parquetAddr base address of the mmapped parquet file
     * @param parquetSize size of the mmapped parquet file
     * @param memoryTag   memory tag for native allocations
     */
    public void of(ParquetMetaFileReader reader, long parquetAddr, long parquetSize, int memoryTag) {
        resetForRebind();
        try {
            this.parquetMetaAddr = reader.getAddr();
            this.parquetMetaSize = reader.getFileSize();
            this.parquetAddr = parquetAddr;
            this.parquetSize = parquetSize;
            this.allocator = Unsafe.getNativeAllocator(memoryTag);
            this.parquetMetaReader.of(reader);
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    /**
     * Creates a shallow copy that shares mmapped regions with the source.
     * Each copy gets its own DecodeContext for thread-safe decoding and its
     * own {@link ParquetMetaFileReader} (with its own lazy native handle).
     * The source must remain valid for the lifetime of this instance — the
     * underlying mmap must outlive both the source and the copy.
     */
    public void of(ParquetPartitionDecoder other) {
        resetForRebind();
        try {
            this.parquetMetaAddr = other.parquetMetaAddr;
            this.parquetMetaSize = other.parquetMetaSize;
            this.parquetAddr = other.parquetAddr;
            this.parquetSize = other.parquetSize;
            this.extentsAddr = other.extentsAddr;
            this.fileId = other.fileId;
            this.allocator = other.allocator;
            this.isFooterPrefetched = other.isFooterPrefetched;
            this.parquetMetaReader.of(other.parquetMetaReader);
            if (other.localFilesFacade != null && other.localPath != null) {
                this.localFilesFacade = other.localFilesFacade;
                this.isLocalDirectIo = other.isLocalDirectIo;
                if (this.localPath == null) {
                    this.localPath = new Path();
                }
                this.localPath.of(other.localPath);
            }
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    /**
     * Initializes the decoder for a local parquet file read through explicit file I/O
     * ({@code io} or {@code direct_io}) without mapping {@code data.parquet}.
     */
    public void ofLocalFile(
            ParquetMetaFileReader reader,
            FilesFacade ff,
            Utf8Sequence localPath,
            long parquetSize,
            boolean isDirectIo,
            int memoryTag
    ) {
        resetForRebind();
        try {
            this.parquetMetaAddr = reader.getAddr();
            this.parquetMetaSize = reader.getFileSize();
            this.parquetMetaReader.of(reader);
            initLocalFileCommon(ff, parquetSize, isDirectIo, memoryTag);
            this.localPath.of(localPath);
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    /**
     * Initializes the decoder for a local parquet file read through explicit file I/O
     * ({@code io} or {@code direct_io}) from mapped {@code _pm} metadata bytes.
     */
    public void ofLocalFile(
            long parquetMetaAddr,
            long parquetMetaSize,
            FilesFacade ff,
            CharSequence localPath,
            long parquetSize,
            boolean isDirectIo,
            int memoryTag
    ) {
        resetForRebind();
        try {
            this.parquetMetaAddr = parquetMetaAddr;
            this.parquetMetaSize = parquetMetaSize;
            this.parquetMetaReader.of(parquetMetaAddr, parquetMetaSize);
            if (!this.parquetMetaReader.resolveFooter(parquetSize)) {
                throw CairoException.critical(0).put("could not resolve _pm footer");
            }
            initLocalFileCommon(ff, parquetSize, isDirectIo, memoryTag);
            this.localPath.of(localPath);
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    @Override
    public void releaseDecodeResource(long resource) {
        if (resource == 0) {
            return;
        }
        MemoryTracker tracker = null;
        synchronized (handedLocalResourcesLock) {
            if (handedLocalResources != null) {
                for (int i = handedLocalResources.size() - 1; i >= 0; i--) {
                    if (handedLocalResources.getQuick(i) == resource) {
                        tracker = handedLocalTrackers.getQuick(i);
                        handedLocalResources.removeIndex(i);
                        handedLocalTrackers.remove(i);
                        break;
                    }
                }
            }
        }
        freeLocalResource(resource, tracker);
    }

    @Override
    public long takeDecodeResource() {
        final long resource = pendingLocalResource;
        final MemoryTracker tracker = pendingLocalTracker;
        pendingLocalResource = 0;
        pendingLocalTracker = null;
        if (resource != 0 && tracker != null) {
            synchronized (handedLocalResourcesLock) {
                if (handedLocalResources == null) {
                    handedLocalResources = new LongList(4);
                    handedLocalTrackers = new ObjList<>(4);
                }
                handedLocalResources.add(resource);
                handedLocalTrackers.add(tracker);
            }
        }
        return resource;
    }

    /**
     * Initializes the decoder for a file that is not mapped, whose bytes a reader reads into the extents at
     * {@code extentsAddr} before the calls that take them, see {@link io.questdb.cairo.read.ChunkWindow}.
     *
     * @param reader      parquet metadata file reader with the footer already resolved
     * @param parquetSize size of the parquet file
     * @param extentsAddr address of the extents of the file, which the reader keeps for the lifetime of this instance
     * @param fileId      tells the file from the others that the caller reads
     * @param memoryTag   memory tag for native allocations
     */
    public void ofExtents(ParquetMetaFileReader reader, long parquetSize, long extentsAddr, long fileId, int memoryTag) {
        resetForRebind();
        try {
            this.parquetMetaAddr = reader.getAddr();
            this.parquetMetaSize = reader.getFileSize();
            this.parquetAddr = 0;
            this.parquetSize = parquetSize;
            this.extentsAddr = extentsAddr;
            this.fileId = fileId;
            this.allocator = Unsafe.getNativeAllocator(memoryTag);
            this.prefetchLookaheadRgs = 0;
            this.parquetMetaReader.of(reader);
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    /**
     * Releases the current metadata and file bindings while preserving the warm native
     * {@code DecodeContext} (decompression scratch buffers and ZSTD context) for reuse on the
     * next {@code of*} / {@link #ofExtents} call. Callers must still invoke {@link #close()} to
     * free the native {@code DecodeContext}.
     */
    public void detachForReuse() {
        resetForRebind();
    }

    @TestOnly
    public long getDecodeContextPtr() {
        return decodeContextPtr;
    }

    public long rowGroupMaxTimestamp(int rowGroupIndex, int timestampColumnIndex) {
        return parquetMetaReader.getRowGroupMaxTimestamp(rowGroupIndex, timestampColumnIndex);
    }

    public long rowGroupMinTimestamp(int rowGroupIndex, int timestampColumnIndex) {
        return parquetMetaReader.getRowGroupMinTimestamp(rowGroupIndex, timestampColumnIndex);
    }

    protected static int decodeRowGroupFromBuffersShim(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            long chunksPtr,
            int rowLo,
            int rowHi
    ) {
        return decodeRowGroupFromBuffers(decodeContextPtr, parquetMetaReaderPtr, rowGroupBufsPtr, columnsPtr,
                columnCount, rowGroupIndex, chunksPtr, rowLo, rowHi);
    }

    protected static void decodeRowGroupWithRowFilterFillNullsFromBuffersShim(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            long chunksPtr,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) {
        decodeRowGroupWithRowFilterFillNullsFromBuffers(decodeContextPtr, parquetMetaReaderPtr, rowGroupBufsPtr, columnOffset,
                columnsPtr, columnCount, rowGroupIndex, chunksPtr, rowLo, rowHi, filteredRowsPtr, filteredRowsSize);
    }

    protected static void decodeRowGroupWithRowFilterFromBuffersShim(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            long chunksPtr,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) {
        decodeRowGroupWithRowFilterFromBuffers(decodeContextPtr, parquetMetaReaderPtr, rowGroupBufsPtr, columnOffset,
                columnsPtr, columnCount, rowGroupIndex, chunksPtr, rowLo, rowHi, filteredRowsPtr, filteredRowsSize);
    }

    protected void ensureDecodeContext() {
        final long pageIndexPtr = parquetMetaReader.getPageIndexPtr();
        if (decodeContextPtr == 0) {
            decodeContextPtr = ParquetFileDecoder.createDecodeContext(parquetAddr, parquetSize);
            if (extentsAddr != 0) {
                setExtents(decodeContextPtr, extentsAddr);
            } else if (prefetchLookaheadRgs != DEFAULT_PREFETCH_LOOKAHEAD_RGS) {
                setPrefetchLookaheadRgs(decodeContextPtr, prefetchLookaheadRgs);
            }
            if (pageIndexPtr != 0) {
                setPageIndex(decodeContextPtr, pageIndexPtr);
            }
            boundPageIndexPtr = pageIndexPtr;
            isDecodeContextStale = false;
        } else if (isDecodeContextStale) {
            ParquetFileDecoder.rebindDecodeContext(
                    decodeContextPtr,
                    parquetAddr,
                    parquetSize,
                    extentsAddr,
                    pageIndexPtr,
                    prefetchLookaheadRgs
            );
            boundPageIndexPtr = pageIndexPtr;
            isDecodeContextStale = false;
        } else if (pageIndexPtr != boundPageIndexPtr) {
            setPageIndex(decodeContextPtr, pageIndexPtr);
            boundPageIndexPtr = pageIndexPtr;
        }
    }

    /**
     * Whether this decoder reads a local file via explicit file I/O descriptors rather than mmap.
     */
    protected final boolean hasLocalFile() {
        return parquetAddr == 0 && extentsAddr == 0 && localFilesFacade != null;
    }

    /**
     * Whether the calls find the bytes of the file in memory: the file is mapped, or a reader read them. Otherwise the
     * decoder fetches the column chunks as it decodes them.
     */
    protected final boolean isLocal() {
        return parquetAddr != 0 || extentsAddr != 0;
    }

    /**
     * Whether this decoder is backed by any local source (mmap, pre-read extents, or explicit local file I/O)
     * rather than remote cold storage.
     */
    protected final boolean isLocalBacking() {
        return parquetAddr != 0 || extentsAddr != 0 || localFilesFacade != null;
    }

    /**
     * Hook invoked at the start of {@link #resetForRebind()} so subclasses can release
     * subclass-owned decode leases and partition bindings before any rebind (including
     * {@link #ofLocalFile}).
     */
    protected void onBeforeRebind() {
    }

    private static native int decodeRowGroup(
            long decodeContextPtr,
            long parquetFilePtr,
            long parquetFileSize,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            int rowLo,
            int rowHi
    ) throws CairoException;

    private static native long windowPageBytes(
            long decodeContextPtr,
            long parquetFilePtr,
            long parquetFileSize,
            long parquetMetaReaderPtr,
            long allocator,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            int rowLo,
            int rowHi
    ) throws CairoException;

    private static native int decodeRowGroupRange(
            long decodeContextPtr,
            long parquetFilePtr,
            long parquetFileSize,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            long columnsPtr,
            int columnCount,
            int rowGroupLo,
            int rowGroupHi
    ) throws CairoException;

    private static native int decodeRowGroupFromBuffers(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            long chunksPtr,
            int rowLo,
            int rowHi
    ) throws CairoException;

    private static native int decodeRowGroupRangeStepFromBuffers(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            long chunksPtr,
            int priorDecodedRows,
            boolean isFirst,
            boolean isLast
    ) throws CairoException;

    private static native void decodeRowGroupWithRowFilter(
            long decodeContextPtr,
            long parquetFilePtr,
            long parquetFileSize,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) throws CairoException;

    private static native void decodeRowGroupWithRowFilterFillNulls(
            long decodeContextPtr,
            long parquetFilePtr,
            long parquetFileSize,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) throws CairoException;

    private static native void decodeRowGroupWithRowFilterFillNullsFromBuffers(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            long chunksPtr,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) throws CairoException;

    private static native void decodeRowGroupWithRowFilterFromBuffers(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long rowGroupBufsPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            long chunksPtr,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) throws CairoException;

    private static native long findRowGroupByTimestamp(
            long allocator,
            long parquetFilePtr,
            long parquetFileSize,
            long parquetMetaReaderPtr,
            long timestamp,
            long rowLo,
            long rowHi,
            int timestampColumnIndex
    ) throws CairoException;

    private static native void listMissing(
            long decodeContextPtr,
            long parquetMetaReaderPtr,
            long allocator,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long rowsPtr,
            long rowCount
    ) throws CairoException;

    @Override
    public void setAuxOnlyColumns(@Nullable DirectLongList words) {
        if (words != null && words.size() > 0) {
            ensureDecodeContext();
            setAuxOnlyColumns(decodeContextPtr, words.getAddress(), (int) words.size());
        } else if (decodeContextPtr != 0) {
            setAuxOnlyColumns(decodeContextPtr, 0, 0);
        }
    }

    @Override
    public void setDictColumns(@Nullable DirectLongList words) {
        if (words != null && words.size() > 0) {
            ensureDecodeContext();
            setDictColumns(decodeContextPtr, words.getAddress(), (int) words.size());
        } else if (decodeContextPtr != 0) {
            setDictColumns(decodeContextPtr, 0, 0);
        }
    }

    @Override
    public boolean isMmapBacked() {
        return parquetAddr != 0 && extentsAddr == 0;
    }

    @Override
    public int getRowGroupCount() {
        return parquetMetaReader.getRowGroupCount();
    }

    @Override
    public long getRowGroupColumnsCompressedBytes(int rowGroupIndex, DirectIntList columns) {
        final int rgCount = parquetMetaReader.getRowGroupCount();
        if (rowGroupIndex < 0 || rowGroupIndex >= rgCount) {
            return -1L;
        }
        final int colCount = parquetMetaReader.getColumnCount();
        long sum = 0L;
        for (long i = 0, n = columns.size(); i < n; i += 2) {
            final int colIdx = columns.get(i);
            if (colIdx >= 0 && colIdx < colCount) {
                final long sz = parquetMetaReader.getChunkSize(rowGroupIndex, colIdx);
                if (sz > 0) {
                    sum = sum > Long.MAX_VALUE - sz ? Long.MAX_VALUE : sum + sz;
                }
            }
        }
        return sum;
    }

    @Override
    public long prefetchRowGroupRange(DirectIntList columns, int rgLo, int rgHi, long maxBytes, boolean isBackward) {
        if (!isMmapBacked() || columns.size() == 0 || rgLo >= rgHi || maxBytes <= 0) {
            return 0L;
        }
        return prefetchRowGroupRange(
                parquetAddr,
                parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                columns.getAddress(),
                (int) (columns.size() >>> 1),
                rgLo,
                rgHi,
                maxBytes,
                isBackward
        );
    }

    @Override
    public void setPrefetchLookaheadRgs(int maxLookaheadRgs) {
        if (extentsAddr != 0) {
            return;
        }
        if (prefetchLookaheadRgs != maxLookaheadRgs) {
            prefetchLookaheadRgs = maxLookaheadRgs;
            if (decodeContextPtr != 0 && !isDecodeContextStale) {
                setPrefetchLookaheadRgs(decodeContextPtr, maxLookaheadRgs);
            }
        }
    }

    @TestOnly
    public static long getGlobalPageIndexFooterPrefetchBytes() {
        return GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_BYTES.get();
    }

    @TestOnly
    public static long getGlobalPageIndexFooterPrefetchCalls() {
        return GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_CALLS.get();
    }

    @TestOnly
    public static long getGlobalPageIndexTailPrefetchBytes() {
        return GLOBAL_PAGE_INDEX_TAIL_PREFETCH_BYTES.get();
    }

    @TestOnly
    public static long getGlobalPageIndexTailPrefetchCalls() {
        return GLOBAL_PAGE_INDEX_TAIL_PREFETCH_CALLS.get();
    }

    @TestOnly
    public static void resetGlobalPageIndexPrefetchCounters() {
        GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_CALLS.set(0);
        GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_BYTES.set(0);
        GLOBAL_PAGE_INDEX_TAIL_PREFETCH_CALLS.set(0);
        GLOBAL_PAGE_INDEX_TAIL_PREFETCH_BYTES.set(0);
    }

    @TestOnly
    public static native long getPartialDecompressedBytes();

    @TestOnly
    public static native long getPartialSkippedBytes();

    public static native void setAllowBorrowedData(long decodeContextPtr, boolean allow);

    public static native void setAllowUnalignedBorrowedData(long decodeContextPtr, boolean allow);

    public static native void setAuxOnlyColumns(long decodeContextPtr, long wordsAddr, int wordCount);

    public static native void setDictColumns(long decodeContextPtr, long wordsAddr, int wordCount);

    public static native void setPrefetchLookaheadRgs(long decodeContextPtr, int maxLookaheadRgs);

    private static native long prefetchRowGroupRange(
            long parquetFilePtr,
            long parquetFileSize,
            long parquetMetaReaderPtr,
            long columnsPtr,
            int columnCount,
            int rgLo,
            int rgHi,
            long maxBytes,
            boolean isBackward
    );

    static native void setCopiesVarcharSlices(long decodeContextPtr, boolean isCopying);

    static native void setExtents(long decodeContextPtr, long extentsPtr);

    private static native void setPageIndex(long decodeContextPtr, long pageIndexPtr);

    private static void freeLocalResource(long resource, @Nullable MemoryTracker tracker) {
        if (resource != 0) {
            final long rawAddr = resource & ~LOCAL_RESOURCE_TAG;
            final long rawSize = Unsafe.getLong(rawAddr);
            Unsafe.free(rawAddr, rawSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, tracker);
        }
    }

    private static void prefetchMmapFooter(long address, long len) {
        if (address != 0 && len > 0) {
            GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_CALLS.incrementAndGet();
            GLOBAL_PAGE_INDEX_FOOTER_PREFETCH_BYTES.addAndGet(len);
            Files.madviseWillNeed(address, len);
        }
    }

    private void prefetchMmapPageIndexTail(long footerOff) {
        if (!isMmapBacked() || footerOff <= 0 || footerOff > parquetSize) {
            return;
        }
        long maxChunkEnd = 0;
        final int rgCount = parquetMetaReader.getRowGroupCount();
        final int colCount = parquetMetaReader.getColumnCount();
        for (int rg = 0; rg < rgCount; rg++) {
            for (int c = 0; c < colCount; c++) {
                final long off = parquetMetaReader.getChunkOffset(rg, c);
                final long sz = parquetMetaReader.getChunkSize(rg, c);
                if (off > 0 && sz > 0 && off <= footerOff && sz <= footerOff - off) {
                    final long end = off + sz;
                    if (end > maxChunkEnd) {
                        maxChunkEnd = end;
                    }
                }
            }
        }
        if (maxChunkEnd > 0 && maxChunkEnd < footerOff) {
            final long tailStart = Math.max(maxChunkEnd, footerOff - MAX_PAGE_INDEX_TAIL_PREFETCH_BYTES);
            final long tailLen = footerOff - tailStart;
            if (tailLen > 0) {
                GLOBAL_PAGE_INDEX_TAIL_PREFETCH_CALLS.incrementAndGet();
                GLOBAL_PAGE_INDEX_TAIL_PREFETCH_BYTES.addAndGet(tailLen);
                Files.madviseWillNeed(parquetAddr + tailStart, tailLen);
            }
        }
    }

    private void decodeRowGroupWithRowFilter0(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount
    ) {
        ensureDecodeContext();
        final int columnsSize = (int) (columns.size() >>> 1);
        if (hasLocalFile()) {
            final MemoryTracker tracker = rowGroupBuffers.getMemoryTracker();
            clearPendingLocalResource();
            final long rawResource = readLocalChunks(columns, columnsSize, rowGroupIndex, tracker);
            try {
                decodeRowGroupWithRowFilterFromBuffersShim(
                        decodeContextPtr,
                        parquetMetaReader.getOrCreateNativeReaderPtr(),
                        rowGroupBuffers.ptr(),
                        columnOffset,
                        columnsSize == 0 ? 0 : columns.getAddress(),
                        columnsSize,
                        rowGroupIndex,
                        columnsSize == 0 ? 0 : localChunks.getAddress(),
                        rowLo,
                        rowHi,
                        filteredRowsAddr,
                        filteredRowsCount
                );
                pendingLocalResource = rawResource;
                pendingLocalTracker = rawResource != 0 ? tracker : null;
            } catch (Throwable th) {
                freeLocalResource(rawResource, tracker);
                throw th;
            } finally {
                releaseLocalChunks();
            }
            return;
        }
        decodeRowGroupWithRowFilter(
                decodeContextPtr, parquetAddr, parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                rowGroupBuffers.ptr(), columnOffset,
                columns.getAddress(), columnsSize,
                rowGroupIndex, rowLo, rowHi,
                filteredRowsAddr, filteredRowsCount
        );
    }

    private void resetForRebind() {
        resetForRebind(false);
    }

    private void resetForRebind(boolean isDestroying) {
        onBeforeRebind();
        clearPendingLocalResource();
        if (localFd != -1 && localFilesFacade != null) {
            localFilesFacade.close(localFd);
            localFd = -1;
        }
        if (localChunks != null) {
            localChunks.close();
        }
        localFilesFacade = null;
        isLocalDirectIo = false;
        if (decodeContextPtr != 0) {
            if (isDestroying) {
                ParquetFileDecoder.destroyDecodeContext(decodeContextPtr);
                decodeContextPtr = 0;
                isDecodeContextStale = false;
            } else {
                isDecodeContextStale = true;
            }
        }
        boundPageIndexPtr = 0;
        isFooterPrefetched = false;
        parquetMetaReader.clear();
        parquetMetaAddr = 0;
        parquetMetaSize = 0;
        parquetAddr = 0;
        parquetSize = 0;
        extentsAddr = 0;
        fileId = 0;
        prefetchLookaheadRgs = DEFAULT_PREFETCH_LOOKAHEAD_RGS;
    }

    private void destroy() {
        resetForRebind(true);
        if (localChunks != null) {
            localChunks = Misc.free(localChunks);
        }
        localPath = Misc.free(localPath);
    }

    private void initLocalFileCommon(FilesFacade ff, long parquetSize, boolean isDirectIo, int memoryTag) {
        this.parquetAddr = 0;
        this.parquetSize = parquetSize;
        this.allocator = Unsafe.getNativeAllocator(memoryTag);
        this.localFilesFacade = ff;
        this.isLocalDirectIo = isDirectIo;
        if (this.localPath == null) {
            this.localPath = new Path();
        }
        this.fileId = -NEXT_LOCAL_FILE_ID.getAndIncrement();
    }

    private int decodeRowGroupRangeLocalFile(
            RowGroupBuffers rowGroupBuffers,
            DirectIntList columns,
            int rowGroupLo,
            int rowGroupHi
    ) {
        final int rgCount = parquetMetaReader.getRowGroupCount();
        if (rowGroupLo < 0 || rowGroupHi < rowGroupLo || rowGroupHi >= rgCount) {
            throw CairoException.critical(0)
                    .put("parquet row group range out of bounds [rowGroupLo=").put(rowGroupLo)
                    .put(", rowGroupHi=").put(rowGroupHi)
                    .put(", rowGroupCount=").put(rgCount).put(']');
        }
        if (rowGroupLo == rowGroupHi) {
            final int rows = Math.toIntExact(parquetMetaReader.getRowGroupSize(rowGroupLo));
            return decodeRowGroup(rowGroupBuffers, columns, rowGroupLo, 0, rows);
        }
        final int columnsSize = (int) (columns.size() >>> 1);
        final MemoryTracker tracker = rowGroupBuffers.getMemoryTracker();
        final long nativeReaderPtr = parquetMetaReader.getOrCreateNativeReaderPtr();
        clearPendingLocalResource();
        int totalDecoded = 0;
        for (int rg = rowGroupLo; rg <= rowGroupHi; rg++) {
            final boolean isFirst = rg == rowGroupLo;
            final boolean isLast = rg == rowGroupHi;
            final long rawResource = readLocalChunks(columns, columnsSize, rg, tracker);
            try {
                final int stepDecoded = decodeRowGroupRangeStepFromBuffers(
                        decodeContextPtr,
                        nativeReaderPtr,
                        rowGroupBuffers.ptr(),
                        columnsSize == 0 ? 0 : columns.getAddress(),
                        columnsSize,
                        rg,
                        columnsSize == 0 ? 0 : localChunks.getAddress(),
                        totalDecoded,
                        isFirst,
                        isLast
                );
                totalDecoded = Math.addExact(totalDecoded, stepDecoded);
                if (isLast) {
                    pendingLocalResource = rawResource;
                    pendingLocalTracker = rawResource != 0 ? tracker : null;
                } else {
                    freeLocalResource(rawResource, tracker);
                }
            } catch (Throwable th) {
                freeLocalResource(rawResource, tracker);
                throw th;
            } finally {
                releaseLocalChunks();
            }
        }
        return totalDecoded;
    }

    private long decodeTimestampFromLoadedChunk(
            RowGroupBuffers tmpBufs,
            DirectIntList tmpCols,
            int rowGroupIndex,
            int row
    ) {
        decodeRowGroupFromBuffersShim(
                decodeContextPtr,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                tmpBufs.ptr(),
                tmpCols.getAddress(),
                1,
                rowGroupIndex,
                localChunks.getAddress(),
                row,
                row + 1
        );
        final long dataPtr = tmpBufs.getChunkDataPtr(0);
        if (dataPtr == 0 || tmpBufs.getChunkDataSize(0) < Long.BYTES) {
            throw CairoException.critical(0)
                    .put("could not decode timestamp from local parquet file [rowGroup=").put(rowGroupIndex)
                    .put(", row=").put(row).put(']');
        }
        return Unsafe.getLong(dataPtr);
    }

    private long ensureLocalFd() {
        if (localFd == -1) {
            assert localFilesFacade != null && localPath != null;
            final long openedFd = isLocalDirectIo
                    ? localFilesFacade.openRODirect(localPath.$())
                    : localFilesFacade.openRONoCache(localPath.$());
            if (openedFd < 0) {
                throw CairoException.critical(localFilesFacade.errno())
                        .put("could not open local parquet file [path=").put(localPath).put(']');
            }
            if (!isLocalDirectIo) {
                // Parquet interleaves column chunks per row group; disable blind kernel readahead
                // so explicit preads do not drag unprojected adjacent columns off disk while keeping
                // OS page cache hits intact.
                try {
                    localFilesFacade.fadvise(openedFd, 0, 0, Files.POSIX_FADV_RANDOM);
                } catch (Throwable th) {
                    if (!localFilesFacade.close(openedFd)) {
                        Misc.foldCleanupFailure(
                                th,
                                CairoException.critical(localFilesFacade.errno())
                                        .put("could not close local parquet file [path=").put(localPath)
                                        .put(", fd=").put(openedFd).put(']')
                        );
                    }
                    throw th;
                }
            }
            localFd = openedFd;
        }
        return localFd;
    }

    private long findRowGroupByTimestampLocalFile(
            long timestamp,
            long rowLo,
            long rowHi,
            int timestampColumnIndex
    ) {
        final int rowGroupCount = parquetMetaReader.getRowGroupCount();
        final int colCount = parquetMetaReader.getColumnCount();
        if (timestampColumnIndex < 0 || timestampColumnIndex >= colCount) {
            throw CairoException.critical(0)
                    .put("timestamp column index out of range [index=").put(timestampColumnIndex)
                    .put(", columnCount=").put(colCount).put(']');
        }
        RowGroupBuffers tmpBufs = null;
        DirectIntList tmpCols = null;
        try {
            long rowCount = 0;
            for (int rgIdx = 0; rgIdx < rowGroupCount; rgIdx++) {
                final long numRows = parquetMetaReader.getRowGroupSize(rgIdx);
                if (numRows == 0) {
                    continue;
                }
                if (rowHi < Long.MAX_VALUE && rowHi + 1 < rowCount) {
                    break;
                }
                final long rowCountEnd = Math.addExact(rowCount, numRows);
                if (rowLo < rowCountEnd) {
                    final boolean hasMin = parquetMetaReader.hasInlinedMinStat(rgIdx, timestampColumnIndex);
                    if (hasMin && timestamp < parquetMetaReader.getRowGroupMinTimestamp(rgIdx, timestampColumnIndex)) {
                        return ((long) rgIdx << 1) | 1L;
                    }
                    final boolean hasMax = parquetMetaReader.hasInlinedMaxStat(rgIdx, timestampColumnIndex);
                    long rawResource = 0;
                    try {
                        if (!hasMin || !hasMax) {
                            ensureDecodeContext();
                            if (tmpBufs == null) {
                                tmpBufs = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                tmpCols = new DirectIntList(2, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                tmpCols.add(timestampColumnIndex);
                                tmpCols.add(parquetMetaReader.getColumnType(timestampColumnIndex));
                            }
                            rawResource = readLocalChunks(tmpCols, 1, rgIdx, null);
                        }
                        if (!hasMin) {
                            final long minValue = decodeTimestampFromLoadedChunk(tmpBufs, tmpCols, rgIdx, 0);
                            if (timestamp < minValue) {
                                return ((long) rgIdx << 1) | 1L;
                            }
                        }
                        final long maxValue = hasMax
                                ? parquetMetaReader.getRowGroupMaxTimestamp(rgIdx, timestampColumnIndex)
                                : decodeTimestampFromLoadedChunk(tmpBufs, tmpCols, rgIdx, (int) (numRows - 1));
                        if (timestamp < maxValue) {
                            return ((long) rgIdx + 1L) << 1;
                        }
                    } finally {
                        if (rawResource != 0) {
                            freeLocalResource(rawResource, null);
                            releaseLocalChunks();
                        }
                    }
                }
                rowCount = rowCountEnd;
            }
            return ((long) rowGroupCount << 1) | 1L;
        } finally {
            Misc.free(tmpCols);
            Misc.free(tmpBufs);
        }
    }

    private void releaseLocalChunks() {
        if (localChunks != null) {
            localChunks.clear();
        }
    }

    private void readExtentTailBuffered(long dst, long alignedLo, long requiredHi, long initialTotalRead) {
        final long bufferedFd = localFilesFacade.openRONoCache(localPath.$());
        if (bufferedFd < 0) {
            throw CairoException.critical(localFilesFacade.errno())
                    .put("could not open local parquet file for buffered fallback [path=").put(localPath).put(']');
        }
        try {
            long totalRead = initialTotalRead;
            while (alignedLo + totalRead < requiredHi) {
                final long remaining = requiredHi - (alignedLo + totalRead);
                final long toRead = Math.min(remaining, MAX_READ_CHUNK_BYTES);
                final long n = localFilesFacade.read(bufferedFd, dst + totalRead, toRead, alignedLo + totalRead);
                if (n <= 0) {
                    throw CairoException.critical(n < 0 ? localFilesFacade.errno() : 0)
                            .put("could not read local parquet file [path=").put(localPath)
                            .put(", offset=").put(alignedLo + totalRead)
                            .put(", size=").put(toRead)
                            .put(", read=").put(n).put(']');
                }
                totalRead += n;
            }
        } finally {
            localFilesFacade.close(bufferedFd);
        }
    }

    private void clearPendingLocalResource() {
        if (pendingLocalResource != 0) {
            freeLocalResource(pendingLocalResource, pendingLocalTracker);
            pendingLocalResource = 0;
            pendingLocalTracker = null;
        }
    }

    private long readLocalChunks(DirectIntList columns, int columnsSize, int rowGroupIndex, @Nullable MemoryTracker tracker) {
        if (columnsSize == 0) {
            return 0;
        }
        if (parquetSize < 0) {
            throw CairoException.critical(0)
                    .put("invalid local parquet file size [size=").put(parquetSize).put(']');
        }
        if (localChunks == null) {
            localChunks = new DirectLongList(Math.max(16L, 2L * columnsSize), MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        long taggedResource = 0;
        try {
            localChunks.reopen();
            final long requiredCells = 2L * columnsSize;
            localChunks.clear();
            localChunks.ensureCapacity(requiredCells);
            localChunks.setPos(requiredCells);

            if (localRanges == null) {
                localRanges = new LongList(Math.max(16, 2 * columnsSize));
                localRangesView = new LocalRangesView();
                localExtentPlan = new ExtentPlan();
                localExtentAddrs = new LongList(8);
            }
            localRanges.clear();
            for (int i = 0; i < columnsSize; i++) {
                final int pqCol = columns.get(2L * i);
                final long offset = parquetMetaReader.getChunkOffset(rowGroupIndex, pqCol);
                final long size = parquetMetaReader.getChunkSize(rowGroupIndex, pqCol);
                if (size < 0 || offset < 0 || offset > parquetSize || size > parquetSize - offset) {
                    throw CairoException.critical(0)
                            .put("parquet column chunk out of bounds [path=").put(localPath)
                            .put(", rowGroup=").put(rowGroupIndex)
                            .put(", column=").put(pqCol)
                            .put(", offset=").put(offset)
                            .put(", size=").put(size)
                            .put(", fileSize=").put(parquetSize).put(']');
                }
                if (size > 0) {
                    localRanges.add(offset, offset + size);
                }
            }
            final int rangeCount = localRanges.size() / 2;
            if (rangeCount == 0) {
                for (int i = 0; i < columnsSize; i++) {
                    localChunks.set(2L * i, 0);
                    localChunks.set(2L * i + 1, 0);
                }
                return 0;
            }
            // Sort ranges by ascending offset (insertion sort: column counts are small).
            for (int i = 1; i < rangeCount; i++) {
                final long lo = localRanges.getQuick(2 * i);
                final long hi = localRanges.getQuick(2 * i + 1);
                int j = i - 1;
                while (j >= 0 && localRanges.getQuick(2 * j) > lo) {
                    localRanges.setQuick(2 * (j + 1), localRanges.getQuick(2 * j));
                    localRanges.setQuick(2 * (j + 1) + 1, localRanges.getQuick(2 * j + 1));
                    j--;
                }
                localRanges.setQuick(2 * (j + 1), lo);
                localRanges.setQuick(2 * (j + 1) + 1, hi);
            }
            final long alignment = isLocalDirectIo ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
            localRangesView.of(localRanges, rangeCount);
            localExtentPlan.of(localRangesView, alignment, LOCAL_READ_GAP_BYTES);
            final int extentCount = localExtentPlan.getExtentCount();
            final long totalReadBytes = localExtentPlan.getReadBytes();
            final long overhead = LOCAL_RESOURCE_HEADER_BYTES + alignment;
            if (totalReadBytes < 0 || totalReadBytes > Long.MAX_VALUE - overhead) {
                throw CairoException.critical(0)
                        .put("local parquet read size overflow [bytes=").put(totalReadBytes).put(']');
            }
            final long rawSize = overhead + totalReadBytes;
            final long rawAddr = Unsafe.malloc(rawSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, tracker);
            assert rawAddr > 0;
            Unsafe.putLong(rawAddr, rawSize);
            taggedResource = rawAddr | LOCAL_RESOURCE_TAG;

            final long fd = ensureLocalFd();
            long dst = (rawAddr + LOCAL_RESOURCE_HEADER_BYTES + alignment - 1) & -alignment;
            localExtentAddrs.clear();
            for (int e = 0; e < extentCount; e++) {
                final long alignedLo = localExtentPlan.getAlignedLo(e);
                final long alignedHi = localExtentPlan.getAlignedHi(e);
                final long neededHi = localExtentPlan.getNeededHi(e);
                final long readLen = alignedHi - alignedLo;
                final long requiredHi = Math.max(neededHi, Math.min(alignedHi, parquetSize));
                long totalRead = 0;
                while (alignedLo + totalRead < requiredHi) {
                    final long toRead = Math.min(readLen - totalRead, MAX_READ_CHUNK_BYTES);
                    final long n = localFilesFacade.read(fd, dst + totalRead, toRead, alignedLo + totalRead);
                    if (n <= 0) {
                        throw CairoException.critical(n < 0 ? localFilesFacade.errno() : 0)
                                .put("could not read local parquet file [path=").put(localPath)
                                .put(", offset=").put(alignedLo + totalRead)
                                .put(", size=").put(toRead)
                                .put(", read=").put(n).put(']');
                    }
                    if (isLocalDirectIo && alignedLo + totalRead + n < requiredHi && (n & (alignment - 1)) != 0) {
                        final long alignedN = n & -alignment;
                        if (alignedN > 0) {
                            totalRead += alignedN;
                        } else {
                            totalRead += n;
                            readExtentTailBuffered(dst, alignedLo, requiredHi, totalRead);
                            break;
                        }
                    } else {
                        totalRead += n;
                    }
                }
                localExtentAddrs.add(dst);
                dst += readLen;
            }
            for (int i = 0; i < columnsSize; i++) {
                final int pqCol = columns.get(2L * i);
                final long offset = parquetMetaReader.getChunkOffset(rowGroupIndex, pqCol);
                final long size = parquetMetaReader.getChunkSize(rowGroupIndex, pqCol);
                if (size == 0) {
                    localChunks.set(2L * i, 0);
                    localChunks.set(2L * i + 1, 0);
                    continue;
                }
                int lo = 0;
                int hi = extentCount - 1;
                int extentIdx = -1;
                while (lo <= hi) {
                    final int mid = (lo + hi) >>> 1;
                    if (offset < localExtentPlan.getAlignedLo(mid)) {
                        hi = mid - 1;
                    } else if (offset >= localExtentPlan.getAlignedHi(mid)) {
                        lo = mid + 1;
                    } else {
                        extentIdx = mid;
                        break;
                    }
                }
                if (extentIdx < 0) {
                    throw CairoException.critical(0)
                            .put("could not map local parquet column chunk to planned extent [offset=").put(offset)
                            .put(", size=").put(size).put(']');
                }
                localChunks.set(2L * i, localExtentAddrs.getQuick(extentIdx) + (offset - localExtentPlan.getAlignedLo(extentIdx)));
                localChunks.set(2L * i + 1, size);
            }
            return taggedResource;
        } catch (Throwable th) {
            if (taggedResource != 0) {
                freeLocalResource(taggedResource, tracker);
            }
            releaseLocalChunks();
            throw th;
        }
    }

    private static final class LocalRangesView implements ExtentPlan.Ranges {
        private int count;
        private LongList ranges;

        @Override
        public int count() {
            return count;
        }

        @Override
        public long hi(int index) {
            return ranges.getQuick(2 * index + 1);
        }

        @Override
        public long lo(int index) {
            return ranges.getQuick(2 * index);
        }

        void of(LongList ranges, int count) {
            this.ranges = ranges;
            this.count = count;
        }
    }

    static {
        Os.init();
    }
}
