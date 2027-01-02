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
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;


public class ParquetFileDecoder implements ParquetDecoder, ParquetRowGroupSkipper, QuietCloseable {
    public static final int STAT_NEED_COUNT = 1;
    public static final int STAT_NEED_MIN = 1 << 1;
    public static final int STAT_NEED_MAX = 1 << 2;
    public static final int STAT_REQUEST_INTS = 3;
    public static final int STAT_RESULT_LONGS = 4;
    private static final long COLUMNS_PTR_OFFSET;
    private static final long COLUMN_COUNT_OFFSET;
    private final static long COLUMN_IDS_OFFSET;
    private static final long COLUMN_RECORD_NAME_PTR_OFFSET;
    private static final long COLUMN_RECORD_NAME_SIZE_OFFSET;
    private static final long COLUMN_RECORD_TYPE_OFFSET;
    private static final long COLUMN_STRUCT_SIZE;
    private static final Log LOG = LogFactory.getLog(ParquetFileDecoder.class);
    private static final long ROW_COUNT_OFFSET;
    private static final long ROW_GROUP_COUNT_OFFSET;
    private static final long ROW_GROUP_SIZES_PTR_OFFSET;
    private static final long TIMESTAMP_INDEX_OFFSET;
    private static final long UNUSED_BYTES_OFFSET;
    private final ObjectPool<DirectString> directStringPool = new ObjectPool<>(DirectString::new, 16);
    private final Metadata metadata = new Metadata();
    private long columnsPtr;
    private long decodeContextPtr;
    private long extentsAddr;
    private long fileAddr; // mmapped parquet file's address
    private long fileId;
    private long fileSize; // parquet file's size
    private @Nullable IoParquetFile ioFile;
    private long ioGapBytes;
    private @Nullable MemoryTracker ioMemoryTracker;
    private boolean isDecodeContextStale;
    private boolean owned;
    private int prefetchLookaheadRgs = ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS;
    private long ptr;
    private long rowGroupSizesPtr;
    private @Nullable IoParquetFile.SyncRowGroupExtents syncExtents;

    public static native long createDecodeContext(long addr, long fileSize);

    public static native void destroyDecodeContext(long decodeContextPtr);

    public static native void rebindDecodeContext(
            long decodeContextPtr,
            long fileAddr,
            long fileSize,
            long extentsAddr,
            long pageIndexPtr,
            int prefetchLookaheadRgs
    );

    public boolean aggregateColumnStats(DirectIntList requests, DirectLongList results) {
        assert ptr != 0;
        assert requests.size() % STAT_REQUEST_INTS == 0;
        final int count = (int) (requests.size() / STAT_REQUEST_INTS);
        if (count == 0) {
            return true;
        }
        results.clear();
        results.ensureCapacity((long) count * STAT_RESULT_LONGS);
        results.setPos((long) count * STAT_RESULT_LONGS);
        return aggregateColumnStats0(ptr, requests.getAddress(), count, results.getAddress());
    }

    public boolean areRowGroupsInTimestampOrder(int timestampColumnIndex) {
        assert ptr != 0;
        return areRowGroupsInTimestampOrder(ptr, timestampColumnIndex);
    }

    /**
     * Check if a row group can be skipped based on min/max statistics and bloom filter conditions.
     * <p>
     * Filter list format: 3 longs per filter
     * - Long 0: encoded(column_index, count, op) - lower 32 bits: column_index, next 24 bits: count, next 7 bits: op,
     * top bit: the filter is null-matching, see {@link ParquetRowGroupFilter#NULL_MATCHING_OP_FLAG}
     * - Long 1: values_ptr
     * - Long 2: column_type
     *
     * @param rowGroupIndex the row group index to check
     * @param filters       filter descriptors: [encoded(col_idx, count, op), ptr, column_type] per filter
     * @param filterBufEnd  exclusive end address of the filter values buffer, used for native bounds checking
     * @return true if the row group can be safely skipped
     */
    @Override
    public boolean canSkipRowGroup(int rowGroupIndex, DirectLongList filters, long filterBufEnd) {
        assert ptr != 0;
        assert filters.size() % ParquetRowGroupFilter.LONGS_PER_FILTER == 0;
        return canSkipRowGroup0(
                ptr,
                rowGroupIndex,
                fileAddr,
                fileSize,
                filters.getAddress(),
                (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER),
                filterBufEnd
        );
    }

    public boolean hasPageIndex() {
        return ptr != 0 && hasPageIndex0(ptr);
    }

    /**
     * Computes the global {@code [minLo, maxHi)} byte span covering all valid Page Index
     * ({@code OffsetIndex} + {@code ColumnIndex}) entries across all row groups and columns
     * in a single lock-free, allocation-free native pass.
     *
     * @param fileSize file length in bytes (must be positive)
     * @param outSpan  output array of length {@code >= 2}; receives {@code [minLo, maxHi]} when returning {@code true}
     * @return {@code true} if at least one valid Page Index range lies within {@code fileSize}
     */
    public boolean getPageIndexByteSpan(long fileSize, long[] outSpan) {
        if (ptr == 0 || fileSize <= 0 || outSpan == null || outSpan.length < 2) {
            return false;
        }
        return pageIndexByteSpan0(ptr, fileSize, outSpan);
    }

    public boolean hasBloomFilters() {
        return ptr != 0 && hasBloomFilters0(ptr);
    }

    public int planRgBloomRanges(
            int rowGroupIndex,
            DirectIntList cols,
            long fileSize,
            long gapBytes,
            DirectLongList outRanges
    ) {
        assert ptr != 0;
        outRanges.clear();
        if (fileSize <= 0 || cols.size() == 0) {
            return 0;
        }
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = planRgBloomRanges0(
                    ptr,
                    rowGroupIndex,
                    cols.getAddress(),
                    (int) cols.size(),
                    fileSize,
                    gapBytes,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < 0) {
                final int needed = -res;
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            outRanges.setPos(2L * res);
            return res;
        }
    }

    /**
     * Evaluates static {@code filters} and dynamic single-key {@code rfFilters} against row-group stats and
     * Parquet Bloom Filters (mmap when {@code fileAddr != 0}, or explicit-IO {@code bufMeta} when provided).
     *
     * @return {@code -2} to keep the row group, {@code -1} when skipped by static {@code filters}, or
     * {@code rfIndex >= 0} when skipped by {@code rfFilters[rfIndex]}
     */
    public int canSkipRowGroupWithRf(
            int rowGroupIndex,
            @Nullable DirectLongList bufMeta,
            int bufCount,
            @Nullable DirectLongList filters,
            long filterBufEnd,
            @Nullable DirectLongList rfFilters
    ) {
        assert ptr != 0;
        final long filtersPtr = filters != null && filters.size() > 0 ? filters.getAddress() : 0;
        final int filterCount = filters != null && filters.size() > 0
                ? (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER)
                : 0;
        final long rfPtr = rfFilters != null && rfFilters.size() > 0 ? rfFilters.getAddress() : 0;
        final int rfCount = rfFilters != null && rfFilters.size() > 0 ? (int) (rfFilters.size() >>> 1) : 0;
        final long bufMetaPtr = bufMeta != null && bufCount > 0 ? bufMeta.getAddress() : 0;
        return canSkipRowGroupWithRf0(
                ptr,
                rowGroupIndex,
                fileAddr,
                fileSize,
                bufMetaPtr,
                bufCount,
                filtersPtr,
                filterCount,
                filterBufEnd,
                rfPtr,
                rfCount
        );
    }

    public int pruneRowGroupPagesWithRf(
            int rowGroupIndex,
            @Nullable DirectLongList filters,
            long filterBufEnd,
            @Nullable DirectLongList rfFilters,
            @Nullable DirectLongList outRfStats,
            DirectLongList outRanges
    ) {
        return pruneRowGroupPagesWithRf(
                rowGroupIndex,
                fileSize,
                fileAddr,
                null,
                0,
                filters,
                filterBufEnd,
                rfFilters,
                outRfStats,
                outRanges
        );
    }

    public int pruneRowGroupPagesWithRf(
            int rowGroupIndex,
            long fileSize,
            long filePtr,
            @Nullable DirectLongList bufMeta,
            int bufCount,
            @Nullable DirectLongList filters,
            long filterBufEnd,
            @Nullable DirectLongList rfFilters,
            @Nullable DirectLongList outRfStats,
            DirectLongList outRanges
    ) {
        assert ptr != 0;
        final long filtersPtr = filters != null && filters.size() > 0 ? filters.getAddress() : 0;
        final int filterCount = filters != null && filters.size() > 0
                ? (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER)
                : 0;
        final long rfPtr = rfFilters != null && rfFilters.size() > 0 ? rfFilters.getAddress() : 0;
        final int rfCount = rfFilters != null && rfFilters.size() > 0 ? (int) (rfFilters.size() >>> 1) : 0;
        if ((filterCount == 0 && rfCount == 0) || fileSize <= 0 || (filePtr == 0 && bufCount <= 0)) {
            if (outRfStats != null) {
                outRfStats.clear();
            }
            return -1;
        }
        final long statsPtr;
        if (outRfStats != null && rfCount > 0) {
            outRfStats.clear();
            outRfStats.ensureCapacity(2L * rfCount);
            outRfStats.setPos(2L * rfCount);
            statsPtr = outRfStats.getAddress();
        } else {
            if (outRfStats != null) {
                outRfStats.clear();
            }
            statsPtr = 0;
        }
        final long bufMetaPtr = bufMeta != null && bufCount > 0 ? bufMeta.getAddress() : 0;
        outRanges.clear();
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = pruneRowGroupPagesWithRf0(
                    ptr,
                    rowGroupIndex,
                    fileSize,
                    filePtr,
                    bufMetaPtr,
                    bufCount,
                    filtersPtr,
                    filterCount,
                    filterBufEnd,
                    rfPtr,
                    rfCount,
                    statsPtr,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < -1) {
                final int needed = -(res + 2);
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            if (res > 0) {
                outRanges.setPos(2L * res);
            }
            return res;
        }
    }

    public int planRgIndexRanges(
            int rowGroupIndex,
            @Nullable DirectLongList filters,
            @Nullable DirectIntList offsetCols,
            long fileSize,
            long gapBytes,
            DirectLongList outRanges
    ) {
        assert ptr != 0;
        outRanges.clear();
        if (fileSize <= 0) {
            return 0;
        }
        final long filtersPtr = filters != null && filters.size() > 0 ? filters.getAddress() : 0;
        final int filterCount = filters != null && filters.size() > 0
                ? (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER)
                : 0;
        final long colsPtr = offsetCols != null && offsetCols.size() > 0 ? offsetCols.getAddress() : 0;
        final int colsCount = offsetCols != null ? (int) offsetCols.size() : 0;
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = planRgIndexRanges0(
                    ptr,
                    rowGroupIndex,
                    filtersPtr,
                    filterCount,
                    colsPtr,
                    colsCount,
                    fileSize,
                    gapBytes,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < 0) {
                final int needed = -res;
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            outRanges.setPos(2L * res);
            return res;
        }
    }

    public void loadRgOffsetIndexes(
            int rowGroupIndex,
            long fileSize,
            DirectLongList bufMeta,
            int bufCount,
            DirectIntList cols
    ) {
        assert ptr != 0;
        if (fileSize <= 0 || bufCount <= 0 || cols.size() == 0) {
            return;
        }
        loadRgOffsetIndexes0(
                ptr,
                rowGroupIndex,
                fileSize,
                bufMeta.getAddress(),
                bufCount,
                cols.getAddress(),
                (int) cols.size()
        );
    }

    public int pruneRowGroupPagesFromBuffers(
            int rowGroupIndex,
            long fileSize,
            DirectLongList bufMeta,
            int bufCount,
            DirectLongList filters,
            long filterBufEnd,
            DirectLongList outRanges
    ) {
        assert ptr != 0;
        if (filters.size() == 0 || bufCount <= 0 || fileSize <= 0) {
            return -1;
        }
        assert filters.size() % ParquetRowGroupFilter.LONGS_PER_FILTER == 0;
        final int filterCount = (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
        outRanges.clear();
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = pruneRowGroupPagesFromBuffers0(
                    ptr,
                    rowGroupIndex,
                    fileSize,
                    bufMeta.getAddress(),
                    bufCount,
                    filters.getAddress(),
                    filterCount,
                    filterBufEnd,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < -1) {
                final int needed = -(res + 2);
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            if (res > 0) {
                outRanges.setPos(2L * res);
            }
            return res;
        }
    }

    public int pruneRowGroupPages(
            int rowGroupIndex,
            DirectLongList filters,
            long filterBufEnd,
            DirectLongList outRanges
    ) {
        assert ptr != 0;
        if (filters.size() == 0 || fileAddr == 0 || fileSize <= 0) {
            return -1;
        }
        assert filters.size() % ParquetRowGroupFilter.LONGS_PER_FILTER == 0;
        final int filterCount = (int) (filters.size() / ParquetRowGroupFilter.LONGS_PER_FILTER);
        outRanges.clear();
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = pruneRowGroupPages0(
                    ptr,
                    rowGroupIndex,
                    fileAddr,
                    fileSize,
                    filters.getAddress(),
                    filterCount,
                    filterBufEnd,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < -1) {
                final int needed = -(res + 2);
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            if (res > 0) {
                outRanges.setPos(2L * res);
            }
            return res;
        }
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
        assert ptr != 0;
        outRanges.clear();
        if (rowLo >= rowHi) {
            return 0;
        }
        if (fileSize <= 0 || targetSlices <= 1 || minSliceRows <= 0) {
            outRanges.add(rowLo);
            outRanges.add(rowHi);
            return 1;
        }
        final long colsPtr = projectedCols != null && projectedCols.size() > 0 ? projectedCols.getAddress() : 0;
        final int colsCount = projectedCols != null ? (int) projectedCols.size() : 0;
        if (outRanges.getCapacity() < 16) {
            outRanges.ensureCapacity(16);
        }
        while (true) {
            final int maxRanges = (int) (outRanges.getCapacity() >>> 1);
            final int res = computeRgPageSlices0(
                    ptr,
                    rowGroupIndex,
                    fileAddr,
                    fileSize,
                    colsPtr,
                    colsCount,
                    rowLo,
                    rowHi,
                    targetSlices,
                    minSliceRows,
                    outRanges.getAddress(),
                    maxRanges
            );
            if (res < 0) {
                final int needed = -res;
                outRanges.ensureCapacity(2L * needed);
                continue;
            }
            outRanges.setPos(2L * res);
            return res;
        }
    }

    @Override
    public void close() {
        destroy();
        extentsAddr = 0;
        fileAddr = 0;
        fileId = 0;
        fileSize = 0;
    }

    public void bindIoExtents(long extentsAddr) {
        if (this.extentsAddr != extentsAddr) {
            this.extentsAddr = extentsAddr;
            // Update extents in place without rebinding so decode flags, progress, and
            // aux-only / dictionary column bitmasks on decodeContextPtr remain intact.
            if (decodeContextPtr != 0 && !isDecodeContextStale) {
                ParquetPartitionDecoder.setExtents(decodeContextPtr, extentsAddr);
            }
        }
    }

    public @Nullable IoParquetFile getIoFile() {
        return ioFile;
    }

    public long getIoGapBytes() {
        return ioGapBytes;
    }

    public void setIoMemoryTracker(@Nullable MemoryTracker tracker) {
        this.ioMemoryTracker = tracker;
        if (syncExtents != null) {
            syncExtents.setMemoryTracker(tracker);
        }
    }

    public void unbindIoExtents() {
        bindIoExtents(0);
    }

    private IoParquetFile.SyncRowGroupExtents ensureSyncExtents() {
        if (syncExtents == null) {
            syncExtents = new IoParquetFile.SyncRowGroupExtents();
            syncExtents.setMemoryTracker(ioMemoryTracker);
        }
        return syncExtents;
    }

    public int decodeRowGroup(
            RowGroupBuffers rowGroupBuffers,
            DirectIntList columns, // contains [parquet_column_index, column_type] pairs
            int rowGroupIndex,
            int rowLo, // low row index within the row group, inclusive
            int rowHi // high row index within the row group, exclusive
    ) {
        assert ptr != 0;
        if (ioFile != null && extentsAddr == 0) {
            if (columns.size() == 0) {
                ioFile.verifyUnchanged();
                return rowHi - rowLo;
            }
            final IoParquetFile.SyncRowGroupExtents se = ensureSyncExtents();
            final long ext = se.readRowGroup(ioFile, rowGroupIndex, columns, ioGapBytes);
            bindIoExtents(ext);
            boolean decodedOk = false;
            try {
                final long context = ensureDecodeContext();
                final int decoded = decodeRowGroup( // throws CairoException on error
                        ptr,
                        context,
                        rowGroupBuffers.ptr(),
                        columns.getAddress(),
                        (int) (columns.size() >>> 1),
                        rowGroupIndex,
                        rowLo,
                        rowHi
                );
                decodedOk = true;
                return decoded;
            } finally {
                unbindIoExtents();
                if (!decodedOk || !rowGroupBuffers.isMmapReferenced()) {
                    se.releaseMemory();
                }
            }
        }
        final long context = ensureDecodeContext();
        return decodeRowGroup( // throws CairoException on error
                ptr,
                context,
                rowGroupBuffers.ptr(),
                columns.getAddress(),
                (int) (columns.size() >>> 1),
                rowGroupIndex,
                rowLo,
                rowHi
        );
    }

    /**
     * Decodes the row range through {@code progress}, which the decode context holds for the duration of the
     * decode.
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
        assert ptr != 0;
        final long context = ensureDecodeContext();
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
        assert ptr != 0;
        final long context = ensureDecodeContext();
        final boolean isUnalignedEnabled = allowBorrowedData && allowUnalignedBorrowedData;
        if (progress != null) {
            progress.bind(context);
        }
        try {
            if (allowBorrowedData) {
                ParquetPartitionDecoder.setAllowBorrowedData(context, true);
            }
            if (isUnalignedEnabled) {
                ParquetPartitionDecoder.setAllowUnalignedBorrowedData(context, true);
            }
            decodeRowGroup(rowGroupBuffers, columns, rowGroupIndex, rowLo, rowHi);
        } finally {
            if (isUnalignedEnabled) {
                ParquetPartitionDecoder.setAllowUnalignedBorrowedData(context, false);
            }
            if (allowBorrowedData) {
                ParquetPartitionDecoder.setAllowBorrowedData(context, false);
            }
            if (progress != null) {
                ParquetDecodeProgress.unbind(context);
            }
        }
    }

    /**
     * Decodes the filtered rows with the decode context set to copy their VARCHAR values out of the pages, and to
     * decode through {@code progress}.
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
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData
    ) {
        assert ptr != 0;
        final long context = ensureDecodeContext();
        ParquetPartitionDecoder.setCopiesVarcharSlices(context, isCopyingVarchars);
        if (progress != null) {
            progress.bind(context);
        }
        try {
            decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, filteredRowsAddr, filteredRowsCount, allowBorrowedData);
        } finally {
            if (progress != null) {
                ParquetDecodeProgress.unbind(context);
            }
            ParquetPartitionDecoder.setCopiesVarcharSlices(context, false);
        }
    }

    @Override
    public long windowPageBytes(
            long allocator,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress
    ) {
        assert ptr != 0;
        if (ioFile != null && extentsAddr == 0) {
            if (columns.size() == 0) {
                ioFile.verifyUnchanged();
                return 0L;
            }
            final IoParquetFile.SyncRowGroupExtents se = ensureSyncExtents();
            final long ext = se.readRowGroup(ioFile, rowGroupIndex, columns, ioGapBytes);
            bindIoExtents(ext);
            try {
                final long context = ensureDecodeContext();
                progress.bind(context);
                try {
                    return windowPageBytes(ptr, context, allocator, columns.getAddress(), (int) (columns.size() >>> 1), rowGroupIndex,
                            rowLo, rowHi);
                } finally {
                    ParquetDecodeProgress.unbind(context);
                }
            } finally {
                unbindIoExtents();
                se.releaseMemory();
            }
        }
        final long context = ensureDecodeContext();
        progress.bind(context);
        try {
            return windowPageBytes(ptr, context, allocator, columns.getAddress(), (int) (columns.size() >>> 1), rowGroupIndex,
                    rowLo, rowHi);
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
    }

    public void decodeRowGroupWithRowFilter(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns, // contains [parquet_column_index, column_type] pairs
            int rowGroupIndex,
            int rowLo, // low row index within the row group, inclusive
            int rowHi, // high row index within the row group, exclusive
            long filteredRowsAddr,
            long filteredRowsCount
    ) {
        assert ptr != 0;
        if (ioFile != null && extentsAddr == 0) {
            if (columns.size() == 0) {
                ioFile.verifyUnchanged();
                return;
            }
            final IoParquetFile.SyncRowGroupExtents se = ensureSyncExtents();
            final long ext = se.readRowGroup(ioFile, rowGroupIndex, columns, ioGapBytes);
            bindIoExtents(ext);
            boolean decodedOk = false;
            try {
                final long context = ensureDecodeContext();
                decodeRowGroupWithRowFilter(
                        ptr,
                        context,
                        rowGroupBuffers.ptr(),
                        columnOffset,
                        columns.getAddress(),
                        (int) (columns.size() >>> 1),
                        rowGroupIndex,
                        rowLo,
                        rowHi,
                        filteredRowsAddr,
                        filteredRowsCount
                );
                decodedOk = true;
                return;
            } finally {
                unbindIoExtents();
                if (!decodedOk || !rowGroupBuffers.isMmapReferenced()) {
                    se.releaseMemory();
                }
            }
        }
        final long context = ensureDecodeContext();
        decodeRowGroupWithRowFilter(
                ptr,
                context,
                rowGroupBuffers.ptr(),
                columnOffset,
                columns.getAddress(),
                (int) (columns.size() >>> 1),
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
        assert ptr != 0;
        final long context = ensureDecodeContext();
        try {
            if (allowBorrowedData) {
                ParquetPartitionDecoder.setAllowBorrowedData(context, true);
            }
            decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, filteredRowsAddr, filteredRowsCount);
        } finally {
            if (allowBorrowedData) {
                ParquetPartitionDecoder.setAllowBorrowedData(context, false);
            }
        }
    }

    public void decodeRowGroupWithRowFilterFillNulls(
            RowGroupBuffers rowGroupBuffers,
            int columnOffset,
            DirectIntList columns, // contains [parquet_column_index, column_type] pairs
            int rowGroupIndex,
            int rowLo, // low row index within the row group, inclusive
            int rowHi, // high row index within the row group, exclusive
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
            DirectIntList columns, // contains [parquet_column_index, column_type] pairs
            int rowGroupIndex,
            int rowLo, // low row index within the row group, inclusive
            int rowHi, // high row index within the row group, exclusive
            long filteredRowsAddr,
            long filteredRowsCount
    ) {
        assert ptr != 0;
        if (ioFile != null && extentsAddr == 0) {
            if (columns.size() == 0) {
                ioFile.verifyUnchanged();
                return;
            }
            final IoParquetFile.SyncRowGroupExtents se = ensureSyncExtents();
            final long ext = se.readRowGroup(ioFile, rowGroupIndex, columns, ioGapBytes);
            bindIoExtents(ext);
            boolean decodedOk = false;
            try {
                final long context = ensureDecodeContext();
                decodeRowGroupWithRowFilterFillNulls(
                        ptr,
                        context,
                        rowGroupBuffers.ptr(),
                        columnOffset,
                        columns.getAddress(),
                        (int) (columns.size() >>> 1),
                        rowGroupIndex,
                        rowLo,
                        rowHi,
                        filteredRowsAddr,
                        filteredRowsCount
                );
                decodedOk = true;
                return;
            } finally {
                unbindIoExtents();
                if (!decodedOk || !rowGroupBuffers.isMmapReferenced()) {
                    se.releaseMemory();
                }
            }
        }
        final long context = ensureDecodeContext();
        decodeRowGroupWithRowFilterFillNulls(
                ptr,
                context,
                rowGroupBuffers.ptr(),
                columnOffset,
                columns.getAddress(),
                (int) (columns.size() >>> 1),
                rowGroupIndex,
                rowLo,
                rowHi,
                filteredRowsAddr,
                filteredRowsCount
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
        assert ptr != 0;
        final long context = ensureDecodeContext();
        try {
            if (allowBorrowedData) {
                ParquetPartitionDecoder.setAllowBorrowedData(context, true);
            }
            decodeRowGroupWithRowFilterFillNulls(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, filteredRowsAddr, filteredRowsCount);
        } finally {
            if (allowBorrowedData) {
                ParquetPartitionDecoder.setAllowBorrowedData(context, false);
            }
        }
    }

    @Override
    public boolean filterByDictionaries(ParquetDictionaryFilter filter, long state, long share, int rowGroup, int rowLo, int rowHi,
                                        ParquetDecodeProgress progress, long initialKeptAddr, int initialKeptCount) {
        assert ptr != 0;
        if (ioFile != null && extentsAddr == 0) {
            final IoParquetFile.SyncRowGroupExtents se = ensureSyncExtents();
            final long ext = se.readRowGroup(ioFile, rowGroup, filter.getColumns(), ioGapBytes);
            bindIoExtents(ext);
            try {
                final long context = ensureDecodeContext();
                progress.bind(context);
                try {
                    filter.applyFile(ptr, context, state, share, rowGroup, rowLo, rowHi, initialKeptAddr, initialKeptCount);
                } finally {
                    ParquetDecodeProgress.unbind(context);
                }
            } finally {
                unbindIoExtents();
                se.releaseMemory();
            }
            return true;
        }
        final long context = ensureDecodeContext();
        progress.bind(context);
        try {
            filter.applyFile(ptr, context, state, share, rowGroup, rowLo, rowHi, initialKeptAddr, initialKeptCount);
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
        return true;
    }

    @Override
    public boolean filterByDictionariesRf(ParquetDictionaryFilter filter, int rowGroup, int rowLo, int rowHi,
                                          ParquetDecodeProgress progress) {
        assert ptr != 0;
        if (ioFile != null && extentsAddr == 0) {
            final IoParquetFile.SyncRowGroupExtents se = ensureSyncExtents();
            final long ext = se.readRowGroup(ioFile, rowGroup, filter.getColumns(), ioGapBytes);
            bindIoExtents(ext);
            try {
                final long context = ensureDecodeContext();
                progress.bind(context);
                try {
                    filter.applyFileRf(ptr, context, rowGroup, rowLo, rowHi);
                } finally {
                    ParquetDecodeProgress.unbind(context);
                }
            } finally {
                unbindIoExtents();
                se.releaseMemory();
            }
            return true;
        }
        final long context = ensureDecodeContext();
        progress.bind(context);
        try {
            filter.applyFileRf(ptr, context, rowGroup, rowLo, rowHi);
        } finally {
            ParquetDecodeProgress.unbind(context);
        }
        return true;
    }

    @Override
    public void setAuxOnlyColumns(@Nullable DirectLongList words) {
        assert ptr != 0;
        if (words != null && words.size() > 0) {
            final long context = ensureDecodeContext();
            ParquetPartitionDecoder.setAuxOnlyColumns(context, words.getAddress(), (int) words.size());
        } else if (decodeContextPtr != 0) {
            ParquetPartitionDecoder.setAuxOnlyColumns(decodeContextPtr, 0, 0);
        }
    }

    @Override
    public void setDictColumns(@Nullable DirectLongList words) {
        assert ptr != 0;
        if (words != null && words.size() > 0) {
            final long context = ensureDecodeContext();
            ParquetPartitionDecoder.setDictColumns(context, words.getAddress(), (int) words.size());
        } else if (decodeContextPtr != 0) {
            ParquetPartitionDecoder.setDictColumns(decodeContextPtr, 0, 0);
        }
    }

    public long getChunkOffset(int rowGroupIndex, int columnIndex) {
        assert ptr != 0;
        return chunkOffset(ptr, rowGroupIndex, columnIndex);
    }

    public long getChunkSize(int rowGroupIndex, int columnIndex) {
        assert ptr != 0;
        return chunkSize(ptr, rowGroupIndex, columnIndex);
    }

    public long getDictionaryPageSize(int rowGroupIndex, int columnIndex) {
        assert ptr != 0;
        return dictionaryPageSize(ptr, rowGroupIndex, columnIndex);
    }

    @Override
    public boolean isMmapBacked() {
        return ptr != 0 && fileAddr != 0 && extentsAddr == 0;
    }

    @Override
    public int getRowGroupCount() {
        return ptr != 0 ? metadata.getRowGroupCount() : -1;
    }

    @Override
    public long getRowGroupColumnsCompressedBytes(int rowGroupIndex, DirectIntList columns) {
        if (ptr == 0 || rowGroupIndex < 0 || rowGroupIndex >= metadata.getRowGroupCount()) {
            return -1L;
        }
        final int colCount = metadata.getColumnCount();
        long sum = 0L;
        for (long i = 0, n = columns.size(); i < n; i += 2) {
            final int colIdx = columns.get(i);
            if (colIdx >= 0 && colIdx < colCount) {
                final long sz = chunkSize(ptr, rowGroupIndex, colIdx);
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
                ptr,
                fileAddr,
                fileSize,
                columns.getAddress(),
                (int) (columns.size() / 2),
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
                ParquetPartitionDecoder.setPrefetchLookaheadRgs(decodeContextPtr, maxLookaheadRgs);
            }
        }
    }

    @Override
    public int getColumnCount() {
        return metadata.getColumnCount();
    }

    @Override
    public int getColumnId(int columnIndex) {
        return metadata.getColumnId(columnIndex);
    }

    @Override
    public int getColumnType(int columnIndex) {
        return metadata.getColumnType(columnIndex);
    }

    @Override
    public long getExtentsAddr() {
        return extentsAddr;
    }

    @Override
    public long getFileAddr() {
        return fileAddr;
    }

    @Override
    public long getFileSize() {
        assert fileSize > 0 || fileAddr == 0;
        return fileSize;
    }

    @Override
    public long getPageFrameFileId() {
        return fileId;
    }

    @Override
    public long getRowGroupRows(int rowGroup) {
        return metadata.getRowGroupSize(rowGroup);
    }

    @Override
    public boolean isDecodeProgressSupported() {
        return true;
    }

    public boolean isSamePageFrameBinding(ParquetFileDecoder other) {
        return ptr == other.ptr
                && fileAddr == other.fileAddr
                && fileSize == other.fileSize
                && extentsAddr == other.extentsAddr
                && fileId == other.fileId
                && ioFile == other.ioFile;
    }

    @Override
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
        assert ptr != 0 && extentsAddr != 0;
        final long context = ensureDecodeContext();
        progress.bind(context);
        try {
            listMissing(
                    ptr,
                    context,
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

    public Metadata metadata() {
        assert ptr != 0;
        return metadata;
    }

    public void of(long addr, long fileSize, int memoryTag) {
        assert addr != 0;
        assert fileSize > 0;
        destroy();
        this.owned = true;
        this.extentsAddr = 0;
        this.prefetchLookaheadRgs = ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS;
        this.fileAddr = addr;
        this.fileId = 0;
        this.fileSize = fileSize;
        final long allocator = Unsafe.getNativeAllocator(memoryTag);
        ptr = create(allocator, addr, fileSize); // throws CairoException on error
        columnsPtr = Unsafe.getLong(ptr + COLUMNS_PTR_OFFSET);
        rowGroupSizesPtr = Unsafe.getLong(ptr + ROW_GROUP_SIZES_PTR_OFFSET);
        metadata.init();
    }

    private static final long MAX_FOOTER_BYTES = 128L << 20;

    /**
     * Parses Parquet metadata directly from Thrift-encoded footer bytes without mapping the whole file.
     */
    public void ofFooter(long footerAddr, long footerLen, long fileSize, int memoryTag) {
        if (footerAddr == 0) {
            throw CairoException.critical(0).put("parquet footer address is null");
        }
        if (footerLen <= 0 || footerLen > MAX_FOOTER_BYTES) {
            throw CairoException.critical(0)
                    .put("invalid parquet footer length [footerLen=").put(footerLen)
                    .put(", max=").put(MAX_FOOTER_BYTES).put(']');
        }
        if (fileSize <= 0) {
            throw CairoException.critical(0)
                    .put("invalid parquet file size [fileSize=").put(fileSize).put(']');
        }
        destroy();
        this.owned = true;
        this.extentsAddr = 0;
        this.prefetchLookaheadRgs = 0;
        this.fileAddr = 0;
        this.fileId = 0;
        this.fileSize = fileSize;
        final long allocator = Unsafe.getNativeAllocator(memoryTag);
        ptr = createFromFooter(allocator, footerAddr, footerLen);
        columnsPtr = Unsafe.getLong(ptr + COLUMNS_PTR_OFFSET);
        rowGroupSizesPtr = Unsafe.getLong(ptr + ROW_GROUP_SIZES_PTR_OFFSET);
        metadata.init();
    }

    /**
     * Creates a non-owning explicit-IO view sharing metadata with {@code source} and reading chunk bytes from
     * {@code extentsAddr} (see {@link io.questdb.cairo.read.ChunkWindow#getExtentsAddress()}).
     */
    public void ofExtents(ParquetFileDecoder source, long extentsAddr, long fileId) {
        resetForRebind();
        try {
            if (source == null || source.ptr == 0) {
                throw CairoException.critical(0).put("source parquet decoder is closed");
            }
            if (extentsAddr == 0) {
                throw CairoException.critical(0).put("parquet extents address is null");
            }
            this.owned = false;
            this.fileAddr = 0;
            this.fileSize = source.fileSize;
            this.extentsAddr = extentsAddr;
            this.prefetchLookaheadRgs = 0;
            this.fileId = fileId;
            this.ptr = source.ptr;
            this.columnsPtr = source.columnsPtr;
            this.rowGroupSizesPtr = source.rowGroupSizesPtr;
            this.metadata.of(source.metadata);
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    /**
     * Releases the current file metadata binding while preserving the warm native
     * {@code DecodeContext} for reuse on the next {@code of*} / {@link #ofExtents} call.
     * Callers must still invoke {@link #close()} to free the native {@code DecodeContext}.
     */
    public void detachForReuse() {
        resetForRebind();
    }

    @TestOnly
    public int getColumnNameCountForTest() {
        return metadata.columnNames.size();
    }

    @TestOnly
    public long getDecodeContextPtr() {
        return decodeContextPtr;
    }

    /**
     * Creates a non-owning shallow copy that shares native metadata with the source decoder.
     * <p>
     * This instance will reference the same native {@code ParquetDecoder} (via {@code ptr}) as
     * {@code other}, but will create its own {@code DecodeContext} lazily when decoding.
     * <p>
     * <b>Lifetime requirement:</b> The source decoder ({@code other}) must remain open and valid
     * for the entire lifetime of this instance. Closing or reinitializing {@code other} while
     * this instance is in use will result in use-after-free of native memory.
     * <p>
     * Typical usage: {@code PageFrameMemoryPool} creates thread-local decoders that copy metadata
     * from a shared decoder owned by {@code TableReader}. The TableReader must outlive all
     * worker threads using the copied decoders.
     *
     * @param other the source decoder whose metadata will be shared (must remain valid)
     */
    /**
     * Binds this decoder to an explicit-IO {@link IoParquetFile} so each row group can be read into
     * bounded per-row-group buffers without mapping the whole file or retaining an unbounded snapshot.
     */
    public void ofIoFile(IoParquetFile ioFile, long gapBytes) {
        resetForRebind();
        try {
            if (ioFile == null) {
                throw CairoException.critical(0).put("source IoParquetFile is null");
            }
            final ParquetFileDecoder source = ioFile.getDecoder();
            if (source == null || source.ptr == 0) {
                throw CairoException.critical(0).put("source parquet decoder is closed");
            }
            this.owned = false;
            this.ioFile = ioFile;
            this.ioGapBytes = gapBytes;
            this.fileAddr = 0;
            this.extentsAddr = 0;
            this.fileSize = ioFile.getFileSize();
            this.fileId = ioFile.getOpenId();
            this.prefetchLookaheadRgs = 0;
            this.ptr = source.ptr;
            this.columnsPtr = source.columnsPtr;
            this.rowGroupSizesPtr = source.rowGroupSizesPtr;
            this.metadata.of(source.metadata);
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    public void of(ParquetFileDecoder other) {
        resetForRebind();
        try {
            if (other == null || other.ptr == 0) {
                throw CairoException.critical(0).put("source parquet decoder is closed");
            }
            this.ioFile = other.ioFile;
            this.ioGapBytes = other.ioGapBytes;
            this.extentsAddr = other.extentsAddr;
            this.fileAddr = other.fileAddr;
            this.fileId = other.fileId;
            this.fileSize = other.fileSize;
            this.ptr = other.ptr;
            this.columnsPtr = other.columnsPtr;
            this.rowGroupSizesPtr = other.rowGroupSizesPtr;
            this.metadata.of(other.metadata);
            this.prefetchLookaheadRgs = (other.extentsAddr != 0 || other.ioFile != null)
                    ? 0
                    : ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS;
            owned = false;
        } catch (Throwable t) {
            destroy();
            throw t;
        }
    }

    public boolean rowGroupColumnHasEncoding(int rowGroupIndex, int columnIndex, int encoding) {
        assert ptr != 0;
        return rowGroupColumnHasEncoding(ptr, rowGroupIndex, columnIndex, encoding);
    }

    public long rowGroupMaxTimestamp(int rowGroupIndex, int timestampColumnIndex) {
        assert ptr != 0;
        return rowGroupMaxTimestamp(ptr, fileAddr, fileSize, rowGroupIndex, timestampColumnIndex);
    }

    public long rowGroupMinTimestamp(int rowGroupIndex, int timestampColumnIndex) {
        assert ptr != 0;
        return rowGroupMinTimestamp(ptr, fileAddr, fileSize, rowGroupIndex, timestampColumnIndex);
    }

    private static native long prefetchRowGroupRange(
            long decoderPtr,
            long filePtr,
            long fileSize,
            long columnsPtr,
            int columnCount,
            int rgLo,
            int rgHi,
            long maxBytes,
            boolean isBackward
    );

    private static native boolean areRowGroupsInTimestampOrder(long decoderPtr, int timestampColumnIndex);

    private static native boolean canSkipRowGroup0(
            long decoderPtr,
            int rowGroupIndex,
            long filePtr,
            long fileSize,
            long filtersPtr,
            int filterCount,
            long filterBufEnd
    ) throws CairoException;

    private static native int computeRgPageSlices0(
            long decoderPtr,
            int rowGroupIndex,
            long filePtr,
            long fileSize,
            long projectedColsPtr,
            int projectedColsCount,
            int rowLo,
            int rowHi,
            int targetSlices,
            int minSliceRows,
            long outRangesPtr,
            int outMaxRanges
    ) throws CairoException;

    private static native int pruneRowGroupPages0(
            long decoderPtr,
            int rowGroupIndex,
            long filePtr,
            long fileSize,
            long filtersPtr,
            int filterCount,
            long filterBufEnd,
            long outRangesPtr,
            int outMaxRanges
    ) throws CairoException;

    private static native boolean hasPageIndex0(long decoderPtr);

    private static native boolean pageIndexByteSpan0(long decoderPtr, long fileSize, long[] outSpan);

    private static native boolean hasBloomFilters0(long decoderPtr);

    private static native int planRgBloomRanges0(
            long decoderPtr,
            int rowGroupIndex,
            long colsPtr,
            int colsCount,
            long fileSize,
            long gapBytes,
            long outRangesPtr,
            int outMaxRanges
    ) throws CairoException;

    private static native int canSkipRowGroupWithRf0(
            long decoderPtr,
            int rowGroupIndex,
            long filePtr,
            long fileSize,
            long bufMetaPtr,
            int bufCount,
            long filtersPtr,
            int filterCount,
            long filterBufEnd,
            long rfFiltersPtr,
            int rfFilterCount
    ) throws CairoException;

    private static native int pruneRowGroupPagesWithRf0(
            long decoderPtr,
            int rowGroupIndex,
            long fileSize,
            long filePtr,
            long bufMetaPtr,
            int bufCount,
            long filtersPtr,
            int filterCount,
            long filterBufEnd,
            long rfFiltersPtr,
            int rfFilterCount,
            long outRfStatsPtr,
            long outRangesPtr,
            int outMaxRanges
    ) throws CairoException;

    private static native void loadRgOffsetIndexes0(
            long decoderPtr,
            int rowGroupIndex,
            long fileSize,
            long bufMetaPtr,
            int bufCount,
            long colsPtr,
            int colsCount
    ) throws CairoException;

    private static native int planRgIndexRanges0(
            long decoderPtr,
            int rowGroupIndex,
            long filtersPtr,
            int filterCount,
            long offsetColsPtr,
            int offsetColsCount,
            long fileSize,
            long gapBytes,
            long outRangesPtr,
            int outMaxRanges
    ) throws CairoException;

    private static native int pruneRowGroupPagesFromBuffers0(
            long decoderPtr,
            int rowGroupIndex,
            long fileSize,
            long bufMetaPtr,
            int bufCount,
            long filtersPtr,
            int filterCount,
            long filterBufEnd,
            long outRangesPtr,
            int outMaxRanges
    ) throws CairoException;

    private static native long columnCountOffset();

    private static native long columnIdsOffset();

    private static native long columnRecordNamePtrOffset();

    private static native long columnRecordNameSizeOffset();

    private static native long columnRecordSize();

    private static native long columnRecordTypeOffset();

    private static native long columnsPtrOffset();

    private static native long chunkOffset(long decoderPtr, int rowGroupIndex, int columnIndex) throws CairoException;

    private static native long chunkSize(long decoderPtr, int rowGroupIndex, int columnIndex) throws CairoException;

    private static native long dictionaryPageSize(long decoderPtr, int rowGroupIndex, int columnIndex) throws CairoException;

    private static native long create(long allocator, long addr, long fileSize) throws CairoException;

    private static native long createFromFooter(long allocator, long footerAddr, long footerLen) throws CairoException;

    private static native void listMissing(
            long decoderPtr,
            long decodeContextPtr,
            long allocator,
            long columnsPtr,
            int columnCount,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long rowsAddr,
            long rowCount
    ) throws CairoException;

    private static native int decodeRowGroup(
            long decoderPtr,
            long decodeContextPtr,
            long rowGroupBuffersPtr,
            long columnsPtr,
            int columnCount,
            int rowGroup,
            int rowLo,
            int rowHi
    ) throws CairoException;

    private static native long windowPageBytes(
            long decoderPtr,
            long decodeContextPtr,
            long allocator,
            long columnsPtr,
            int columnCount,
            int rowGroup,
            int rowLo,
            int rowHi
    ) throws CairoException;

    private static native void decodeRowGroupWithRowFilter(
            long decoderPtr,
            long decodeContextPtr,
            long rowGroupBuffersPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) throws CairoException;

    private static native void decodeRowGroupWithRowFilterFillNulls(
            long decoderPtr,
            long decodeContextPtr,
            long rowGroupBuffersPtr,
            int columnOffset,
            long columnsPtr,
            int columnCount,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsPtr,
            long filteredRowsSize
    ) throws CairoException;

    private static native void destroy(long impl);

    private static native long findRowGroupByTimestamp(
            long decoderPtr,
            long fileAddr,
            long fileSize,
            long timestamp,
            long rowLo,
            long rowHi,
            int timestampIndex
    ) throws CairoException;

    private static native long rowCountOffset();

    private static native boolean rowGroupColumnHasEncoding(
            long decoderPtr,
            int rowGroupIndex,
            int columnIndex,
            int encoding
    ) throws CairoException;

    private static native long rowGroupCountOffset();

    private static native long rowGroupMaxTimestamp(
            long decoderPtr,
            long fileAddr,
            long fileSize,
            int rowGroupIndex,
            int timestampColumnIndex
    ) throws CairoException;

    private static native boolean aggregateColumnStats0(
            long decoderPtr,
            long requestsPtr,
            int requestCount,
            long resultsPtr
    ) throws CairoException;

    private static native long rowGroupMinTimestamp(
            long decoderPtr,
            long fileAddr,
            long fileSize,
            int rowGroupIndex,
            int timestampColumnIndex
    ) throws CairoException;

    private static native long rowGroupSizesPtrOffset();

    private static native long timestampIndexOffset();

    private static native long unusedBytesOffset();

    private long ensureDecodeContext() {
        if (decodeContextPtr == 0) {
            decodeContextPtr = createDecodeContext(fileAddr, fileSize);
            if (extentsAddr != 0) {
                ParquetPartitionDecoder.setExtents(decodeContextPtr, extentsAddr);
            } else if (prefetchLookaheadRgs != ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS) {
                ParquetPartitionDecoder.setPrefetchLookaheadRgs(decodeContextPtr, prefetchLookaheadRgs);
            }
            isDecodeContextStale = false;
        } else if (isDecodeContextStale) {
            rebindDecodeContext(decodeContextPtr, fileAddr, fileSize, extentsAddr, 0, prefetchLookaheadRgs);
            isDecodeContextStale = false;
        }
        return decodeContextPtr;
    }

    private void resetForRebind() {
        if (owned && ptr != 0) {
            destroy(ptr);
        }
        ptr = 0;
        columnsPtr = 0;
        rowGroupSizesPtr = 0;
        fileAddr = 0;
        fileSize = 0;
        extentsAddr = 0;
        fileId = 0;
        ioFile = null;
        ioGapBytes = 0;
        owned = false;
        metadata.clear();
        isDecodeContextStale = decodeContextPtr != 0;
    }

    private void destroy() {
        resetForRebind();
        if (syncExtents != null) {
            syncExtents.setMemoryTracker(null);
            syncExtents = Misc.free(syncExtents);
        }
        if (decodeContextPtr != 0) {
            destroyDecodeContext(decodeContextPtr);
            decodeContextPtr = 0;
        }
        isDecodeContextStale = false;
    }

    /**
     * Note: low-level parquet metadata tracks all columns (unsupported are tagged as Undefined),
     * but higher-level GenericRecordMetadata produced via copyToSansUnsupported() omits them.
     */
    public class Metadata {
        private final ObjList<DirectString> columnNames = new ObjList<>();

        /**
         * Copies supported columns into the provided metadata, skipping any with Undefined type.
         * If treatSymbolsAsVarchar is true, symbol columns are exposed as VARCHAR.
         */
        public void copyToSansUnsupported(GenericRecordMetadata dest, boolean treatSymbolsAsVarchar) {
            copyToSansUnsupported(dest, treatSymbolsAsVarchar, false);
        }

        /**
         * Copies supported columns into the provided metadata, skipping any with Undefined type.
         * If treatSymbolsAsVarchar is true, symbol columns are exposed as VARCHAR.
         * If treatBinaryAsVarchar is true, binary (unannotated BYTE_ARRAY) columns are exposed as VARCHAR.
         */
        public void copyToSansUnsupported(
                GenericRecordMetadata dest,
                boolean treatSymbolsAsVarchar,
                boolean treatBinaryAsVarchar
        ) {
            dest.clear();
            final int timestampIndex = getTimestampIndex();
            int copyTimestampIndex = -1;
            for (int i = 0, n = getColumnCount(); i < n; i++) {
                final int columnType = getColumnType(i);

                if (ColumnType.isUndefined(columnType)) {
                    LOG.info().$("unsupported column type, skipping [column=").$(getColumnName(i)).I$();
                    continue;
                }

                final String columnName = Chars.toString(getColumnName(i));

                if (ColumnType.isSymbol(columnType)) {
                    if (treatSymbolsAsVarchar) {
                        dest.add(new TableColumnMetadata(columnName, ColumnType.VARCHAR));
                    } else {
                        dest.add(new TableColumnMetadata(
                                columnName,
                                columnType,
                                IndexType.NONE,
                                64,
                                true,
                                null
                        ));
                    }
                } else if (treatBinaryAsVarchar && columnType == ColumnType.BINARY) {
                    dest.add(new TableColumnMetadata(columnName, ColumnType.VARCHAR));
                } else {
                    dest.add(new TableColumnMetadata(columnName, columnType));
                    // Determine designated timestamp's index within the copy.
                    if (ColumnType.isTimestamp(columnType) && i == timestampIndex) {
                        copyTimestampIndex = dest.getColumnCount() - 1;
                    }
                }
            }

            dest.setTimestampIndex(copyTimestampIndex);
        }

        public int getColumnCount() {
            return Unsafe.getInt(ptr + COLUMN_COUNT_OFFSET);
        }

        public int getColumnId(int columnIndex) {
            return Unsafe.getInt(columnsPtr + columnIndex * COLUMN_STRUCT_SIZE + COLUMN_IDS_OFFSET);
        }

        public int getColumnIndex(CharSequence name) {
            assert ptr != 0;
            for (int i = 0, n = columnNames.size(); i < n; i++) {
                if (Chars.equals(columnNames.getQuick(i), name)) {
                    return i;
                }
            }
            return -1;
        }

        public CharSequence getColumnName(int columnIndex) {
            return columnNames.getQuick(columnIndex);
        }

        public int getColumnType(int columnIndex) {
            return Unsafe.getInt(columnsPtr + columnIndex * COLUMN_STRUCT_SIZE + COLUMN_RECORD_TYPE_OFFSET);
        }

        public long getRowCount() {
            return Unsafe.getLong(ptr + ROW_COUNT_OFFSET);
        }

        public int getRowGroupCount() {
            return Unsafe.getInt(ptr + ROW_GROUP_COUNT_OFFSET);
        }

        public int getRowGroupSize(int rowGroupIndex) {
            return Unsafe.getInt(rowGroupSizesPtr + 4L * rowGroupIndex);
        }

        public int getTimestampIndex() {
            // The value is stored as Option<NonMaxU32> on the Rust side,
            // so we need to apply bitwise not to get the actual value.
            // None is mapped to ~0 which is u32::max or -1_i32.
            return ~Unsafe.getInt(ptr + TIMESTAMP_INDEX_OFFSET);
        }

        public long getUnusedBytes() {
            return Unsafe.getLong(ptr + UNUSED_BYTES_OFFSET);
        }

        void clear() {
            columnNames.clear();
            directStringPool.clear();
        }

        private void init() {
            columnNames.clear();
            directStringPool.clear();

            final long columnCount = getColumnCount();
            long currentColumnPtr = columnsPtr;
            for (long i = 0; i < columnCount; i++) {
                DirectString str = directStringPool.next();
                int len = Unsafe.getInt(currentColumnPtr + COLUMN_RECORD_NAME_SIZE_OFFSET);
                long colNamePtr = Unsafe.getLong(currentColumnPtr + COLUMN_RECORD_NAME_PTR_OFFSET);
                str.of(colNamePtr, len);
                columnNames.add(str);
                currentColumnPtr += COLUMN_STRUCT_SIZE;
            }
        }

        void of(Metadata other) {
            this.columnNames.clear();
            this.columnNames.addAll(other.columnNames);
        }
    }

    static {
        Os.init();

        COLUMN_COUNT_OFFSET = columnCountOffset();
        COLUMNS_PTR_OFFSET = columnsPtrOffset();
        ROW_COUNT_OFFSET = rowCountOffset();
        COLUMN_STRUCT_SIZE = columnRecordSize();
        COLUMN_RECORD_TYPE_OFFSET = columnRecordTypeOffset();
        COLUMN_RECORD_NAME_SIZE_OFFSET = columnRecordNameSizeOffset();
        COLUMN_RECORD_NAME_PTR_OFFSET = columnRecordNamePtrOffset();
        ROW_GROUP_SIZES_PTR_OFFSET = rowGroupSizesPtrOffset();
        ROW_GROUP_COUNT_OFFSET = rowGroupCountOffset();
        TIMESTAMP_INDEX_OFFSET = timestampIndexOffset();
        UNUSED_BYTES_OFFSET = unusedBytesOffset();
        COLUMN_IDS_OFFSET = columnIdsOffset();
    }
}
