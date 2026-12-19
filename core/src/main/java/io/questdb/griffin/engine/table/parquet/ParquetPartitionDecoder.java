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
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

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
    protected final ParquetMetaFileReader parquetMetaReader = new ParquetMetaFileReader();
    protected long allocator;
    protected long decodeContextPtr;
    protected long parquetAddr;
    protected long parquetMetaAddr;
    protected long parquetMetaSize;
    protected long parquetSize;

    public static boolean decodeNoNeedToDecodeFlag(long encodedIndex) {
        return (encodedIndex & 1) == 1;
    }

    public static int decodeRowGroupIndex(long encodedIndex) {
        return (int) ((encodedIndex >> 1) - 1);
    }

    public void classifyReadFailure(Throwable failure) {
        if (parquetAddr == 0 && parquetMetaAddr != 0 && failure instanceof CairoException e && Files.isErrnoFileDoesNotExist(e.getErrno())) {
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

    /**
     * Measures the pages of the rows in the parquet file, see {@link ParquetDecoder#windowPageBytes}; 0 for a decoder of
     * column chunks that are not mapped, whose pages it cannot read before it fetches them.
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
        if (parquetAddr == 0) {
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
        if (decodeContextPtr == 0) {
            decodeContextPtr = ParquetFileDecoder.createDecodeContext(parquetAddr, parquetSize);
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
        ensureDecodeContext();
        final int columnsSize = (int) (columns.size() >>> 1);
        decodeRowGroupWithRowFilter(
                decodeContextPtr, parquetAddr, parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                rowGroupBuffers.ptr(), columnOffset,
                columns.getAddress(), columnsSize,
                rowGroupIndex, rowLo, rowHi,
                filteredRows.getAddress(), filteredRows.size()
        );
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
            DirectLongList filteredRows,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress
    ) {
        ensureDecodeContext();
        final long context = decodeContextPtr;
        setCopiesVarcharSlices(context, isCopyingVarchars);
        if (progress != null) {
            progress.bind(context);
        }
        try {
            decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, columns, rowGroupIndex, rowLo, rowHi, filteredRows);
        } finally {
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
        decodeRowGroupWithRowFilterFillNulls(
                decodeContextPtr, parquetAddr, parquetSize,
                parquetMetaReader.getOrCreateNativeReaderPtr(),
                rowGroupBuffers.ptr(), columnOffset,
                columns.getAddress(), columnsSize,
                rowGroupIndex, rowLo, rowHi,
                filteredRowsAddr, filteredRowsCount
        );
    }

    public long findRowGroupByTimestamp(
            long timestamp,
            long rowLo,
            long rowHi,
            int timestampColumnIndex
    ) {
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
        return true;
    }

    public ParquetMetaFileReader metadata() {
        return parquetMetaReader;
    }

    public boolean isSamePageFrameBinding(ParquetPartitionDecoder other) {
        return parquetMetaAddr == other.parquetMetaAddr && parquetMetaSize == other.parquetMetaSize;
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
        destroy();
        this.parquetMetaAddr = reader.getAddr();
        this.parquetMetaSize = reader.getFileSize();
        this.parquetAddr = parquetAddr;
        this.parquetSize = parquetSize;
        this.allocator = Unsafe.getNativeAllocator(memoryTag);
        this.parquetMetaReader.of(reader);
    }

    /**
     * Creates a shallow copy that shares mmapped regions with the source.
     * Each copy gets its own DecodeContext for thread-safe decoding and its
     * own {@link ParquetMetaFileReader} (with its own lazy native handle).
     * The source must remain valid for the lifetime of this instance — the
     * underlying mmap must outlive both the source and the copy.
     */
    public void of(ParquetPartitionDecoder other) {
        destroy();
        this.parquetMetaAddr = other.parquetMetaAddr;
        this.parquetMetaSize = other.parquetMetaSize;
        this.parquetAddr = other.parquetAddr;
        this.parquetSize = other.parquetSize;
        this.allocator = other.allocator;
        this.parquetMetaReader.of(other.parquetMetaReader);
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
        if (decodeContextPtr == 0) {
            decodeContextPtr = ParquetFileDecoder.createDecodeContext(parquetAddr, parquetSize);
        }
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

    private static native void setCopiesVarcharSlices(long decodeContextPtr, boolean isCopying);


    private void destroy() {
        if (decodeContextPtr != 0) {
            ParquetFileDecoder.destroyDecodeContext(decodeContextPtr);
            decodeContextPtr = 0;
        }
        parquetMetaReader.clear();
        parquetMetaAddr = 0;
        parquetMetaSize = 0;
        parquetAddr = 0;
        parquetSize = 0;
    }

    static {
        Os.init();
    }
}
