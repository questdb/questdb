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

import io.questdb.cairo.sql.DecodeResourceReleaser;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import org.jetbrains.annotations.Nullable;

/**
 * Common decoding interface for parquet row group data.
 * <p>
 * {@link PageFrameMemoryPool} uses this interface to decode row groups without
 * knowing which metadata source backs the decoder. Two implementations exist:
 * <ul>
 *   <li>{@link ParquetPartitionDecoder} reads metadata from the {@code _pm}
 *       sidecar file. The table reader path uses this for table partitions.</li>
 *   <li>{@link ParquetFileDecoder} parses the parquet footer directly. The
 *       {@code read_parquet()} SQL function uses this for external parquet
 *       files that have no {@code _pm} sidecar.</li>
 * </ul>
 * <p>
 * The interface covers only the operations needed by the memory pool: row group
 * decoding, file identity checks, and column metadata for column-ID mapping.
 * Row group skipping is intentionally not part of this interface — see
 * {@link ParquetRowGroupSkipper} for the dedicated pruning contract.
 * <p>
 * Buffer contract:
 * <ul>
 *   <li>{@link ParquetFileDecoder} materializes decoded native buffers for every requested chunk.</li>
 *   <li>{@link ParquetPartitionDecoder} may represent an all-null decoded chunk as
 *       {@code dataPtr == 0 && auxPtr == 0 && dataSize == 0 && auxSize == 0} to avoid
 *       fetching and materializing parquet bytes.</li>
 * </ul>
 * Callers must therefore treat zero pointers as "logical all-null chunk" rather than
 * blindly dereferencing them. This is already the convention used by the page-frame path.
 * If {@code read_parquet()} ever starts using {@code _pm}, its direct row-group consumers
 * must honor the same contract.
 *
 * @see PageFrameMemoryPool
 * @see ParquetRowGroupSkipper
 */
public interface ParquetDecoder extends DecodeResourceReleaser {

    /**
     * Decodes the specified row range from a row group into native buffers.
     * For {@code _pm}-backed decode, a chunk that is known to be all-null may be
     * returned as zero data/aux pointers and zero sizes instead of materialized
     * null buffers.
     *
     * @param buffers  target buffers that receive decoded column data
     * @param columns  {@code [parquet_column_index, column_type]} pairs
     * @param rowGroup zero-based row group index
     * @param rowLo    first row within the row group (inclusive)
     * @param rowHi    last row within the row group (exclusive)
     * @return number of rows decoded
     */
    int decodeRowGroup(
            RowGroupBuffers buffers,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi
    );

    /**
     * Decodes the specified row range like {@link #decodeRowGroup(RowGroupBuffers, DirectIntList, int, int, int)},
     * as a window of the row group whose windows decompress each page once through {@code progress}, see
     * {@link ParquetDecodeProgress}. A decoder that {@link #isDecodeProgressSupported() does not support progress}
     * decodes the range from the first page of each chunk.
     */
    default void decodeRowGroup(
            RowGroupBuffers buffers,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress
    ) {
        decodeRowGroup(buffers, columns, rowGroup, rowLo, rowHi);
    }

    /**
     * Decodes the specified row range like {@link #decodeRowGroup(RowGroupBuffers, DirectIntList, int, int, int, ParquetDecodeProgress)},
     * optionally allowing zero-copy borrows of uncompressed fixed-width PLAIN pages directly from the backing mmap or
     * explicit-read extents when {@code allowBorrowedData} is true and the caller pins the backing storage for the
     * lifetime of {@code buffers}.
     */
    default void decodeRowGroup(
            RowGroupBuffers buffers,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData
    ) {
        if (progress != null) {
            decodeRowGroup(buffers, columns, rowGroup, rowLo, rowHi, progress);
        } else {
            decodeRowGroup(buffers, columns, rowGroup, rowLo, rowHi);
        }
    }

    /**
     * Decodes the specified row range like
     * {@link #decodeRowGroup(RowGroupBuffers, DirectIntList, int, int, int, ParquetDecodeProgress, boolean)},
     * optionally permitting unaligned borrowed fixed-width PLAIN slices when {@code allowUnalignedBorrowedData}
     * is true. Callers MUST set {@code allowUnalignedBorrowedData} only when every downstream consumer handles
     * unaligned pointers safely.
     */
    default void decodeRowGroup(
            RowGroupBuffers buffers,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData,
            boolean allowUnalignedBorrowedData
    ) {
        decodeRowGroup(buffers, columns, rowGroup, rowLo, rowHi, progress, allowBorrowedData);
    }

    /**
     * The bytes of the decompressed pages that a decode of rows {@code [rowLo, rowHi)} of the columns through
     * {@code progress} would hold, which a reader reserves before the decode: the decode, as
     * {@link #decodeRowGroup(RowGroupBuffers, DirectIntList, int, int, int, ParquetDecodeProgress)} or a decode of rows a
     * filter keeps among them through the progress, resumes the directories of the chunks' pages that the measure reads
     * into the progress. The native allocator {@code allocator} charges what the measure reads into the progress.
     */
    long windowPageBytes(
            long allocator,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress
    );

    /**
     * The rows of row group {@code rowGroup}.
     */
    long getRowGroupRows(int rowGroup);

    /**
     * Decodes a row group applying a row filter. Rows not in the filter are skipped.
     *
     * @param buffers           target buffers
     * @param columnOffset      starting offset in the columns list
     * @param columns           {@code [parquet_column_index, column_type]} pairs
     * @param rowGroup          zero-based row group index
     * @param rowLo             first row within the row group (inclusive)
     * @param rowHi             last row within the row group (exclusive)
     * @param filteredRowsAddr  address of the sorted row indices to decode, a LONG each
     * @param filteredRowsCount number of row indices at the address
     */
    void decodeRowGroupWithRowFilter(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount
    );

    default void decodeRowGroupWithRowFilter(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean allowBorrowedData
    ) {
        decodeRowGroupWithRowFilter(buffers, columnOffset, columns, rowGroup, rowLo, rowHi, filteredRowsAddr, filteredRowsCount);
    }

    /**
     * Decodes the {@code filteredRowsCount} rows at {@code filteredRowsAddr} like
     * {@link #decodeRowGroupWithRowFilter(RowGroupBuffers, int, DirectIntList, int, int, int, long, long)}. With
     * {@code isCopyingVarchars}, it copies the VARCHAR values of those rows out of their pages into the buffers, so the
     * buffers hold no page and cost the bytes of the rows they keep. With a {@code progress}, the rows are a window of
     * the row group, whose windows decompress each page once, see {@link ParquetDecodeProgress}. A decoder that cannot
     * copy the values leaves them in their pages, and one that does not
     * {@link #isDecodeProgressSupported() support progress} decodes the rows from the first page of each chunk.
     */
    default void decodeRowGroupPacked(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress
    ) {
        decodeRowGroupPacked(buffers, columnOffset, columns, rowGroup, rowLo, rowHi, filteredRowsAddr, filteredRowsCount, isCopyingVarchars, progress, false);
    }

    default void decodeRowGroupPacked(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean isCopyingVarchars,
            @Nullable ParquetDecodeProgress progress,
            boolean allowBorrowedData
    ) {
        decodeRowGroupWithRowFilter(buffers, columnOffset, columns, rowGroup, rowLo, rowHi, filteredRowsAddr, filteredRowsCount, allowBorrowedData);
    }

    /**
     * Decodes a row group applying a row filter, filling unfiltered positions
     * with null values.
     *
     * @param buffers      target buffers
     * @param columnOffset starting offset in the columns list
     * @param columns      {@code [parquet_column_index, column_type]} pairs
     * @param rowGroup     zero-based row group index
     * @param rowLo        first row within the row group (inclusive)
     * @param rowHi        last row within the row group (exclusive)
     * @param filteredRows sorted list of row indices to decode
     */
    void decodeRowGroupWithRowFilterFillNulls(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            DirectLongList filteredRows
    );

    /**
     * Same as {@link #decodeRowGroupWithRowFilterFillNulls(RowGroupBuffers, int, DirectIntList, int, int, int, DirectLongList)},
     * but takes the filtered rows as a raw memory range.
     *
     * @param buffers           target buffers
     * @param columnOffset      starting offset in the columns list
     * @param columns           {@code [parquet_column_index, column_type]} pairs
     * @param rowGroup          zero-based row group index
     * @param rowLo             first row within the row group (inclusive)
     * @param rowHi             last row within the row group (exclusive)
     * @param filteredRowsAddr  address of the sorted row indices to decode
     * @param filteredRowsCount number of row indices at the address
     */
    void decodeRowGroupWithRowFilterFillNulls(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount
    );

    default void decodeRowGroupWithRowFilterFillNulls(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowGroup,
            int rowLo,
            int rowHi,
            long filteredRowsAddr,
            long filteredRowsCount,
            boolean allowBorrowedData
    ) {
        decodeRowGroupWithRowFilterFillNulls(buffers, columnOffset, columns, rowGroup, rowLo, rowHi, filteredRowsAddr, filteredRowsCount);
    }

    /**
     * Tests the conjuncts of a filter for rows {@code [rowLo, rowHi)} of a row group on the dictionaries of its columns,
     * which {@code filter} names, and returns true, or false for a decoder that cannot read the pages of its chunks before
     * it fetches them. {@code state} is the state of the filter in the Rust expression engine, open for the execution, and
     * {@code share} the bytes its evaluation may take. The dictionaries and the pages of the rows that it leaves stay
     * decompressed in {@code progress} for the decodes of those rows.
     */
    default boolean filterByDictionaries(ParquetDictionaryFilter filter, long state, long share, int rowGroup, int rowLo, int rowHi,
                                         ParquetDecodeProgress progress) {
        return filterByDictionaries(filter, state, share, rowGroup, rowLo, rowHi, progress, 0, -1);
    }

    default boolean filterByDictionaries(ParquetDictionaryFilter filter, long state, long share, int rowGroup, int rowLo, int rowHi,
                                         ParquetDecodeProgress progress, long initialKeptAddr, int initialKeptCount) {
        return false;
    }

    /**
     * Tests single-key dynamic runtime filters registered on {@code filter} against the RLE dictionaries of rows
     * {@code [rowLo, rowHi)} of {@code rowGroup}.
     */
    default boolean filterByDictionariesRf(ParquetDictionaryFilter filter, int rowGroup, int rowLo, int rowHi,
                                           ParquetDecodeProgress progress) {
        return false;
    }

    /**
     * Returns the number of columns described in the parquet metadata.
     * Used by {@link io.questdb.cairo.sql.PageFrameMemoryPool} to build the
     * column-ID-to-index map for a decode projection.
     */
    int getColumnCount();

    /**
     * Returns the column ID (writer index / field_id) for the given column.
     * Returns a negative value when the parquet file does not carry field IDs
     * (e.g. external files not written by QuestDB).
     *
     * @param columnIndex zero-based column index within the parquet file
     */
    int getColumnId(int columnIndex);

    /**
     * Returns the QuestDB column type stored in the parquet file for the given
     * parquet column index. Used by query-path lazy-conversion code to decide
     * whether the stored type matches the table's current column type.
     *
     * @param columnIndex zero-based column index within the parquet file
     */
    int getColumnType(int columnIndex);

    /**
     * Returns the explicit-IO {@code FileExtents} address bound to this decoder, or {@code 0} when backed by a mapped
     * file or remote chunk source.
     */
    default long getExtentsAddr() {
        return 0;
    }

    /**
     * Returns the base address of the parquet data file backing this decoder.
     * Used by the memory pool to detect when the underlying file changes and
     * the decoder needs to be re-initialized.
     */
    long getFileAddr();

    /**
     * Returns the size in bytes of the parquet data file backing this decoder.
     * Used together with {@link #getFileAddr()} for file identity checks.
     */
    long getFileSize();

    /**
     * Returns a stable identity token distinguishing distinct open files or partitions when {@link #getFileAddr()} is
     * {@code 0} (explicit IO).
     */
    default long getPageFrameFileId() {
        return 0;
    }

    /**
     * Whether a decode through a {@link ParquetDecodeProgress} resumes the chunks of a row group decoded in
     * windows, so that each of its pages decompresses once.
     */
    default boolean isDecodeProgressSupported() {
        return false;
    }

    /**
     * Lists the byte ranges that must be read into the bound {@code FileExtents} before decoding {@code columns} of
     * rows {@code [rowLo, rowHi)} (or {@code rowCount} filtered rows at {@code rowsAddr}) of {@code rowGroupIndex}.
     */
    default void listMissing(
            long allocator,
            DirectIntList columns,
            int rowGroupIndex,
            int rowLo,
            int rowHi,
            long rowsAddr,
            long rowCount,
            ParquetDecodeProgress progress
    ) {
        throw new UnsupportedOperationException("listMissing is not supported by " + getClass().getSimpleName());
    }

    /**
     * Releases a native resource previously handed out by {@link #takeDecodeResource()}.
     * No-op for {@code 0} and for decoders that hold no per-decode resource.
     *
     * @param resource an opaque handle from {@link #takeDecodeResource()}
     */
    @Override
    default void releaseDecodeResource(long resource) {
    }

    /**
     * Configures the per-slot bitset of VARCHAR columns that may decode in aux-only mode (16-byte
     * aux headers only, skipping payload decompression/copies), or clears it when {@code words} is
     * null or empty. Callers must clear the bitset in a {@code finally} block after each decode call.
     */
    default void setAuxOnlyColumns(@Nullable DirectLongList words) {
    }

    /**
     * Configures the per-slot bitset of columns that may decode directly into dictionary codes
     * ({@code LAYOUT_DICT}), or clears it when {@code words} is null or empty. Callers must clear
     * the bitset in a {@code finally} block after each decode call.
     */
    default void setDictColumns(@Nullable DirectLongList words) {
    }

    /**
     * Hints the maximum number of upcoming row groups to prefetch ahead via {@code MADV_WILLNEED} on
     * {@code mmap}-backed sequential scans. Passing {@code 0} disables cross-row-group lookahead for brief or
     * small-LIMIT early-stop scans; passing {@code -1} suppresses per-worker {@code MADV_WILLNEED} when a
     * cross-worker coordinator already issued deduplicated read-ahead for this row group.
     */
    default void setPrefetchLookaheadRgs(int maxLookaheadRgs) {
    }

    /**
     * Whether this decoder reads directly from a mapped file ({@code mmap}) rather than explicit-IO
     * extents or remote storage.
     */
    default boolean isMmapBacked() {
        return false;
    }

    /**
     * Returns the number of row groups in this Parquet file, or {@code -1} when unavailable.
     */
    default int getRowGroupCount() {
        return -1;
    }

    /**
     * Returns the sum of compressed bytes of {@code columns} (`[parquetColIdx, type]` pairs) in
     * {@code rowGroupIndex} without performing I/O or JNI, or {@code -1} when unavailable.
     */
    default long getRowGroupColumnsCompressedBytes(int rowGroupIndex, DirectIntList columns) {
        return -1L;
    }

    /**
     * Issues coalesced {@code MADV_WILLNEED} read-ahead for {@code columns} across row groups
     * {@code [rgLo, rgHi)} capped at {@code maxBytes} on {@code mmap}-backed decoders. When
     * {@code isBackward} is true, prioritizes the highest row group ({@code rgHi - 1}) first.
     */
    default long prefetchRowGroupRange(DirectIntList columns, int rgLo, int rgHi, long maxBytes, boolean isBackward) {
        return 0L;
    }

    /**
     * Returns and clears any native resource the most recent {@code decodeRowGroup*}
     * call acquired and that must outlive the decoded buffers. Decoders whose decoded
     * buffers reference bytes the decoder itself keeps mapped (the mmap-backed paths)
     * own no transferable resource and return {@code 0}.
     *
     * @return an opaque resource handle, or {@code 0} when there is nothing to hold
     */
    default long takeDecodeResource() {
        return 0;
    }
}
