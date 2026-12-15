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

import io.questdb.cairo.idx.IndexReader;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;

/**
 * Represents a contiguous fragment of a table partition.
 * <p>
 * When it comes to data access, page frames should not be used directly
 * as it's only valid for partitions in the native format. Instead,
 * a combination of {@link PageFrameAddressCache} and {@link PageFrameMemoryPool}
 * should be used.
 */
public interface PageFrame {
    // Cells of one dedup key page, see getDedupKeyPage().
    int DEDUP_KEY_PAGE_AUX_ADDRESS = 3;
    int DEDUP_KEY_PAGE_AUX_SIZE = 4;
    int DEDUP_KEY_PAGE_CELLS = 6;
    int DEDUP_KEY_PAGE_COLUMN_ID = 0;
    int DEDUP_KEY_PAGE_DATA_ADDRESS = 1;
    int DEDUP_KEY_PAGE_DATA_SIZE = 2;
    int DEDUP_KEY_PAGE_TOP = 5;

    /**
     * Auxiliary index page for variable-length column types, such as Varchar, String, and Binary.
     * <p>
     * Can be called only for frames in native format.
     *
     * @param columnIndex index of variable length column
     * @return contiguous memory address containing offsets for variable value entries
     */
    long getAuxPageAddress(int columnIndex);

    /**
     * Return the size of the page frame aux vector in bytes.
     * <p>
     * Can be called only for frames in native format.
     *
     * @param columnIndex index of column
     * @return size of column in bytes
     */
    long getAuxPageSize(int columnIndex);

    /**
     * The count of columns in the page frame. In some cases it is possible to have
     * page frame with no columns.
     *
     * @return column count
     */
    int getColumnCount();

    /**
     * One cell of a non-timestamp dedup key column of a native custom-decode frame: the
     * column ID, the full data and aux vectors, and the physical column top (see the
     * {@code DEDUP_KEY_PAGE_*} cells). Like the designated timestamp, the partition frame
     * decoder borrows these as base views to resolve duplicates even when the query does
     * not select the key. Addresses are zero for a frame that is not custom-decoded.
     *
     * @param key  dedup key ordinal, in table metadata order, below {@link #getDedupKeyPageCount()}
     * @param cell one of the {@code DEDUP_KEY_PAGE_*} cells
     */
    default long getDedupKeyPage(int key, int cell) {
        throw new UnsupportedOperationException();
    }

    /**
     * Count of the dedup key pages this frame carries; constant across the frames of one cursor.
     */
    default int getDedupKeyPageCount() {
        return 0;
    }

    /**
     * Address of the full designated-timestamp vector used by a borrowed native base view.
     */
    default long getDesignatedTimestampPageAddress() {
        return 0;
    }

    /**
     * Size of the full designated-timestamp vector used by a borrowed native base view.
     */
    default long getDesignatedTimestampPageSize() {
        return 0;
    }

    /**
     * Physical column top of the designated timestamp.
     */
    default long getDesignatedTimestampPageTop() {
        return 0;
    }

    /**
     * Per-column runtime source tag.
     *
     * @param columnIndex index of the column
     * @return {@link DataSource#DIRECT} for a normally memory-mapped column, or
     * {@link DataSource#COVERED} for a column whose values are decoded
     * from the covering index sidecar by the worker-side decode arm.
     * Default {@link DataSource#DIRECT} keeps all existing frames unchanged.
     */
    default byte getColumnSource(int columnIndex) {
        return DataSource.DIRECT;
    }

    /**
     * The posting-index sidecar include index that covered query column
     * {@code columnIndex} decodes from, i.e. the argument passed to
     * {@code CoveringRowCursor.getCoveredXxx(includeIdx)}. Defined only for
     * columns that report {@link DataSource#COVERED}; {@code -1} otherwise
     * (the symbol key column and any non-covered column). Consumed by the
     * worker-side covered decode arm.
     */
    default int getCoveredIncludeIndex(int columnIndex) {
        return -1;
    }

    /**
     * The deduplicated set of sidecar include indices this frame's covered
     * columns decode from — passed as the required-cover-columns argument when
     * opening a covering cursor over the frame's posting reader. {@code null}
     * for non-covered frames.
     */
    default int[] getCoveredIncludeIndices() {
        return null;
    }

    /**
     * The resolved WHERE symbol key whose rows this frame's covered columns
     * belong to. Meaningful only for covered frames (frames that report at
     * least one {@link DataSource#COVERED} column); other frames return the
     * not-found sentinel. Consumed by the worker-side covered decode arm.
     */
    default int getCoveredKey() {
        return SymbolTable.VALUE_NOT_FOUND;
    }

    /**
     * Exclusive high row index, within the base partition, of the range this
     * covered frame's rows were produced from. {@code -1L} for non-covered frames.
     * <p>
     * Note: the non-covered sentinel here is {@code -1L} (a row index), which is
     * distinct from {@link SymbolTable#VALUE_NOT_FOUND} ({@code -2}) used by
     * {@link #getCoveredKey()}. Do not conflate the two.
     */
    default long getCoveredRowHi() {
        return -1;
    }

    /**
     * Inclusive low row index, within the base partition, of the range this
     * covered frame's rows were produced from. {@code -1L} for non-covered frames.
     * <p>
     * Note: the non-covered sentinel here is {@code -1L} (a row index), which is
     * distinct from {@link SymbolTable#VALUE_NOT_FOUND} ({@code -2}) used by
     * {@link #getCoveredKey()}. Do not conflate the two.
     */
    default long getCoveredRowLo() {
        return -1;
    }

    /**
     * Returns page frame format.
     * <p>
     * Possible values: {@link PartitionFormat#NATIVE} and {@link PartitionFormat#PARQUET}.
     */
    byte getFormat();

    IndexReader getIndexReader(int columnIndex, int direction);

    /**
     * Returns the high row, exclusive, to ask this frame's INDEX for. See {@link #getIndexRowLo()}.
     */
    default long getIndexRowHi() {
        return getPartitionHi();
    }

    default long getIndexRowLo() {
        return getPartitionLo();
    }

    /**
     * Return the address of the start of the page frame or if this page represents
     * a column top (a column that was added to the table when other columns already
     * had data) then return 0.
     * <p>
     * Can be called only for frames in native format.
     *
     * @param columnIndex index of column
     * @return address of column or 0 if column is empty
     */
    long getPageAddress(int columnIndex);

    /**
     * Return the size of the page frame data vector in bytes.
     * <p>
     * Can be called only for frames in native format.
     *
     * @param columnIndex index of column
     * @return size of column in bytes
     */
    long getPageSize(int columnIndex);

    /**
     * Physical column top for a borrowed native base view.
     */
    default long getPageTop(int columnIndex) {
        return 0;
    }

    default ParquetDecoder getParquetDecoder() {
        return null;
    }

    /**
     * Returns row group index corresponding to the Parquet page frame.
     * <p>
     * Possible values: {@link PartitionFormat#NATIVE} and {@link PartitionFormat#PARQUET}.
     */
    int getParquetRowGroup();

    /**
     * Returns high row index within the row group, exclusive.
     */
    int getParquetRowGroupHi();

    /**
     * Returns low row index within the row group, inclusive.
     */
    int getParquetRowGroupLo();

    /**
     * Returns the exclusive logical row high bound within this frame's custom
     * partition window. Unlike Parquet row-group offsets, this value can span
     * the complete table row domain.
     */
    default long getPartitionFrameRowHi() {
        return getParquetRowGroupHi();
    }

    /**
     * Returns the inclusive logical row low bound within this frame's custom
     * partition window. Unlike Parquet row-group offsets, this value can span
     * the complete table row domain.
     */
    default long getPartitionFrameRowLo() {
        return getParquetRowGroupLo();
    }

    /**
     * Opaque Rust logical-frame state; zero when this frame is base-only.
     */
    default long getPartitionFrameState() {
        return 0;
    }

    /**
     * Return high row index within the frame's partition, exclusive.
     */
    long getPartitionHi();

    /**
     * Return index of the partition the frame belongs to.
     */
    int getPartitionIndex();

    /**
     * Return low row index within the frame's partition, inclusive.
     */
    long getPartitionLo();

    /**
     * The number of rows this inexact frame yields once decoded, when it is known without
     * decoding: a frame over a whole cold-delta window whose row count a reader resolved
     * before. {@code -1} otherwise, also for an exact frame, whose span is its row count.
     * Counts and skips may use it instead of decoding the frame; reads still decode it.
     */
    default long getResolvedRowCount() {
        return -1;
    }

    /**
     * Upper bound on the number of rows this frame yields once decoded. It is always
     * the declared input span, {@code getPartitionHi() - getPartitionLo()}: a frame
     * never produces more rows than it covers.
     * <p>
     * Buffer allocation and scheduling may size by this value. Loops over decoded
     * columns must use {@link PageFrameMemory#getRowCount()} instead, which is only
     * guaranteed to equal this bound when {@link #isExactRowCount()} is true.
     */
    default long getRowCountHi() {
        return getPartitionHi() - getPartitionLo();
    }

    /**
     * Lower bound on the number of rows this frame yields once decoded. Equals
     * {@link #getRowCountHi()} for a frame whose declared span is exact. A frame
     * that may drop rows during decode (e.g. a cold-delta window that resolves
     * duplicates while reading) reports {@code 0} here: its declared span is a
     * safe upper bound, not a promise.
     * <p>
     * Always within {@code [0, getRowCountHi()]}.
     */
    default long getRowCountLo() {
        return getRowCountHi();
    }

    /**
     * Whether the declared span {@code getPartitionHi() - getPartitionLo()} is the
     * exact number of rows this frame yields once decoded, i.e.
     * {@link #getRowCountLo()} {@code ==} {@link #getRowCountHi()}.
     * <p>
     * Pre-decode shortcuts (counts, cursor sizes, LIMIT/OFFSET, frame skipping,
     * time-frame navigation) may rely on the declared span only when this is true.
     * Otherwise they must decode and use {@link PageFrameMemory#getRowCount()}.
     */
    default boolean isExactRowCount() {
        return getRowCountLo() == getRowCountHi();
    }

    /**
     * Tells whether this frame is one of the skip-only skeletons {@link PageFrameCursor#next(long)} hands back for a span the
     * caller has already decided to discard. A skeleton carries a row span and nothing else: no page addresses,
     * and a span cut wherever the skip landed rather than where a readable scan would cut a frame. It therefore
     * neither reads nor occupies a page-frame slot - {@code PageFrameRecordCursorImpl.skipRows()} keeps it out of
     * {@link PageFrameAddressCache}, which indexes frames by their position in the scan.
     */
    default boolean isSkipSkeleton() {
        return false;
    }
}
