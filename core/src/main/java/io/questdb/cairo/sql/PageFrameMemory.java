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
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import org.jetbrains.annotations.Nullable;

/**
 * Represents page frame as a set of per column contiguous memory.
 * For native partitions, it's simply a slice of mmapped memory.
 * For Parquet partitions, it's a deserialized in-memory native format.
 */
public interface PageFrameMemory {
    /**
     * Longs per column in {@link #getColumnTopRows()}.
     */
    int COLUMN_TOP_ROWS_STRIDE = 3;

    /**
     * Populates remaining columns (those not in filterColumnIndexes) for filtered rows.
     * Used for late materialization in Parquet partitions.
     *
     * @param filterColumnIndexes columns already loaded (filter columns)
     * @param filteredRows        rows that passed the filter
     * @param fillWithNulls       whether to fill missing columns with nulls
     * @return true if columns were populated, false if no action was needed
     */
    boolean populateRemainingColumns(IntHashSet filterColumnIndexes, DirectLongList filteredRows, boolean fillWithNulls);

    /**
     * Returns aux (index) vector address for a var-size column.
     */
    long getAuxPageAddress(int columnIndex);

    /**
     * Returns flat list of aux page addresses for all frames.
     * Use with {@link #getColumnOffset()} for efficient access.
     */
    DirectLongList getAuxPageAddresses();

    /**
     * Returns aux (index) vector size for a var-size column.
     */
    default long getAuxPageSize(int columnIndex) {
        return getAuxPageSizes().get(getColumnOffset() + columnIndex);
    }

    /**
     * Returns flat list of aux page sizes for all frames.
     */
    DirectLongList getAuxPageSizes();

    int getColumnCount();

    /**
     * Returns pre-computed offset into flat column arrays for this frame.
     * Usage: {@code getPageAddresses().getQuick(getColumnOffset() + columnIndex)}
     */
    int getColumnOffset();

    /**
     * Returns the column-top rows of each column of this frame, or {@code null} when the frame
     * has none (e.g. native frames): {@link #COLUMN_TOP_ROWS_STRIDE} longs per column, the
     * address and count of its runs ({@code RowGroupBuffers.getChunkTopRowsPtr}) and the frame
     * row of their buffer row 0. Used by {@link PageFrameMemoryRecord} to surface NULL for
     * column-top rows during a lazy fixed-&gt;var conversion, where the decoded source value is an
     * in-band 0 indistinguishable from a real 0.
     */
    default DirectLongList getColumnTopRows() {
        return null;
    }

    /**
     * Returns frame format: {@link PartitionFormat#NATIVE} or {@link PartitionFormat#PARQUET}.
     */
    byte getFrameFormat();

    int getFrameIndex();

    /**
     * Identifies the values the buffers of column {@code columnIndex} hold: two calls that return the same generation
     * see the same values. The frame index, for memory that holds the values of one frame per index.
     */
    default long getDecodeGeneration(int columnIndex) {
        return getFrameIndex();
    }

    /**
     * Whether column {@code columnIndex} is decoded as an aux-only VARCHAR chunk (16-byte aux
     * headers without payload bytes).
     */
    default boolean isAuxOnly(int columnIndex) {
        return false;
    }

    /**
     * Non-zero dictionary identifier when column {@code columnIndex} is decoded directly as dictionary codes
     * ({@code LAYOUT_DICT}), or {@code 0} otherwise.
     */
    default long getDictId(int columnIndex) {
        return 0;
    }

    /**
     * Address of the contiguous {@code [page_start_addr, page_byte_len]} backing page spans for a
     * decoded {@code VARCHAR_SLICE} column, or {@code 0} when unavailable.
     */
    default long getSlicePagesAddress(int columnIndex) {
        return 0;
    }

    /**
     * Number of {@code [page_start_addr, page_byte_len]} entries at {@link #getSlicePagesAddress(int)}.
     */
    default long getSlicePagesCount(int columnIndex) {
        return 0;
    }

    /**
     * Returns the decoded byte size of this frame when it holds a full-projection,
     * full-window, non-row-filtered decode, or {@code -1} otherwise.
     */
    default long getFullWindowDecodedBytes() {
        return -1L;
    }

    /**
     * Returns data vector address for a column.
     */
    long getPageAddress(int columnIndex);

    /**
     * Returns flat list of data page addresses for all frames.
     * Use with {@link #getColumnOffset()} for efficient access.
     */
    DirectLongList getPageAddresses();

    /**
     * Returns data vector size for a column.
     */
    long getPageSize(int columnIndex);

    /**
     * Returns flat list of data page sizes for all frames.
     */
    DirectLongList getPageSizes();

    /**
     * Returns the pool that owns this frame memory's parquet decode buffers, or
     * {@code null} when the memory is not owned by a {@link PageFrameMemoryPool}.
     * A {@link PageFrameMemoryRecord} stamps this on bind so that
     * {@link PageFrameMemoryPool#navigateTo(int, PageFrameMemoryRecord)} can tell
     * "still bound to this pool's live buffers" from "bound to another (possibly
     * freed) pool's buffers" and rebind only when necessary.
     */
    PageFrameMemoryPool getPool();

    /**
     * Returns the exact number of rows this frame holds once materialized, including
     * zero. Every loop over the frame's column buffers must bound itself by this value.
     * <p>
     * It equals the declared span ({@link PageFrame#getRowCountHi()}) when the frame's
     * count is exact ({@link PageFrame#isExactRowCount()}); otherwise it is whatever the
     * decoder actually produced, which is only known after decode.
     */
    long getRowCount();

    /**
     * Returns row ID offset used to compute real row IDs.
     */
    long getRowIdOffset();

    /**
     * Returns the source-row resolver for the current decoded frame.
     */
    default IndexReader.SourceRowResolver getSourceRowResolver() {
        return IndexReader.SourceRowResolver.NONE;
    }

    /**
     * Returns the source column type tag for a type-cast column, or -1 if
     * the column does not require a type cast. Used by
     * {@link PageFrameMemoryRecord} to perform lazy fixed→var conversion.
     */
    int getSourceColumnType(int columnIndex);

    /**
     * Returns true if any column has a column top (zero address).
     */
    default boolean hasColumnTops() {
        final DirectLongList pageAddresses = getPageAddresses();
        final DirectLongList auxPageAddresses = getAuxPageAddresses();
        final int columnOffset = getColumnOffset();
        for (int i = 0, n = getColumnCount(); i < n; i++) {
            // a VARCHAR column of short values has no data vector, so its aux vector tells whether it has a top
            if (pageAddresses.get(columnOffset + i) == 0 && auxPageAddresses.get(columnOffset + i) == 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns true if any of the given columns has a column top (zero address), or, for a null
     * set, if any column has one. A compiled filter reads only the columns of its expression, so
     * checking those ignores both real column tops on unrelated columns and address-0 placeholders
     * left for undecoded columns during Parquet late materialization.
     */
    default boolean hasColumnTops(@Nullable IntHashSet columnIndexes) {
        if (columnIndexes == null) {
            return hasColumnTops();
        }
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            final int columnIndex = columnIndexes.get(i);
            // A VARCHAR column of short strings has a zero data vector but a non-zero aux vector.
            if (getPageAddress(columnIndex) == 0 && getAuxPageAddress(columnIndex) == 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns true if any column requires a lazy type cast (e.g. fixed→varchar
     * conversion for parquet partitions with ALTER COLUMN TYPE).
     */
    boolean hasColumnTypeCasts();
}
