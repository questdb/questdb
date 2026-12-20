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

import io.questdb.cairo.ReaderScanProfile;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * A cursor interface for iterating over page frames in QuestDB tables.
 * <p>
 * PageFrameCursor provides efficient access to table data organized in page frames,
 * supporting both full data access and lightweight metadata-only operations for
 * scenarios like skip/limit queries. It extends QuietCloseable for resource management
 * and SymbolTableSource for symbol table access.
 * <p>
 * The cursor supports:
 * <ul>
 * <li>Sequential iteration through page frames with {@link #next()}</li>
 * <li>Skip-aware iteration with {@link #next(long)} for efficient limit queries</li>
 * <li>Size calculation and metadata access</li>
 * <li>Column index mapping for query execution</li>
 * <li>Symbol table access for symbol columns</li>
 * </ul>
 */
public interface PageFrameCursor extends QuietCloseable, SymbolTableSource {

    /**
     * Calculates the number of rows left in the cursor across all page frames, and updates the provided counter.
     * <p>
     * This method provides an efficient way to determine the number of remaining rows without having to
     * iterate through all page frames. The implementation should update the counter with the calculated
     * size information.
     * <p>
     * Note: This method is only guaranteed to work correctly if {@link #supportsSizeCalculation()}
     * returns {@code true}.
     *
     * @param counter the counter object to be updated with size information
     * @see #supportsSizeCalculation()
     * @see #size()
     */
    void calculateSize(RecordCursor.Counter counter);

    default void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        calculateSize(counter);
    }

    /**
     * Returns column mapping that bundles local (query) column indexes
     * and writer indexes (field_ids) for parquet column mapping.
     */
    ColumnMapping getColumnMapping();

    /**
     * Returns the number of rows remaining in the current interval that have not yet been
     * processed by this cursor.
     * <p>
     * This method provides an efficient count of unprocessed rows in the interval currently
     * being scanned, without requiring iteration through the data. It is primarily used for
     * size calculation operations in conjunction with {@link #calculateSize(RecordCursor.Counter)},
     * allowing quick determination of the total number of rows available in the cursor.
     * <p>
     * The returned value represents rows in the current interval only. For cursors spanning
     * multiple intervals and/or partitions, this count does not include rows from intervals/partitions
     * that have not yet been visited.
     *
     * @return the number of unprocessed rows remaining in the current partition
     * @see #calculateSize(RecordCursor.Counter)
     * @see #size()
     */
    long getRemainingRowsInInterval();

    /**
     * Returns the symbol table for the specified column index.
     * <p>
     * This method provides access to symbol tables for symbol columns, allowing efficient
     * lookup and resolution of symbol values. The column index should correspond to the
     * local query column index.
     *
     * @param columnIndex the local column index for which to retrieve the symbol table
     * @return the symbol table for the specified column, or {@code null} if the column is not a symbol column
     * @throws IllegalArgumentException if the column index is invalid
     */
    @Override
    StaticSymbolTable getSymbolTable(int columnIndex);

    /**
     * Returns true when the cursor drops whole parquet row groups up front using pushed-down filter
     * conditions, so its iteration is not a 1:1 pass over the physical partition rows.
     * <p>
     * Partition-level metadata counts ({@link #size()} and {@link #calculateSize(RecordCursor.Counter)})
     * include physical rows from pruned row groups, so callers must instead sum the frames
     * {@link #next()} returns (pruning drops whole row groups and a frame never spans two, so every
     * frame holds only rows the scan yields) and report an unknown upfront size. {@link #next(long)}
     * itself respects pushdown pruning and never collapses a Parquet partition into a physical-row
     * skip skeleton while a pushdown filter is active. Defaults to false for cursors without pushdown.
     */
    default boolean hasActivePushdownFilter() {
        return false;
    }

    /**
     * Returns true when a frame of this cursor can be custom: a frame with a non-zero
     * {@link PageFrame#getPartitionFrameState()}. Such a frame has no readable raw page
     * addresses; only {@link PageFrameMemoryPool} can materialize it. Zero-copy consumers,
     * such as the parquet exporters, must read these cursors row by row.
     */
    default boolean hasCustomFrames() {
        return false;
    }

    /**
     * Returns true when this cursor may produce a frame whose row count is inexact, i.e.
     * one that decodes to fewer rows than its declared span (see
     * {@link PageFrame#isExactRowCount()}). Metadata-only shortcuts that trust declared
     * spans (sizes, skipping, LIMIT clamps) must not be taken on such a cursor.
     */
    default boolean hasInexactFrames() {
        return false;
    }

    /**
     * Returns true if the cursor belongs to an external parquet file, false in case of table partition files.
     */
    boolean isExternal();

    /**
     * Returns whether the cursor knows, without opening a frame, that it has no rows in this
     * execution, such as the cursor of a gate whose runtime constant is false. A parent can then skip
     * work for the rows, such as building a hash table; see {@link RecordCursor#isKnownEmpty()}. The
     * answer stays the same for the execution. False does not mean that the cursor has rows.
     */
    default boolean isKnownEmpty() {
        return false;
    }

    /**
     * Fetches the next page frame without skipping any rows.
     * <p>
     * This is a convenience method equivalent to calling {@link #next(long)} with a skip target of 0.
     *
     * @return the next page frame, or {@code null} if no more frames are available
     * @see #next(long)
     */
    default PageFrame next() {
        return next(0);
    }

    /**
     * Fetches the next page frame taking into account the skip target. The skip target is the
     * number of rows the outer code is looking to skip. This typically occurs in "limit" queries
     * where not all rows of the dataset are fetched.
     * <p>
     * When the next frame size is under the skip target, the implementor is required to set at least these attributes
     * on the fetched frame:
     * <ul>
     * <li>partition lo</li>
     * <li>partition hi</li>
     * <li>partition index</li>
     * </ul>
     * <p>
     * This is a lightweight frame, which should be calculated purely from metadata, e.g. to avoid lifting any of the
     * table's data.
     * <p>
     * A lightweight frame may span what a readable scan would cut into SEVERAL frames, as long as its row span stays
     * within the skip target: the caller only charges the span against the skip. An implementation is free to collapse
     * a whole run of about-to-be-discarded frames into one, and the native cursors do exactly that - a composite
     * partition would otherwise hand the caller one frame per piece.
     * <p>
     * When partition size is over the skip target, even partially - a fully populated object must be produced.
     *
     * @param skipTarget the number of rows user wants to skip over in a limit SQL query
     * @return either a fully populated or lightweight frame, or {@code null} if no more frames are available
     */
    @Nullable
    PageFrame next(long skipTarget);

    /**
     * Makes the page frames of the walks from the top ramp up to their regular size, for a reader
     * that may stop after its first rows: the first frame holds at most {@code firstFrameRowCount}
     * rows, and every frame after it at most the rows of the frames before it divided by the shared
     * query worker count, until frames reach the size that they take without the ramp-up. A reader
     * that stops early then waits only for small frames, while the frames of a long read grow
     * geometrically to their regular size. A frame never holds more rows than it would without the
     * ramp-up. The ramp-up does not resize the frames of Parquet partitions or the sub-frames that
     * materialize a Delta partition window with late rows, but their rows count among the rows
     * before. Opening the cursor again drops the ramp-up. Cursors that cannot split their frames
     * ignore the call.
     *
     * @param firstFrameRowCount the rows of the first frame, greater than zero
     */
    default void rampUpFrameSizes(int firstFrameRowCount) {
        // no-op by default
    }

    /**
     * Same as {@link #rampUpFrameSizes(int)}, and when {@code isParquetPrefixCapped} is {@code true}
     * also caps the leading Parquet row group's first frame to the remaining {@code firstFrameRowCount}
     * prefix budget (only when the remaining rows in that row group exceed twice the budget, leaving
     * the rest of the row group and every following row group uncut). Callers that pull a lazy local
     * prefix before parallel dispatch (such as {@code AsyncFilteredRecordCursor#nextLocal}) opt in so
     * a single large Parquet row group does not execute serially on one thread, while callers that
     * dispatch every frame eagerly leave it {@code false}.
     *
     * @param firstFrameRowCount    the rows of the first frame, greater than zero
     * @param isParquetPrefixCapped whether to cap the leading Parquet row group to the prefix budget
     */
    default void rampUpFrameSizes(int firstFrameRowCount, boolean isParquetPrefixCapped) {
        rampUpFrameSizes(firstFrameRowCount);
    }

    /**
     * Lets each page frame the cursor computes from here on hold up to {@code maxRows} rows, until {@code of()} binds
     * the cursor to a read again. A cursor that does not split partition frames by row count ignores it.
     */
    default void setPageFrameMaxRows(int maxRows) {
        // no-op by default
    }

    /**
     * Tells the cursor that the caller holds no pointer into the memory of any frame
     * {@link #next(long)} has returned so far, the most recent one included, and never
     * reads those frames again. A cursor that materializes frames into native memory it
     * owns may then free that memory or reuse it for the frames it returns next.
     * Partitions stay open: unlike {@link #releaseOpenPartitions()}, this does not unmap
     * partition files, which the reader keeps or drops by its scan profile (see
     * {@link #setScanProfile}).
     * <p>
     * A caller that reads frames one at a time and copies what it keeps, such as QWP
     * egress, calls this before each {@link #next(long)}. A caller that collects frames
     * before it reads them, such as the async page-frame sequences, must not call it.
     */
    default void releaseConsumedFrames() {
        // no-op by default
    }

    /**
     * Releases the partitions of every frame returned before the most recent one. The
     * caller holds no pointer into the memory of those frames and never reads them again;
     * it may still read the most recent frame. A cursor that materializes frames into
     * native memory it owns frees the memory of those frames too.
     */
    default void releaseOpenPartitions() {
        // no-op by default
    }

    /**
     * Lowers the maximum number of rows in the native page frames that the cursor produces from
     * partitions it enters after this call. The cap applies only below the
     * {@code cairo.sql.page.frame.max.rows} limit that the cursor took from the execution context
     * when it opened; a cap at or above that limit has no effect. The cap does not split Parquet
     * row groups, nor custom frames, which only {@link PageFrameMemoryPool} materializes and whose
     * size the partition's sub-frame size determines.
     * <p>
     * Call this before the cursor returns its first frame, or right after {@link #toTop()}, so
     * that it applies to every frame. The cap stays in effect until the cursor opens again.
     * <p>
     * A consumer that can predict how much output each row produces, such as a hash join that
     * knows how many build rows each key matches, uses this to keep one frame's output within what
     * a single task may write. The default implementation ignores the cap, for cursors whose frames
     * have no row limit.
     *
     * @param maxRows the maximum number of rows in a native frame, at least 1
     */
    default void capPageFrameRows(long maxRows) {
        // no-op by default
    }

    /**
     * Sets the scan profile of the underlying reader (kernel page-cache
     * hints, partition retention on pool return). See
     * {@link io.questdb.cairo.ReaderScanProfile} for the meaning of each
     * value.
     * <p>
     * Default implementation is a no-op for cursors that are not backed by a
     * {@link io.questdb.cairo.TableReader}; backed cursors delegate to
     * {@link io.questdb.cairo.TableReader#setScanProfile}.
     *
     * @param profile the profile to adopt (non-null)
     */
    default void setScanProfile(ReaderScanProfile profile) {
        // no-op by default
    }

    /**
     * Notifies the cursor that the consumer stops pulling rows for reasons
     * unrelated to query execution, such as network backpressure or a
     * suspended PGWire portal. Timing-aware cursors exclude the interval
     * until {@link #resumeTimer()} from active execution time. No-op by
     * default. Both methods are idempotent.
     */
    default void suspendTimer() {
    }

    /**
     * Ends the wait interval started by {@link #suspendTimer()}. No-op by
     * default and when the cursor is not suspended.
     */
    default void resumeTimer() {
    }

    /**
     * @return number of rows in all page frames
     */
    long size();

    /**
     * Returns a cheap O(1) row-count estimate from already-loaded metadata without opening
     * partitions or binding Delta Runs, or -1 if unavailable. May over- or under-count on
     * cold Delta tables; callers that need an exact count must use {@link #size()}.
     */
    default long sizeEstimate() {
        return size();
    }

    /**
     * Returns a row-count upper bound (never less than the rows yielded), or -1 if unavailable.
     * May open Delta partition catalogs on cold Delta tables to include late Run rows, unlike
     * {@link #sizeEstimate()} which stays O(1) on already-loaded metadata.
     */
    default long sizeUpperBound() {
        return sizeEstimate();
    }

    /**
     * @return true if cursor supports fast size calculation,
     * i.e. {@link #calculateSize(RecordCursor.Counter)} is properly implemented.
     */
    boolean supportsSizeCalculation();

    /**
     * Returns the cursor to the beginning of the page frame.
     */
    void toTop();
}
