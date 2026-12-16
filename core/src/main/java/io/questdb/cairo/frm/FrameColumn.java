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

package io.questdb.cairo.frm;

import io.questdb.cairo.frm.file.RecycleBin;
import io.questdb.cairo.idx.PostingSealPurgeSink;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.function.BooleanSupplier;

public interface FrameColumn extends Closeable {
    /**
     * Column type for contiguous file columns, usually it means it's a partition or a WAL segment stored on disk
     */
    int COLUMN_CONTIGUOUS_FILE = 0;
    /**
     * Column type for memory columns, usually it comes from uncommitted, sorted data stored in memory or mapped WAL files
     */
    int COLUMN_MEMORY = 1;

    void addTop(long value);

    /**
     * Appends source frame to this frame starting at the specific offset in this frame.
     *
     * @param appendOffsetRowCount offset in number of rows after which data is appended
     * @param sourceColumn         the source frame
     * @param sourceLo             low index in the source frame
     * @param sourceHi             high index in the source frame, exclusive
     * @param commitMode           the commit mode, which drives durability of the change. The write is not flushed
     *                             here: under {@link io.questdb.cairo.CommitMode#SYNC} it leaves its files for
     *                             {@link #sync()} to flush, and any other mode flushes nothing.
     */
    void append(long appendOffsetRowCount, FrameColumn sourceColumn, long sourceLo, long sourceHi, int commitMode);

    /**
     * Appends the MERGE of two sources to this column's tail, interleaved by {@code mergeIndexAddr}.
     *
     * @param mergeIndexAddr native address of the merge index
     * @param mergeIndexRows number of rows the index describes, which is the number of rows appended
     */
    void merge(
            long appendOffsetRowCount,
            FrameColumn sourceColumn1,
            long source1Lo,
            long source1Hi,
            FrameColumn sourceColumn2,
            long source2Lo,
            long source2Hi,
            long mergeIndexAddr,
            long mergeIndexRows,
            int commitMode
    );

    void appendNulls(long rowCount, long sourceColumnTop, int commitMode);

    void close();

    int getColumnIndex();

    long getColumnTop();

    int getColumnType();

    long getContiguousAuxAddr(long rowHi);

    long getContiguousDataAddr(long rowHi);

    long getPrimaryFd();

    long getSecondaryFd();

    int getStorageType();

    /**
     * Whether a write under {@link io.questdb.cairo.CommitMode#SYNC} since the last {@link #sync()} left a file of
     * this column unflushed.
     */
    default boolean isSyncPending() {
        return false;
    }

    default boolean isTimestampIndex() {
        return false;
    }

    /**
     * Writable file columns only, a no-op for every other kind. For a column that outlives its plan - one
     * {@link io.questdb.cairo.frm.file.CompositeFrameCache} keeps open across commits: forgets every size the plan
     * learnt or reserved, so nothing of one commit carries into the next - the next plan learns the files afresh,
     * and a close trims nothing.
     *
     * @param isTrimUnused first give back what the plan reserved and did not write, as {@link #setTrimOnClose}
     *                     would on close; only while the sizes still describe the files, right after the commit
     *                     that ran the plan
     */
    default void resetReservation(boolean isTrimUnused) {
    }

    /**
     * Writable file columns only, a no-op for every other kind. Grows this column's files, in one allocation each,
     * to the size the writes about to land on them need, and maps them when needed, so that none of those writes has
     * to allocate or map itself. A plan of several appends and merges against one partition calls this once, ahead of
     * its first action, with the extent the whole plan reaches. The reservation must cover every write: mixed-I/O
     * appends use positioned writes, so growing the file later can force XFS to synchronously flush the dirty tail.
     * Mixed I/O allocates without mapping; mmap I/O keeps the existing allocation-and-map behavior.
     *
     * @param rowLo     the partition row the first write starts at, i.e. the extent the column holds now
     * @param rowHi     the partition row the last write ends at, exclusive
     * @param dataBytes the data bytes the writes bring, for a var-size column; ignored by a fixed-size one
     * @param isDedup   whether the table deduplicates: a dedup merge can write more var-size data than the sources
     *                  the reservation was sized from, so a var-size column grows past it instead of failing
     */
    default void reserve(long rowLo, long rowHi, long dataBytes, boolean isDedup) {
    }

    /**
     * Posting-index hook: returns true when this column owns an open posting index writer whose sparse
     * generation count exceeds {@code threshold} and therefore needs {@link #sealPostingIndex}.
     */
    default boolean needsPostingSeal(int threshold) {
        return false;
    }

    /**
     * Posting-index hook: compacts sparse generations in place when the column's index writer has accumulated more
     * than {@code threshold} generations, tagging any sealed entry with {@code upcomingTableTxn}, flushing at
     * {@code commitMode}, and handing off any deferred purges. No-op for column types without a posting index writer.
     */
    default void sealPostingIndex(int threshold, long upcomingTableTxn, int commitMode) {
    }

    /**
     * Writable file columns only, a no-op for every other kind. Supplies the partition's committed physical row count
     * at open time so the column derives its initial used byte floor from committed rows rather than from a potentially
     * preallocated on-disk file length. A negative value (the default) floors used bytes to the existing file length.
     */
    default void setCommittedRowCount(long rowCount) {
    }

    /**
     * Writable file columns only, a no-op for every other kind. Sets the upper bound for geometric preallocation
     * when this column grows across consecutive commits in a cached frame. Zero (the default) disables preallocation
     * and allocates only the page-aligned length each plan asks for.
     */
    default void setMaxPreallocSize(long maxPreallocSize) {
    }

    /**
     * Posting-index hook: has the column's index writer address the seal purges it records to the partition directory
     * of {@code partitionTimestamp} and {@code partitionNameTxn}, hand them to {@code sink} at each commit, and
     * consult {@code isCoveredBySavePoint} for adaptive durability seals. A null sink leaves purges to be dropped as
     * the writer closes. Scoped to the open that set it: {@link #close()} drops it. No-op for column types that do
     * not own an index writer.
     */
    default void setPostingSealPurgeSink(
            PostingSealPurgeSink sink,
            long partitionTimestamp,
            long partitionNameTxn,
            @Nullable BooleanSupplier isCoveredBySavePoint
    ) {
    }

    /**
     * Read-only file columns only, a no-op for every other kind. Lets one column serve several operations of a
     * frame opened once over a whole partition, each reading one piece of it.
     *
     * @param logicalRowHi the end of the row window the next operation reads. The column reports its top as no
     *                     higher than this, exactly as a column opened at this row count did, so code sizing the
     *                     rows below a top sees the same numbers either way. {@code Long.MAX_VALUE} for no window.
     * @param mapRowHi     how far the column's first mapping reaches at the least, so a column kept open across
     *                     operations maps the whole frame once rather than growing piece by piece. {@code 0} maps
     *                     only the rows asked for.
     */
    default void setReadWindow(long logicalRowHi, long mapRowHi) {
    }

    void setRecycleBin(RecycleBin<FrameColumn> pool);

    /**
     * Writable file columns only, a no-op for every other kind. Has {@link #close()} give back what this open grew the
     * column's files by and no write used: {@link #reserve} sizes a plan by an upper bound, which a dedup merge that
     * drops rows does not reach. Only for a column that lives through the reservation and every write it was for - a
     * column kept open for a whole plan. A column closed after each operation must not: its reservation serves the
     * opens after it.
     */
    default void setTrimOnClose(boolean isTrimOnClose) {
    }

    /**
     * Posting-index hook: tag chain entries published during the next
     * {@link #append} or {@link #appendNulls} with the supplied upcoming
     * {@code _txn}. A value below 0 means "unwired" and the column falls
     * back to its default (legacy) tagging. No-op for column types that
     * do not own a posting index writer.
     */
    default void setUpcomingTableTxn(long upcomingTableTxn) {
    }

    /**
     * Writable file columns only. Returns true when this column currently holds reserved bytes past
     * {@code Files.ceilPageSize(usedBytes)} that {@link #trimUnusedReservation()} would truncate.
     */
    default boolean hasUnusedReservation() {
        return false;
    }

    /**
     * Writable file columns only, a no-op for every other kind. Trims bytes this open reserved above {@code usedBytes}
     * without discarding the known file length, so the next commit on a cached column still avoids an {@code fstat}.
     */
    default void trimUnusedReservation() {
    }

    /**
     * Fsyncs each file of this column that a write under {@link io.questdb.cairo.CommitMode#SYNC} touched since the
     * last call, so a frame that runs several appends and merges against the same files flushes each file once, after
     * the last.
     */
    default void sync() {
    }

    /**
     * Synchronously flushes this column's open index writer, if any, for durable epoch checkpoints.
     */
    default void syncIndexWriter() {
    }

    /**
     * Synchronously flushes dirty writable data-file mappings held open by this column (data before aux for
     * variable-width columns) so non-syncfs platforms write live mapped pages out before a file-by-file fsync.
     */
    default void syncMapped() {
    }
}
