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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Defines a page frame cursor backed with an in-house database table.
 */
public interface TablePageFrameCursor extends PageFrameCursor {

    static void buildColumnMapping(ColumnMapping columnMapping, IntList columnIndexes, RecordMetadata readerMetadata) {
        columnMapping.clear();
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            int colIdx = columnIndexes.getQuick(i);
            columnMapping.addColumn(
                    colIdx,
                    readerMetadata.getWriterIndex(colIdx),
                    readerMetadata instanceof TableReaderMetadata trm
                            ? trm.getOriginalWriterIndex(colIdx)
                            : readerMetadata.getWriterIndex(colIdx)
            );
        }
        final int timestampIndex = readerMetadata.getTimestampIndex();
        if (timestampIndex >= 0) {
            columnMapping.setTimestamp(
                    timestampIndex,
                    readerMetadata.getWriterIndex(timestampIndex),
                    readerMetadata.getColumnType(timestampIndex)
            );
        }
    }

    /**
     * Narrows a row position, counted from the start of a partition window (a Parquet row group or a
     * delta-active partition's window), to the int a page frame carries. Throws when the position
     * does not fit, rather than wrapping.
     */
    static int toWindowRow(TableReader reader, int partitionIndex, int window, long row) {
        if (row > Integer.MAX_VALUE) {
            final long partitionTimestamp = reader.getPartitionTimestampByIndex(partitionIndex);
            final int timestampType = reader.getMetadata().getTimestampType();
            throw CairoException.nonCritical()
                    .put("partition window is too large to query, a window holds at most ")
                    .put(Integer.MAX_VALUE).put(" rows [table=").put(reader.getTableToken().getTableName())
                    .put(", partition=").ts(timestampType, partitionTimestamp)
                    .put(", window=").put(window)
                    .put(", row=").put(row)
                    .put(']');
        }
        return (int) row;
    }

    /**
     * The designated-timestamp intervals this cursor's frames are confined to, or null when
     * it applies no interval filter or cannot describe the one it applies. See
     * {@link PartitionFrameCursor#getIntervals()} for the encoding and the contract; this
     * is the same list, surfaced at the page-frame layer for consumers that never see the
     * partition frame cursor underneath.
     */
    /**
     * Returns the underlying full or interval partition cursor when this page-frame cursor is at a clean partition
     * boundary with no active pushdown filter, allowing callers to coalesce whole small native partitions without
     * opening them under the claim lock.
     */
    default @Nullable PartitionFrameCursor getWholePartitionCursorAtBoundary() {
        return null;
    }

    /**
     * Defers populating native column page addresses (and base {@code .i} aux dereferences) on emitted native page
     * frames until {@link #ensureNativeColumnAddresses()} is called. Used by covering and metadata-only index scans
     * so covered frames never page-fault or open base table column files.
     */
    default void setDeferNativeColumnAddresses(boolean defer) {
    }

    /**
     * Lazily opens any unopened base native columns and populates native column page addresses for the current frame
     * when deferred native address population is active (for example when a covering scan falls back to base columns).
     */
    default void ensureNativeColumnAddresses() {
    }

    default int getPageFrameMaxRows() {
        return Integer.MAX_VALUE;
    }

    default int getSharedQueryWorkerCount() {
        return 1;
    }

    default @Nullable LongList getIntervals() {
        return null;
    }

    default boolean hasIntervalFilter() {
        return false;
    }

    /**
     * Whether this cursor serves LEAD rows - rows that no partition of
     * {@link #getTableReader()}'s table holds, and that sort at or above every row that a
     * partition does hold - and can walk them on their own through {@link #toLeadFrames()}.
     * <p>
     * A plain table scan has none: every row it serves lives in a partition. A live view's
     * read is served by two tiers, and the un-flushed lead its in-memory tier holds is the
     * only copy of those rows that exists anywhere.
     */
    default boolean hasLeadFrames() {
        return false;
    }

    TableReader getTableReader();

    @Override
    default boolean isExternal() {
        return false;
    }

    TablePageFrameCursor of(SqlExecutionContext executionContext, PartitionFrameCursor partitionFrameCursor) throws SqlException;

    /**
     * Statelessly collects up to {@code maxRgs} surviving row-group indices in scan order from
     * {@code nextMeta} for cross-partition prefetch, without mutating cursor or filter state.
     * Returns {@code -1} when unsupported by this cursor.
     */
    default int collectPrefetchRowGroups(ParquetMetaFileReader nextMeta, boolean isBackward, int maxRgs, IntList outRgs) {
        return -1;
    }

    default int collectPrefetchRowGroups(ParquetMetaFileReader nextMeta, boolean isBackward, int startRg, int maxRgs, IntList outRgs) {
        return -1;
    }

    /**
     * Returns the next non-empty candidate partition index this cursor may visit after the current
     * partition without mutating cursor state or performing I/O, or {@code -1} when exhausted or
     * unknown.
     */
    default int peekNextCandidatePartitionIndex() {
        return -1;
    }

    /**
     * Positions the next read at a cached Parquet page frame within the remaining current partition interval.
     * Returns false without moving when the cursor cannot preserve that frame's bounds and subsequent iteration.
     */
    default boolean skipToCachedFrame(PageFrameAddressCache cache, int frameIndex) {
        return false;
    }

    /**
     * Positions the cursor at the lead frames, the way {@link #toPartition(int)} positions it
     * at one partition: the following {@link #next()} calls hand out those frames in
     * ascending timestamp order, and nothing else. Only call it when {@link #hasLeadFrames()}
     * holds.
     * <p>
     * It exists for the consumers that model a frame source as a TABLE - the time-frame
     * cursors, which address frames by partition index and therefore have to take the
     * partitions and the lead separately, rather than in whatever order the cursor's own
     * unscoped walk happens to interleave them.
     */
    default void toLeadFrames() {
        throw new UnsupportedOperationException();
    }

    /**
     * Positions the cursor at the given partition. The next call to
     * {@link #next()} will return the first page frame for this partition.
     * Iteration is limited to this single partition.
     *
     * @param partitionIndex the target partition index
     */
    default void toPartition(int partitionIndex) {
        throw new UnsupportedOperationException();
    }

    @Override
    default void setScanProfile(ReaderScanProfile profile) {
        TableReader reader = getTableReader();
        if (reader != null) {
            reader.setScanProfile(profile);
        }
    }

    /**
     * Attaches dynamic runtime-filter Parquet page-index descriptors (resolved per partition by stable writer index)
     * for Level 2C {@code ColumnIndex} pruning, or clears them when {@code writerIndexes} is null or empty.
     */
    default void setDynamicPageFilters(
            @Nullable IntList writerIndexes,
            @Nullable IntList columnTypes,
            @Nullable LongList rfHandles,
            @Nullable DynamicPageStatsListener listener
    ) {
    }

    /**
     * Attaches dynamic runtime-filter Parquet pushdown conditions for the current execution, or clears them when
     * {@code conditions} is null or empty.
     */
    default void setDynamicPushdownConditions(
            @Nullable ObjList<PushdownFilterCondition> conditions,
            @Nullable DynamicRowGroupListener listener
    ) {
    }

    /**
     * Replaces the underlying {@link PartitionFrameCursor} (for dynamic Level 1 partition pruning) and returns the
     * previous cursor so the caller can restore and close it without double-releasing the {@link TableReader}.
     */
    default @Nullable PartitionFrameCursor swapPartitionFrameCursor(PartitionFrameCursor replacement) {
        return null;
    }

    /**
     * Listener notified with per-RF page-index and direct row-group pruning stats after each evaluated Parquet row group.
     */
    @FunctionalInterface
    interface DynamicPageStatsListener {
        void onDynamicPageStats(int rfIndex, long prunedPages, long totalPages);

        /**
         * Reports that a Parquet row group was evaluated directly against {@code rfPageFilters}.
         *
         * @param prunedRfIndex index into the dynamic RF list that pruned the row group, or {@code -1} when kept
         */
        default void onDynamicRowGroupByRfIndex(int prunedRfIndex) {
        }
    }

    /**
     * Listener notified once per evaluated Parquet row group when dynamic pushdown conditions are active.
     */
    @FunctionalInterface
    interface DynamicRowGroupListener {
        /**
         * Reports that a Parquet row group was evaluated against the dynamic pushdown conditions.
         *
         * @param prunedConditionIndex index into the dynamic conditions list that pruned the row group, or {@code -1}
         *                             when no dynamic condition pruned it
         */
        void onDynamicRowGroup(int prunedConditionIndex);
    }
}
