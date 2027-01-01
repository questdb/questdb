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

package io.questdb.cairo.idx;


import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.IndexFrameCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.std.DirectBitSet;
import io.questdb.std.DirectLongList;
import io.questdb.std.Numbers;
import io.questdb.std.Transient;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

public interface IndexReader extends Closeable {

    int DIR_BACKWARD = 2;
    int DIR_FORWARD = 1;

    int MAX_CACHED_FREE_CURSORS = 128;
    String NAME_BACKWARD = "backward";
    String NAME_FORWARD = "forward";

    static CharSequence nameOf(int direction) {
        return DIR_FORWARD == direction ? NAME_FORWARD : NAME_BACKWARD;
    }

    @Override
    default void close() {
    }

    /**
     * Bulk-marks all keys present in this partition into the bit set.
     * Walks dense generation strides sequentially (one pass, optimal page access).
     * Returns the number of newly found keys.
     * For bitmap indexes this is a no-op returning -1 (caller uses getCursor fallback).
     *
     * @param foundKeys bit set indexed by index key (0 = NULL, 1..N = symbol keys)
     * @return number of keys newly marked as found, or -1 if not supported
     */
    default int collectDistinctKeys(DirectBitSet foundKeys) {
        return -1;
    }

    default int collectDistinctKeysInRange(DirectBitSet foundKeys, long rowLo, long rowHi) {
        return -1;
    }

    default int collectDistinctKeysInRange(
            DirectBitSet foundKeys,
            long rowLo,
            long rowHi,
            long timestampLo,
            long timestampHi
    ) {
        return collectDistinctKeysInRange(foundKeys, rowLo, rowHi);
    }

    default int collectDistinctKeysInRange(
            DirectBitSet foundKeys,
            long rowLo,
            long rowHi,
            long timestampLo,
            long timestampHi,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        return collectDistinctKeysInRange(foundKeys, rowLo, rowHi, timestampLo, timestampHi);
    }

    long getColumnTop();

    long getColumnTxn();

    /**
     * Acquire a value cursor bounded by the given min/max (inclusive). The returned
     * cursor must be {@link RowCursor#close() closed} when iteration is done — prefer
     * try-with-resources. On close, pool-backed cursors return to a free list for
     * reuse; stateless cursors are no-op. Order of values is determined by specific
     * implementations of this method.
     *
     * @param key      index key
     * @param minValue inclusive minimum value
     * @param maxValue inclusive maximum value
     * @return data-row cursor, relative to minValue
     */
    RowCursor getCursor(int key, long minValue, long maxValue);

    default RowCursor getCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns) {
        return getCursor(key, minValue, maxValue);
    }

    /**
     * Estimates an upper bound on matching rows for the first {@code keyCount} keys within
     * the inclusive {@code [timestampLo, timestampHi]} range without decoding data windows.
     * <p>
     * Returns a non-negative count (at most {@code maxMatches}),
     * {@link AbstractPostingIndexReader#ESTIMATE_REJECT} when the count, block-hop budget,
     * or probe budget is exceeded, or {@link Numbers#LONG_NULL} when unsupported.
     */
    default long estimateMatches(
            int[] keys,
            int keyCount,
            long timestampLo,
            long timestampHi,
            long maxMatches,
            int maxBlockHops,
            int maxProbes,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        return Numbers.LONG_NULL;
    }

    default int getLastEstimateBlockHops() {
        return 0;
    }

    default int getLastEstimateProbes() {
        return 0;
    }

    /**
     * Opens a source-backed cursor for the inclusive timestamp range.
     * {@link SourceRowCursor#nextOrdinal()} returns an index-frame ordinal, never
     * a data-row ID. {@link SourceRowCursor#getCursorRowRef()} identifies the
     * underlying row. Returns null when this reader uses {@link #getCursor}.
     */
    default @Nullable SourceRowCursor getSourceRowCursor(
            int key,
            int[] requiredCoverColumns,
            long timestampLo,
            long timestampHi
    ) {
        return null;
    }

    default @Nullable SourceRowCursor getSourceRowCursor(
            int key,
            int[] requiredCoverColumns,
            long timestampLo,
            long timestampHi,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) {
        return getSourceRowCursor(key, requiredCoverColumns, timestampLo, timestampHi);
    }

    /**
     * Opens one source-backed cursor that merges the first {@code keyCount} keys.
     * The cursor assigns one ordinal after it merges all key streams.
     * Returns null when this reader uses one ordinary row cursor per key.
     */
    default @Nullable SourceRowCursor getSourceRowCursor(
            int[] keys,
            int keyCount,
            int[] requiredCoverColumns,
            long timestampLo,
            long timestampHi
    ) {
        return null;
    }

    default @Nullable SourceRowCursor getSourceRowCursor(
            int[] keys,
            int keyCount,
            int[] requiredCoverColumns,
            long timestampLo,
            long timestampHi,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker
    ) {
        return getSourceRowCursor(keys, keyCount, requiredCoverColumns, timestampLo, timestampHi);
    }

    /**
     * Opens a cursor whose source rows can be resolved to rows in the current data frame.
     * Ordinary readers ignore the resolver.
     */
    default RowCursor getCursor(
            int key,
            long minValue,
            long maxValue,
            int[] requiredCoverColumns,
            SourceRowResolver sourceRows
    ) {
        return getCursor(key, minValue, maxValue, requiredCoverColumns);
    }

    /**
     * Acquire a NON-pooled covering cursor that a single worker thread owns
     * outright, for use during parallel covered decode. Unlike {@link #getCursor},
     * the returned cursor is never drawn from / returned to the reader's shared
     * free-cursor pool, so N such cursors are safe to iterate concurrently over
     * ONE reader provided the reader was made read-only first (warmed + frozen).
     * Positioning matches {@link #getCursor(int, long, long, int[])}; only the
     * construct/close lifecycle differs. Implemented by the forward posting
     * reader (the reader carried on covered frames); other readers do not support
     * it.
     */
    default RowCursor getDetachedCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns) {
        throw new UnsupportedOperationException();
    }

    /**
     * Opens a cursor over the row IDs of the key from {@code minValue} on, as frames of raw addresses.
     * A frame is not cut at {@code maxValue}: it may end with row IDs past it, or hold only such row
     * IDs, so the caller must stop at {@code maxValue} itself.
     */
    default IndexFrameCursor getFrameCursor(int key, long minValue, long maxValue) {
        throw new UnsupportedOperationException();
    }

    default IndexFrameCursor getFrameCursor(
            int key,
            long minValue,
            long maxValue,
            SourceRowResolver sourceRows
    ) {
        return getFrameCursor(key, minValue, maxValue);
    }

    /**
     * Opens an index-frame cursor with caller-owned storage available to readers that must
     * materialize row IDs. The caller is responsible for binding the appropriate memory tracker
     * and closing the storage. It must keep {@code frameRows} open and unchanged until it finishes
     * consuming the returned frame.
     */
    default IndexFrameCursor getFrameCursor(
            int key,
            long minValue,
            long maxValue,
            SourceRowResolver sourceRows,
            DirectLongList frameRows
    ) {
        return getFrameCursor(key, minValue, maxValue, sourceRows);
    }

    long getKeyBaseAddress();

    int getKeyCount();

    long getKeyMemorySize();

    /**
     * Highest row id the index covers, or -1 when the index does not record it.
     */
    default long getMaxValue() {
        return -1;
    }

    long getPartitionTxn();

    long getValueBaseAddress();

    int getValueBlockCapacity();

    long getValueMemorySize();

    /**
     * Returns true when the frame producer must copy covered values into frame buffers.
     * A reader may return false only when worker threads can reopen the exact hit range
     * through {@link #getDetachedCursor} after the reader freezes. In that case, the
     * producer emits a metadata-only frame and workers decode its covered values later.
     */
    default boolean isCoveringFrameMaterializationRequired() {
        return true;
    }

    boolean isOpen();

    /**
     * Whether this reader is currently frozen (see {@link #setFrozen(boolean)}). Readers that do
     * not support freezing always report {@code false}. Exposed so the parallel-decode freeze
     * wiring ({@code PageFrameAddressCache.freezeCoveredReaders}) can be verified directly.
     */
    default boolean isFrozen() {
        return false;
    }

    void of(
            CairoConfiguration configuration,
            @Transient Path path,
            CharSequence columnName,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            RecordMetadata metadata,
            ColumnVersionReader columnVersionReader,
            long partitionTimestamp
    );

    /**
     * Ensures any shared lookup caches and required sidecar mappings are
     * populated for {@code key} before {@link #setFrozen(boolean) setFrozen(true)}
     * makes the reader read-only for parallel worker cursors. Readers that hold
     * no shared worker state (bitmap, null) ignore this call.
     */
    default void prepareForFreeze(int key, int[] requiredCoverColumns) {
    }

    void reloadConditionally();

    /**
     * While frozen, {@link #reloadConditionally()} must be a no-op so the
     * value / sidecar mmaps stay stable for in-flight worker cursors that hold
     * raw page addresses into them. The parallel covered-decode pipeline freezes
     * each per-partition posting reader after it has been positioned at the query
     * txn and warmed (so the mmaps are at their final extents) and unfreezes it
     * once all worker cursors have finished. Readers that hold no in-flight
     * worker state (bitmap, null) ignore the flag.
     */
    default void setFrozen(boolean frozen) {
    }

    /**
     * Pin the reader at the given table {@code _txn} for snapshot isolation.
     * The posting reader's picker selects the chain entry with the highest
     * {@code txnAtSeal <= pinnedTableTxn} and trims in-flight tail gens
     * within that entry. Bitmap and null readers ignore the pin.
     * <p>
     * The pin takes effect on the next {@link #reloadConditionally} or
     * {@link #of}; the setter itself does not re-pick.
     */
    default void setPinnedTableTxn(long pinnedTableTxn) {
    }

    /**
     * Identifies the period for which the table reader holds its txn. The posting reader keeps the entry it picked for
     * as long as the hold lasts, since cursors may be open on it. In a new hold it looks for a later publish once, even
     * at the same txn: REINDEX publishes at a txn that is already committed. The table reader must also name the hold
     * right after it creates an index reader. Bitmap and null readers ignore the hold.
     */
    default void setTxnHoldId(long txnHoldId) {
    }

    interface SourceRowResolver {
        SourceRowResolver NONE = (timestamp, sourceRowRef) -> -1;

        /**
         * Resolves an opaque, query-local source row reference. Callers must not persist it.
         */
        int find(long timestamp, long sourceRowRef);

        /**
         * Next output slot supplied by the same stored row, strictly after {@code after}.
         */
        default int findNext(long timestamp, long sourceRowRef, int after) {
            return -1;
        }

        default long getBaseRowHi() {
            return -1;
        }

        default long getBaseRowLo() {
            return 0;
        }

        /**
         * Breaker of the query that owns this resolver; readers that scan on open can consult it.
         */
        default SqlExecutionCircuitBreaker getCircuitBreaker() {
            return SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        }

        /**
         * Inclusive timestamp maximum represented by this resolver.
         */
        default long getTimestampHi() {
            return Long.MAX_VALUE;
        }

        /**
         * Inclusive timestamp minimum represented by this resolver.
         */
        default long getTimestampLo() {
            return Long.MIN_VALUE;
        }

        default boolean isAvailable() {
            return this != NONE;
        }

        /**
         * Whether this frame is exact, with each source row occurring at most once.
         */
        default boolean isExactRowCount() {
            return false;
        }
    }
}
