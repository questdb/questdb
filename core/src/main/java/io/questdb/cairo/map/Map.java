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

package io.questdb.cairo.map;

import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

public interface Map extends Mutable, Closeable, Reopenable {

    /**
     * Mask for the offset field of a packed batch entry (39 bits, bits 0–38).
     */
    long BATCH_OFFSET_MASK = 0x7F_FFFF_FFFFL;
    /**
     * Mask for the row index field of a packed batch entry after shifting (24 bits).
     */
    int BATCH_ROW_INDEX_MASK = 0xFF_FFFF;
    /**
     * Bit shift for the row index field within a packed batch entry.
     * Layout (MSB to LSB): {@code [isNew:1][rowIndex:24][offset:39]}.
     */
    int BATCH_ROW_INDEX_SHIFT = 39;

    /**
     * Decodes the value-region byte offset from an encoded batch entry. Combine
     * with {@link #probeBatch}'s result to obtain the absolute start address of the
     * value region for that entry. Per-function value columns can then be
     * addressed by adding the column's offset within the value region.
     */
    static long decodeBatchOffset(long encoded) {
        return encoded & BATCH_OFFSET_MASK;
    }

    /**
     * Decodes the frame-relative row index from an encoded batch entry.
     */
    static int decodeBatchRowIndex(long encoded) {
        return (int) ((encoded >>> BATCH_ROW_INDEX_SHIFT) & BATCH_ROW_INDEX_MASK);
    }

    /**
     * Encodes a batch entry from its components. The layout is
     * {@code [isNew:1][rowIndex:24][offset:39]}.
     */
    static long encodeBatchEntry(long rowIndex, long offset, boolean isNew) {
        long encoded = (rowIndex << BATCH_ROW_INDEX_SHIFT) | (offset & BATCH_OFFSET_MASK);
        return isNew ? encoded | Long.MIN_VALUE : encoded;
    }

    /**
     * Returns {@code true} if the encoded batch entry represents a newly
     * inserted map entry.
     */
    static boolean isNewBatchEntry(long encoded) {
        return encoded < 0;
    }

    /**
     * Returns the source block that {@link #merge(Map, MapValueMergeFunction)} visits at the
     * given position. Front to back, a source table lists its keys in the order of the hash
     * bits the destination uses to place them, so each new key lands just past the previous
     * one. Once the destination is more than half full, those keys pile up into one probe
     * chain that every insert walks, and the merge turns quadratic. The golden-ratio stride
     * sends consecutive blocks to distant parts of the destination at any destination size,
     * which bounds that chain by the block size, while each block still reads memory
     * sequentially. Up to four blocks keep the front-to-back order, where the chain stays
     * short.
     *
     * @param blockCount number of blocks, a power of two
     */
    static long mergeBlock(long position, long blockCount) {
        return (position * 0x9E3779B97F4A7C15L) & (blockCount - 1);
    }

    /**
     * Returns the slot count of a {@link #mergeBlock(long, long)} block of a source table. The
     * load factor keeps a share of every destination region free; while the source adds keys
     * to a region at under half that share, the front-to-back walk cannot pile them up, and the
     * whole source makes one block.
     *
     * @param srcCapacity  slot count of the source table, a power of two
     * @param srcSize      key count of the source table
     * @param destCapacity slot count of the destination table
     * @param loadFactor   load factor of the destination table
     */
    static long mergeBlockSlots(long srcCapacity, long srcSize, long destCapacity, double loadFactor) {
        if (2 * srcSize < (1 - loadFactor) * Math.max(srcCapacity, destCapacity)) {
            return srcCapacity;
        }
        return Math.min(srcCapacity, 1024);
    }

    /**
     * Single-pass sharded aggregation for keys that are expensive to hash or evaluate twice.
     */
    default void aggregateSharded(
            PageFrameMemoryRecord record,
            long rowCount,
            long rowIdsAddr,
            long baseRowId,
            GroupByFunctionsUpdater functionUpdater,
            ObjList<Map> shards,
            int shardShift,
            RecordSink mapSink
    ) {
        for (long p = 0; p < rowCount; p++) {
            final long r;
            if (rowIdsAddr == 0) {
                r = p;
                record.setRowIndex(r);
            } else {
                r = Unsafe.getLong(rowIdsAddr + (p << 3));
                record.setFilteredRowIndex(r, p);
            }
            final MapKey lookupKey = withKey();
            mapSink.copy(record, lookupKey);
            lookupKey.commit();
            final long hashCode = lookupKey.hash();

            final Map shard = shards.getQuick((int) (hashCode >>> shardShift));
            final MapKey shardKey;
            if (shard != this) {
                shardKey = shard.withKey();
                shardKey.copyFrom(lookupKey);
            } else {
                shardKey = lookupKey;
            }

            final MapValue shardValue = shardKey.createValue(hashCode);
            if (shardValue.isNew()) {
                functionUpdater.updateNew(shardValue, record, baseRowId + r);
            } else {
                functionUpdater.updateExisting(shardValue, record, baseRowId + r);
            }
        }
    }

    @Override
    void close();

    /**
     * Returns the maximum batch size that {@link #reserveCapacity(long)} and
     * {@link #probeBatch}/{@link #probeBatchFiltered} accept without growing capacity up front.
     */
    int freeBatchCapacity();

    /**
     * Address of the map's empty aggregate value, or zero when new entries need no copy.
     * The map owns this memory until the next setBatchEmptyValue() or close().
     */
    long getBatchEmptyValueAddress();

    MapRecordCursor getCursor();

    @TestOnly
    default long getHeapSize() {
        return -1;
    }

    /**
     * Returns full (physical) key capacity of the map ignoring the load factor.
     */
    int getKeyCapacity();

    MapRecord getRecord();

    /**
     * Returns used heap size in bytes for maps that store keys and values separately like {@link OrderedMap}.
     * Returns -1 if the map doesn't use heap.
     */
    default long getUsedHeapSize() {
        return -1;
    }

    /**
     * Reinitializes an existing cursor (previously created by {@link #newCursor()})
     * with the map's current state, avoiding allocation.
     */
    void initCursor(MapRecordCursor cursor);

    boolean isOpen();

    void merge(Map srcMap, MapValueMergeFunction mergeFunc);

    /**
     * Creates an independent cursor over the same materialized data.
     * Each cursor has its own iteration state (position, record) but
     * shares the underlying data store.
     */
    MapRecordCursor newCursor();

    /**
     * Probes rows {@code batchStart..batchEnd-1} and writes packed longs into
     * {@code batchAddr}. Each packed long has the layout:
     * {@code [isNew:1][rowIndex:24][offset:39]}, where {@code offset} is the
     * byte distance from Map's base address to the <b>start of the value
     * region</b> of that entry, not to the entry start. This keeps the
     * encoding uniform across fixed- and variable-size maps and lets
     * consumers address per-column values as
     * {@code entryBase + offset + valueOffsets[valueIndex]}.
     * <p>
     * Callers must invoke {@link #reserveCapacity(long)} with at least
     * {@code batchEnd - batchStart} beforehand. Inlined implementations rely on
     * the pre-reserved headroom to skip the per-insert rehash check in the hot
     * loop; a mid-batch rehash would invalidate offsets already written into
     * {@code batchAddr} for earlier rows in the same batch.
     *
     * @return the baseValueAddress address valid for the written batch
     */
    long probeBatch(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long batchStart,
            long batchEnd,
            long batchAddr
    );

    /**
     * Filtered variant of {@link #probeBatch}. Iterates positions
     * {@code p = batchStart..batchEnd-1} in the row-id list at
     * {@code rowIdsAddr} (packed longs, 8 bytes each) and probes each
     * {@code r = Unsafe.getLong(rowIdsAddr + p * 8)}. The encoded row index
     * in each batch entry is the frame-relative {@code r}, not {@code p}, so
     * downstream {@code computeKeyedBatch} consumers can set
     * {@link PageFrameMemoryRecord#setRowIndex} directly from it.
     * <p>
     * All the reservation and rehash constraints from {@link #probeBatch}
     * apply here as well.
     *
     * @return the baseValueAddress valid for the written batch
     */
    default long probeBatchFiltered(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long rowIdsAddr,
            long batchStart,
            long batchEnd,
            long batchAddr
    ) {
        return probeBatchFiltered(record, mapSink, rowIdsAddr, batchStart, batchEnd, batchAddr, getBatchEmptyValueAddress());
    }

    /**
     * Probes filtered rows using an empty value from a map with the same value layout.
     * The caller must keep the source map open for this probe. A zero address skips the copy.
     */
    long probeBatchFiltered(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long rowIdsAddr,
            long batchStart,
            long batchEnd,
            long batchAddr,
            long emptyValueAddress
    );

    /**
     * Reopens previously closed map with given key capacity and initial heap size.
     * Heap size value is ignored if the map does not use heap to store keys and values, e.g. {@link Unordered8Map}.
     */
    void reopen(int keyCapacity, long heapSize);

    /**
     * Ensures the map can accept up to {@code additionalKeys} new entries
     * while keeping offsets harvested by {@link #probeBatch} stable for the
     * duration of the batch. Implementations whose offsets are invariant
     * across internal growth may treat this as a no-op.
     */
    default void reserveCapacity(long additionalKeys) {
        // no-op by default
    }

    void restoreInitialCapacity();

    /**
     * Partitions rows in {@code [batchStart, batchEnd)} into per-shard row-index slices inside
     * {@code buffer}. Returns {@code false} without allocating scratch memory when this map or
     * sink does not support direct-column scatter.
     */
    default boolean scatterShards(
            PageFrameMemoryRecord record,
            RecordSink mapSink,
            long batchStart,
            long batchEnd,
            long rowIdsAddr,
            ShardScatterBuffer buffer
    ) {
        return false;
    }

    /**
     * Initializes the empty value pattern used by {@link #probeBatch} to pre-populate
     * the value region of newly inserted entries. The map allocates an internal scratch
     * buffer the size of one entry's value region, invokes
     * {@link GroupByFunctionsUpdater#updateEmpty(MapValue)} against that buffer, then
     * memcpy's the value region into every new entry created by subsequent
     * {@link #probeBatch} calls.
     * <p>
     * Maps may detect that the resulting empty value is all zeros and skip the per-entry
     * memcpy entirely (since fresh slots are already zeroed by {@link #clear()}).
     * <p>
     * The default implementation is a no-op and is appropriate for maps that do not
     * implement an inlined {@link #probeBatch}; for those maps the per-function loop
     * still calls {@code setEmpty}/{@code computeFirst} on new entries directly.
     */
    default void setBatchEmptyValue(GroupByFunctionsUpdater updater) {
        // no-op
    }

    void setKeyCapacity(int keyCapacity);

    /**
     * Binds a per-query native memory tracker to this map. All subsequent
     * {@code Unsafe.malloc} / {@code realloc} / {@code free} calls performed by the
     * map route through tracker-aware overloads so that allocations are charged to
     * the active workload's per-query counter in addition to the global counter.
     * <p>
     * A {@code null} tracker means no per-query charging: allocations go to the
     * global counter only, as before. The caller owns the tracker's lifetime and
     * must call this with {@code null} (or replace with a new tracker) before the
     * bound tracker is closed or returned to its provider's pool; the map must not
     * outlive the tracker it was bound to.
     * <p>
     * Abstract on purpose: a new allocating map that forgets to wire the tracker
     * would silently charge the global counter only - the exact asymmetric wiring
     * the per-query memory limit exists to prevent. A non-allocating map should
     * still implement this as an explicit no-op.
     */
    void setMemoryTracker(@Nullable MemoryTracker tracker);

    long size();

    MapValue valueAt(long address);

    MapKey withKey();
}
