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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.bytes.Bytes;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Manages a group-by map that can optionally be split into shards
 * for parallel merge during high-cardinality GROUP BY.
 * <p>
 * Used by both {@link AsyncGroupByAtom} and {@link AsyncHorizonJoinAtom}.
 */
public class GroupByMapFragment implements QuietCloseable {
    // We use the first bits of hash code to determine the shard.
    public static final int NUM_SHARDS = 256;
    public static final int NUM_SHARDS_SHR = Long.numberOfLeadingZeros(NUM_SHARDS) + 1;
    final Map map; // non-sharded partial result
    final int slotId; // -1 stands for owner fragment
    private final CairoConfiguration configuration;
    private final GroupByFunctionsUpdater groupByFunctionsUpdater;
    private final ColumnTypes keyTypes;
    // Per-query native memory tracker bound by the owning atom (AsyncGroupByAtom or a
    // horizon-join atom) before any map is (re)opened. Null when the query has no
    // per-query memory limit, in which case allocations stay global-only.
    @Nullable
    private MemoryTracker memoryTracker;
    private final GroupByMapStats ownerStats;
    // The key capacity and the heap size a shard starts at before stats from an earlier run presize it
    private final int shardKeyCapacity;
    private final long shardPageSize;
    private final ObjList<GroupByMapStats> shardStats;
    private final ObjList<Map> shards; // this.map split into shards
    // Extra heap headroom for batched fixed-size OrderedMap.probeBatchFixedSize() pre-reservations.
    private final long unshardedBatchHeadroom;
    private final ColumnTypes valueTypes;
    private final int workerCount;
    boolean sharded;
    long totalFunctionCardinality;

    GroupByMapFragment(
            CairoConfiguration configuration,
            ColumnTypes keyTypes,
            ColumnTypes valueTypes,
            GroupByMapStats ownerStats,
            ObjList<GroupByMapStats> shardStats,
            GroupByFunctionsUpdater groupByFunctionsUpdater,
            int workerCount,
            int slotId,
            int shardKeyCapacity,
            long shardPageSize
    ) {
        this.configuration = configuration;
        this.keyTypes = keyTypes;
        this.valueTypes = valueTypes;
        this.ownerStats = ownerStats;
        this.shardStats = shardStats;
        this.groupByFunctionsUpdater = groupByFunctionsUpdater;
        this.workerCount = workerCount;
        this.shards = new ObjList<>(NUM_SHARDS);
        this.slotId = slotId;
        this.shardKeyCapacity = shardKeyCapacity;
        this.shardPageSize = shardPageSize;
        this.unshardedBatchHeadroom = computeUnshardedBatchHeadroom(configuration, keyTypes, valueTypes);
        // Lazy variant: the map's native backing is allocated by the first reopenMap()
        // call, after the owning atom binds a per-query MemoryTracker, so malloc and free
        // are charged symmetrically on the per-query counter. reopenMap() runs
        // setBatchEmptyValue() once the map is open.
        this.map = MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes, true, false);
    }

    /**
     * Test-only constructor for exercising {@link #shard()} and {@link #close()} in
     * isolation, including a repeated {@link #shard()} that reopens existing shards via the
     * reuse branch of reopenShards(). Supplies a default per-shard stats list so the reuse
     * branch has stats to read, but no owner stats or function updater. Do not call
     * {@link #reopenMap()} on the result.
     */
    @TestOnly
    public GroupByMapFragment(
            CairoConfiguration configuration,
            ColumnTypes keyTypes,
            ColumnTypes valueTypes,
            int workerCount,
            int slotId
    ) {
        this(
                configuration,
                keyTypes,
                valueTypes,
                null,
                newShardStats(),
                null,
                workerCount,
                slotId,
                configuration.getSqlSmallMapKeyCapacity(),
                configuration.getSqlSmallMapPageSize()
        );
    }

    @Override
    public void close() {
        // Free the map and shards under the still-bound per-query tracker (setMemoryTracker()
        // is never nulled here): each free debits the same tracker that charged the matching
        // (re)open, so the per-query counter balances. The owning atom closes this fragment
        // while that tracker is live; it nulls only its pooled allocators, whose backing
        // outlives the query, before their final free.
        sharded = false;
        totalFunctionCardinality = 0;
        map.close();
        for (int i = 0, n = shards.size(); i < n; i++) {
            Map m = shards.getQuick(i);
            Misc.free(m);
        }
    }

    public Map getMap() {
        return map;
    }

    public Map getShardMap(long hashCode) {
        return shards.getQuick((int) (hashCode >>> NUM_SHARDS_SHR));
    }

    public ObjList<Map> getShards() {
        return shards;
    }

    public boolean isNotSharded() {
        return !sharded;
    }

    public Map reopenMap() {
        return reopenMap(-1L);
    }

    public Map reopenMap(long maxKeyCount) {
        if (!map.isOpen()) {
            final boolean owner = slotId == -1;
            int keyCapacity = targetKeyCapacity(configuration, workerCount, ownerStats, owner);
            long heapSize = targetHeapSize(
                    configuration,
                    workerCount,
                    ownerStats,
                    owner,
                    configuration.getSqlSmallMapPageSize(),
                    unshardedBatchHeadroom
            );
            if (maxKeyCount >= 0 && owner && ownerStats != null && ownerStats.mergedSize > maxKeyCount) {
                final int minCap = configuration.getSqlSmallMapKeyCapacity();
                final long minPageSize = configuration.getSqlSmallMapPageSize();
                final int cappedCap = (int) Math.min(maxKeyCount, Integer.MAX_VALUE);
                keyCapacity = Math.min(keyCapacity, Math.max(minCap, cappedCap));
                if (maxKeyCount <= minCap || ownerStats.mergedHeapSize <= 0) {
                    heapSize = minPageSize;
                } else {
                    final long avgEntryBytes = Math.max(1L, (ownerStats.mergedHeapSize + ownerStats.mergedSize - 1) / ownerStats.mergedSize);
                    final long scaledHeap = maxKeyCount <= Long.MAX_VALUE / avgEntryBytes
                            ? maxKeyCount * avgEntryBytes
                            : heapSize;
                    final long slack = Math.max(minPageSize, scaledHeap >>> 3);
                    final long cappedHeap = scaledHeap <= Long.MAX_VALUE - slack ? scaledHeap + slack : heapSize;
                    heapSize = Math.min(heapSize, Math.max(minPageSize, cappedHeap));
                }
            }
            map.setMemoryTracker(memoryTracker);
            map.reopen(keyCapacity, heapSize);
            try {
                // Set up the empty value pattern used by the batched dispatch path.
                map.setBatchEmptyValue(groupByFunctionsUpdater);
            } catch (Throwable th) {
                map.close();
                throw th;
            }
        }
        return map;
    }

    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        this.memoryTracker = tracker;
    }

    public void shard() {
        if (sharded) {
            return;
        }

        reopenShards();

        if (map.size() > 0) {
            RecordCursor cursor = map.getCursor();
            MapRecord record = map.getRecord();
            while (cursor.hasNext()) {
                final long hashCode = record.keyHashCode();
                final Map shard = getShardMap(hashCode);
                MapKey shardKey = shard.withKey();
                record.copyToKey(shardKey);
                MapValue shardValue = shardKey.createValue(hashCode);
                record.copyValue(shardValue);
            }
        }

        map.close();
        sharded = true;
    }

    private void reopenShards() {
        int initKeyCapacity = shardKeyCapacity;
        long initPageSize = shardPageSize;
        final long mapSize = map.size();
        if (mapSize > 0 && configuration.isGroupByPresizeEnabled()) {
            // Size shards from the populated unsharded map so sharding does not
            // rehash and reallocate every shard from tiny defaults.
            final int divisor = Math.max(workerCount, 1);
            final long capLimit = configuration.getGroupByPresizeMaxCapacity() / divisor;
            final long estKeys = Math.min(capLimit, mapSize / NUM_SHARDS);
            initKeyCapacity = Math.max(initKeyCapacity, (int) estKeys);
            final long usedHeap = map.getUsedHeapSize();
            if (usedHeap > 0) {
                final long heapLimit = configuration.getGroupByPresizeMaxHeapSize() / divisor;
                final long rawEstHeap = usedHeap / NUM_SHARDS;
                final long slack = Math.max(shardPageSize, rawEstHeap >>> 3);
                final long estHeap = rawEstHeap <= heapLimit - slack ? rawEstHeap + slack : heapLimit;
                initPageSize = Math.max(initPageSize, estHeap);
            }
        }
        int size = shards.size();
        if (size == 0) {
            // Phase 1: create + register + bind tracker. No native allocation here, so the
            // per-query limit cannot trip; every shard is in the list before any open.
            for (int i = 0; i < NUM_SHARDS; i++) {
                final Map shard = MapFactory.createUnorderedMap(
                        configuration,
                        keyTypes,
                        valueTypes,
                        shardKeyCapacity,
                        shardPageSize,
                        true,
                        false
                );
                shards.add(shard);
                shard.setMemoryTracker(memoryTracker);
            }
            // Phase 2: open. The only place a per-query OOM can fire; on a breach the list is
            // already full (size == NUM_SHARDS), so reuse never indexes past the end.
            final boolean isPresized = initKeyCapacity > shardKeyCapacity || initPageSize > shardPageSize;
            for (int i = 0; i < NUM_SHARDS; i++) {
                final Map shard = shards.getQuick(i);
                if (isPresized) {
                    shard.reopen(initKeyCapacity, initPageSize);
                } else {
                    shard.reopen();
                }
            }
        } else {
            for (int i = 0; i < NUM_SHARDS; i++) {
                GroupByMapStats stats = shardStats.getQuick(i);
                int keyCapacity = targetKeyCapacity(configuration, workerCount, stats, false, initKeyCapacity);
                long heapSize = targetHeapSize(configuration, workerCount, stats, false, initPageSize);
                final Map shard = shards.getQuick(i);
                shard.setMemoryTracker(memoryTracker);
                shard.reopen(keyCapacity, heapSize);
            }
        }
    }

    /**
     * Calculates pre-sized map's heap size based on the given stats.
     *
     * @param configuration Cairo configuration
     * @param workerCount   number of per-worker fragments
     * @param stats         statistics collected during the last query run
     * @param dest          merge destination map flag;
     *                      once merge is done, merge destination contains entries from all fragment maps
     * @return heap size to pre-size the map
     */
    static long targetHeapSize(CairoConfiguration configuration, int workerCount, GroupByMapStats stats, boolean dest) {
        return targetHeapSize(configuration, workerCount, stats, dest, configuration.getSqlSmallMapPageSize());
    }

    /**
     * Calculates pre-sized map's heap size based on the given stats, and no smaller than {@code minHeapSize}.
     *
     * @param configuration Cairo configuration
     * @param workerCount   number of per-worker fragments
     * @param stats         statistics collected during the last query run
     * @param dest          merge destination map flag;
     *                      once merge is done, merge destination contains entries from all fragment maps
     * @param minHeapSize   heap size of a map that the stats do not presize
     * @return heap size to pre-size the map
     */
    static long targetHeapSize(CairoConfiguration configuration, int workerCount, GroupByMapStats stats, boolean dest, long minHeapSize) {
        return targetHeapSize(configuration, workerCount, stats, dest, minHeapSize, 0L);
    }

    /**
     * Calculates pre-sized map's heap size based on the given stats, with staging and batch
     * headroom above {@code getUsedHeapSize()} so warm runs do not trigger a doubling resize on
     * lookup staging, shard skew, or {@code OrderedMap.probeBatchFixedSize()} pre-reservation.
     */
    static long targetHeapSize(
            CairoConfiguration configuration,
            int workerCount,
            GroupByMapStats stats,
            boolean dest,
            long minHeapSize,
            long extraHeadroom
    ) {
        final long statHeapSize = dest ? stats.mergedHeapSize : stats.maxHeapSize;
        // Per-worker limit is smaller than the owner one.
        final long statLimit = dest
                ? configuration.getGroupByPresizeMaxHeapSize()
                : configuration.getGroupByPresizeMaxHeapSize() / workerCount;
        long heapSize = minHeapSize;
        if (statHeapSize > 0 && statHeapSize <= statLimit) {
            final long headroom = Math.max(extraHeadroom, Math.max(minHeapSize, statHeapSize >>> 3));
            final long withHeadroom = statHeapSize <= statLimit - headroom ? statHeapSize + headroom : statLimit;
            heapSize = Math.max(withHeadroom, heapSize);
        }
        return heapSize;
    }

    /**
     * Calculates pre-sized map's capacity based on the given stats.
     *
     * @param configuration Cairo configuration
     * @param workerCount   number of per-worker fragments
     * @param stats         statistics collected during the last query run
     * @param dest          merge destination map flag;
     *                      once merge is done, merge destination contains entries from all fragment maps
     * @return capacity to pre-size the map
     */
    static int targetKeyCapacity(CairoConfiguration configuration, int workerCount, GroupByMapStats stats, boolean dest) {
        return targetKeyCapacity(configuration, workerCount, stats, dest, configuration.getSqlSmallMapKeyCapacity());
    }

    /**
     * Calculates pre-sized map's capacity based on the given stats, and no smaller than {@code minKeyCapacity}.
     *
     * @param configuration  Cairo configuration
     * @param workerCount    number of per-worker fragments
     * @param stats          statistics collected during the last query run
     * @param dest           merge destination map flag;
     *                       once merge is done, merge destination contains entries from all fragment maps
     * @param minKeyCapacity capacity of a map that the stats do not presize
     * @return capacity to pre-size the map
     */
    static int targetKeyCapacity(CairoConfiguration configuration, int workerCount, GroupByMapStats stats, boolean dest, int minKeyCapacity) {
        final long statKeyCapacity = dest ? stats.mergedSize : stats.medianSize;
        // Per-worker limit is smaller than the owner one.
        final long statLimit = dest
                ? configuration.getGroupByPresizeMaxCapacity()
                : configuration.getGroupByPresizeMaxCapacity() / workerCount;
        int keyCapacity = minKeyCapacity;
        if (statKeyCapacity <= statLimit) {
            keyCapacity = Math.max((int) statKeyCapacity, keyCapacity);
        }
        return keyCapacity;
    }

    private static long computeUnshardedBatchHeadroom(
            CairoConfiguration configuration,
            ColumnTypes keyTypes,
            @Nullable ColumnTypes valueTypes
    ) {
        long entrySize = 0;
        for (int i = 0, n = keyTypes.getColumnCount(); i < n; i++) {
            final int colType = keyTypes.getColumnType(i);
            final int size = ColumnType.sizeOf(colType);
            if (size > 0 || colType == ColumnType.NULL) {
                entrySize += size;
            } else {
                return 0L;
            }
        }
        if (valueTypes != null) {
            for (int i = 0, n = valueTypes.getColumnCount(); i < n; i++) {
                final int colType = valueTypes.getColumnType(i);
                final int size = ColumnType.sizeOf(colType);
                if (size > 0 || colType == ColumnType.NULL) {
                    entrySize += size;
                } else {
                    return 0L;
                }
            }
        }
        if (entrySize == 0) {
            return 0L;
        }
        return (long) configuration.getGroupByBatchSize() * Bytes.align8b(entrySize);
    }

    @TestOnly
    private static ObjList<GroupByMapStats> newShardStats() {
        final ObjList<GroupByMapStats> shardStats = new ObjList<>(NUM_SHARDS);
        for (int i = 0; i < NUM_SHARDS; i++) {
            shardStats.extendAndSet(i, new GroupByMapStats());
        }
        return shardStats;
    }
}
