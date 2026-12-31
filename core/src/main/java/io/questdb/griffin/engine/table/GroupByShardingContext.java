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

import io.questdb.MessageBus;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelOwnerLoop;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByMergeShardJob;
import io.questdb.griffin.engine.groupby.GroupByShardMerger;
import io.questdb.griffin.engine.groupby.PostAggregationCircuitBreaker;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SOUnboundedCountDownLatch;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.griffin.engine.table.GroupByMapFragment.NUM_SHARDS;

/**
 * Holds radix-partitioned (sharded) group-by state and provides shared
 * merge/pre-sizing logic used by both {@link AsyncGroupByAtom} and
 * {@link AsyncHorizonJoinAtom}.
 * <p>
 * When the number of distinct keys exceeds the sharding threshold, each
 * per-worker map is split into {@link GroupByMapFragment#NUM_SHARDS} shards
 * using the top bits of the key hash ({@code hashCode >>> NUM_SHARDS_SHR}).
 * Shards with the same index across all workers contain non-intersecting
 * key sets, so they can be merged in parallel via
 * {@link io.questdb.griffin.engine.groupby.GroupByMergeShardJob}.
 */
public class GroupByShardingContext implements GroupByShardMerger, QuietCloseable, Mutable {
    private static final Log LOG = LogFactory.getLog(GroupByShardingContext.class);
    private final CairoConfiguration configuration;
    private final ObjList<Map> destShards;
    private final boolean isLockFreeMerge;
    private final ColumnTypes keyTypes;
    private final GroupByMapStats lastOwnerStats;
    private final ObjList<GroupByMapStats> lastShardStats;
    // Per-query native memory tracker propagated to every fragment and destination
    // shard. Null when no per-query limit applies (the shared horizon-join path never
    // binds one), leaving allocations on the global counter only.
    @Nullable
    private MemoryTracker memoryTracker;
    private final GroupByMapFragment ownerFragment;
    private final GroupByFunctionsUpdater ownerFunctionUpdater;
    private final QueryParallelOwnerLoop ownerLoop = new QueryParallelOwnerLoop();
    private final ObjList<GroupByMapFragment> perWorkerFragments;
    private final ObjList<GroupByFunctionsUpdater> perWorkerFunctionUpdaters;
    private final PerWorkerLocks perWorkerLocks;
    private final AsyncQueryProgressState progressState = new AsyncQueryProgressState();
    // The key capacity and the heap size a shard starts at before stats from an earlier run presize it
    private final int shardKeyCapacity;
    private final long shardPageSize;
    private final ColumnTypes valueTypes;
    volatile boolean sharded;
    boolean shardedHint;

    public GroupByShardingContext(
            CairoConfiguration configuration,
            ColumnTypes keyTypes,
            ColumnTypes valueTypes,
            GroupByFunctionsUpdater ownerFunctionUpdater,
            @Nullable ObjList<GroupByFunctionsUpdater> perWorkerFunctionUpdaters,
            PerWorkerLocks perWorkerLocks,
            int workerCount
    ) {
        this(
                configuration,
                keyTypes,
                valueTypes,
                ownerFunctionUpdater,
                perWorkerFunctionUpdaters,
                perWorkerLocks,
                workerCount,
                configuration.getSqlSmallMapKeyCapacity(),
                configuration.getSqlSmallMapPageSize(),
                false
        );
    }

    /**
     * @param shardKeyCapacity the key capacity that a shard, of a worker's map or of the merge, starts at until
     *                         stats from an earlier run presize it
     * @param shardPageSize    the heap size that a shard, of a worker's map or of the merge, starts at until stats
     *                         from an earlier run presize it
     * @param isLockFreeMerge  when true, shard merge workers skip {@code perWorkerLocks} and use the stateless
     *                         {@code ownerFunctionUpdater} directly (requires {@code perWorkerFunctionUpdaters == null})
     */
    GroupByShardingContext(
            CairoConfiguration configuration,
            ColumnTypes keyTypes,
            ColumnTypes valueTypes,
            GroupByFunctionsUpdater ownerFunctionUpdater,
            @Nullable ObjList<GroupByFunctionsUpdater> perWorkerFunctionUpdaters,
            PerWorkerLocks perWorkerLocks,
            int workerCount,
            int shardKeyCapacity,
            long shardPageSize,
            boolean isLockFreeMerge
    ) {
        try {
            assert !isLockFreeMerge || perWorkerFunctionUpdaters == null;
            this.configuration = configuration;
            this.keyTypes = keyTypes;
            this.valueTypes = valueTypes;
            this.perWorkerLocks = perWorkerLocks;
            this.ownerFunctionUpdater = ownerFunctionUpdater;
            this.perWorkerFunctionUpdaters = perWorkerFunctionUpdaters;
            this.shardKeyCapacity = shardKeyCapacity;
            this.shardPageSize = shardPageSize;
            this.isLockFreeMerge = isLockFreeMerge;

            lastShardStats = new ObjList<>(NUM_SHARDS);
            for (int i = 0; i < NUM_SHARDS; i++) {
                lastShardStats.extendAndSet(i, new GroupByMapStats());
            }
            lastOwnerStats = new GroupByMapStats();
            perWorkerFragments = new ObjList<>(workerCount);
            destShards = new ObjList<>(NUM_SHARDS);
            destShards.setPos(NUM_SHARDS);

            ownerFragment = new GroupByMapFragment(
                    configuration,
                    keyTypes,
                    valueTypes,
                    lastOwnerStats,
                    lastShardStats,
                    ownerFunctionUpdater,
                    workerCount,
                    -1,
                    shardKeyCapacity,
                    shardPageSize
            );
            for (int i = 0; i < workerCount; i++) {
                final GroupByFunctionsUpdater workerUpdater = perWorkerFunctionUpdaters != null
                        ? perWorkerFunctionUpdaters.getQuick(i)
                        : ownerFunctionUpdater;
                perWorkerFragments.extendAndSet(i, new GroupByMapFragment(
                        configuration,
                        keyTypes,
                        valueTypes,
                        lastOwnerStats,
                        lastShardStats,
                        workerUpdater,
                        workerCount,
                        i,
                        shardKeyCapacity,
                        shardPageSize
                ));
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @Override
    public void clear() {
        sharded = false;
        Misc.free(ownerFragment);
        Misc.freeObjListAndKeepObjects(perWorkerFragments);
        Misc.freeObjListAndKeepObjects(destShards);
    }

    @Override
    public void close() {
        // Free the fragments and destination shards under the still-bound per-query tracker
        // (setMemoryTracker() is never nulled here): each map free debits the same tracker
        // that charged its (re)open, so the per-query counter balances. AsyncGroupByAtom.close()
        // frees this context before it nulls and frees its pooled allocators, preserving that
        // ordering.
        Misc.free(ownerFragment);
        Misc.freeObjList(perWorkerFragments);
        Misc.freeObjList(destShards);
    }

    public GroupByMapFragment getFragment(int slotId) {
        if (slotId == -1) {
            return ownerFragment;
        }
        return perWorkerFragments.getQuick(slotId);
    }

    @Override
    public AsyncQueryProgressState getProgressState() {
        return progressState;
    }

    public boolean hasOwnerPresizeStats() {
        return lastOwnerStats.mergedSize > 0 || lastOwnerStats.mergedHeapSize > 0;
    }

    public boolean isSharded() {
        return sharded;
    }

    @Override
    public int maybeAcquire(int carrierId, boolean owner, ExecutionCircuitBreaker circuitBreaker) {
        if ((carrierId == -1 && owner) || isLockFreeMerge) {
            return -1;
        }
        return perWorkerLocks.acquireSlot(carrierId, circuitBreaker);
    }

    public void maybeEnableSharding(GroupByMapFragment fragment, long functionCardinalityIncrement) {
        fragment.totalFunctionCardinality += functionCardinalityIncrement;
        // Functions are cheaper to merge when compared with merging the maps, hence the 10x multiplier.
        final int shardingThreshold = configuration.getGroupByShardingThreshold();
        if (!sharded && (fragment.getMap().size() > shardingThreshold || fragment.totalFunctionCardinality > 10L * shardingThreshold)) {
            sharded = true;
        }
    }

    public Map mergeOwnerMap() {
        return mergeOwnerMap(getFunctionUpdater(-1));
    }

    @Override
    public void mergeShard(int slotId, int shardIndex) {
        mergeShard(shardIndex, getFunctionUpdater(slotId));
    }

    /**
     * Merges per-worker shard maps into destination shards in parallel.
     * The owner thread publishes merge tasks and work-steals when the queue is full.
     *
     * @return destination shard maps (non-intersecting key sets)
     */
    public ObjList<Map> mergeShards(
            MessageBus messageBus,
            WorkStealingStrategy workStealingStrategy,
            SqlExecutionCircuitBreaker circuitBreaker,
            PostAggregationCircuitBreaker postAggregationCircuitBreaker,
            SOUnboundedCountDownLatch postAggregationDoneLatch,
            AtomicInteger postAggregationStartedCounter
    ) {
        // First, make sure to shard all non-sharded maps, if any.
        shardAll();
        // Next, merge each set of partial shard maps into the final shard map. This is done in parallel.
        GroupByMergeShardJob.mergeShards(
                this,
                ownerLoop,
                messageBus,
                workStealingStrategy,
                circuitBreaker,
                postAggregationCircuitBreaker,
                postAggregationDoneLatch,
                postAggregationStartedCounter,
                false,
                NUM_SHARDS
        );
        if (!postAggregationCircuitBreaker.checkIfTrippedOrYield()) {
            finalizeShardStats();
        }
        return destShards;
    }

    @Override
    public void release(int slotId) {
        perWorkerLocks.releaseSlot(slotId);
    }

    public void reopen() {
        if (shardedHint) {
            // Looks like we had to shard during previous execution, so let's do it ahead of time.
            sharded = true;
        }
    }

    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        memoryTracker = tracker;
        ownerFragment.setMemoryTracker(tracker);
        for (int i = 0, n = perWorkerFragments.size(); i < n; i++) {
            perWorkerFragments.getQuick(i).setMemoryTracker(tracker);
        }
    }

    private Map mergeOwnerMap(GroupByFunctionsUpdater functionUpdater) {
        final Map destMap = ownerFragment.reopenMap();
        final int perWorkerMapCount = perWorkerFragments.size();

        // Calculate medians before the merge.
        final GroupByMapStats stats = lastOwnerStats;
        final LongList medianList = stats.medianList;
        medianList.clear();
        for (int i = 0; i < perWorkerMapCount; i++) {
            final Map srcMap = perWorkerFragments.getQuick(i).getMap();
            if (srcMap.size() > 0) {
                medianList.add(srcMap.size());
            }
        }
        medianList.sort();
        // This is not very precise, but does the job.
        long medianSize = medianList.size() > 0
                ? medianList.getQuick(Math.min(medianList.size() - 1, (medianList.size() / 2) + 1))
                : 0;
        medianList.clear();
        long maxUsedHeapSize = -1;
        if (destMap.getUsedHeapSize() != -1) {
            for (int i = 0; i < perWorkerMapCount; i++) {
                final Map srcMap = perWorkerFragments.getQuick(i).getMap();
                maxUsedHeapSize = Math.max(maxUsedHeapSize, srcMap.getUsedHeapSize());
            }
        }

        // Now do the actual merge.
        for (int i = 0; i < perWorkerMapCount; i++) {
            final Map srcMap = perWorkerFragments.getQuick(i).getMap();
            destMap.merge(srcMap, functionUpdater);
            srcMap.close();
        }

        // Don't forget to update the stats.
        if (configuration.isGroupByPresizeEnabled()) {
            stats.update(medianSize, maxUsedHeapSize, destMap.size(), destMap.getUsedHeapSize());
        }

        updateShardedHint();

        return destMap;
    }

    private void mergeShard(int shardIndex, GroupByFunctionsUpdater functionUpdater) {
        assert sharded;

        final int perWorkerMapCount = perWorkerFragments.size();
        // Calculate medians and cold-run sizing lower bounds before reopening the destination shard.
        final GroupByMapStats stats = lastShardStats.getQuick(shardIndex);
        final LongList medianList = stats.medianList;
        medianList.clear();
        long maxSrcSize = 0;
        long maxSrcUsedHeapSize = -1;
        for (int i = 0; i < perWorkerMapCount; i++) {
            final GroupByMapFragment srcFragment = perWorkerFragments.getQuick(i);
            if (!srcFragment.isNotSharded()) {
                final Map srcMap = srcFragment.getShards().getQuick(shardIndex);
                final long srcSize = srcMap.size();
                if (srcSize > 0) {
                    medianList.add(srcSize);
                    maxSrcSize = Math.max(maxSrcSize, srcSize);
                }
                final long srcUsedHeap = srcMap.getUsedHeapSize();
                if (srcUsedHeap != -1) {
                    maxSrcUsedHeapSize = Math.max(maxSrcUsedHeapSize, srcUsedHeap);
                }
            } else {
                assert srcFragment.getMap().size() == 0;
            }
        }
        // Include shard from the owner fragment.
        if (!ownerFragment.isNotSharded()) {
            final Map srcOwnerMap = ownerFragment.getShards().getQuick(shardIndex);
            final long srcOwnerSize = srcOwnerMap.size();
            if (srcOwnerSize > 0) {
                medianList.add(srcOwnerSize);
                maxSrcSize = Math.max(maxSrcSize, srcOwnerSize);
            }
            final long srcOwnerUsedHeap = srcOwnerMap.getUsedHeapSize();
            if (srcOwnerUsedHeap != -1) {
                maxSrcUsedHeapSize = Math.max(maxSrcUsedHeapSize, srcOwnerUsedHeap);
            }
        } else {
            assert ownerFragment.getMap().size() == 0;
        }
        medianList.sort();
        // This is not very precise, but does the job.
        long medianSize = medianList.size() > 0
                ? medianList.getQuick(Math.min(medianList.size() - 1, (medianList.size() / 2) + 1))
                : 0;

        final Map destMap = reopenDestShard(shardIndex, maxSrcSize, maxSrcUsedHeapSize);

        // Now do the actual merge, skipping idle fragments that never sharded.
        for (int i = 0; i < perWorkerMapCount; i++) {
            final GroupByMapFragment srcFragment = perWorkerFragments.getQuick(i);
            if (!srcFragment.isNotSharded()) {
                final Map srcMap = srcFragment.getShards().getQuick(shardIndex);
                destMap.merge(srcMap, functionUpdater);
                srcMap.close();
            }
        }
        // Merge shard from the owner fragment.
        if (!ownerFragment.isNotSharded()) {
            final Map srcOwnerMap = ownerFragment.getShards().getQuick(shardIndex);
            destMap.merge(srcOwnerMap, functionUpdater);
            srcOwnerMap.close();
        }

        // Don't forget to update the stats. Record used heap rather than doubled allocated
        // capacity so warm runs do not multiply power-of-2 growth overshoot across all shards.
        if (configuration.isGroupByPresizeEnabled()) {
            stats.update(medianSize, maxSrcUsedHeapSize, destMap.size(), destMap.getUsedHeapSize());
        }
    }

    private Map reopenDestShard(int shardIndex, long minKeys, long minUsedHeap) {
        Map destMap = destShards.getQuick(shardIndex);
        int initKeyCapacity = shardKeyCapacity;
        long initHeapSize = shardPageSize;
        if (configuration.isGroupByPresizeEnabled()) {
            final long presizeCap = configuration.getGroupByPresizeMaxCapacity();
            final long presizeHeap = configuration.getGroupByPresizeMaxHeapSize();
            initKeyCapacity = Math.max(shardKeyCapacity, (int) Math.min(minKeys, presizeCap));
            if (minUsedHeap > 0) {
                final long slack = minUsedHeap >>> 3;
                final long withSlack = minUsedHeap <= presizeHeap - slack ? minUsedHeap + slack : presizeHeap;
                initHeapSize = Math.max(shardPageSize, withSlack);
            }
        }
        if (destMap == null) {
            // Lazy variant: the destination shard starts closed so its backing allocates
            // under the bound tracker on the reopen() below, matching the free at clear().
            destMap = MapFactory.createUnorderedMap(
                    configuration,
                    keyTypes,
                    valueTypes,
                    shardKeyCapacity,
                    shardPageSize,
                    false,
                    false
            );
            destShards.set(shardIndex, destMap);
            destMap.setMemoryTracker(memoryTracker);
            if (initKeyCapacity > shardKeyCapacity || initHeapSize > shardPageSize) {
                destMap.reopen(initKeyCapacity, initHeapSize);
            } else {
                destMap.reopen();
            }
        } else if (!destMap.isOpen()) {
            destMap.setMemoryTracker(memoryTracker);
            if (minKeys == 0) {
                // No source fragment contributed keys to this shard; skip prior-run presizing so
                // an empty or sparse cached reuse does not allocate Run-1-sized destination shards.
                destMap.reopen(shardKeyCapacity, shardPageSize);
            } else {
                GroupByMapStats stats = lastShardStats.getQuick(shardIndex);
                int keyCapacity = GroupByMapFragment.targetKeyCapacity(configuration, perWorkerFragments.size(), stats, true, initKeyCapacity);
                long heapSize = GroupByMapFragment.targetHeapSize(configuration, perWorkerFragments.size(), stats, true, initHeapSize);
                destMap.reopen(keyCapacity, heapSize);
            }
        }
        return destMap;
    }

    private void updateShardedHint() {
        long mapSize = 0;
        if (sharded) {
            for (int i = 0; i < NUM_SHARDS; i++) {
                // All destShards should be non-null at this point,
                // so the null check is merely for future-proof code.
                final Map destShard = destShards.getQuick(i);
                mapSize += destShard != null ? destShard.size() : 0;
            }
        } else {
            mapSize = ownerFragment.map.size();
        }

        long functionCardinality = 0;
        functionCardinality += ownerFragment.totalFunctionCardinality;
        for (int i = 0, n = perWorkerFragments.size(); i < n; i++) {
            functionCardinality += perWorkerFragments.getQuick(i).totalFunctionCardinality;
        }

        final int shardingThreshold = configuration.getGroupByShardingThreshold();
        // Functions are cheaper to merge when compared with merging the maps, hence the 10x multiplier.
        shardedHint = (mapSize > shardingThreshold || functionCardinality > 10L * shardingThreshold);
    }

    void disableSharding() {
        sharded = false;
    }

    void finalizeShardStats() {
        // Keep each shard's own used-heap bound from mergeShard() rather than broadcasting the
        // single largest shard across all 256 shards, which amplifies outlier heap sizes by W * 256.
        updateShardedHint();
        if (shardedHint) {
            // Clear unsharded owner stats while shardedHint is active so a subsequent selective
            // filtered run that stays unsharded in a worker starts with small default maps.
            lastOwnerStats.update(0, 0, 0, 0);
        }
    }

    ObjList<Map> getDestShards() {
        return destShards;
    }

    GroupByFunctionsUpdater getFunctionUpdater(int slotId) {
        if (slotId == -1 || perWorkerFunctionUpdaters == null) {
            return ownerFunctionUpdater;
        }
        return perWorkerFunctionUpdaters.getQuick(slotId);
    }

    int getShardingThreshold() {
        return configuration.getGroupByShardingThreshold();
    }

    boolean hasShardedFragments() {
        if (!ownerFragment.isNotSharded()) {
            return true;
        }
        for (int i = 0, n = perWorkerFragments.size(); i < n; i++) {
            if (!perWorkerFragments.getQuick(i).isNotSharded()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Merges unsharded fragments into one map and returns it, avoiding any copy into the owner map
     * when at most one fragment holds keys. Returns {@code null} when every fragment is empty.
     */
    @Nullable Map mergeUnshardedOrSingleMap() {
        assert !sharded;
        GroupByMapFragment single = null;
        int nonEmptyCount = 0;
        if (ownerFragment.getMap().size() > 0) {
            single = ownerFragment;
            nonEmptyCount++;
        }
        for (int i = 0, n = perWorkerFragments.size(); i < n; i++) {
            final GroupByMapFragment fragment = perWorkerFragments.getQuick(i);
            if (fragment.getMap().size() > 0) {
                single = fragment;
                nonEmptyCount++;
            }
        }
        if (nonEmptyCount == 0) {
            resetShardedHint();
            return null;
        }
        if (nonEmptyCount == 1) {
            final Map soleMap = single.getMap();
            recordSingleMapStats(soleMap);
            return soleMap;
        }
        return mergeOwnerMap(getFunctionUpdater(-1));
    }

    void recordSingleMapStats(Map soleMap) {
        final long soleSize = soleMap.size();
        final boolean isAboveThreshold = soleSize > configuration.getGroupByShardingThreshold();
        if (configuration.isGroupByPresizeEnabled()) {
            if (isAboveThreshold) {
                // Single-frame local scans stay unsharded past shardingThreshold. Clear lastOwnerStats
                // instead of recording unbounded (K, H) that would later presize every worker's
                // unsharded map on a smaller multi-frame run.
                lastOwnerStats.update(0, 0, 0, 0);
            } else {
                final long usedHeapSize = soleMap.getUsedHeapSize();
                lastOwnerStats.update(soleSize, usedHeapSize, soleSize, usedHeapSize);
            }
        }
        shardedHint = isAboveThreshold;
    }

    void resetPresizeState() {
        shardedHint = false;
        lastOwnerStats.update(0, 0, 0, 0);
        for (int i = 0; i < NUM_SHARDS; i++) {
            lastShardStats.getQuick(i).update(0, 0, 0, 0);
        }
    }

    void resetShardedHint() {
        shardedHint = false;
        lastOwnerStats.update(0, 0, 0, 0);
    }

    void shardAll() {
        // Leave idle fragments unsharded so they never allocate empty shard maps.
        if (ownerFragment.isNotSharded() && ownerFragment.getMap().size() > 0) {
            ownerFragment.shard();
        }
        for (int i = 0, n = perWorkerFragments.size(); i < n; i++) {
            final GroupByMapFragment fragment = perWorkerFragments.getQuick(i);
            if (fragment.isNotSharded() && fragment.getMap().size() > 0) {
                fragment.shard();
            }
        }
    }
}
