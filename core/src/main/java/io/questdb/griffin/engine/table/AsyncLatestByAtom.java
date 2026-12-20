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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.PerWorkerLockOwner;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Per-query state of {@link AsyncLatestByRecordCursorFactory}. Each worker slot keeps its own map from the
 * LATEST ON key to the id of the latest row it has seen for that key, see {@link LatestByRowIdUpdater}; the
 * maps shard the same way as the parallel GROUP BY ones once they grow, see {@link GroupByShardingContext}.
 * The atom also holds the filter and the two records that read the winning rows back.
 */
public class AsyncLatestByAtom implements StatefulAtom, PerWorkerLockOwner, Reopenable, Plannable {
    // A shard map starts at this fraction of the page and the key capacity of a whole map, see shardPageSize()
    private static final int SHARD_SIZE_DIVISOR = 16;
    private final AsyncFilterContext filterCtx;
    // The key columns, which are all a worker reads when there is no filter.
    private final IntHashSet keyColumnIndexes;
    // Columns a late-materialized frame leaves undecoded: everything except the keys that the filter did not decode.
    private final IntHashSet lateMaterializationSkipColumnIndexes;
    private final RecordSink ownerMapSink;
    private final PageFrameMemoryRecord ownerRecordA;
    private final PageFrameMemoryRecord ownerRecordB;
    private final PerWorkerLocks perWorkerLocks;
    private final ObjList<RecordSink> perWorkerMapSinks;
    // The key and the filter columns, which are all a worker reads from a frame it filters.
    private final IntHashSet scanColumnIndexes;
    private final GroupByShardingContext shardingCtx;
    private boolean isShardingAllowed = true;
    private MemoryTracker memoryTracker;

    public AsyncLatestByAtom(
            @Transient @NotNull BytecodeAssembler asm,
            @NotNull CairoConfiguration configuration,
            @Transient @NotNull RecordMetadata metadata,
            @Transient @NotNull ListColumnFilter keyColumnFilter,
            @Transient @NotNull ArrayColumnTypes keyTypes,
            @Nullable Function ownerFilter,
            @Nullable IntHashSet filterUsedColumnIndexes,
            @Nullable ObjList<Function> perWorkerFilters,
            @Nullable CompiledFilter compiledFilter,
            @Nullable MemoryCARW bindVarMemory,
            @Nullable ObjList<Function> bindVarFunctions,
            int workerCount
    ) {
        assert perWorkerFilters == null || perWorkerFilters.size() == workerCount;
        try {
            // The filter context comes first: once its constructor runs, it owns the filter, the compiled
            // filter and the bind variables, and frees them on its own failure.
            this.filterCtx = new AsyncFilterContext(
                    configuration,
                    new AsyncFilterResources(
                            compiledFilter,
                            null,
                            bindVarMemory,
                            bindVarFunctions,
                            ownerFilter,
                            filterUsedColumnIndexes,
                            perWorkerFilters
                    ),
                    workerCount,
                    0,
                    // Bounded by the Parquet cache setting; the cursor defaults to MONOTONIC and honors parent hints.
                    configuration.getSqlParquetCacheMemorySize(),
                    0L
            );

            keyColumnIndexes = new IntHashSet();
            for (int i = 0, n = keyColumnFilter.getColumnCount(); i < n; i++) {
                keyColumnIndexes.add(keyColumnFilter.getColumnIndexFactored(i));
            }
            scanColumnIndexes = new IntHashSet();
            scanColumnIndexes.addAll(keyColumnIndexes);
            lateMaterializationSkipColumnIndexes = new IntHashSet();
            if (filterUsedColumnIndexes != null) {
                scanColumnIndexes.addAll(filterUsedColumnIndexes);
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    if (!keyColumnIndexes.contains(i) || filterUsedColumnIndexes.contains(i)) {
                        lateMaterializationSkipColumnIndexes.add(i);
                    }
                }
            }

            perWorkerLocks = new PerWorkerLocks(configuration, workerCount);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            valueTypes.add(LatestByRowIdUpdater.ROW_ID_VALUE_INDEX, ColumnType.LONG);
            shardingCtx = new GroupByShardingContext(
                    configuration,
                    new ArrayColumnTypes().addAll(keyTypes),
                    valueTypes,
                    LatestByRowIdUpdater.INSTANCE,
                    null,
                    perWorkerLocks,
                    workerCount,
                    Math.max(configuration.getSqlSmallMapKeyCapacity() / SHARD_SIZE_DIVISOR, 1),
                    shardPageSize(configuration, keyTypes)
            );

            final Class<RecordSink> sinkClass = RecordSinkFactory.getInstanceClass(
                    configuration,
                    asm,
                    metadata,
                    keyColumnFilter,
                    null,
                    null,
                    null,
                    null,
                    null
            );
            ownerMapSink = RecordSinkFactory.getInstance(sinkClass, metadata, keyColumnFilter, null, null, null, null, null);
            perWorkerMapSinks = new ObjList<>(workerCount);
            for (int i = 0; i < workerCount; i++) {
                perWorkerMapSinks.extendAndSet(
                        i,
                        RecordSinkFactory.getInstance(sinkClass, metadata, keyColumnFilter, null, null, null, null, null)
                );
            }

            ownerRecordA = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_A_LETTER);
            ownerRecordB = new PageFrameMemoryRecord(PageFrameMemoryRecord.RECORD_B_LETTER);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public void clear() {
        Throwable cleanupFailure = null;
        cleanupFailure = Misc.clearBestEffort(cleanupFailure, shardingCtx);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, ownerRecordA);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, ownerRecordB);
        cleanupFailure = Misc.clearBestEffort(cleanupFailure, filterCtx);
        memoryTracker = null;
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    @Override
    public void close() {
        Throwable cleanupFailure = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, shardingCtx);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, ownerRecordA);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, ownerRecordB);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, filterCtx);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    public AsyncFilterContext getFilterContext() {
        return filterCtx;
    }

    public GroupByMapFragment getFragment(int slotId) {
        return shardingCtx.getFragment(slotId);
    }

    public IntHashSet getKeyColumnIndexes() {
        return keyColumnIndexes;
    }

    public IntHashSet getLateMaterializationSkipColumnIndexes() {
        return lateMaterializationSkipColumnIndexes;
    }

    public RecordSink getMapSink(int slotId) {
        if (slotId == -1) {
            return ownerMapSink;
        }
        return perWorkerMapSinks.getQuick(slotId);
    }

    public PageFrameMemoryRecord getOwnerRecordA() {
        return ownerRecordA;
    }

    public PageFrameMemoryRecord getOwnerRecordB() {
        return ownerRecordB;
    }

    @Override
    @TestOnly
    public PerWorkerLocks getPerWorkerLocks() {
        return perWorkerLocks;
    }

    public IntHashSet getScanColumnIndexes() {
        return scanColumnIndexes;
    }

    public GroupByShardingContext getShardingContext() {
        return shardingCtx;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        memoryTracker = executionContext.getMemoryTracker();
        filterCtx.initFilters(symbolTableSource, executionContext);
        ownerRecordA.of(symbolTableSource);
        ownerRecordB.of(symbolTableSource);
    }

    public boolean isSharded() {
        return shardingCtx.isSharded();
    }

    /**
     * Attempts to acquire a slot for the given worker thread.
     * On success, a {@link #release(int)} call must follow.
     *
     * @throws io.questdb.cairo.CairoException when circuit breaker has tripped
     */
    public int maybeAcquire(int workerId, boolean owner, SqlExecutionCircuitBreaker circuitBreaker) {
        if (workerId == -1 && owner) {
            return -1;
        }
        return perWorkerLocks.acquireSlot(workerId, circuitBreaker);
    }

    public boolean maybeEnableSharding(GroupByMapFragment fragment) {
        if (!isShardingAllowed) {
            return false;
        }
        shardingCtx.maybeEnableSharding(fragment, 0);
        return shardingCtx.isSharded();
    }

    public void release(int slotId) {
        perWorkerLocks.releaseSlot(slotId);
    }

    /**
     * Frees the maps once the cursor has collected the winning row ids from them, so that they do not hold
     * memory while the rows are read back. Must not run while a task of the query may still use a map.
     */
    public void releaseMaps() {
        shardingCtx.clear();
    }

    @Override
    public void reopen() {
        isShardingAllowed = true;
        // init() runs before reopen(), so the tracker is bound to the fragments before a worker opens a map.
        shardingCtx.setMemoryTracker(memoryTracker);
        shardingCtx.reopen();
    }

    public void setShardingAllowed(boolean isShardingAllowed) {
        this.isShardingAllowed = isShardingAllowed;
        if (!isShardingAllowed) {
            shardingCtx.disableSharding();
        }
    }

    @Override
    public void toPlan(PlanSink sink) {
        filterCtx.toPlan(sink);
    }

    /**
     * Returns the heap size a shard map starts at before stats from an earlier run presize it. Once the map of a
     * worker passes the sharding threshold, every map, idle ones included, splits into
     * {@link GroupByMapFragment#NUM_SHARDS} shards. A shard that started at a whole page would hold hundreds of
     * pages per worker before its first key, many times what the keys of a LATEST ON just past the threshold take,
     * so it starts at a fraction of the page and grows like any map. A key of fixed size still has to fit.
     */
    private static long shardPageSize(CairoConfiguration configuration, ColumnTypes keyTypes) {
        final long pageSize = configuration.getSqlSmallMapPageSize();
        // the key and the row id
        long entrySize = Long.BYTES;
        for (int i = 0, n = keyTypes.getColumnCount(); i < n; i++) {
            final int keySize = ColumnType.sizeOf(keyTypes.getColumnType(i));
            if (keySize <= 0) {
                // a map grows its heap to fit a key of variable size
                entrySize = 0;
                break;
            }
            entrySize += keySize;
        }
        return Math.min(pageSize, Math.max(pageSize / SHARD_SIZE_DIVISOR, entrySize + 1));
    }
}
