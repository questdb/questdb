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
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameFilteredMemoryRecord;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.UnorderedPageFrameReducer;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectLongList;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

/**
 * Parallel LATEST ON over a table scan. The workers reduce the page frames in any order, each keeping, per
 * LATEST ON key, the greatest id of a row that passes the filter. The owner merges the per-worker maps, sorts
 * the winning row ids and reads the rows back, so the cursor emits them in ascending timestamp order, as the
 * single-threaded {@link LatestByAllFilteredRecordCursorFactory} does.
 * <p>
 * The constructor owns the base factory, the filter, the compiled filter, the bind variable memory and
 * functions and the per-worker filters from the moment it is called, and frees them on its own failure.
 */
public class AsyncLatestByRecordCursorFactory extends AbstractRecordCursorFactory {
    // Cap per-query map fragments so high-core hosts (16-64 cores) do not replicate recurring keys
    // across dozens of 256-shard maps or bloat shard merge fan-in.
    public static final int MAX_WORKERS = 8;
    // Defer eager sharding on a worker when a cached factory carries a stale shardedHint until
    // the worker's unsharded map actually observes this many distinct keys, avoiding 256-shard
    // allocation on high-to-low cardinality transitions or selective filtered runs.
    private static final long EAGER_SHARD_KEY_THRESHOLD = 1024;
    private static final UnorderedPageFrameReducer FILTER_AND_LATEST_BY = AsyncLatestByRecordCursorFactory::filterAndLatestBy;
    private static final UnorderedPageFrameReducer LATEST_BY = AsyncLatestByRecordCursorFactory::latestBy;
    // Check whether sharding should engage mid-frame so workers shard in parallel instead of
    // leaving full unsharded maps for the owner to shard sequentially in shardAll().
    private static final long SHARD_CHECK_MASK = 4095;
    private final ListColumnFilter keyColumnFilter;
    private final int workerCount;
    private RecordCursorFactory base;
    private AsyncLatestByRecordCursor cursor;
    private UnorderedPageFrameSequence<AsyncLatestByAtom> frameSequence;

    public AsyncLatestByRecordCursorFactory(
            @NotNull CairoEngine engine,
            @NotNull CairoConfiguration configuration,
            @NotNull MessageBus messageBus,
            @Transient @NotNull BytecodeAssembler asm,
            @NotNull RecordCursorFactory base,
            @Transient @NotNull ListColumnFilter keyColumnFilter,
            @Transient @NotNull ArrayColumnTypes keyTypes,
            @NotNull AsyncFilterResources filterResources,
            int workerCount,
            int maxInFlight
    ) {
        super(base.getMetadata());
        try {
            this.base = base;
            final boolean hasFilter = filterResources.getFilter() != null;
            final AsyncLatestByAtom atom = new AsyncLatestByAtom(
                    asm,
                    configuration,
                    base.getMetadata(),
                    keyColumnFilter,
                    keyTypes,
                    filterResources,
                    workerCount
            );
            this.frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    atom,
                    hasFilter ? FILTER_AND_LATEST_BY : LATEST_BY,
                    workerCount,
                    maxInFlight
            );
            this.cursor = new AsyncLatestByRecordCursor(engine, messageBus);
            this.keyColumnFilter = keyColumnFilter.copy();
            this.workerCount = workerCount;
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    @TestOnly
    public AsyncLatestByAtom getAtom() {
        return frameSequence.getAtom();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        // Consult the breaker at open, so a scan over an empty table still observes cancellation.
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        frameSequence.of(base, executionContext, ORDER_ASC);
        try {
            cursor.of(frameSequence, executionContext);
            return cursor;
        } catch (Throwable th) {
            // On a mid-reopen breach, close() drains the partially reopened atom and resets isOpen
            // so the cached factory stays reusable.
            cursor.close();
            throw th;
        }
    }

    @Override
    public TableToken getTableToken() {
        return base.getTableToken();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (usesCompiledFilter()) {
            sink.type("Async JIT Latest By");
        } else {
            sink.type("Async Latest By");
        }
        sink.meta("workers").val(workerCount);
        sink.attr("keys").val('[');
        keyColumnFilter.toPlan(sink);
        sink.val(']');
        sink.optAttr("filter", frameSequence.getAtom(), true);
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return frameSequence.getAtom().getFilterContext().getCompiledFilter() != null;
    }

    private static boolean checkMidFrameCancelled(
            SqlExecutionCircuitBreaker circuitBreaker,
            UnorderedPageFrameSequence<?> frameSequence
    ) {
        if (!frameSequence.isActive()) {
            return true;
        }
        if (frameSequence.isUninterruptible()) {
            return false;
        }
        final int cbState = circuitBreaker.getStateOrYield(
                frameSequence.getStartTime(),
                frameSequence.getCircuitBreaker().getFd()
        );
        if (cbState != SqlExecutionCircuitBreaker.STATE_OK) {
            frameSequence.cancel(cbState);
            return true;
        }
        return false;
    }

    private static MapValue createShardValue(
            PageFrameMemoryRecord record,
            Map lookupShard,
            GroupByMapFragment fragment,
            RecordSink mapSink
    ) {
        final MapKey lookupKey = lookupShard.withKey();
        mapSink.copy(record, lookupKey);
        lookupKey.commit();
        final long hashCode = lookupKey.hash();

        final Map shard = fragment.getShardMap(hashCode);
        final MapKey shardKey;
        if (shard != lookupShard) {
            shardKey = shard.withKey();
            shardKey.copyFrom(lookupKey);
        } else {
            shardKey = lookupKey;
        }
        return shardKey.createValue(hashCode);
    }

    private static void filterAndLatestBy(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        @SuppressWarnings("unchecked") final AsyncLatestByAtom atom = ((UnorderedPageFrameSequence<AsyncLatestByAtom>) frameSequence).getAtom();
        final int slotId = atom.maybeAcquire(workerId, stealingFrameSequence == frameSequence, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        final DirectLongList rows = filterCtx.getFilteredRows(slotId);
        // navigateTo() decodes the frame and can throw, so it must sit inside the try that releases the slot:
        // the locks have no reset and the atom outlives the query, so a leaked slot starves the pool.
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            final boolean isParquetFrame = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
            final boolean isLateMaterialization = filterCtx.shouldUseLateMaterialization(slotId, isParquetFrame, false);
            // A late-materialized frame decodes the filter columns first and the keys only for the rows that
            // pass; any other frame decodes the keys and the filter columns up front.
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(
                    frameIndex,
                    isLateMaterialization ? filterCtx.getFilterUsedColumnIndexes() : atom.getScanColumnIndexes()
            );
            // A frame whose row count is inexact reports its decoded count once decoded.
            final long frameRowCount = frameMemory.getRowCount();
            record.init(frameMemory);

            if (filterCtx.filterFrame(slotId, frameMemory, record, addressCache, frameRowCount) == 0) {
                return;
            }
            final PageFrameFilteredMemoryRecord filteredRecord;
            if (isLateMaterialization
                    && frameMemory.populateRemainingColumns(atom.getLateMaterializationSkipColumnIndexes(), rows, false)) {
                filteredRecord = filterCtx.getPageFrameFilteredMemoryRecord(slotId);
                filteredRecord.of(frameMemory, record, atom.getLateMaterializationSkipColumnIndexes());
            } else {
                filteredRecord = null;
            }

            final GroupByMapFragment fragment = atom.getFragment(slotId);
            final RecordSink mapSink = atom.getMapSink(slotId);
            final long eagerShardKeyThreshold = Math.min(EAGER_SHARD_KEY_THRESHOLD, atom.getShardingThreshold());
            final long baseRowId = Rows.toRowID(frameIndex, 0);
            try {
                if (fragment.isNotSharded()) {
                    updateFilteredNonSharded(record, filteredRecord, rows, baseRowId, fragment, mapSink, atom, eagerShardKeyThreshold, circuitBreaker, frameSequence);
                } else {
                    updateFilteredSharded(record, filteredRecord, rows, 0, baseRowId, fragment, mapSink, circuitBreaker, frameSequence);
                }
            } finally {
                if (filteredRecord != null) {
                    filteredRecord.clear();
                }
            }
            if (frameSequence.isActive() && fragment.isNotSharded() && shouldShardFragment(atom, fragment, eagerShardKeyThreshold)) {
                fragment.shard();
            }
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            // Release the slot even if buffer cleanup throws; a stranded slot never returns.
            try {
                releaseWorkerFrameMemory(frameMemoryPool);
            } finally {
                atom.release(slotId);
            }
        }
    }

    private static void latestBy(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        @SuppressWarnings("unchecked") final AsyncLatestByAtom atom = ((UnorderedPageFrameSequence<AsyncLatestByAtom>) frameSequence).getAtom();
        final int slotId = atom.maybeAcquire(workerId, stealingFrameSequence == frameSequence, circuitBreaker);
        final PageFrameMemoryPool frameMemoryPool = atom.getFilterContext().getMemoryPool(slotId);
        // navigateTo() decodes the frame and can throw, so it must sit inside the try that releases the slot.
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            // The keys are all a worker reads from the frame.
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex, atom.getKeyColumnIndexes());
            // A frame whose row count is inexact reports its decoded count once decoded.
            final long frameRowCount = frameMemory.getRowCount();
            if (frameRowCount == 0) {
                return;
            }
            record.init(frameMemory);

            final GroupByMapFragment fragment = atom.getFragment(slotId);
            final RecordSink mapSink = atom.getMapSink(slotId);
            final long eagerShardKeyThreshold = Math.min(EAGER_SHARD_KEY_THRESHOLD, atom.getShardingThreshold());
            final long baseRowId = Rows.toRowID(frameIndex, 0);
            if (fragment.isNotSharded()) {
                updateNonSharded(record, frameRowCount, baseRowId, fragment, mapSink, atom, eagerShardKeyThreshold, circuitBreaker, frameSequence);
            } else {
                updateSharded(record, 0, frameRowCount, baseRowId, fragment, mapSink, circuitBreaker, frameSequence);
            }
            if (frameSequence.isActive() && fragment.isNotSharded() && shouldShardFragment(atom, fragment, eagerShardKeyThreshold)) {
                fragment.shard();
            }
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            // Release the slot even if buffer cleanup throws; a stranded slot never returns.
            try {
                releaseWorkerFrameMemory(frameMemoryPool);
            } finally {
                atom.release(slotId);
            }
        }
    }

    private static void releaseWorkerFrameMemory(PageFrameMemoryPool frameMemoryPool) {
        Throwable cleanupFailure = null;
        try {
            frameMemoryPool.releaseDecodedFrameBuffers();
        } catch (Throwable th) {
            cleanupFailure = th;
        }
        try {
            frameMemoryPool.releasePartitionFrameWindow();
        } catch (Throwable th) {
            if (cleanupFailure != null) {
                cleanupFailure.addSuppressed(th);
            } else {
                cleanupFailure = th;
            }
        }
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    private static boolean shouldShardFragment(
            AsyncLatestByAtom atom,
            GroupByMapFragment fragment,
            long eagerShardKeyThreshold
    ) {
        if (atom.isSharded()) {
            return fragment.getMap().size() >= eagerShardKeyThreshold;
        }
        return atom.maybeEnableSharding(fragment);
    }

    private static void update(MapValue value, PageFrameMemoryRecord record, long rowId) {
        if (value.isNew()) {
            LatestByRowIdUpdater.INSTANCE.updateNew(value, record, rowId);
        } else {
            LatestByRowIdUpdater.INSTANCE.updateExisting(value, record, rowId);
        }
    }

    private static void updateFilteredNonSharded(
            PageFrameMemoryRecord record,
            @Nullable PageFrameFilteredMemoryRecord filteredRecord,
            DirectLongList rows,
            long baseRowId,
            GroupByMapFragment fragment,
            RecordSink mapSink,
            AsyncLatestByAtom atom,
            long eagerShardKeyThreshold,
            SqlExecutionCircuitBreaker circuitBreaker,
            UnorderedPageFrameSequence<?> frameSequence
    ) {
        final Map map = fragment.reopenMap();
        final PageFrameMemoryRecord keyRecord = filteredRecord != null ? filteredRecord : record;
        for (long p = 0, n = rows.size(); p < n; p++) {
            final long r = rows.get(p);
            if (filteredRecord != null) {
                filteredRecord.setFilteredRowIndex(r, p);
            } else {
                record.setRowIndex(r);
            }
            final MapKey key = map.withKey();
            mapSink.copy(keyRecord, key);
            update(key.createValue(), keyRecord, baseRowId + r);
            if ((p & SHARD_CHECK_MASK) == SHARD_CHECK_MASK) {
                if (checkMidFrameCancelled(circuitBreaker, frameSequence)) {
                    return;
                }
                if (shouldShardFragment(atom, fragment, eagerShardKeyThreshold)) {
                    fragment.shard();
                    updateFilteredSharded(record, filteredRecord, rows, p + 1, baseRowId, fragment, mapSink, circuitBreaker, frameSequence);
                    return;
                }
            }
        }
    }

    private static void updateFilteredSharded(
            PageFrameMemoryRecord record,
            @Nullable PageFrameFilteredMemoryRecord filteredRecord,
            DirectLongList rows,
            long startPos,
            long baseRowId,
            GroupByMapFragment fragment,
            RecordSink mapSink,
            SqlExecutionCircuitBreaker circuitBreaker,
            UnorderedPageFrameSequence<?> frameSequence
    ) {
        // The first shard is used to write the keys.
        final Map lookupShard = fragment.getShards().getQuick(0);
        final PageFrameMemoryRecord keyRecord = filteredRecord != null ? filteredRecord : record;
        for (long p = startPos, n = rows.size(); p < n; p++) {
            if ((p & SHARD_CHECK_MASK) == SHARD_CHECK_MASK && checkMidFrameCancelled(circuitBreaker, frameSequence)) {
                return;
            }
            final long r = rows.get(p);
            if (filteredRecord != null) {
                filteredRecord.setFilteredRowIndex(r, p);
            } else {
                record.setRowIndex(r);
            }
            update(createShardValue(keyRecord, lookupShard, fragment, mapSink), keyRecord, baseRowId + r);
        }
    }

    private static void updateNonSharded(
            PageFrameMemoryRecord record,
            long frameRowCount,
            long baseRowId,
            GroupByMapFragment fragment,
            RecordSink mapSink,
            AsyncLatestByAtom atom,
            long eagerShardKeyThreshold,
            SqlExecutionCircuitBreaker circuitBreaker,
            UnorderedPageFrameSequence<?> frameSequence
    ) {
        final Map map = fragment.reopenMap();
        for (long r = 0; r < frameRowCount; r++) {
            record.setRowIndex(r);
            final MapKey key = map.withKey();
            mapSink.copy(record, key);
            update(key.createValue(), record, baseRowId + r);
            if ((r & SHARD_CHECK_MASK) == SHARD_CHECK_MASK) {
                if (checkMidFrameCancelled(circuitBreaker, frameSequence)) {
                    return;
                }
                if (shouldShardFragment(atom, fragment, eagerShardKeyThreshold)) {
                    fragment.shard();
                    updateSharded(record, r + 1, frameRowCount, baseRowId, fragment, mapSink, circuitBreaker, frameSequence);
                    return;
                }
            }
        }
    }

    private static void updateSharded(
            PageFrameMemoryRecord record,
            long startRow,
            long frameRowCount,
            long baseRowId,
            GroupByMapFragment fragment,
            RecordSink mapSink,
            SqlExecutionCircuitBreaker circuitBreaker,
            UnorderedPageFrameSequence<?> frameSequence
    ) {
        // The first shard is used to write the keys.
        final Map lookupShard = fragment.getShards().getQuick(0);
        for (long r = startRow; r < frameRowCount; r++) {
            if ((r & SHARD_CHECK_MASK) == SHARD_CHECK_MASK && checkMidFrameCancelled(circuitBreaker, frameSequence)) {
                return;
            }
            record.setRowIndex(r);
            update(createShardValue(record, lookupShard, fragment, mapSink), record, baseRowId + r);
        }
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final AsyncLatestByRecordCursor cursor = this.cursor;
        this.cursor = null;
        final UnorderedPageFrameSequence<AsyncLatestByAtom> frameSequence = this.frameSequence;
        this.frameSequence = null;
        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, frameSequence);
        CairoException.rethrowCleanupFailure(failure);
    }
}
