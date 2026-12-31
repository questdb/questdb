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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameFilteredMemoryRecord;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.PostAggregationCircuitBreaker;
import io.questdb.mp.SOUnboundedCountDownLatch;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Emits the rows {@link AsyncLatestByRecordCursorFactory} found, in ascending row id order, which is the
 * order of their timestamps. The first call that needs the rows dispatches the frames to the workers, merges
 * the per-worker maps and collects the winning row ids.
 */
class AsyncLatestByRecordCursor implements RecordCursor, RecordCursor.RowIdSource {
    private static final long CIRCUIT_BREAKER_CHECK_MASK = 4095;
    private static final int LOCAL_ALL_RETAINED = 2;
    private static final int LOCAL_PARTIAL_RETAINED = 1;
    // Small multi-frame scans whose exact total row count fits within this cap run locally on the owner
    // thread in backward order, avoiding worker dispatch, fiber suspension, merge, and sort overhead.
    private static final long LOCAL_SCAN_ROW_THRESHOLD = 512;
    private static final int LOCAL_UNRETAINED = 0;
    private final CairoConfiguration configuration;
    private final MessageBus messageBus;
    // Signals cancellation to the workers that merge the map shards.
    private final PostAggregationCircuitBreaker postAggregationCircuitBreaker;
    private final SOUnboundedCountDownLatch postAggregationDoneLatch = new SOUnboundedCountDownLatch();
    private final AtomicInteger postAggregationStartedCounter = new AtomicInteger();
    // The ids of the winning rows, sorted in ascending order.
    private final DirectLongList rows;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private PageFrameMemoryPool frameMemoryPool;
    private UnorderedPageFrameSequence<AsyncLatestByAtom> frameSequence;
    private boolean hasRewound;
    private boolean isEvaluatingPreferLocalSmallDecoded;
    private boolean isLocalFramesRetained;
    private boolean isOpen;
    private boolean isOwnRecordAtRowsActive;
    private boolean isParallelExecutionEnabled;
    private boolean isRowsBuilt;
    private ParquetDecodeHint parquetDecodeHint = ParquetDecodeHint.MONOTONIC;
    private PageFrameMemoryRecord recordA;
    private PageFrameMemoryRecord recordB;
    // Index of the next row to emit.
    private long rowIndex;

    AsyncLatestByRecordCursor(@NotNull CairoEngine engine, @NotNull MessageBus messageBus) {
        this.configuration = engine.getConfiguration();
        this.messageBus = messageBus;
        this.postAggregationCircuitBreaker = new PostAggregationCircuitBreaker(engine);
        // keepClosed=true: the backing array is allocated on the first cursor's of(), under the per-query
        // tracker it binds, so malloc and free are charged to the same counter.
        this.rows = new DirectLongList(configuration.getSqlLatestByRowCount(), MemoryTag.NATIVE_LATEST_BY_LONG_LIST, true);
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
        ensureRowsBuilt();
        final long size = rows.size();
        if (rowIndex < size) {
            counter.add(size - rowIndex);
            rowIndex = size;
        }
    }

    @Override
    public void close() {
        if (isOpen) {
            // of() assigns the frame sequence before it opens the cursor.
            try {
                if (isEvaluatingPreferLocalSmallDecoded) {
                    isEvaluatingPreferLocalSmallDecoded = false;
                    if (isRowsBuilt && rowIndex == rows.size() && rows.size() > 0) {
                        final AsyncLatestByAtom atom = frameSequence.getAtom();
                        if (areAllDecodedFramesRetained(frameSequence.getPageFrameAddressCache(), frameSequence.getFrameCount())) {
                            atom.setLocalSmallDecodedOverflowed(false);
                            atom.setPreferLocalSmallDecoded(true);
                        } else {
                            atom.setPreferLocalSmallDecoded(false);
                            atom.setLocalSmallDecodedOverflowed(true);
                        }
                    }
                }
                frameSequence.await();
                frameSequence.reset();
            } finally {
                isOpen = false;
                // Free against the per-query tracker bound in of(); reopened on the next cursor.
                rows.close();
            }
        }
    }

    @Override
    public void copyParquetRowIdsTo(DirectLongList target, PageFrameAddressCache addressCache) {
        long decodedRowCount = 0;
        for (long i = 0, n = rows.size(); i < n; i++) {
            if (isDecodedFrame(addressCache, Rows.toPartitionIndex(rows.get(i)))) {
                decodedRowCount++;
            }
        }
        if (decodedRowCount == 0) {
            return;
        }
        target.ensureCapacity(decodedRowCount);
        for (long i = 0, n = rows.size(); i < n; i++) {
            final long rowId = rows.get(i);
            if (isDecodedFrame(addressCache, Rows.toPartitionIndex(rowId))) {
                target.add(rowId);
            }
        }
    }

    @Override
    public Record getRecord() {
        return recordA;
    }

    @Override
    public Record getRecordB() {
        return recordB;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        ensureRowsBuilt();
        if (rowIndex < rows.size()) {
            recordAt(recordA, rows.get(rowIndex++));
            return true;
        }
        return false;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return frameSequence.getSymbolTableSource().newSymbolTable(columnIndex);
    }

    @Override
    public long preComputedStateSize() {
        return isRowsBuilt ? 1 : 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        frameMemoryPool.recordAt(record, atRowId);
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        parquetDecodeHint = hint;
        frameMemoryPool.setParquetDecodeHint(hint);
    }

    @Override
    public void setRecordAtRows(RowIdSource source) {
        if (isRowsBuilt) {
            // Parents (e.g. EncodedSortLightRecordCursor / EncodedSortLimitedLightRecordCursor)
            // declare their emit row set after Phase 1 finishes reading hasNext(). Unbind
            // recordA/recordB first so eviction or LRU churn does not trip pinned-buffer invariants.
            recordA.clear();
            recordB.clear();
            frameMemoryPool.unbindAll();
            if (source == null) {
                isOwnRecordAtRowsActive = false;
                isLocalFramesRetained = false;
                frameMemoryPool.setRecordAtRows(null);
            } else if (isOwnRecordAtRowsActive
                    && !hasRewound
                    && rowIndex == rows.size()
                    && source instanceof RecordCursor rc
                    && rc.size() == rows.size()) {
                // The parent kept every row emitted on a single pass (e.g. unbounded ORDER BY):
                // warm row-filtered buffers and recordAtSlices already match the exact row set.
            } else if (isOwnRecordAtRowsActive || isLocalFramesRetained) {
                // Every cached buffer already holds a superset of this cursor's emitted rows,
                // so keep warm Phase-1 buffers while narrowing recordAtSlices for cache misses.
                isOwnRecordAtRowsActive = false;
                isLocalFramesRetained = false;
                frameMemoryPool.narrowRecordAtRows(source);
            } else {
                frameMemoryPool.setRecordAtRows(source);
            }
        }
    }

    @Override
    public long size() {
        return isRowsBuilt ? rows.size() : -1;
    }

    @Override
    public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
        ensureRowsBuilt();
        final long rowsToSkip = Math.min(rows.size() - rowIndex, rowCount.get());
        if (rowsToSkip > 0) {
            rowCount.dec(rowsToSkip);
            rowIndex += rowsToSkip;
        }
    }

    @Override
    public void toTop() {
        rowIndex = 0;
        hasRewound = true;
    }

    private static boolean hasAnyColdDeltaFrame(PageFrameAddressCache addressCache, int frameCount) {
        for (int i = 0; i < frameCount; i++) {
            final long state = addressCache.getPartitionFrameState(i);
            if (state != 0 && PartitionFrameState.requiresMaterialization(state, addressCache.getParquetRowGroup(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCoveredByFullPass(IntHashSet passColumns, PageFrameAddressCache addressCache) {
        final int columnCount = addressCache.getColumnCount();
        final int passCount = passColumns.size();
        if (passCount >= columnCount) {
            return true;
        }
        if (columnCount != passCount + 1) {
            return false;
        }
        for (int i = 0; i < columnCount; i++) {
            if (!passColumns.contains(i) && addressCache.isVarSizeColumn(i)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isDecodedFrame(PageFrameAddressCache addressCache, int frameIndex) {
        if (addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET) {
            return true;
        }
        final long state = addressCache.getPartitionFrameState(frameIndex);
        return state != 0 && PartitionFrameState.requiresMaterialization(state, addressCache.getParquetRowGroup(frameIndex));
    }

    private boolean areAllDecodedFramesRetained(PageFrameAddressCache addressCache, int frameCount) {
        for (int i = 0; i < frameCount; i++) {
            if (isDecodedFrame(addressCache, i) && frameMemoryPool.getFrameRetainedBytes(i) < 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Scans a single frame, a small multi-frame scan, or up to {@link ParquetDecodeHint#MONOTONIC}'s
     * cached-buffer window of inexact frames locally on the owner thread in backward order, avoiding
     * worker-pool initialization, queue dispatch, per-row value writes, and the O(K log K) sort.
     *
     * @return {@link #LOCAL_ALL_RETAINED} when every decoded frame stayed cached with full projection,
     * {@link #LOCAL_PARTIAL_RETAINED} when some decoded frames stayed cached while others evicted (requiring
     * narrowed row-filtered decode for misses), or {@link #LOCAL_UNRETAINED} when no full-projection
     * frames were retained
     */
    private int buildLocalFrames(
            AsyncLatestByAtom atom,
            GroupByShardingContext shardingCtx,
            int frameCount,
            long maxRows,
            boolean isOomFallback
    ) {
        atom.disableSharding();
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final boolean hasFilter = filterCtx.getFilter(-1) != null;

        final boolean isSingleFrame = frameCount == 1;
        final boolean isWithinMonotonicCache = frameCount <= ParquetDecodeHint.MONOTONIC.getMaxCachedBuffers();
        final long cacheBudgetBytes = parquetDecodeHint.applyTo(configuration.getSqlParquetCacheMemorySize());
        final boolean isExact0 = isSingleFrame && addressCache.isFrameRowCountExact(0);
        final boolean isParquetFrame0 = isSingleFrame && addressCache.getFrameFormat(0) == PartitionFormat.PARQUET;
        final boolean isColdDelta0 = isSingleFrame
                && addressCache.getPartitionFrameState(0) != 0
                && PartitionFrameState.requiresMaterialization(addressCache.getPartitionFrameState(0), addressCache.getParquetRowGroup(0));
        final boolean isAllColsInPass1 = isWithinMonotonicCache
                && (isSingleFrame || !hasFilter)
                && isCoveredByFullPass(hasFilter ? atom.getScanColumnIndexes() : atom.getKeyColumnIndexes(), addressCache);
        final boolean hasAnyColdDelta = !isSingleFrame
                && isWithinMonotonicCache
                && hasAnyColdDeltaFrame(addressCache, frameCount);
        // Retain full-projection decoded frames within MONOTONIC's 4-buffer cache when Pass 1 already
        // covers the projection (or an extra fixed-width column like ts), when frames are inexact
        // (row-filtered decode is ineligible), when frames require Cold Delta materialization
        // (avoiding a second delta merge pass), or on small multi-frame local scans (<= 512 rows)
        // outside OOM fallback so hasNext() avoids decoding every frame a second time.
        final boolean isRetained = isWithinMonotonicCache
                && addressCache.hasDecodedFrames()
                && (isSingleFrame
                ? (isAllColsInPass1 || !isExact0 || isColdDelta0)
                : (!isOomFallback && cacheBudgetBytes > 0 && (isAllColsInPass1
                || addressCache.hasInexactFrames()
                || hasAnyColdDelta
                || atom.isPreferLocalSmallDecoded()
                || (maxRows >= 0 && maxRows <= LOCAL_SCAN_ROW_THRESHOLD))));
        final boolean isLateMat0 = isSingleFrame
                && !isRetained
                && hasFilter
                && filterCtx.shouldUseLateMaterialization(-1, isParquetFrame0, false);

        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        // Use MONOTONIC during an unretained multi-frame key scan so partial-column Parquet frames do
        // not accumulate in a SCATTERED cache before releaseDecodedFrameBuffers().
        frameMemoryPool.of(addressCache, isRetained ? parquetDecodeHint : ParquetDecodeHint.MONOTONIC);

        boolean isCompleted = false;
        boolean isBufferRetained = isRetained;
        boolean isAllDecodedRetained = true;
        Map map = null;
        PageFrameMemory singleFrameMemory = null;
        try {
            final RecordSink mapSink = atom.getMapSink(-1);
            for (int frameIndex = frameCount - 1; frameIndex >= 0; frameIndex--) {
                final PageFrameMemory frameMemory;
                final boolean isLateMaterialization;
                if (isRetained) {
                    isLateMaterialization = false;
                    frameMemory = frameMemoryPool.navigateTo(frameIndex);
                } else if (hasFilter) {
                    final boolean isParquetFrame = isSingleFrame
                            ? isParquetFrame0
                            : addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
                    isLateMaterialization = isSingleFrame
                            ? isLateMat0
                            : filterCtx.shouldUseLateMaterialization(-1, isParquetFrame, false);
                    frameMemory = frameMemoryPool.navigateTo(
                            frameIndex,
                            isLateMaterialization ? filterCtx.getFilterUsedColumnIndexes() : atom.getScanColumnIndexes()
                    );
                } else {
                    isLateMaterialization = false;
                    frameMemory = frameMemoryPool.navigateTo(frameIndex, atom.getKeyColumnIndexes());
                }
                if (isSingleFrame) {
                    singleFrameMemory = frameMemory;
                }
                final long frameRowCount = frameMemory.getRowCount();
                if (frameRowCount == 0) {
                    continue;
                }
                recordA.init(frameMemory);

                final long baseRowId = Rows.toRowID(frameIndex, 0);
                if (hasFilter) {
                    if (filterCtx.filterFrame(-1, frameMemory, recordA, addressCache, frameRowCount) == 0) {
                        continue;
                    }
                    final DirectLongList filteredRows = filterCtx.getFilteredRows(-1);
                    final PageFrameFilteredMemoryRecord filteredRecord;
                    if (isLateMaterialization) {
                        if (isSingleFrame) {
                            // Single-frame Parquet retains Pass 1's decoded buffers for Pass 2 random access
                            // by absolute row id, so it keeps fillWithNulls=true.
                            if (frameMemory.populateRemainingColumns(atom.getLateMaterializationSkipColumnIndexes(), filteredRows, true)) {
                                recordA.init(frameMemory);
                            }
                            filteredRecord = null;
                        } else if (frameMemory.populateRemainingColumns(atom.getLateMaterializationSkipColumnIndexes(), filteredRows, false)) {
                            filteredRecord = filterCtx.getPageFrameFilteredMemoryRecord(-1);
                            filteredRecord.of(frameMemory, recordA, atom.getLateMaterializationSkipColumnIndexes());
                        } else {
                            filteredRecord = null;
                        }
                    } else {
                        filteredRecord = null;
                    }
                    if (map == null) {
                        map = isOomFallback ? atom.reopenOomFallbackMap() : shardingCtx.getFragment(-1).reopenMap(maxRows);
                    }
                    final PageFrameMemoryRecord keyRecord = filteredRecord != null ? filteredRecord : recordA;
                    try {
                        for (long p = filteredRows.size() - 1; p >= 0; p--) {
                            if ((p & CIRCUIT_BREAKER_CHECK_MASK) == 0) {
                                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                            }
                            final long r = filteredRows.get(p);
                            if (filteredRecord != null) {
                                filteredRecord.setFilteredRowIndex(r, p);
                            } else {
                                recordA.setRowIndex(r);
                            }
                            final MapKey key = map.withKey();
                            mapSink.copy(keyRecord, key);
                            if (key.create()) {
                                rows.add(baseRowId + r);
                            }
                        }
                    } finally {
                        if (filteredRecord != null) {
                            filteredRecord.clear();
                        }
                    }
                } else {
                    if (map == null) {
                        map = isOomFallback ? atom.reopenOomFallbackMap() : shardingCtx.getFragment(-1).reopenMap(maxRows);
                    }
                    for (long r = frameRowCount - 1; r >= 0; r--) {
                        if ((r & CIRCUIT_BREAKER_CHECK_MASK) == 0) {
                            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                        }
                        recordA.setRowIndex(r);
                        final MapKey key = map.withKey();
                        mapSink.copy(recordA, key);
                        if (key.create()) {
                            rows.add(baseRowId + r);
                        }
                    }
                }
            }
            if (isBufferRetained && !isSingleFrame) {
                isAllDecodedRetained = areAllDecodedFramesRetained(addressCache, frameCount);
            }
            if (isOomFallback) {
                shardingCtx.resetPresizeState();
                atom.setPreferLocalSmallDecoded(false);
            } else if (map != null) {
                shardingCtx.recordSingleMapStats(map);
                if (!isSingleFrame && isWithinMonotonicCache && addressCache.hasDecodedFrames()) {
                    if (isBufferRetained && !isAllDecodedRetained) {
                        atom.setPreferLocalSmallDecoded(false);
                        atom.setLocalSmallDecodedOverflowed(true);
                    } else if (cacheBudgetBytes > 0) {
                        atom.setLocalSmallDecodedOverflowed(false);
                        atom.setPreferLocalSmallDecoded(rows.size() * 2L >= maxRows);
                    } else {
                        atom.setPreferLocalSmallDecoded(false);
                    }
                } else {
                    atom.setPreferLocalSmallDecoded(false);
                }
            } else {
                shardingCtx.resetShardedHint();
                atom.setPreferLocalSmallDecoded(false);
            }
            // Release the key map before populating remaining Parquet columns so map and payload
            // buffers do not overlap under a per-query MemoryTracker.
            atom.releaseMaps();
            reverseRows();
            if (isSingleFrame && !isBufferRetained && isParquetFrame0 && singleFrameMemory != null && rows.size() > 0) {
                // Populate only the remaining payload columns in place for the winning rows so
                // Pass 1's already-decoded key/filter columns are retained without re-decoding.
                singleFrameMemory.populateRemainingColumns(
                        hasFilter ? atom.getScanColumnIndexes() : atom.getKeyColumnIndexes(),
                        rows,
                        true
                );
                isBufferRetained = true;
            }
            isCompleted = true;
        } finally {
            atom.releaseMaps();
            if (!isCompleted) {
                shardingCtx.resetPresizeState();
            }
            if (isCompleted && isBufferRetained && rows.size() > 0) {
                // Keep the full-projection decoded frames warm for hasNext(), dropping only pins.
                recordA.clear();
                frameMemoryPool.unbindAll();
            } else {
                frameMemoryPool.releaseDecodedFrameBuffers();
                if (isCompleted && !isRetained && parquetDecodeHint != ParquetDecodeHint.MONOTONIC) {
                    frameMemoryPool.setParquetDecodeHint(parquetDecodeHint);
                }
            }
        }
        if (!isBufferRetained || rows.size() == 0) {
            return LOCAL_UNRETAINED;
        }
        return isAllDecodedRetained ? LOCAL_ALL_RETAINED : LOCAL_PARTIAL_RETAINED;
    }

    private void buildRows() {
        // Consult the breaker before dispatching the frames, so that a scan of an empty table still observes
        // cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        frameSequence.prepareForDispatch();
        final AsyncLatestByAtom atom = frameSequence.getAtom();
        final GroupByShardingContext shardingCtx = atom.getShardingContext();
        final int frameCount = frameSequence.getFrameCount();
        if (frameCount == 0) {
            shardingCtx.resetShardedHint();
            atom.setPreferLocalSmallDecoded(false);
            isRowsBuilt = true;
            return;
        }
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        final boolean hasInexactFrames = addressCache.hasInexactFrames();
        final int shardingThreshold = configuration.getGroupByShardingThreshold();
        // getFrameSize() is exact for exact frames and an upper bound for inexact frames
        // (e.g. Cold Delta DEDUP), so summing it bounds the total decoded row count in both cases.
        long maxTotalRows = 0;
        for (int i = 0; i < frameCount; i++) {
            maxTotalRows += addressCache.getFrameSize(i);
        }
        final long cacheBudgetBytes = parquetDecodeHint.applyTo(configuration.getSqlParquetCacheMemorySize());
        final boolean isDecodedSmallScan = frameCount <= ParquetDecodeHint.MONOTONIC.getMaxCachedBuffers()
                && addressCache.hasDecodedFrames()
                && cacheBudgetBytes > 0;
        final boolean hasFilter = atom.getFilterContext().getFilter(-1) != null;
        final boolean isAllColsInPass1 = isDecodedSmallScan
                && !hasFilter
                && !atom.isLocalSmallDecodedOverflowed()
                && isCoveredByFullPass(atom.getKeyColumnIndexes(), addressCache);
        if (!isParallelExecutionEnabled
                || frameCount == 1
                || maxTotalRows <= Math.min(LOCAL_SCAN_ROW_THRESHOLD, shardingThreshold)
                || (isDecodedSmallScan && (hasInexactFrames || isAllColsInPass1 || atom.isPreferLocalSmallDecoded()))) {
            finishLocalBuild(atom, shardingCtx, frameCount, maxTotalRows, false);
            return;
        }
        final MemoryTracker memoryTracker = frameSequence.getMemoryTracker();
        if (atom.shouldSkipParallelAfterOom(memoryTracker, maxTotalRows)) {
            finishLocalBuild(atom, shardingCtx, frameCount, maxTotalRows, true);
            return;
        }
        final long availableBytesBeforeDispatch = memoryTracker != null ? memoryTracker.getAvailableBytes() : Long.MAX_VALUE;
        if (maxTotalRows <= shardingThreshold) {
            // Total input rows cannot exceed the sharding threshold, so suppress a stale shardedHint
            // carried over from an earlier high-cardinality execution on this cached factory.
            atom.disableSharding();
        }
        atom.getFilterContext().initMemoryPools(
                addressCache,
                frameSequence.getMemoryTracker(),
                parquetDecodeHint
        );
        try {
            frameSequence.dispatchAndAwait();
            // Release per-worker decoder pools and Cold Delta window leases before merging shards
            // or reading rows back so they do not occupy per-query MemoryTracker headroom.
            atom.getFilterContext().releasePerWorkerMemoryPools();
            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();

            if (atom.isSharded() && !shardingCtx.hasShardedFragments()) {
                // Every fragment stayed unsharded (e.g. a cached factory with stale shardedHint
                // whose selective filter matched few or zero rows); merge unsharded and refresh
                // shardedHint cleanly without opening destination shards.
                atom.disableSharding();
            }
            if (!atom.isSharded()) {
                // Collect directly from a single non-empty map or merge the small maps on the owner.
                final Map merged = shardingCtx.mergeUnshardedOrSingleMap();
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                if (merged != null) {
                    collectRowIds(merged);
                }
            } else {
                // The shards hold disjoint key sets and merge in parallel.
                final ObjList<Map> shards = shardingCtx.mergeShards(
                        messageBus,
                        frameSequence.getWorkStealingStrategy(),
                        circuitBreaker,
                        postAggregationCircuitBreaker,
                        postAggregationDoneLatch,
                        postAggregationStartedCounter
                );
                if (postAggregationCircuitBreaker.checkIfTrippedOrYield()) {
                    throwPostAggregationException();
                }
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                long totalKeys = 0;
                for (int i = 0, n = shards.size(); i < n; i++) {
                    totalKeys += shards.getQuick(i).size();
                }
                if (totalKeys > 0) {
                    if (totalKeys > rows.getCapacity()) {
                        rows.setCapacity(totalKeys);
                    }
                    for (int i = 0, n = shards.size(); i < n; i++) {
                        collectRowIds(shards.getQuick(i));
                    }
                }
            }
            atom.releaseMaps();
            atom.clearParallelOomHint();
            // Defer setting preferLocalSmallDecoded until close() verifies all decoded frames actually
            // stayed cached within the Parquet byte budget during Pass 2.
            atom.setPreferLocalSmallDecoded(false);
            isEvaluatingPreferLocalSmallDecoded = isDecodedSmallScan
                    && !atom.isLocalSmallDecodedOverflowed()
                    && rows.size() * 2L >= maxTotalRows;
            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
        } catch (Throwable th) {
            // Drain any in-flight tasks before freeing maps, worker decoder pools, and presize
            // state so cached factories do not stay poisoned or leak worker leases on retries.
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
            frameSequence.await();
            atom.releaseMaps();
            atom.getFilterContext().releasePerWorkerMemoryPools();
            shardingCtx.resetPresizeState();
            atom.setPreferLocalSmallDecoded(false);
            if (th instanceof CairoException e && e.isOutOfMemory()) {
                // Parallel execution replicates recurring keys across worker fragments and shards.
                // Release all parallel maps and fall back to a single-map backward local scan,
                // matching serial LATEST ON's memory footprint before failing with OOM.
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                rows.clear();
                finishLocalBuild(atom, shardingCtx, frameCount, maxTotalRows, true);
                atom.recordParallelOom(availableBytesBeforeDispatch, maxTotalRows);
                return;
            }
            throw th;
        }

        rows.sortAsUnsigned();
        if (rows.size() > 0) {
            frameMemoryPool.setRecordAtRows(this);
            isOwnRecordAtRowsActive = true;
        }
        isRowsBuilt = true;
    }

    private void collectRowIds(Map map) {
        final long size = map.size();
        if (size == 0) {
            return;
        }
        final long requiredCapacity = rows.size() + size;
        if (requiredCapacity > rows.getCapacity()) {
            rows.setCapacity(requiredCapacity);
        }
        final MapRecordCursor mapCursor = map.getCursor();
        final MapRecord mapRecord = mapCursor.getRecord();
        long count = 0;
        while (mapCursor.hasNext()) {
            if ((count++ & CIRCUIT_BREAKER_CHECK_MASK) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            }
            rows.add(mapRecord.getValue().getLong(LatestByRowIdUpdater.ROW_ID_VALUE_INDEX));
        }
    }

    private void ensureRowsBuilt() {
        if (!isRowsBuilt) {
            buildRows();
        }
    }

    private void finishLocalBuild(
            AsyncLatestByAtom atom,
            GroupByShardingContext shardingCtx,
            int frameCount,
            long maxRows,
            boolean isOomFallback
    ) {
        int retainState;
        try {
            retainState = buildLocalFrames(atom, shardingCtx, frameCount, maxRows, isOomFallback);
        } catch (CairoException e) {
            if (!isOomFallback && e.isOutOfMemory()) {
                atom.releaseMaps();
                shardingCtx.resetPresizeState();
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                rows.clear();
                retainState = buildLocalFrames(atom, shardingCtx, frameCount, maxRows, true);
            } else {
                throw e;
            }
        }
        if (retainState == LOCAL_ALL_RETAINED) {
            isLocalFramesRetained = true;
        } else if (retainState == LOCAL_PARTIAL_RETAINED) {
            // Keep warm frames cached while installing row-filtered slices for evicted frames.
            frameMemoryPool.narrowRecordAtRows(this);
            isLocalFramesRetained = true;
            isOwnRecordAtRowsActive = true;
        } else if (rows.size() > 0) {
            frameMemoryPool.setRecordAtRows(this);
            isOwnRecordAtRowsActive = true;
        }
        isRowsBuilt = true;
    }

    private void reverseRows() {
        for (long lo = 0, hi = rows.size() - 1; lo < hi; lo++, hi--) {
            final long tmp = rows.get(lo);
            rows.set(lo, rows.get(hi));
            rows.set(hi, tmp);
        }
    }

    private void throwPostAggregationException() {
        circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
        if (postAggregationCircuitBreaker.hasError()) {
            throw postAggregationCircuitBreaker.buildError();
        }
        throw frameSequence.buildInterruptionException();
    }

    void of(UnorderedPageFrameSequence<AsyncLatestByAtom> frameSequence, SqlExecutionContext executionContext) {
        final AsyncLatestByAtom atom = frameSequence.getAtom();
        // Assign before reopen() so close() can drain a partially reopened atom on a breach.
        this.frameSequence = frameSequence;
        if (!isOpen) {
            isOpen = true;
            atom.reopen();
        }
        circuitBreaker = executionContext.getCircuitBreaker();
        frameMemoryPool = atom.getFilterContext().getOwnerMemoryPool();
        recordA = atom.getOwnerRecordA();
        recordB = atom.getOwnerRecordB();
        rows.setMemoryTracker(executionContext.getMemoryTracker());
        rows.reopen();
        rows.clear();
        parquetDecodeHint = ParquetDecodeHint.MONOTONIC;
        rowIndex = 0;
        hasRewound = false;
        isEvaluatingPreferLocalSmallDecoded = false;
        isLocalFramesRetained = false;
        isOwnRecordAtRowsActive = false;
        isParallelExecutionEnabled = executionContext.isParallelLatestByEnabled();
        isRowsBuilt = false;
    }
}
