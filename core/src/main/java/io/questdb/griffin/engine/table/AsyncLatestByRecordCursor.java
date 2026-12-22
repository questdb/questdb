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
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.PostAggregationCircuitBreaker;
import io.questdb.mp.SOUnboundedCountDownLatch;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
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
    private boolean isOpen;
    private boolean isRowsBuilt;
    private ParquetDecodeHint parquetDecodeHint = ParquetDecodeHint.MONOTONIC;
    private PageFrameMemoryRecord recordA;
    private PageFrameMemoryRecord recordB;
    // Index of the next row to emit.
    private long rowIndex;

    AsyncLatestByRecordCursor(@NotNull CairoEngine engine, @NotNull MessageBus messageBus) {
        final CairoConfiguration configuration = engine.getConfiguration();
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
        long parquetRowCount = 0;
        for (long i = 0, n = rows.size(); i < n; i++) {
            if (addressCache.getFrameFormat(Rows.toPartitionIndex(rows.get(i))) == PartitionFormat.PARQUET) {
                parquetRowCount++;
            }
        }
        if (parquetRowCount == 0) {
            return;
        }
        target.ensureCapacity(parquetRowCount);
        for (long i = 0, n = rows.size(); i < n; i++) {
            final long rowId = rows.get(i);
            if (addressCache.getFrameFormat(Rows.toPartitionIndex(rowId)) == PartitionFormat.PARQUET) {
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
            isRowsBuilt = true;
            return;
        }
        if (frameCount == 1) {
            buildSingleFrame(atom, shardingCtx);
            if (rows.size() > 0) {
                frameMemoryPool.setRecordAtRows(this);
            }
            isRowsBuilt = true;
            return;
        }
        atom.setShardingAllowed(true);
        atom.getFilterContext().initMemoryPools(
                frameSequence.getPageFrameAddressCache(),
                frameSequence.getMemoryTracker(),
                parquetDecodeHint
        );
        frameSequence.dispatchAndAwait();

        if (!atom.isSharded()) {
            // Collect directly from a single non-empty map or merge the small maps on the owner.
            final Map merged = shardingCtx.mergeUnshardedOrSingleMap();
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

        rows.sortAsUnsigned();
        if (rows.size() > 0) {
            // Lets a Parquet frame decode only the rows this cursor reads back. A parent that reads rows back by id
            // reads only rows of this cursor, which this declaration covers, so the cursor keeps the no-op
            // setRecordAtRows() it inherits: passing the parent's declaration on to the pool would evict the
            // row-filtered buffers that record A still reads.
            frameMemoryPool.setRecordAtRows(this);
        }
        isRowsBuilt = true;
    }

    /**
     * Scans a single page frame locally on the owner thread in backward order, avoiding worker-pool
     * initialization, queue dispatch, per-row value writes, and the O(K log K) sort.
     */
    private void buildSingleFrame(AsyncLatestByAtom atom, GroupByShardingContext shardingCtx) {
        atom.setShardingAllowed(false);
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        frameMemoryPool.of(addressCache, parquetDecodeHint);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final boolean hasFilter = filterCtx.getFilter(-1) != null;
        try {
            final PageFrameMemory frameMemory;
            final boolean isLateMaterialization;
            if (hasFilter) {
                final boolean isParquetFrame = addressCache.getFrameFormat(0) == PartitionFormat.PARQUET;
                isLateMaterialization = filterCtx.shouldUseLateMaterialization(-1, isParquetFrame, false);
                frameMemory = frameMemoryPool.navigateTo(
                        0,
                        isLateMaterialization ? filterCtx.getFilterUsedColumnIndexes() : atom.getScanColumnIndexes()
                );
            } else {
                isLateMaterialization = false;
                frameMemory = frameMemoryPool.navigateTo(0, atom.getKeyColumnIndexes());
            }
            final long frameRowCount = frameMemory.getRowCount();
            if (frameRowCount == 0) {
                shardingCtx.resetShardedHint();
                return;
            }
            recordA.init(frameMemory);

            final RecordSink mapSink = atom.getMapSink(-1);
            final long baseRowId = Rows.toRowID(0, 0);
            if (hasFilter) {
                if (filterCtx.filterFrame(-1, frameMemory, recordA, addressCache, frameRowCount) == 0) {
                    shardingCtx.resetShardedHint();
                    return;
                }
                final DirectLongList filteredRows = filterCtx.getFilteredRows(-1);
                if (isLateMaterialization
                        && frameMemory.populateRemainingColumns(atom.getLateMaterializationSkipColumnIndexes(), filteredRows, true)) {
                    recordA.init(frameMemory);
                }
                final Map map = shardingCtx.getFragment(-1).reopenMap();
                for (long p = filteredRows.size() - 1; p >= 0; p--) {
                    if ((p & CIRCUIT_BREAKER_CHECK_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                    }
                    final long r = filteredRows.get(p);
                    recordA.setRowIndex(r);
                    final MapKey key = map.withKey();
                    mapSink.copy(recordA, key);
                    if (key.create()) {
                        rows.add(baseRowId + r);
                    }
                }
                shardingCtx.recordSingleMapStats(map);
            } else {
                final Map map = shardingCtx.getFragment(-1).reopenMap();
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
                shardingCtx.recordSingleMapStats(map);
            }
        } finally {
            frameMemoryPool.releaseDecodedFrameBuffers();
        }
        atom.releaseMaps();
        reverseRows();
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
        while (mapCursor.hasNext()) {
            rows.add(mapRecord.getValue().getLong(LatestByRowIdUpdater.ROW_ID_VALUE_INDEX));
        }
    }

    private void ensureRowsBuilt() {
        if (!isRowsBuilt) {
            buildRows();
        }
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
        isRowsBuilt = false;
    }
}
