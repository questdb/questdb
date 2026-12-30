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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameFilteredMemoryRecord;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.UnorderedPageFrameReducer;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.SharedCursorHandover;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectLongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

public class AsyncGroupByRecordCursorFactory extends AbstractRecordCursorFactory {
    private static final UnorderedPageFrameReducer AGGREGATE = AsyncGroupByRecordCursorFactory::aggregate;
    private static final UnorderedPageFrameReducer FILTER_AND_AGGREGATE = AsyncGroupByRecordCursorFactory::filterAndAggregate;

    private RecordCursorFactory base;
    private AsyncGroupByRecordCursor cursor;
    private UnorderedPageFrameSequence<AsyncGroupByAtom> frameSequence;
    private ObjList<Function> recordFunctions; // includes groupByFunctions
    private @Nullable ObjList<ObjList<Function>> sharedRecordFunctions;
    private final int workerCount;
    private ObjList<AsyncGroupBySharedCursor> sharedCursors;

    public AsyncGroupByRecordCursorFactory(
            @NotNull CairoEngine engine,
            @Transient @NotNull BytecodeAssembler asm,
            @NotNull CairoConfiguration configuration,
            @NotNull MessageBus messageBus,
            @NotNull RecordCursorFactory base,
            @NotNull RecordMetadata groupByMetadata,
            @Transient @NotNull ListColumnFilter listColumnFilter,
            @Transient @NotNull ArrayColumnTypes keyTypes,
            @Transient @NotNull ArrayColumnTypes valueTypes,
            @NotNull ObjList<GroupByFunction> groupByFunctions,
            @Nullable ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions,
            @NotNull ObjList<Function> keyFunctions,
            @Nullable ObjList<ObjList<Function>> perWorkerKeyFunctions,
            @NotNull ObjList<Function> recordFunctions,
            @NotNull AsyncFilterResources filterResources,
            int workerCount,
            @Nullable ObjList<ObjList<Function>> sharedRecordFunctions
    ) {
        super(groupByMetadata);
        try {
            this.base = base;
            this.recordFunctions = recordFunctions;
            this.sharedRecordFunctions = sharedRecordFunctions;
            final boolean hasFilter = filterResources.getFilter() != null;
            AsyncGroupByAtom atom = new AsyncGroupByAtom(
                    asm,
                    configuration,
                    base.getMetadata(),
                    keyTypes,
                    valueTypes,
                    listColumnFilter,
                    groupByFunctions,
                    perWorkerGroupByFunctions,
                    keyFunctions,
                    perWorkerKeyFunctions,
                    filterResources,
                    workerCount
            );
            this.frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    atom,
                    hasFilter ? FILTER_AND_AGGREGATE : AGGREGATE,
                    workerCount
            );
            this.cursor = new AsyncGroupByRecordCursor(engine, messageBus, recordFunctions);
            this.workerCount = workerCount;
        } catch (Throwable th) {
            Misc.free(this, th);
            Misc.free(filterResources, th);
            throw th;
        }
    }

    @Override
    @TestOnly
    public AsyncGroupByAtom getAtom() {
        return frameSequence.getAtom();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final SharedCursorHandover handover = cursor.getHandover();
        if (handover.acquirePrimary()) {
            cursor.toTop();
            return cursor;
        }
        try {
            return openCursor(executionContext);
        } catch (Throwable th) {
            handover.abortPrimary();
            throw th;
        }
    }

    @TestOnly
    public UnorderedPageFrameSequence<AsyncGroupByAtom> getFrameSequence() {
        return frameSequence;
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        if (sharedRecordFunctions == null) {
            throw new UnsupportedOperationException();
        }
        assert sharedId > 0;
        if (sharedCursors == null) {
            sharedCursors = new ObjList<>();
        }
        final int idx = sharedId - 1;
        assert idx < sharedRecordFunctions.size();
        AsyncGroupBySharedCursor shared = sharedCursors.getQuiet(idx);
        final ObjList<Function> sharedFunctions = sharedRecordFunctions.getQuick(idx);
        if (shared == null) {
            shared = new AsyncGroupBySharedCursor(sharedFunctions);
            sharedCursors.extendAndSet(idx, shared);
        }
        assert !shared.isOpen();
        // A shared consumer on the build side of a hash join opens before the primary cursor and reads its
        // symbol tables as it opens; getCursor then shares the open primary until all consumers close.
        final SharedCursorHandover handover = cursor.getHandover();
        final boolean alreadyOpen = handover.acquireShared();
        if (!alreadyOpen) {
            try {
                openCursor(executionContext);
            } catch (Throwable th) {
                if (handover.releaseShared()) {
                    cursor.closeUnderlyingBestEffort(th);
                }
                throw th;
            }
        }
        try {
            GroupByUtils.initSharedFunctions(recordFunctions, sharedFunctions, frameSequence.getSymbolTableSource(), executionContext);
            shared.of(cursor);
            return shared;
        } catch (Throwable th) {
            if (handover.releaseShared()) {
                cursor.closeUnderlyingBestEffort(th);
            }
            throw th;
        }
    }

    @Override
    public boolean recordCursorSupportsLongTopK(int columnIndex) {
        final int columnType = getMetadata().getColumnType(columnIndex);
        return columnType == ColumnType.LONG || ColumnType.isTimestamp(columnType);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        final AsyncGroupByAtom atom = frameSequence.getAtom();
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        return RecordCursorFactory.areFunctionsStableWithinExecution(atom.getOwnerKeyFunctions())
                && RecordCursorFactory.areFunctionsStableWithinExecution(atom.getOwnerGroupByFunctions())
                && RecordCursorFactory.areFunctionsStableWithinExecution(recordFunctions)
                && RecordCursorFactory.isFunctionStableWithinExecution(filterCtx.getFilter(-1))
                && RecordCursorFactory.areFunctionsStableWithinExecution(filterCtx.getBindVarFunctions())
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean supportsSharedCursors() {
        return sharedRecordFunctions != null;
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (usesCompiledFilter()) {
            sink.type("Async JIT Group By");
        } else {
            sink.type("Async Group By");
        }
        sink.meta("workers").val(workerCount);
        sink.optAttr("keys", GroupByRecordCursorFactory.getKeys(recordFunctions, getMetadata()));
        sink.optAttr("keyFunctions", frameSequence.getAtom().getOwnerKeyFunctions(), true);
        sink.optAttr("values", frameSequence.getAtom().getOwnerGroupByFunctions(), true);
        sink.optAttr("filter", frameSequence.getAtom(), true);
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return frameSequence.getAtom().getFilterContext().getCompiledFilter() != null;
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    private static void aggregate(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        assert frameSequence.getFrameRowCount(frameIndex) > 0;
        @SuppressWarnings("unchecked") final AsyncGroupByAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByAtom>) frameSequence).getAtom();

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
        final GroupByMapFragment fragment = atom.getFragment(slotId);
        final RecordSink mapSink = atom.getMapSink(slotId);
        // navigateTo() decodes the frame and can throw, so it must sit inside the try that
        // releases the slot, see PerWorkerLocks.acquireSlot().
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            final PageFrameMemory frameMemory = frameMemoryPool.navigateToWindow(frameIndex, null);
            record.init(frameMemory);

            atom.resetLocalStats(slotId);

            if (atom.isSharded()) {
                fragment.shard();
            }

            record.setRowIndex(0);
            long baseRowId = record.getRowId();

            long rowLo = 0;
            do {
                // A frame whose row count is inexact reports its decoded count once decoded.
                final long rowHi = frameMemory.getWindowRowHi();
                if (fragment.isNotSharded()) {
                    aggregateNonShardedBatched(record, rowLo, rowHi, baseRowId, atom, slotId, fragment, mapSink);
                } else {
                    aggregateSharded(record, rowLo, rowHi, baseRowId, functionUpdater, fragment, mapSink);
                }
                rowLo = rowHi;
            } while (frameMemoryPool.nextWindow());

            atom.maybeEnableSharding(fragment);
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    private static void aggregateFiltered(
            PageFrameMemoryRecord record,
            DirectLongList rows,
            long baseRowId,
            AsyncGroupByAtom atom,
            int slotId,
            GroupByFunctionsUpdater functionUpdater,
            GroupByMapFragment fragment,
            RecordSink mapSink
    ) {
        if (fragment.isNotSharded()) {
            if (record instanceof PageFrameFilteredMemoryRecord) {
                aggregateFilteredNonSharded(record, rows, baseRowId, functionUpdater, fragment, mapSink);
            } else {
                aggregateFilteredNonShardedBatched(record, rows, baseRowId, atom, slotId, fragment, mapSink);
            }
        } else {
            aggregateFilteredSharded(record, rows, baseRowId, functionUpdater, fragment, mapSink);
        }
    }

    private static void aggregateFilteredNonSharded(
            PageFrameMemoryRecord record,
            DirectLongList rows,
            long baseRowId,
            GroupByFunctionsUpdater functionUpdater,
            GroupByMapFragment fragment,
            RecordSink mapSink
    ) {
        final Map map = fragment.reopenMap();
        for (long p = 0, n = rows.size(); p < n; p++) {
            long r = rows.get(p);
            record.setFilteredRowIndex(r, p);

            final MapKey key = map.withKey();
            mapSink.copy(record, key);
            MapValue value = key.createValue();
            if (value.isNew()) {
                functionUpdater.updateNew(value, record, baseRowId + r);
            } else {
                functionUpdater.updateExisting(value, record, baseRowId + r);
            }
        }
    }

    private static void aggregateFilteredNonShardedBatched(
            PageFrameMemoryRecord record,
            DirectLongList rows,
            long baseRowId,
            AsyncGroupByAtom atom,
            int slotId,
            GroupByMapFragment fragment,
            RecordSink mapSink
    ) {
        final Map map = fragment.reopenMap();
        final ObjList<GroupByFunction> functions = atom.getGroupByFunctions(slotId);
        final DirectLongList batchList = atom.getBatchList(slotId);
        final FlyweightPackedMapValue mapValue = atom.getBatchMapValue(slotId);
        final int batchSize = atom.getBatchSize();
        final long rowCount = rows.size();
        final long rowIdsAddr = rows.getAddress();

        // Size the batch buffer once — probeBatch writes via the raw base address, never advancing pos.
        // ensureCapacity reopens the list if it's closed.
        batchList.ensureCapacity(batchSize);
        final long batchAddr = batchList.getAddress();

        for (long batchStart = 0; batchStart < rowCount; batchStart += batchSize) {
            final long batchEnd = Math.min(batchStart + batchSize, rowCount);
            GroupByUtils.aggregateKeyedBatch(record, map, mapSink, functions, mapValue, batchAddr,
                    rowIdsAddr, batchStart, batchEnd, baseRowId);
        }
    }

    private static void aggregateFilteredSharded(
            PageFrameMemoryRecord record,
            DirectLongList rows,
            long baseRowId,
            GroupByFunctionsUpdater functionUpdater,
            GroupByMapFragment fragment,
            RecordSink mapSink
    ) {
        // The first map is used to write keys.
        final Map lookupShard = fragment.getShards().getQuick(0);
        for (long p = 0, n = rows.size(); p < n; p++) {
            long r = rows.get(p);
            record.setFilteredRowIndex(r, p);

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

            MapValue shardValue = shardKey.createValue(hashCode);
            if (shardValue.isNew()) {
                functionUpdater.updateNew(shardValue, record, baseRowId + r);
            } else {
                functionUpdater.updateExisting(shardValue, record, baseRowId + r);
            }
        }
    }

    private static void aggregateNonShardedBatched(
            PageFrameMemoryRecord record,
            long rowLo,
            long rowHi,
            long baseRowId,
            AsyncGroupByAtom atom,
            int slotId,
            GroupByMapFragment fragment,
            RecordSink mapSink
    ) {
        final Map map = fragment.reopenMap();
        final ObjList<GroupByFunction> functions = atom.getGroupByFunctions(slotId);
        final DirectLongList batchList = atom.getBatchList(slotId);
        final FlyweightPackedMapValue mapValue = atom.getBatchMapValue(slotId);
        final int batchSize = atom.getBatchSize();

        // Size the batch buffer once — probeBatch writes via the raw base address, never advancing pos.
        // ensureCapacity reopens the list if it's closed.
        batchList.ensureCapacity(batchSize);
        final long batchAddr = batchList.getAddress();

        for (long batchStart = rowLo; batchStart < rowHi; batchStart += batchSize) {
            final long batchEnd = Math.min(batchStart + batchSize, rowHi);
            GroupByUtils.aggregateKeyedBatch(record, map, mapSink, functions, mapValue, batchAddr, 0, batchStart, batchEnd, baseRowId);
        }
    }

    private static void aggregateSharded(
            PageFrameMemoryRecord record,
            long rowLo,
            long rowHi,
            long baseRowId,
            GroupByFunctionsUpdater functionUpdater,
            GroupByMapFragment fragment,
            RecordSink mapSink
    ) {
        // The first map is used to write keys.
        final Map lookupShard = fragment.getShards().getQuick(0);
        for (long r = rowLo; r < rowHi; r++) {
            record.setRowIndex(r);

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

            MapValue shardValue = shardKey.createValue(hashCode);
            if (shardValue.isNew()) {
                functionUpdater.updateNew(shardValue, record, baseRowId + r);
            } else {
                functionUpdater.updateExisting(shardValue, record, baseRowId + r);
            }
        }
    }

    private static void filterAndAggregate(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        @SuppressWarnings("unchecked") final AsyncGroupByAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByAtom>) frameSequence).getAtom();
        final int slotId = atom.maybeAcquire(workerId, stealingFrameSequence == frameSequence, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
            final boolean isParquetFrame = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
            atom.resetLocalStats(slotId);
            final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
            final GroupByMapFragment fragment = atom.getFragment(slotId);
            final RecordSink mapSink = atom.getMapSink(slotId);
            if (atom.isSharded()) {
                fragment.shard();
            }
            final long baseRowId = Rows.toRowID(frameIndex, 0);
            if (filterCtx.shouldUseLateMaterialization(slotId, isParquetFrame, false)) {
                record = filterCtx.filter(record, addressCache, slotId, frameIndex);
                final DirectLongList rows = filterCtx.getFilteredRows(slotId);
                aggregateFiltered(record, rows, baseRowId, atom, slotId, functionUpdater, fragment, mapSink);
            } else {
                final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);
                final PageFrameMemory frameMemory = frameMemoryPool.navigateToWindow(frameIndex, null);
                record.init(frameMemory);
                long filteredRowCount = 0;
                long rowLo = 0;
                do {
                    // A frame whose row count is inexact reports its decoded count once decoded.
                    final long rowHi = frameMemory.getWindowRowHi();
                    final DirectLongList rows = filterCtx.filterWindow(slotId, frameMemory, record, addressCache, rowLo, rowHi);
                    filteredRowCount += rows.size();
                    aggregateFiltered(record, rows, baseRowId, atom, slotId, functionUpdater, fragment, mapSink);
                    rowLo = rowHi;
                } while (frameMemoryPool.nextWindow());
                if (isParquetFrame) {
                    filterCtx.getSelectivityStats(slotId).update(filteredRowCount, rowLo);
                }
            }
            atom.maybeEnableSharding(fragment);
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            try {
                filterCtx.getMemoryPool(slotId).releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final AsyncGroupByRecordCursor cursor = this.cursor;
        this.cursor = null;
        final UnorderedPageFrameSequence<AsyncGroupByAtom> frameSequence = this.frameSequence;
        this.frameSequence = null;
        final ObjList<Function> recordFunctions = this.recordFunctions;
        this.recordFunctions = null;
        final ObjList<AsyncGroupBySharedCursor> sharedCursors = this.sharedCursors;
        this.sharedCursors = null;
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        this.sharedRecordFunctions = null;

        Throwable cleanupFailure = Misc.freeObjListBestEffort(null, sharedCursors);
        if (cursor != null) {
            cleanupFailure = cursor.forceCloseBestEffort(cleanupFailure);
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, base);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameSequence);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, recordFunctions); // groupByFunctions are included in recordFunctions
        cleanupFailure = GroupByRecordCursorFactory.freeSharedRecordFunctionsBestEffort(
                cleanupFailure,
                sharedRecordFunctions
        );
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    private RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
        final int order = base.getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
        frameSequence.of(base, executionContext, order);
        try {
            cursor.of(frameSequence, executionContext);
            return cursor;
        } catch (Throwable th) {
            // On a mid-reopen breach, closeUnderlyingBestEffort drains the partially reopened atom
            // and resets isOpen so the cached factory stays reusable without masking the failure.
            cursor.closeUnderlyingBestEffort(th);
            throw th;
        }
    }
}
