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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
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
import io.questdb.griffin.GenerationFault;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.SharedCursorHandover;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.functions.groupby.MaxTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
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

public class AsyncGroupByNotKeyedRecordCursorFactory extends AbstractRecordCursorFactory {
    private static final UnorderedPageFrameReducer AGGREGATE = AsyncGroupByNotKeyedRecordCursorFactory::aggregate;
    private static final UnorderedPageFrameReducer AGGREGATE_VECT = AsyncGroupByNotKeyedRecordCursorFactory::aggregateVect;
    private static final UnorderedPageFrameReducer FILTER_AND_AGGREGATE = AsyncGroupByNotKeyedRecordCursorFactory::filterAndAggregate;

    private RecordCursorFactory base;
    private AsyncGroupByNotKeyedRecordCursor cursor;
    private UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom> frameSequence;
    private ObjList<GroupByFunction> groupByFunctions;
    private @Nullable ObjList<ObjList<Function>> sharedRecordFunctions;
    private final boolean vectorized;
    private final int workerCount;
    private ObjList<AsyncGroupByNotKeyedSharedCursor> sharedCursors;

    public AsyncGroupByNotKeyedRecordCursorFactory(
            @NotNull CairoEngine engine,
            @Transient @NotNull BytecodeAssembler asm,
            @NotNull CairoConfiguration configuration,
            @NotNull MessageBus messageBus,
            @NotNull RecordCursorFactory base,
            @NotNull RecordMetadata groupByMetadata,
            @NotNull ObjList<GroupByFunction> groupByFunctions,
            @Nullable ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions,
            int valueCount,
            @NotNull AsyncFilterResources filterResources,
            int workerCount,
            @Nullable ObjList<ObjList<Function>> sharedRecordFunctions
    ) {
        super(groupByMetadata);
        // The atom owns the per-worker functions from its constructor on, also when the constructor fails.
        boolean isPerWorkerOwned = false;
        try {
            this.base = base;
            this.groupByFunctions = groupByFunctions;
            this.sharedRecordFunctions = sharedRecordFunctions;

            // Compute batch eligibility for each group by function.
            final RecordMetadata baseMetadata = base.getMetadata();
            assert GenerationFault.GROUP_BY_BATCH.isClear();
            final int[] batchColumnIndexes = new int[groupByFunctions.size()];
            boolean hasBatchFunctions = false;
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                batchColumnIndexes[i] = computeBatchColumnIndex(groupByFunctions.getQuick(i), baseMetadata);
                if (batchColumnIndexes[i] != AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE) {
                    hasBatchFunctions = true;
                }
            }

            // Mark min/max over the designated timestamp column as designated so they
            // skip the per-frame column scan. Per-frame data is sorted ASC by the
            // designated timestamp, so the first row is the frame minimum and the last
            // row is the frame maximum.
            final int designatedTsIndex = baseMetadata.getTimestampIndex();
            if (designatedTsIndex >= 0) {
                for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                    if (batchColumnIndexes[i] != designatedTsIndex) {
                        continue;
                    }
                    if (!markDesignatedTimestamp(groupByFunctions.getQuick(i))) {
                        continue;
                    }
                    if (perWorkerGroupByFunctions != null) {
                        for (int w = 0, wn = perWorkerGroupByFunctions.size(); w < wn; w++) {
                            markDesignatedTimestamp(perWorkerGroupByFunctions.getQuick(w).getQuick(i));
                        }
                    }
                }
            }

            final boolean hasFilter = filterResources.getFilter() != null;
            isPerWorkerOwned = true;
            AsyncGroupByNotKeyedAtom atom = new AsyncGroupByNotKeyedAtom(
                    asm,
                    configuration,
                    groupByFunctions,
                    perWorkerGroupByFunctions,
                    batchColumnIndexes,
                    valueCount,
                    filterResources,
                    workerCount
            );

            final UnorderedPageFrameReducer reducer;
            if (hasFilter) {
                reducer = FILTER_AND_AGGREGATE;
            } else if (hasBatchFunctions) {
                reducer = AGGREGATE_VECT;
            } else {
                reducer = AGGREGATE;
            }
            this.vectorized = (reducer == AGGREGATE_VECT);

            this.frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    atom,
                    reducer,
                    workerCount
            );
            this.frameSequence.setLaneCount(workerCount + 1);
            this.cursor = new AsyncGroupByNotKeyedRecordCursor(groupByFunctions);
            this.workerCount = workerCount;
        } catch (Throwable e) {
            if (!isPerWorkerOwned) {
                PerWorkerFunctionList.closePerWorker(e, perWorkerGroupByFunctions);
            }
            Misc.free(this, e);
            Misc.free(filterResources, e);
            throw e;
        }
    }

    @Override
    @TestOnly
    public AsyncGroupByNotKeyedAtom getAtom() {
        return frameSequence.getAtom();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    // Stable iff every aggregate (which may evaluate arbitrary argument expressions, for example
    // max(rnd_timestamp(...))), the fused filter (held by the atom, not the base) and the base
    // are stable. Per-worker filters are clones of the owner filter, so checking it suffices.
    @Override
    public boolean isNonDeterministic() {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (groupByFunctions.getQuick(i).isNonDeterministic()) {
                return true;
            }
        }
        final Function filter = frameSequence.getAtom().getFilterContext().getFilter(-1);
        if (filter != null && filter.isNonDeterministic()) {
            return true;
        }
        return base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        final AsyncFilterContext filterCtx = frameSequence.getAtom().getFilterContext();
        return RecordCursorFactory.areFunctionsStableWithinExecution(groupByFunctions)
                && RecordCursorFactory.isFunctionStableWithinExecution(filterCtx.getFilter(-1))
                && RecordCursorFactory.areFunctionsStableWithinExecution(filterCtx.getBindVarFunctions())
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (!groupByFunctions.getQuick(i).isStableWithinExecution()) {
                return false;
            }
        }
        final Function filter = frameSequence.getAtom().getFilterContext().getFilter(-1);
        if (filter != null && !filter.isStableWithinExecution()) {
            return false;
        }
        return base.isLegacyStableWithinExecution();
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
        final ObjList<Function> sharedFunctions = sharedRecordFunctions.getQuick(idx);
        AsyncGroupByNotKeyedSharedCursor shared = sharedCursors.getQuiet(idx);
        if (shared == null) {
            shared = new AsyncGroupByNotKeyedSharedCursor(cursor, sharedFunctions, frameSequence.getAtom().getOwnerMapValue());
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
        // The owner functions run their initialization once per query, stateful ones such as scalar sub-queries
        // inside aggregate arguments included, and donate their state to every shared consumer.
        try {
            GroupByUtils.initSharedFunctions(groupByFunctions, sharedFunctions, frameSequence.getSymbolTableSource(), executionContext);
            shared.of();
            return shared;
        } catch (Throwable th) {
            if (handover.releaseShared()) {
                cursor.closeUnderlyingBestEffort(th);
            }
            throw th;
        }
    }

    // The cursor computes its one row once and emits it again on a rewind.
    @Override
    public boolean isRewindRecomputing() {
        return false;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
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
        sink.attr("vectorized").val(vectorized);
        sink.optAttr("values", groupByFunctions, true);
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
        long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;
        @SuppressWarnings("unchecked") final AsyncGroupByNotKeyedAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom>) frameSequence).getAtom();

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        final int laneCount = frameSequence.getLaneCount();
        assert laneCount > 0;
        final int laneSlot = (frameIndex % laneCount) - 1;
        final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
        final SimpleMapValue value = atom.getMapValue(laneSlot);
        if (slotId != laneSlot) {
            atom.bindLaneAllocator(slotId, laneSlot);
        }
        // navigateTo() decodes the frame and can throw, so it must sit inside the try that
        // releases the slot, see PerWorkerLocks.acquireSlot().
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex);
            // A frame whose row count is inexact reports its decoded count once decoded.
            frameRowCount = frameMemory.getRowCount();
            if (frameRowCount == 0) {
                return;
            }
            record.init(frameMemory);

            record.setRowIndex(0);
            long rowId = record.getRowId();
            for (long r = 0; r < frameRowCount; r++) {
                record.setRowIndex(r);
                if (value.isNew()) {
                    functionUpdater.updateNew(value, record, rowId++);
                    value.setNew(false);
                } else {
                    functionUpdater.updateExisting(value, record, rowId++);
                }
            }
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            if (slotId != laneSlot) {
                atom.bindLaneAllocator(slotId, slotId);
            }
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    private static void aggregateFiltered(
            @NotNull PageFrameMemoryRecord record,
            DirectLongList rows,
            long baseRowId,
            SimpleMapValue value,
            GroupByFunctionsUpdater functionUpdater
    ) {
        for (long p = 0, n = rows.size(); p < n; p++) {
            long r = rows.get(p);
            record.setFilteredRowIndex(r, p);
            if (value.isNew()) {
                functionUpdater.updateNew(value, record, baseRowId + r);
                value.setNew(false);
            } else {
                functionUpdater.updateExisting(value, record, baseRowId + r);
            }
        }
    }

    private static void aggregateVect(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;
        @SuppressWarnings("unchecked") final AsyncGroupByNotKeyedAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom>) frameSequence).getAtom();

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        final int laneCount = frameSequence.getLaneCount();
        assert laneCount > 0;
        final int laneSlot = (frameIndex % laneCount) - 1;
        final SimpleMapValue value = atom.getMapValue(laneSlot);
        final int[] batchColumnIndexes = atom.getBatchColumnIndexes();
        final ObjList<GroupByFunction> functions = atom.getGroupByFunctions(slotId);
        final int functionCount = functions.size();
        if (slotId != laneSlot) {
            atom.bindLaneAllocator(slotId, laneSlot);
        }
        // navigateTo() can throw; it must sit inside the try that releases the slot. See
        // aggregate() for why a leaked slot is permanent.
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex);
            // A frame whose row count is inexact reports its decoded count once decoded.
            frameRowCount = frameMemory.getRowCount();
            if (frameRowCount == 0) {
                // An inexact frame can decode to no rows; leave value.isNew() untouched so
                // non-batch functions do not see !isNew() before computeFirst() has run.
                return;
            }
            if (frameMemory.hasColumnTops() || frameMemory.hasColumnTypeCasts()) {
                // Fall back to row-by-row for the entire frame.
                record.init(frameMemory);
                final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
                record.setRowIndex(0);
                long rowId = record.getRowId();
                for (long r = 0; r < frameRowCount; r++) {
                    record.setRowIndex(r);
                    if (value.isNew()) {
                        functionUpdater.updateNew(value, record, rowId++);
                        value.setNew(false);
                    } else {
                        functionUpdater.updateExisting(value, record, rowId++);
                    }
                }
            } else {
                record.init(frameMemory);
                record.setRowIndex(0);
                final long startRowId = record.getRowId();

                // Phase 1: batch-eligible functions.
                final int count = (int) frameRowCount;
                for (int i = 0; i < functionCount; i++) {
                    final int colIdx = batchColumnIndexes[i];
                    if (colIdx == AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE) {
                        continue;
                    }
                    final GroupByFunction func = functions.getQuick(i);
                    if (colIdx == AsyncGroupByNotKeyedAtom.BATCH_NO_ARG) {
                        func.computeBatch(value, 0, count, startRowId);
                    } else {
                        func.computeBatch(value, frameMemory.getPageAddress(colIdx), count, startRowId);
                    }
                }

                // Phase 2: non-batch functions (row-by-row).
                if (atom.hasNonBatchFunctions()) {
                    long rowId = startRowId;
                    for (long r = 0; r < frameRowCount; r++) {
                        record.setRowIndex(r);
                        for (int i = 0; i < functionCount; i++) {
                            if (batchColumnIndexes[i] != AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE) {
                                continue;
                            }
                            final GroupByFunction func = functions.getQuick(i);
                            if (value.isNew()) {
                                func.computeFirst(value, record, rowId);
                            } else {
                                func.computeNext(value, record, rowId);
                            }
                        }
                        if (value.isNew()) {
                            value.setNew(false);
                        }
                        rowId++;
                    }
                }

                // Ensure isNew is false for the merge phase.
                if (value.isNew()) {
                    value.setNew(false);
                }
            }
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            if (slotId != laneSlot) {
                atom.bindLaneAllocator(slotId, slotId);
            }
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    static int computeBatchColumnIndex(GroupByFunction func, RecordMetadata baseMetadata) {
        if (!func.supportsBatchComputation()) {
            return AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE;
        }
        final Function batchArg = func.getComputeBatchArg();
        if (batchArg == null) {
            // No-arg function (e.g. count(*)).
            return AsyncGroupByNotKeyedAtom.BATCH_NO_ARG;
        }
        if (!(batchArg instanceof ColumnFunction columnFunc)) {
            // Argument is an expression, not a direct column reference.
            return AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE;
        }
        final int columnIndex = columnFunc.getColumnIndex();
        final int physicalType = baseMetadata.getColumnType(columnIndex);
        final int batchArgType = func.getComputeBatchArgType();
        if (ColumnType.tagOf(batchArgType) != ColumnType.tagOf(physicalType)) {
            // Type mismatch (e.g. sum(short_col) expects INT buffer but column is SHORT).
            return AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE;
        }
        return columnIndex;
    }

    private static void filterAndAggregate(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        @SuppressWarnings("unchecked") final AsyncGroupByNotKeyedAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom>) frameSequence).getAtom();
        long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        final boolean isParquetFrame = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
        final boolean useLateMaterialization = filterCtx.shouldUseLateMaterialization(slotId, isParquetFrame, false);
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        final DirectLongList rows = filterCtx.getFilteredRows(slotId);

        final int laneCount = frameSequence.getLaneCount();
        assert laneCount > 0;
        final int laneSlot = (frameIndex % laneCount) - 1;
        final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
        final SimpleMapValue value = atom.getMapValue(laneSlot);
        if (slotId != laneSlot) {
            atom.bindLaneAllocator(slotId, laneSlot);
        }
        // navigateTo() can throw; it must sit inside the try that releases the slot. See
        // aggregate() for why a leaked slot is permanent.
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            final PageFrameMemory frameMemory;
            if (useLateMaterialization) {
                frameMemory = frameMemoryPool.navigateTo(frameIndex, filterCtx.getFilterUsedColumnIndexes());
            } else {
                frameMemory = frameMemoryPool.navigateTo(frameIndex);
            }
            // A frame whose row count is inexact reports its decoded count once decoded.
            frameRowCount = frameMemory.getRowCount();
            if (frameRowCount == 0) {
                return;
            }
            record.init(frameMemory);

            filterCtx.filterFrame(slotId, frameMemory, record, addressCache, frameRowCount);

            if (useLateMaterialization && frameMemory.populateRemainingColumns(filterCtx.getFilterUsedColumnIndexes(), rows, false)) {
                PageFrameFilteredMemoryRecord filteredMemoryRecord = filterCtx.getPageFrameFilteredMemoryRecord(slotId);
                filteredMemoryRecord.of(frameMemory, record, filterCtx.getFilterUsedColumnIndexes());
                record = filteredMemoryRecord;
            }
            long baseRowId = Rows.toRowID(frameIndex, 0);
            aggregateFiltered(record, rows, baseRowId, value, functionUpdater);
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            if (slotId != laneSlot) {
                atom.bindLaneAllocator(slotId, slotId);
            }
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    private static boolean markDesignatedTimestamp(GroupByFunction f) {
        if (f instanceof MinTimestampGroupByFunction mf) {
            mf.setDesignated(true);
            return true;
        }
        if (f instanceof MaxTimestampGroupByFunction mf) {
            mf.setDesignated(true);
            return true;
        }
        return false;
    }

    /**
     * Releases resources held by this factory.
     * <p>
     * Frees the underlying base factory, the prepared cursor, and the frame sequence,
     * and also frees and clears the list of group-by function instances to remove
     * references.
     */
    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final AsyncGroupByNotKeyedRecordCursor cursor = this.cursor;
        this.cursor = null;
        final UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom> frameSequence = this.frameSequence;
        this.frameSequence = null;
        final ObjList<GroupByFunction> groupByFunctions = this.groupByFunctions;
        this.groupByFunctions = null;
        final ObjList<AsyncGroupByNotKeyedSharedCursor> sharedCursors = this.sharedCursors;
        this.sharedCursors = null;
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        this.sharedRecordFunctions = null;

        Throwable cleanupFailure = Misc.freeObjListBestEffort(null, sharedCursors);
        if (cursor != null) {
            cleanupFailure = cursor.forceCloseBestEffort(cleanupFailure);
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, base);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameSequence);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, groupByFunctions);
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
