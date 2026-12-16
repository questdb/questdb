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
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameAddressCache;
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
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.orderby.EncodedTopKBuffer;
import io.questdb.griffin.engine.orderby.LimitedSizeLongTreeChain;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.orderby.SortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedRecordCursorFactory;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

/**
 * ORDER BY + LIMIT (top K) parallel execution.
 */
public class AsyncTopKRecordCursorFactory extends AbstractRecordCursorFactory {
    private static final UnorderedPageFrameReducer FILTER_AND_FIND_TOP_K = AsyncTopKRecordCursorFactory::filterAndFindTopK;
    private static final UnorderedPageFrameReducer FIND_TOP_K = AsyncTopKRecordCursorFactory::findTopK;
    private final long lo;
    private final ListColumnFilter orderByFilter;
    private final int workerCount;
    private RecordCursorFactory base;
    private AsyncTopKRecordCursor cursor;
    private UnorderedPageFrameSequence<AsyncTopKAtom> frameSequence;

    public AsyncTopKRecordCursorFactory(
            @NotNull CairoEngine engine,
            @NotNull CairoConfiguration configuration,
            @NotNull MessageBus messageBus,
            @NotNull RecordMetadata metadata,
            @NotNull RecordCursorFactory base,
            @Nullable Function filter,
            @Nullable IntHashSet filterUsedColumnIndexes,
            @Nullable ObjList<Function> perWorkerFilters,
            @Nullable CompiledFilter compiledFilter,
            @Nullable MemoryCARW bindVarMemory,
            @Nullable ObjList<Function> bindVarFunctions,
            @NotNull @Transient RecordComparatorCompiler recordComparatorCompiler,
            @NotNull ListColumnFilter orderByFilter,
            @NotNull @Transient RecordMetadata orderByMetadata,
            long lo,
            int workerCount
    ) throws SqlException {
        super(metadata);
        assert !(base instanceof AsyncTopKRecordCursorFactory);
        try {
            this.base = base;
            final AsyncTopKAtom atom = new AsyncTopKAtom(
                    configuration,
                    filter,
                    filterUsedColumnIndexes,
                    perWorkerFilters,
                    compiledFilter,
                    bindVarMemory,
                    bindVarFunctions,
                    recordComparatorCompiler,
                    orderByFilter,
                    orderByMetadata,
                    lo,
                    workerCount
            );
            this.frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    atom,
                    filter != null ? FILTER_AND_FIND_TOP_K : FIND_TOP_K,
                    workerCount
            );
            this.cursor = new AsyncTopKRecordCursor();
            this.orderByFilter = orderByFilter;
            this.lo = lo;
            this.workerCount = workerCount;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @Override
    @TestOnly
    public AsyncTopKAtom getAtom() {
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
        final int order = base.getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
        frameSequence.of(base, executionContext, order);
        try {
            cursor.of(frameSequence);
            return cursor;
        } catch (Throwable th) {
            // On a mid-reopen breach, close() drains the partially reopened atom and resets isOpen
            // so the cached factory stays reusable.
            cursor.close();
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return SortedRecordCursorFactory.getScanDirection(orderByFilter);
    }

    @Override
    public TableToken getTableToken() {
        return base.getTableToken();
    }

    // The metadata and the sort keys refer to the columns of the page frame base it reads, as the base's own do.
    @Override
    public boolean hasTableScanTimestamp() {
        return SortedRecordCursorFactory.hasTableScanTimestamp(getMetadata(), orderByFilter, base);
    }

    @Override
    public boolean implementsLimit() {
        return true;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        final AsyncFilterContext filterCtx = frameSequence.getAtom().getFilterContext();
        return RecordCursorFactory.isFunctionStableWithinExecution(filterCtx.getFilter(-1))
                && RecordCursorFactory.areFunctionsStableWithinExecution(filterCtx.getBindVarFunctions())
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (usesCompiledFilter()) {
            sink.type("Async JIT Top K");
        } else {
            sink.type("Async Top K");
        }
        sink.meta("lo").val(lo);
        sink.meta("workers").val(workerCount);
        sink.optAttr("filter", frameSequence.getAtom(), true);
        SortedLightRecordCursorFactory.addSortKeys(sink, orderByFilter);
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return frameSequence.getAtom().getFilterContext().getCompiledFilter() != null;
    }

    private static void filterAndFindTopK(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        @SuppressWarnings("unchecked") final AsyncTopKAtom atom = ((UnorderedPageFrameSequence<AsyncTopKAtom>) frameSequence).getAtom();
        long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);
        final PageFrameMemoryRecord recordB = atom.getRecordB(slotId);
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        final boolean isParquetFrame = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
        final boolean useLateMaterialization = filterCtx.shouldUseLateMaterialization(slotId, isParquetFrame);
        final DirectLongList rows = filterCtx.getFilteredRows(slotId);
        rows.clear();
        final CompiledFilter compiledFilter = filterCtx.getCompiledFilter();
        final Function filter = filterCtx.getFilter(slotId);
        // navigateTo() can throw, so it must sit inside the try that releases the slot: the locks
        // have no reset and the atom outlives the query, so a leaked slot starves the pool.
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            final PageFrameMemory frameMemory;
            if (useLateMaterialization) {
                frameMemory = frameMemoryPool.navigateTo(frameIndex, filterCtx.getFilterUsedColumnIndexes());
                // A frame whose row count is inexact reports its decoded count once decoded.
                frameRowCount = frameMemory.getRowCount();
            } else {
                frameMemory = frameMemoryPool.navigateTo(frameIndex);
                // A frame whose row count is inexact reports its decoded count once decoded.
                frameRowCount = frameMemory.getRowCount();
            }
            record.init(frameMemory);

            if (compiledFilter == null || frameMemory.hasColumnTops() || frameMemory.hasColumnTypeCasts()) {
                // Use Java-based filter when there is no compiled filter or in case of a page frame with column tops.
                AsyncFilterUtils.applyFilter(filter, rows, record, frameRowCount);
            } else {
                AsyncFilterUtils.applyCompiledFilter(
                        compiledFilter,
                        filterCtx.getBindVarMemory(),
                        filterCtx.getBindVarFunctions(),
                        frameMemory,
                        addressCache,
                        filterCtx.getDataAddresses(slotId),
                        filterCtx.getAuxAddresses(slotId),
                        rows,
                        frameRowCount
                );
            }
            if (isParquetFrame) {
                filterCtx.getSelectivityStats(slotId).update(rows.size(), frameRowCount);
            }

            if (atom.isEncoded()) {
                final IntHashSet skipColumnIndexes = atom.getEncodedSkipColumnIndexes();
                if (useLateMaterialization
                        && frameMemory.populateRemainingColumns(skipColumnIndexes != null ? skipColumnIndexes : filterCtx.getFilterUsedColumnIndexes(), rows, true)) {
                    record.init(frameMemory);
                }
                final SortKeyEncoder encoder = atom.getEncoder(slotId);
                final EncodedTopKBuffer topK = atom.getTopK(slotId);
                encoder.encodeFrame(frameMemory, frameIndex, rows, frameRowCount, topK, record);
            } else {
                if (useLateMaterialization && frameMemory.populateRemainingColumns(filterCtx.getFilterUsedColumnIndexes(), rows, true)) {
                    record.init(frameMemory);
                }

                final LimitedSizeLongTreeChain chain = atom.getTreeChain(slotId);
                final RecordComparator comparator = atom.getComparator(slotId);
                for (long p = 0, n = rows.size(); p < n; p++) {
                    long r = rows.get(p);
                    record.setRowIndex(r);

                    // Tree chain is liable to re-position record to
                    // other rows to do record comparison. We must use our
                    // own record instance in case base cursor keeps
                    // state in the record it returns.
                    chain.put(record, frameMemoryPool, recordB, comparator);
                }
            }
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            // Release the slot even if buffer cleanup throws; a stranded slot never returns (PerWorkerLocks has no reset).
            try {
                recordB.clear();
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    private static void findTopK(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;
        @SuppressWarnings("unchecked") final AsyncTopKAtom atom = ((UnorderedPageFrameSequence<AsyncTopKAtom>) frameSequence).getAtom();

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);
        final PageFrameMemoryRecord recordB = atom.getRecordB(slotId);
        try {
            if (!frameSequence.isActive()) {
                return;
            }
            if (atom.isEncoded()) {
                // Only the sort-key columns are read, so only they are decoded.
                final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex, atom.getSortKeyColumnIndexes());
                // A frame whose row count is inexact reports its decoded count once decoded.
                frameRowCount = frameMemory.getRowCount();
                record.init(frameMemory);
                final SortKeyEncoder encoder = atom.getEncoder(slotId);
                final EncodedTopKBuffer topK = atom.getTopK(slotId);
                encoder.encodeFrame(frameMemory, frameIndex, null, frameRowCount, topK, record);
            } else {
                final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex);
                // A frame whose row count is inexact reports its decoded count once decoded.
                frameRowCount = frameMemory.getRowCount();
                record.init(frameMemory);
                final LimitedSizeLongTreeChain chain = atom.getTreeChain(slotId);
                final RecordComparator comparator = atom.getComparator(slotId);
                for (long r = 0; r < frameRowCount; r++) {
                    record.setRowIndex(r);

                    // Tree chain is liable to re-position record to
                    // other rows to do record comparison. We must use our
                    // own record instance in case base cursor keeps
                    // state in the record it returns.
                    chain.put(record, frameMemoryPool, recordB, comparator);
                }
            }
        } catch (Throwable th) {
            frameSequence.onReducerError(th);
            throw th;
        } finally {
            // Release the slot even if buffer cleanup throws; a stranded slot never returns (PerWorkerLocks has no reset).
            try {
                recordB.clear();
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final AsyncTopKRecordCursor cursor = this.cursor;
        this.cursor = null;
        final UnorderedPageFrameSequence<AsyncTopKAtom> frameSequence = this.frameSequence;
        this.frameSequence = null;
        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, frameSequence);
        CairoException.rethrowCleanupFailure(failure);
    }
}
