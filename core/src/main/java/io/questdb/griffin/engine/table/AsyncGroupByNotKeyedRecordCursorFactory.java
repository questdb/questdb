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
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.functions.groupby.MaxTimestampGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByBatchKernels;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

public class AsyncGroupByNotKeyedRecordCursorFactory extends AbstractRecordCursorFactory {
    private static final UnorderedPageFrameReducer AGGREGATE = AsyncGroupByNotKeyedRecordCursorFactory::aggregate;
    private static final UnorderedPageFrameReducer AGGREGATE_VECT = AsyncGroupByNotKeyedRecordCursorFactory::aggregateVect;
    private static final UnorderedPageFrameReducer FILTER_AND_AGGREGATE = AsyncGroupByNotKeyedRecordCursorFactory::filterAndAggregate;
    // rows an index gather task reads per batch, see gatherAndAggregate()
    private static final int GATHER_BATCH_ROWS = 65_536;
    private static final UnorderedPageFrameReducer GATHER_AND_AGGREGATE = AsyncGroupByNotKeyedRecordCursorFactory::gatherAndAggregate;

    private RecordCursorFactory base;
    private AsyncGroupByNotKeyedRecordCursor cursor;
    private UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom> frameSequence;
    private ObjList<GroupByFunction> groupByFunctions;
    private @Nullable ObjList<ObjList<Function>> sharedRecordFunctions;
    private final boolean vectorized;
    private final int workerCount;
    private ObjList<AsyncGroupByNotKeyedSharedCursor> sharedCursors;
    // the base reads its rows through a posting index, see IndexGatherRecordCursorFactory
    private final boolean indexGather;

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
            @Nullable CompiledFilter compiledFilter,
            @Nullable MemoryCARW bindVarMemory,
            @Nullable ObjList<Function> bindVarFunctions,
            @Nullable Function filter,
            @Nullable IntHashSet filterUsedColumnIndexes,
            @Nullable ObjList<Function> perWorkerFilters,
            int workerCount,
            @Nullable ObjList<ObjList<Function>> sharedRecordFunctions
    ) {
        super(groupByMetadata);
        try {
            this.base = base;
            this.groupByFunctions = groupByFunctions;
            this.sharedRecordFunctions = sharedRecordFunctions;

            // Compute batch eligibility for each group by function.
            final RecordMetadata baseMetadata = base.getMetadata();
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
            this.indexGather = base.supportsIndexGatherFrames();
            // An index gather reads a frame's rows key by key, not in timestamp order.
            final int designatedTsIndex = indexGather ? -1 : baseMetadata.getTimestampIndex();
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

            AsyncGroupByNotKeyedAtom atom = new AsyncGroupByNotKeyedAtom(
                    asm,
                    configuration,
                    groupByFunctions,
                    perWorkerGroupByFunctions,
                    batchColumnIndexes,
                    valueCount,
                    compiledFilter,
                    bindVarMemory,
                    bindVarFunctions,
                    filter,
                    filterUsedColumnIndexes,
                    perWorkerFilters,
                    workerCount
            );

            final UnorderedPageFrameReducer reducer;
            if (filter != null) {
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
            this.cursor = new AsyncGroupByNotKeyedRecordCursor(groupByFunctions, indexGather ? GATHER_AND_AGGREGATE : null, base);
            this.workerCount = workerCount;
        } catch (Throwable e) {
            Misc.free(this, e);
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

    /**
     * How many times an index gather of this factory fell back to its serial pass.
     */
    @TestOnly
    public long getSerialRetries() {
        return cursor.getSerialRetries();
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
    public boolean isStableWithinExecution() {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (!groupByFunctions.getQuick(i).isStableWithinExecution()) {
                return false;
            }
        }
        final Function filter = frameSequence.getAtom().getFilterContext().getFilter(-1);
        if (filter != null && !filter.isStableWithinExecution()) {
            return false;
        }
        return base.isStableWithinExecution();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final int order = base.getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
        frameSequence.of(base, executionContext, order);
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

    // Emits exactly one row - AsyncGroupByNotKeyedRecordCursor.hasNext() yields the single
    // aggregated record once and then reports exhaustion, and size() is 1 - so no pair of emitted
    // rows exists that could be out of ascending order and the FORWARD claim holds vacuously.
    // Declared here rather than delegated to the base: the base's direction says nothing about a
    // cursor that replaces the base's rows with one aggregate, and it would answer BACKWARD for a
    // descending base while this cursor's single row is still trivially ascending.
    @Override
    public int getScanDirection() {
        return SCAN_DIRECTION_FORWARD;
    }

    @Override
    public RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        final ObjList<ObjList<Function>> sharedRecordFunctions = this.sharedRecordFunctions;
        if (sharedRecordFunctions == null) {
            throw new UnsupportedOperationException();
        }
        if (sharedCursors == null) {
            sharedCursors = new ObjList<>();
        }
        int idx = sharedId - 1;
        AsyncGroupByNotKeyedSharedCursor shared = sharedCursors.getQuiet(idx);
        if (shared == null) {
            assert idx < sharedRecordFunctions.size();
            shared = new AsyncGroupByNotKeyedSharedCursor(cursor, sharedRecordFunctions.getQuick(idx), frameSequence.getAtom().getOwnerMapValue());
            sharedCursors.extendAndSet(idx, shared);
        }
        // Donate the owner state to the consumer's aligned clones before they initialize, so
        // stateful functions inside aggregate arguments - such as cursor comparisons caching a
        // scalar sub-query result - never re-run their expensive and potentially
        // nondeterministic initialization in a shared consumer. The donation is open-order
        // independent: it marks the clones state-inherited so their init skips
        // self-execution, and the donated value itself is never read - shared consumers only
        // materialize the owner's map value through VirtualRecord - while the owner initializes
        // exactly once in the atom when the primary cursor opens.
        final ObjList<Function> sharedFunctions = sharedRecordFunctions.getQuick(idx);
        assert groupByFunctions.size() == sharedFunctions.size();
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            groupByFunctions.getQuick(i).offerStateTo(sharedFunctions.getQuick(i));
        }
        shared.of(executionContext, frameSequence);
        return shared;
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
        if (indexGather) {
            sink.type("Async Index Group By");
        } else if (usesCompiledFilter()) {
            sink.type("Async JIT Group By");
        } else {
            sink.type("Async Group By");
        }
        sink.meta("workers").val(workerCount);
        sink.attr("vectorized").val(vectorized && !indexGather);
        sink.optAttr("values", groupByFunctions, true);
        if (frameSequence.getAtom().getBatchKernels(-1) != null) {
            sink.attr("batchKernels").val(true);
        }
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
        final long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;
        @SuppressWarnings("unchecked") final AsyncGroupByNotKeyedAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom>) frameSequence).getAtom();

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
        final SimpleMapValue value = atom.getMapValue(slotId);
        // navigateTo() decodes the frame and can throw, so it must sit inside the try that
        // releases the slot, see PerWorkerLocks.acquireSlot().
        try {
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex);
            record.init(frameMemory);

            record.setRowIndex(0);
            long rowId = record.getRowId();
            final GroupByBatchKernels kernels = atom.getBatchKernels(slotId);
            if (kernels != null) {
                aggregateWithKernels(record, 0, frameRowCount, rowId, value, atom, slotId, kernels);
            } else {
                for (long r = 0; r < frameRowCount; r++) {
                    record.setRowIndex(r);
                    if (value.isNew()) {
                        functionUpdater.updateNew(value, record, rowId++);
                        value.setNew(false);
                    } else {
                        functionUpdater.updateExisting(value, record, rowId++);
                    }
                }
            }
        } finally {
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
        final long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;
        @SuppressWarnings("unchecked") final AsyncGroupByNotKeyedAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom>) frameSequence).getAtom();

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        final SimpleMapValue value = atom.getMapValue(slotId);
        final int[] batchColumnIndexes = atom.getBatchColumnIndexes();
        final ObjList<GroupByFunction> functions = atom.getGroupByFunctions(slotId);
        final int functionCount = functions.size();
        // navigateTo() can throw; it must sit inside the try that releases the slot. See
        // aggregate() for why a leaked slot is permanent.
        try {
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex);
            if (frameMemory.hasColumnTops() || frameMemory.hasColumnTypeCasts()) {
                // Fall back to row-by-row for the entire frame.
                final GroupByBatchKernels frameKernels = atom.getBatchKernels(slotId);
                if (frameKernels != null) {
                    frameKernels.countRowPathFrame();
                }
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

                // Phase 1b: functions with a column-wise batch kernel. The group's first row goes
                // through computeFirst(); value.isNew() stays as it is for phase 2.
                final GroupByBatchKernels kernels = atom.getBatchKernels(slotId);
                boolean hasRowFunctions = atom.hasNonBatchFunctions();
                if (kernels != null) {
                    hasRowFunctions = false;
                    long lo = 0;
                    if (value.isNew()) {
                        record.setRowIndex(0);
                        for (int i = 0; i < functionCount; i++) {
                            if (batchColumnIndexes[i] == AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE && kernels.isKernel(i)) {
                                functions.getQuick(i).computeFirst(value, record, startRowId);
                            }
                        }
                        lo = 1;
                    }
                    for (int i = 0; i < functionCount; i++) {
                        if (batchColumnIndexes[i] == AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE && !kernels.isKernel(i)) {
                            hasRowFunctions = true;
                            break;
                        }
                    }
                    final int capacity = kernels.getCapacity();
                    for (; lo < frameRowCount; lo += capacity) {
                        final int n = (int) Math.min(capacity, frameRowCount - lo);
                        kernels.of(record, GroupByBatchKernels.MODE_RANGE, 0, lo, n);
                        for (int i = 0; i < functionCount; i++) {
                            if (batchColumnIndexes[i] == AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE && kernels.isKernel(i)) {
                                updateKernel(functions.getQuick(i), kernels.prepare(i), record, value, 0, lo, n, startRowId);
                            }
                        }
                    }
                }

                // Phase 2: non-batch functions (row-by-row).
                if (hasRowFunctions) {
                    long rowId = startRowId;
                    for (long r = 0; r < frameRowCount; r++) {
                        record.setRowIndex(r);
                        for (int i = 0; i < functionCount; i++) {
                            if (batchColumnIndexes[i] != AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE || (kernels != null && kernels.isKernel(i))) {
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
        } finally {
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    /**
     * Aggregates frame rows with the column-wise batch kernels: rows {@code [0, rowCount)} of the
     * frame when {@code rowsAddr} is 0, otherwise the frame row indexes stored as longs at
     * {@code rowsAddr}. The group's first row takes the row path, so the kernels only ever
     * continue a group, as computeNext() does. The aggregates without a kernel are updated per
     * row. Each aggregate's state is its own, so updating them one after another per batch gives
     * the same values as updating all of them row by row.
     */
    private static void aggregateWithKernels(
            PageFrameMemoryRecord record,
            long rowsAddr,
            long rowCount,
            long baseRowId,
            SimpleMapValue value,
            AsyncGroupByNotKeyedAtom atom,
            int slotId,
            GroupByBatchKernels kernels
    ) {
        if (rowCount == 0) {
            return;
        }
        long p = 0;
        if (value.isNew()) {
            final long r = rowsAddr == 0 ? 0 : Unsafe.getLong(rowsAddr);
            record.setRowIndex(r);
            atom.getFunctionUpdater(slotId).updateNew(value, record, baseRowId + r);
            value.setNew(false);
            p = 1;
        }
        final ObjList<GroupByFunction> functions = atom.getGroupByFunctions(slotId);
        final GroupByFunctionsUpdater rowFunctionUpdater = atom.getRowFunctionUpdater(slotId);
        final int functionCount = functions.size();
        final int capacity = kernels.getCapacity();
        final int mode = rowsAddr == 0 ? GroupByBatchKernels.MODE_RANGE : GroupByBatchKernels.MODE_ROWS;
        for (; p < rowCount; p += capacity) {
            final int n = (int) Math.min(capacity, rowCount - p);
            final long batchRowsAddr = rowsAddr == 0 ? 0 : rowsAddr + (p << 3);
            kernels.of(record, mode, batchRowsAddr, p, n);
            for (int i = 0; i < functionCount; i++) {
                if (kernels.isKernel(i)) {
                    updateKernel(functions.getQuick(i), kernels.prepare(i), record, value, batchRowsAddr, p, n, baseRowId);
                }
            }
            if (rowFunctionUpdater != null) {
                for (long q = 0; q < n; q++) {
                    final long r = batchRowsAddr == 0 ? p + q : Unsafe.getLong(batchRowsAddr + (q << 3));
                    record.setRowIndex(r);
                    rowFunctionUpdater.updateExisting(value, record, baseRowId + r);
                }
            }
        }
    }

    private static int computeBatchColumnIndex(GroupByFunction func, RecordMetadata baseMetadata) {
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
        final long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        final boolean isParquetFrame = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
        final boolean useLateMaterialization = filterCtx.shouldUseLateMaterialization(slotId, isParquetFrame);
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        final DirectLongList rows = filterCtx.getFilteredRows(slotId);
        rows.clear();

        final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
        final SimpleMapValue value = atom.getMapValue(slotId);
        final CompiledFilter compiledFilter = filterCtx.getExecutionCompiledFilter();
        final Function filter = filterCtx.getFilter(slotId);
        // navigateTo() can throw; it must sit inside the try that releases the slot. See
        // aggregate() for why a leaked slot is permanent.
        try {
            final PageFrameMemory frameMemory;
            if (useLateMaterialization) {
                frameMemory = frameMemoryPool.navigateTo(frameIndex, filterCtx.getFilterUsedColumnIndexes());
            } else {
                frameMemory = frameMemoryPool.navigateTo(frameIndex);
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

            boolean lateMaterialized = false;
            if (useLateMaterialization && frameMemory.populateRemainingColumns(filterCtx.getFilterUsedColumnIndexes(), rows, false)) {
                PageFrameFilteredMemoryRecord filteredMemoryRecord = filterCtx.getPageFrameFilteredMemoryRecord(slotId);
                filteredMemoryRecord.of(frameMemory, record, filterCtx.getFilterUsedColumnIndexes());
                record = filteredMemoryRecord;
                lateMaterialized = true;
            }
            long baseRowId = Rows.toRowID(frameIndex, 0);
            final GroupByBatchKernels kernels = atom.getBatchKernels(slotId);
            // A late-materialized record reads the remaining columns compacted, by the filtered
            // row's position, which the column-wise loads do not model: it keeps the row path.
            if (kernels != null && !lateMaterialized) {
                aggregateWithKernels(record, rows.getAddress(), rows.size(), baseRowId, value, atom, slotId, kernels);
            } else {
                if (kernels != null) {
                    kernels.countRowPathFrame();
                }
                aggregateFiltered(record, rows, baseRowId, value, functionUpdater);
            }
        } finally {
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    /**
     * Aggregates one task of an index gather, see
     * {@code AsyncGroupByRecordCursorFactory.gatherAndAggregate()}: the task's rows, a frame at a
     * time, filtered by the rest of the filter, then aggregated as filtered rows.
     */
    private static void gatherAndAggregate(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int taskIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        @SuppressWarnings("unchecked") final AsyncGroupByNotKeyedAtom atom = ((UnorderedPageFrameSequence<AsyncGroupByNotKeyedAtom>) frameSequence).getAtom();
        final IndexGatherPageFrameCursor gatherCursor = (IndexGatherPageFrameCursor) frameSequence.getPageFrameCursor();

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);
        final DirectLongList rows = filterCtx.getFilteredRows(slotId);
        final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
        final SimpleMapValue value = atom.getMapValue(slotId);
        final Function filter = filterCtx.getFilter(slotId);
        final IndexGatherPageFrameCursor.TaskReader taskReader = gatherCursor.getTaskReader(slotId);
        // navigateTo() can throw; it must sit inside the try that releases the slot. See
        // aggregate() for why a leaked slot is permanent.
        try {
            taskReader.of(taskIndex);
            int frameIndex = -1;
            if (gatherCursor.getTaskKind(taskIndex) == IndexGatherPageFrameCursor.TASK_SCAN) {
                // a scan task reads the key column of its frame to pick the rows
                frameIndex = taskReader.peekFrameIndex();
                record.init(frameMemoryPool.navigateTo(frameIndex));
            }
            final GroupByBatchKernels kernels = atom.getBatchKernels(slotId);
            while (taskReader.next(rows, GATHER_BATCH_ROWS, record)) {
                final int rowsFrameIndex = taskReader.getFrameIndex();
                if (rowsFrameIndex != frameIndex) {
                    frameIndex = rowsFrameIndex;
                    record.init(frameMemoryPool.navigateTo(frameIndex));
                }
                if (filter != null) {
                    IndexGatherPageFrameCursor.filterRows(filter, rows, record);
                }
                if (rows.size() > 0) {
                    final long baseRowId = Rows.toRowID(frameIndex, 0);
                    if (kernels != null) {
                        aggregateWithKernels(record, rows.getAddress(), rows.size(), baseRowId, value, atom, slotId, kernels);
                    } else {
                        aggregateFiltered(record, rows, baseRowId, value, functionUpdater);
                    }
                }
                circuitBreaker.statefulThrowExceptionIfTripped();
            }
        } finally {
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

    // Runs one aggregate's kernel over a batch, or its computeNext() per row when the kernel's
    // arguments could not be evaluated column-wise for this frame.
    private static void updateKernel(
            GroupByFunction function,
            @Nullable GroupByBatchKernels.Args args,
            PageFrameMemoryRecord record,
            SimpleMapValue value,
            long batchRowsAddr,
            long lo,
            int n,
            long baseRowId
    ) {
        if (args != null) {
            function.computeBatchKernel(value, n, args);
        } else {
            for (long q = 0; q < n; q++) {
                final long r = batchRowsAddr == 0 ? lo + q : Unsafe.getLong(batchRowsAddr + (q << 3));
                record.setRowIndex(r);
                function.computeNext(value, record, baseRowId + r);
            }
        }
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

        Throwable cleanupFailure = Misc.freeBestEffort(null, base);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, cursor);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameSequence);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, groupByFunctions);
        cleanupFailure = GroupByRecordCursorFactory.freeSharedRecordFunctionsBestEffort(
                cleanupFailure,
                sharedRecordFunctions
        );
        // Shared cursors hold no native memory; primary state freed above covers it.
        Misc.clear(sharedCursors);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }
}
