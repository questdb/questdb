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
import io.questdb.cairo.RecordChain;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameFilteredMemoryRecord;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.StreamGroupByMap;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectLongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

public class AsyncStreamGroupByRecordCursorFactory extends AbstractRecordCursorFactory {
    private static final long CHAIN_SAMPLE_BYTES = 128 * 1024;
    private static final int GROUP_SAMPLE_SIZE = 4096;
    private static final int MAX_DESC_FRAME_INDEX = (1 << 19) - 1;
    private final int order;
    private final int workerCount;
    private RecordCursorFactory base;
    private AsyncStreamGroupByRecordCursor cursor;
    private PageFrameSequence<AsyncStreamGroupByAtom> frameSequence;
    private ObjList<Function> recordFunctions;

    public AsyncStreamGroupByRecordCursorFactory(
            CairoEngine engine,
            BytecodeAssembler asm,
            CairoConfiguration configuration,
            MessageBus messageBus,
            RecordCursorFactory base,
            RecordMetadata metadata,
            ListColumnFilter columnFilter,
            ArrayColumnTypes keyTypes,
            ArrayColumnTypes valueTypes,
            int streamKeyIndex,
            Function keyFunction,
            ObjList<GroupByFunction> groupByFunctions,
            ObjList<ObjList<GroupByFunction>> perWorkerFunctions,
            ObjList<Function> keyFunctions,
            ObjList<ObjList<Function>> perWorkerKeys,
            ObjList<Function> recordFunctions,
            @NotNull AsyncFilterResources filterResources,
            PageFrameReduceTaskFactory reduceTaskFactory,
            int workerCount,
            boolean isDescending
    ) {
        super(metadata);
        this.base = base;
        this.recordFunctions = recordFunctions;
        this.workerCount = workerCount;
        order = isDescending ? ORDER_DESC : ORDER_ASC;
        // The first window holds a frame for each worker, which the parallel filter limit counts, and one for the
        // owner. The limit may be Integer.MAX_VALUE.
        boolean isAtomEntered = false;
        try {
            final int dispatchLimit = Math.max(1, configuration.getSqlParallelFilterDispatchLimit());
            final int initialDispatchLimit = dispatchLimit < Integer.MAX_VALUE ? dispatchLimit + 1 : dispatchLimit;
            final int maxDispatchLimit = messageBus.getPageFrameReduceQueue(0).getCycle();
            final RecordMetadata baseMetadata = base.getMetadata();
            isAtomEntered = true;
            frameSequence = new PageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    new AsyncStreamGroupByAtom(configuration, asm, baseMetadata, columnFilter, keyTypes, valueTypes, streamKeyIndex,
                            keyFunction, keyFunctions, perWorkerKeys, groupByFunctions, perWorkerFunctions,
                            filterResources, workerCount,
                            isDescending, initialDispatchLimit,
                            maxDispatchLimit),
                    AsyncStreamGroupByRecordCursorFactory::aggregate,
                    reduceTaskFactory,
                    workerCount,
                    PageFrameReduceTask.TYPE_GROUP_BY
            );
            frameSequence.setLaneCount(frameSequence.getAtom().getLaneCount());
            final int rampStartRowCount = base.producesMaterializedPageFrames() ? configuration.getSqlPageFrameRampStartRows() : 0;
            cursor = new AsyncStreamGroupByRecordCursor(engine, messageBus, frameSequence.getAtom().getStateTypes(), recordFunctions,
                    frameSequence.getAtom().getCollectorMap(),
                    configuration.getFactoryProvider().getWorkStealingStrategy(configuration, workerCount, frameSequence.getAtom()),
                    rampStartRowCount);
        } catch (Throwable th) {
            if (!isAtomEntered) {
                Misc.freeObjList(keyFunctions, th);
                PerWorkerFunctionList.closePerWorker(th, perWorkerKeys);
                PerWorkerFunctionList.closePerWorker(th, perWorkerFunctions);
            }
            Misc.free(this, th);
            Misc.free(filterResources, th);
            throw th;
        }
    }

    @Override
    @TestOnly
    public AsyncStreamGroupByAtom getAtom() {
        return frameSequence.getAtom();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @TestOnly
    public int getDispatchedFrameCount() {
        return frameSequence.getDispatchedTaskCount();
    }

    // The frames the owner reduced itself because it could not publish them to its shard.
    @TestOnly
    public int getLocallyReducedFrameCount() {
        return frameSequence.getLocalReduceCount();
    }

    @TestOnly
    public int getReducedFrameCount() {
        return frameSequence.getReducedTaskCount();
    }

    // The frame staged on the lane, or -1: a task holds a single frame.
    @TestOnly
    public int getStagedFrame(int lane) {
        return frameSequence.getStagedTask(lane);
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        // Without a collect subscriber the sequence tracks completions, so a consumer that stops reading never holds
        // the shard's queue. The atom keeps each frame's output until the cursor emits it.
        frameSequence.of(base, executionContext, null, order);
        try {
            cursor.of(frameSequence, executionContext);
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return order == ORDER_DESC ? SCAN_DIRECTION_BACKWARD : SCAN_DIRECTION_FORWARD;
    }

    @Override
    public boolean isRewindRecomputing() {
        return true;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        final AsyncStreamGroupByAtom atom = frameSequence.getAtom();
        final AsyncFilterContext filterCtx = atom.getFilterContext();
        return RecordCursorFactory.isFunctionStableWithinExecution(atom.getKey(-1))
                && RecordCursorFactory.areFunctionsStableWithinExecution(atom.getKeyFunctions())
                && RecordCursorFactory.areFunctionsStableWithinExecution(atom.getFunctions(-1))
                && RecordCursorFactory.areFunctionsStableWithinExecution(recordFunctions)
                && (filterCtx == null
                || (RecordCursorFactory.isFunctionStableWithinExecution(filterCtx.getFilter(-1))
                && RecordCursorFactory.areFunctionsStableWithinExecution(filterCtx.getBindVarFunctions())))
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type(usesCompiledFilter() ? "Async JIT Stream Group By" : "Async Stream Group By");
        sink.meta("workers").val(workerCount);
        if (frameSequence.getAtom().getCollectorMap() != null) {
            sink.optAttr("segmentKey", frameSequence.getAtom().getKey(-1), true);
        }
        sink.optAttr("keys", GroupByRecordCursorFactory.getKeys(recordFunctions, getMetadata()));
        sink.optAttr("keyFunctions", frameSequence.getAtom().getKeyFunctions(), true);
        sink.optAttr("values", frameSequence.getAtom().getFunctions(-1), true);
        final AsyncFilterContext filterContext = frameSequence.getAtom().getFilterContext();
        if (filterContext != null) {
            sink.optAttr("filter", filterContext.getFilter(-1), true);
        }
        sink.child(base, order);
    }

    @Override
    public boolean usesCompiledFilter() {
        final AsyncFilterContext filterContext = frameSequence.getAtom().getFilterContext();
        return filterContext != null && filterContext.getCompiledFilter() != null;
    }

    @Override
    protected void _close() {
        Throwable th = Misc.freeBestEffort(null, cursor);
        cursor = null;
        th = Misc.freeBestEffort(th, frameSequence);
        frameSequence = null;
        th = Misc.freeBestEffort(th, base);
        base = null;
        th = Misc.freeObjListBestEffort(th, recordFunctions);
        recordFunctions = null;
        CairoException.rethrowCleanupFailure(th);
    }

    private static void aggregate(
            int workerId,
            PageFrameMemoryRecord record,
            PageFrameReduceTask task,
            SqlExecutionCircuitBreaker circuitBreaker,
            PageFrameSequence<?> stealingFrameSequence
    ) {
        final PageFrameSequence<AsyncStreamGroupByAtom> sequence = task.getFrameSequence(AsyncStreamGroupByAtom.class);
        final AsyncStreamGroupByAtom atom = sequence.getAtom();
        final int slot = atom.maybeAcquire(workerId, sequence == stealingFrameSequence, circuitBreaker);
        final AsyncFilterContext filterContext = atom.getFilterContext();
        try {
            final DirectLongList rows;
            if (filterContext == null) {
                record.init(task.populateFrameMemory());
                rows = null;
            } else {
                record = filterContext.filter(record, sequence.getPageFrameAddressCache(), slot, task.getFrameIndex());
                rows = filterContext.getFilteredRows(slot);
            }
            final boolean isDescending = atom.isDescending();
            // first() and last() compare row ids, so the ids grow with the timestamp in both scan directions.
            // Using MAX_DESC_FRAME_INDEX keeps descending ids monotonic even when a leading prefix reduces locally
            // before prepareForDispatch() lists the remaining frames.
            final long baseRowId = Rows.toRowID(isDescending ? MAX_DESC_FRAME_INDEX - task.getFrameIndex() : task.getFrameIndex(), 0);
            final long rowCount = rows == null ? task.getFrameRowCount() : rows.size();
            final Function keyFunction = atom.getKey(slot);
            final boolean isBatch = !(record instanceof PageFrameFilteredMemoryRecord);
            if (atom.getCollectorMap() != null) {
                final StreamGroupByMap map = atom.getMap(slot);
                final DirectLongList batchRows = isBatch ? atom.getBatchRows(slot) : null;
                final RecordChain results = atom.getResultRecords(task);
                long previous = -1;
                long segmentCount = 0;
                long firstSegmentKey = 0;
                long lastSegmentKey = 0;
                boolean isFirstSegmentKeyInSpan = false;
                boolean isLastSegmentKeyInSpan = false;
                long sampleRows = 0;
                long sampleStartKey = 0;
                long sampleStartOffset = 0;
                boolean isChainReserved = false;
                for (long lo = 0, hi = rowCount; lo < hi; segmentCount++) {
                    if ((segmentCount & StreamGroupByMap.BREAKER_CHECK_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                    }
                    final long key = getKey(record, rows, keyFunction, isDescending ? hi - 1 : lo);
                    final long start = isDescending ? findGroupStart(record, rows, keyFunction, key, lo, hi) : lo;
                    final long end = isDescending ? hi : findGroupEnd(record, rows, keyFunction, key, lo, hi);
                    if (isDescending) {
                        hi = start;
                    } else {
                        lo = end;
                    }
                    final boolean isFirst = segmentCount == 0;
                    final boolean isLast = isDescending ? start == 0 : end == rowCount;
                    // Span maps merge shard by shard on the workers, while the owner merges chain rows one by one.
                    final boolean isSpan = (isFirst && isLast) || ((isFirst || isLast) && end - start > atom.getSpanRowThreshold());
                    if (isFirst) {
                        firstSegmentKey = key;
                        isFirstSegmentKeyInSpan = isSpan;
                    }
                    if (isLast) {
                        isLastSegmentKeyInSpan = isSpan;
                    }
                    if (isSpan) {
                        atom.acquireSpanMap(task.getFrameIndex(), slot, key).aggregate(map, record, rows, start, end, baseRowId, batchRows, circuitBreaker);
                    } else {
                        map.clear(key);
                        map.aggregate(record, rows, start, end, baseRowId, batchRows, circuitBreaker);
                        final boolean isChainStart = previous == -1;
                        previous = map.appendTo(results, previous, circuitBreaker);
                        sampleRows += end - start;
                        if (lo < hi) {
                            final long offset = results.getAppendOffset();
                            if (isChainStart) {
                                // The frame's edge usually cuts this bucket, so the sample starts at the next one.
                                sampleRows = 0;
                                sampleStartKey = getKey(record, rows, keyFunction, isDescending ? hi - 1 : lo);
                                sampleStartOffset = offset;
                            } else if (!isChainReserved && offset - sampleStartOffset >= CHAIN_SAMPLE_BYTES) {
                                isChainReserved = true;
                                final long nextKey = getKey(record, rows, keyFunction, isDescending ? hi - 1 : lo);
                                final long lastKey = getKey(record, rows, keyFunction, isDescending ? 0 : rowCount - 1);
                                reserveChain(results, sampleStartOffset + predictFrameTotal(offset - sampleStartOffset, sampleStartKey, nextKey, lastKey, sampleRows, hi - lo));
                            }
                        }
                    }
                    lastSegmentKey = key;
                }
                atom.setSegments(task.getFrameIndex(), segmentCount, firstSegmentKey, isFirstSegmentKeyInSpan, lastSegmentKey, isLastSegmentKeyInSpan);
                results.toTop();
                return;
            }
            final FlyweightPackedMapValue value = atom.getValue(slot);
            final GroupByFunctionsUpdater updater = atom.getUpdater(slot);
            final ObjList<GroupByFunction> functions = atom.getFunctions(slot);
            final int[] batchColumns = atom.getBatchColumnIndexes();
            final int keyIndex = atom.getStateTypes().getColumnCount() - 1;
            final long stride = (value.getSizeInBytes() + 7) / 8;
            final DirectLongList results = atom.getResultValues(task);
            long firstKey = 0;
            for (long lo = 0, hi = rowCount, groups = 0; lo < hi; groups++) {
                if ((groups & StreamGroupByMap.BREAKER_CHECK_MASK) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                }
                if (groups == GROUP_SAMPLE_SIZE) {
                    final long rowsLeft = hi - lo;
                    final long nextKey = getKey(record, rows, keyFunction, isDescending ? hi - 1 : lo);
                    final long lastKey = getKey(record, rows, keyFunction, isDescending ? 0 : rowCount - 1);
                    reserveGroups(results, predictFrameTotal(groups, firstKey, nextKey, lastKey, rowCount - rowsLeft, rowsLeft) * stride - results.size());
                }
                final long key = getKey(record, rows, keyFunction, isDescending ? hi - 1 : lo);
                final long start = isDescending ? findGroupStart(record, rows, keyFunction, key, lo, hi) : lo;
                final long end = isDescending ? hi : findGroupEnd(record, rows, keyFunction, key, lo, hi);
                if (isDescending) {
                    hi = start;
                } else {
                    lo = end;
                }
                final long firstRow = rows == null ? start : rows.get(start);
                final boolean isContiguous = rows == null || rows.get(end - 1) - firstRow == end - start - 1;
                if (groups == 0) {
                    firstKey = key;
                }
                results.ensureCapacity(stride);
                final long valueAddress = results.getAddress() + groups * stride * Long.BYTES;
                value.of(valueAddress);
                updater.updateEmpty(value);
                GroupByUtils.setStreamGroupByKey(value, keyIndex, keyFunction.getType(), key);
                boolean isEncoded = false;
                for (int i = 0, n = functions.size(); i < n; i++) {
                    final GroupByFunction function = functions.getQuick(i);
                    final int column = batchColumns[i];
                    if (isContiguous && column != AsyncGroupByNotKeyedAtom.BATCH_NOT_ELIGIBLE) {
                        final long address = column < 0
                                ? 0
                                : record.getBatchPageAddress(column, firstRow, start, ColumnType.sizeOf(function.getComputeBatchArgType()));
                        if (column < 0 || address != 0) {
                            function.computeBatch(value, address, (int) (end - start), baseRowId + firstRow);
                            continue;
                        }
                    }
                    if (isBatch && rows != null) {
                        if (!isEncoded) {
                            encodeBatch(rows, start, end);
                            isEncoded = true;
                        }
                        function.computeKeyedBatch(record, value, valueAddress, rows.getAddress() + start * Long.BYTES, end - start, baseRowId);
                    } else {
                        record.setFilteredRowIndex(firstRow, start);
                        function.computeFirst(value, record, baseRowId + firstRow);
                        for (long r = start + 1; r < end; r++) {
                            if (((r - start) & StreamGroupByMap.BREAKER_CHECK_MASK) == 0) {
                                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                            }
                            final long rowIndex = rows == null ? r : rows.get(r);
                            record.setFilteredRowIndex(rowIndex, r);
                            function.computeNext(value, record, baseRowId + rowIndex);
                        }
                    }
                }
                results.setPos((groups + 1) * stride);
            }
        } finally {
            try {
                if (filterContext == null) {
                    task.releaseFrameMemory();
                } else {
                    filterContext.getMemoryPool(slot).releaseDecodedFrameBuffers();
                }
            } finally {
                atom.release(slot);
            }
        }
    }

    // No other bucket reads these rows.
    private static void encodeBatch(DirectLongList rows, long start, long end) {
        for (long r = start; r < end; r++) {
            rows.set(r, Map.encodeBatchEntry(rows.get(r), 0, r == start));
        }
    }

    private static long findGroupEnd(PageFrameMemoryRecord record, DirectLongList rows, Function keyFunction, long key, long start, long end) {
        if (start + 1 == end) {
            return end;
        }
        long lastEqual = start;
        long probe = start + 1;
        long step = 1;
        while (true) {
            if (getKey(record, rows, keyFunction, probe) != key) {
                break;
            }
            if (probe == end - 1) {
                return end;
            }
            lastEqual = probe;
            step *= 2;
            probe = Math.min(start + step, end - 1);
        }
        long lo = lastEqual + 1;
        long hi = probe;
        while (lo < hi) {
            final long mid = lo + (hi - lo) / 2;
            if (getKey(record, rows, keyFunction, mid) == key) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static long findGroupStart(PageFrameMemoryRecord record, DirectLongList rows, Function keyFunction, long key, long start, long end) {
        if (start + 1 == end) {
            return start;
        }
        long lastEqual = end - 1;
        long probe = end - 2;
        long step = 1;
        while (true) {
            if (getKey(record, rows, keyFunction, probe) != key) {
                break;
            }
            if (probe == start) {
                return start;
            }
            lastEqual = probe;
            step *= 2;
            probe = Math.max(end - 1 - step, start);
        }
        long lo = probe + 1;
        long hi = lastEqual;
        while (lo < hi) {
            final long mid = lo + (hi - lo) / 2;
            if (getKey(record, rows, keyFunction, mid) == key) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        return lo;
    }

    private static long getKey(PageFrameMemoryRecord record, DirectLongList rows, Function keyFunction, long row) {
        record.setFilteredRowIndex(rows == null ? row : rows.get(row), row);
        return keyFunction.getLong(record);
    }

    // Predicts a frame's results from those of its first buckets, which skips the costly large reallocations. Buckets
    // divide time, so the share of the time range they cover predicts the rest, however unevenly rows crowd into them.
    // Gaps in time inflate that share, so the share of rows bounds it. Doubling takes over when the total exceeds the
    // prediction or the memory limit.
    private static long predictFrameTotal(long sampled, long firstKey, long nextKey, long lastKey, long sampledRows, long rowsLeft) {
        final double byTime = (double) Math.abs(lastKey - firstKey) / Math.abs(nextKey - firstKey);
        final double byRows = (double) rowsLeft / sampledRows;
        return (long) (sampled * (Math.min(byTime, byRows) + 1));
    }

    private static void reserveChain(RecordChain results, long bytes) {
        try {
            results.reserve(bytes);
        } catch (CairoException e) {
            if (!e.isOutOfMemory()) {
                throw e;
            }
        }
    }

    private static void reserveGroups(DirectLongList results, long required) {
        try {
            results.ensureCapacity(required);
        } catch (CairoException e) {
            if (!e.isOutOfMemory()) {
                throw e;
            }
        }
    }
}
