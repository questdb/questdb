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
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkTemplate;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameFilteredMemoryRecord;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.async.UnorderedPageFrameReducer;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.jit.CompiledFilter;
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
import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;
import static io.questdb.griffin.engine.table.AsyncFilterUtils.applyCompiledFilter;
import static io.questdb.griffin.engine.table.AsyncFilterUtils.applyFilter;

/**
 * Factory for parallel non-keyed markout horizon query execution.
 * <p>
 * Produces a single output row by aggregating all master rows with their ASOF-joined slave rows
 * across all sequence offsets.
 */
public class AsyncHorizonJoinNotKeyedRecordCursorFactory extends AbstractRecordCursorFactory {
    private static final UnorderedPageFrameReducer FILTER_AND_REDUCE = AsyncHorizonJoinNotKeyedRecordCursorFactory::filterAndReduce;
    private static final UnorderedPageFrameReducer REDUCE = AsyncHorizonJoinNotKeyedRecordCursorFactory::reduce;
    private AsyncHorizonJoinNotKeyedRecordCursor cursor;
    private UnorderedPageFrameSequence<AsyncHorizonJoinNotKeyedAtom> frameSequence;
    private ObjList<GroupByFunction> groupByFunctions;
    // Combined metadata (master + offsets pseudo-table + slave) used for GROUP BY function column references in toPlan
    private JoinRecordMetadata horizonJoinMetadata;
    private RecordCursorFactory masterFactory;
    // Pre-computed offset values (in microseconds)
    private final long[] offsets;
    private AsyncHorizonJoinResources resources;
    private RecordCursorFactory slaveFactory;
    private final int workerCount;

    public AsyncHorizonJoinNotKeyedRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @Transient @NotNull BytecodeAssembler asm,
            @NotNull CairoEngine engine,
            @NotNull MessageBus messageBus,
            @NotNull RecordMetadata metadata,
            @NotNull JoinRecordMetadata horizonJoinMetadata,
            @NotNull RecordCursorFactory masterFactory,
            @NotNull RecordCursorFactory slaveFactory,
            long @NotNull [] offsets,
            int masterTimestampColumnIndex,
            @NotNull ObjList<GroupByFunction> groupByFunctions,
            int valueCount,
            @Nullable ColumnTypes asOfJoinKeyTypes,
            @Nullable RecordSinkTemplate masterAsOfJoinMapSinkTemplate,
            @Nullable RecordSinkTemplate slaveAsOfJoinMapSinkTemplate,
            int masterColumnCount,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            int @NotNull [] columnSources,
            int @NotNull [] columnIndexes,
            @NotNull AsyncHorizonJoinResources resources,
            int workerCount
    ) {
        super(metadata);
        try {
            this.horizonJoinMetadata = horizonJoinMetadata;
            this.masterFactory = masterFactory;
            this.slaveFactory = slaveFactory;
            this.offsets = offsets;
            this.groupByFunctions = groupByFunctions;
            this.resources = resources;
            this.workerCount = workerCount;

            // Compute timestamp scale factors for cross-resolution support
            final int masterTsType = masterFactory.getMetadata().getTimestampType();
            final int slaveTsType = slaveFactory.getMetadata().getTimestampType();
            long masterTsScale = 1;
            long slaveTsScale = 1;
            if (masterTsType != slaveTsType) {
                masterTsScale = ColumnType.getTimestampDriver(masterTsType).toNanosScale();
                slaveTsScale = ColumnType.getTimestampDriver(slaveTsType).toNanosScale();
            }

            final boolean hasFilter = resources.getFilter() != null;
            final AsyncHorizonJoinNotKeyedAtom atom = new AsyncHorizonJoinNotKeyedAtom(
                    asm,
                    configuration,
                    slaveFactory,
                    masterTimestampColumnIndex,
                    offsets,
                    valueCount,
                    asOfJoinKeyTypes,
                    masterAsOfJoinMapSinkTemplate,
                    slaveAsOfJoinMapSinkTemplate,
                    masterColumnCount,
                    masterSymbolKeyColumnIndices,
                    slaveSymbolKeyColumnIndices,
                    columnSources,
                    columnIndexes,
                    groupByFunctions,
                    resources,
                    masterTsScale,
                    slaveTsScale,
                    workerCount
            );

            this.frameSequence = new UnorderedPageFrameSequence<>(
                    engine,
                    configuration,
                    messageBus,
                    atom,
                    hasFilter ? FILTER_AND_REDUCE : REDUCE,
                    workerCount
            );

            this.cursor = new AsyncHorizonJoinNotKeyedRecordCursor(groupByFunctions, slaveFactory);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    @TestOnly
    public AsyncHorizonJoinNotKeyedAtom getAtom() {
        return frameSequence.getAtom();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return masterFactory;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        frameSequence.of(masterFactory, executionContext, ORDER_ASC);
        try {
            cursor.of(frameSequence, executionContext);
            return cursor;
        } catch (Throwable th) {
            // On a mid-reopen breach, close() drains the partially reopened atom and resets isOpen
            // so the cached factory stays reusable.
            Misc.free(cursor, th);
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return SCAN_DIRECTION_FORWARD;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    public void enableIndexedKeyLookup(CairoEngine engine, int masterKeyColumnIndex, int slaveKeyColumnIndex, long scanRowBudget) {
        frameSequence.getAtom().enableIndexedKeyLookup(engine, masterKeyColumnIndex, slaveKeyColumnIndex, scanRowBudget);
    }

    @Override
    public void toPlan(PlanSink sink) {
        if (usesCompiledFilter()) {
            sink.type("Async JIT Horizon Join");
        } else {
            sink.type("Async Horizon Join");
        }
        sink.meta("workers").val(workerCount);
        sink.meta("offsets").val(offsets.length);
        // GroupByFunctions reference columns from the combined markout metadata (master + sequence + slave)
        sink.setMetadata(horizonJoinMetadata);
        sink.optAttr("values", frameSequence.getAtom().getOwnerGroupByFunctions());
        sink.setMetadata(null);
        if (frameSequence.getAtom().isIndexedKeyLookup()) {
            sink.attr("lookup").val("index");
        }
        sink.child(masterFactory);
        final Function slaveFilter = frameSequence.getAtom().getSlaveFilter();
        if (slaveFilter != null) {
            sink.attr("slave filter").val(slaveFilter, slaveFactory);
        }
        sink.child(slaveFactory);
    }

    @Override
    public boolean usesCompiledFilter() {
        return frameSequence.getAtom().getFilterContext().getCompiledFilter() != null;
    }

    private static void aggregateRecord(
            HorizonJoinRecord horizonJoinRecord,
            long masterRowId,
            SimpleMapValue value,
            GroupByFunctionsUpdater functionUpdater
    ) {
        if (value.isNew()) {
            functionUpdater.updateNew(value, horizonJoinRecord, masterRowId);
            value.setNew(false);
        } else {
            functionUpdater.updateExisting(value, horizonJoinRecord, masterRowId);
        }
    }

    /**
     * Page frame reducer for filtered non-keyed markout GROUP BY.
     * <p>
     * Applies filter first, then uses sorted horizon timestamp iteration for efficient
     * sequential ASOF lookups on filtered rows. Aggregates results into a single value.
     * Supports both keyed and timestamp-only ASOF JOIN modes.
     */
    private static void filterAndReduce(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        final long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;

        @SuppressWarnings("unchecked") final AsyncHorizonJoinNotKeyedAtom atom =
                ((UnorderedPageFrameSequence<AsyncHorizonJoinNotKeyedAtom>) frameSequence).getAtom();

        final long offsetCount = atom.getOffsetCount();
        if (offsetCount == 0) {
            return;
        }

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);

        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameAddressCache addressCache = frameSequence.getPageFrameAddressCache();
        final boolean isParquetFrame = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
        final boolean useLateMaterialization = filterCtx.shouldUseLateMaterialization(slotId, isParquetFrame);

        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        // navigateTo()/populateFrameMemory() decode the frame and can throw, so they must sit
        // inside the try that releases the slot, see PerWorkerLocks.acquireSlot().
        try {
            final PageFrameMemory frameMemory;
            if (useLateMaterialization) {
                frameMemory = frameMemoryPool.navigateTo(frameIndex, filterCtx.getFilterUsedColumnIndexes());
            } else {
                frameMemory = frameMemoryPool.navigateTo(frameIndex);
            }
            record.init(frameMemory);

            final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
            final SimpleMapValue value = atom.getMapValue(slotId);
            final int masterTimestampColumnIndex = atom.getMasterTimestampColumnIndex();
            final HorizonJoinRecord horizonJoinRecord = atom.getHorizonJoinRecord(slotId);
            final CompiledFilter compiledFilter = filterCtx.getExecutionCompiledFilter();
            final Function filter = filterCtx.getFilter(slotId);

            // Apply filter to master rows
            final DirectLongList rows = filterCtx.getFilteredRows(slotId);
            rows.clear();
            if (compiledFilter == null || frameMemory.hasColumnTops() || frameMemory.hasColumnTypeCasts()) {
                applyFilter(filter, rows, record, frameRowCount);
            } else {
                applyCompiledFilter(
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

            final long filteredRowCount = rows.size();
            if (filteredRowCount == 0) {
                return;
            }

            if (isParquetFrame) {
                filterCtx.getSelectivityStats(slotId).update(rows.size(), frameRowCount);
            }
            if (useLateMaterialization && frameMemory.populateRemainingColumns(filterCtx.getFilterUsedColumnIndexes(), rows, false)) {
                PageFrameFilteredMemoryRecord filteredMemoryRecord = filterCtx.getPageFrameFilteredMemoryRecord(slotId);
                filteredMemoryRecord.of(frameMemory, record, filterCtx.getFilterUsedColumnIndexes());
                record = filteredMemoryRecord;
            }

            // Get ASOF join resources
            final HorizonJoinTimeFrameHelper slaveTimeFrameHelper = atom.getSlaveTimeFrameHelper(slotId);
            final Map asOfJoinMap = atom.getAsOfJoinMap(slotId);  // Cache: joinKey -> rowId
            final RecordSink masterAsOfJoinMapSink = atom.getMasterAsOfJoinSink(slotId);
            final RecordSink slaveAsOfJoinMapSink = atom.getSlaveAsOfJoinMapSink(slotId);
            final Record slaveRecord = slaveTimeFrameHelper.getRecord();
            final Record masterKeyRecord = atom.getMasterKeyRecord(slotId, record);

            // Get horizon timestamp iterator and initialize for filtered rows
            final AsyncHorizonTimestampIterator horizonIterator = atom.getHorizonIterator(slotId);
            long baseRowId = Rows.toRowID(frameIndex, 0);
            horizonIterator.ofFiltered(frameMemory.getPageAddress(masterTimestampColumnIndex), rows);

            // Process horizon timestamps in sorted order for sequential ASOF lookups
            processHorizonTimestamps(
                    horizonIterator,
                    record,
                    masterKeyRecord,
                    baseRowId,
                    rows,
                    rows.size(),
                    atom,
                    slaveTimeFrameHelper,
                    asOfJoinMap,
                    masterAsOfJoinMapSink,
                    slaveAsOfJoinMapSink,
                    slaveRecord,
                    horizonJoinRecord,
                    value,
                    functionUpdater,
                    circuitBreaker
            );
        } finally {
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    /**
     * Process all horizon timestamps in sorted order using bidirectional scanning.
     * <p>
     * This method iterates through pre-sorted (horizonTs, masterRowIdx, offsetIdx) tuples.
     * It uses a "dense ASOF" approach optimized for the common case where most keys
     * appear in the "recent" slave rows:
     * <p>
     * 1. First tuple: Find ASOF position, backward scan until key match, set watermarks
     * 2. Subsequent tuples: Forward scan to new ASOF position (caching keys),
     * then lookup in cache. On cache miss, continue backward scan.
     * <p>
     * Each slave row is scanned at most once per frame (either forward or backward).
     * Watermarks are tracked internally by the helper and reset via toTop().
     */
    private static void processHorizonTimestamps(
            AsyncHorizonTimestampIterator horizonIterator,
            PageFrameMemoryRecord masterRecord,
            Record masterKeyRecord,
            long baseRowId,
            @Nullable DirectLongList masterRows,
            long masterRowCount,
            AsyncHorizonJoinNotKeyedAtom atom,
            HorizonJoinTimeFrameHelper slaveTimeFrameHelper,
            Map asOfJoinMap,
            RecordSink masterAsOfJoinMapSink,
            RecordSink slaveAsOfJoinMapSink,
            Record slaveRecord,
            HorizonJoinRecord horizonJoinRecord,
            SimpleMapValue value,
            GroupByFunctionsUpdater functionUpdater,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final boolean keyedAsOfJoin = asOfJoinMap != null;
        final SymbolTranslatingRecord symbolTranslatingRecord =
                masterKeyRecord instanceof SymbolTranslatingRecord rec ? rec : null;

        slaveTimeFrameHelper.toTop();
        if (keyedAsOfJoin) {
            asOfJoinMap.clear();
        }
        if (keyedAsOfJoin && symbolTranslatingRecord != null && slaveTimeFrameHelper.isIndexedKeyLookup()) {
            // Every key the walk looks up comes from these rows, so the forward scans may cache theirs alone.
            slaveTimeFrameHelper.beginKeyTracking();
            for (long i = 0; i < masterRowCount; i++) {
                masterRecord.setFilteredRowIndex(masterRows != null ? masterRows.get(i) : i, i);
                slaveTimeFrameHelper.trackKeyOf(symbolTranslatingRecord);
            }
            symbolTranslatingRecord.resetNonExistentKeyFlag();
            if (masterRowCount > 0) {
                // The slave rows the walk spans: from the ASOF position of its first horizon timestamp
                // to that of its last, as the master rows are in timestamp order.
                final int tsIndex = atom.getMasterTimestampColumnIndex();
                long minOffset = Long.MAX_VALUE;
                long maxOffset = Long.MIN_VALUE;
                for (int i = 0, n = (int) atom.getOffsetCount(); i < n; i++) {
                    minOffset = Math.min(minOffset, atom.getOffset(i));
                    maxOffset = Math.max(maxOffset, atom.getOffset(i));
                }
                final long scale = atom.getMasterTimestampScale();
                masterRecord.setFilteredRowIndex(masterRows != null ? masterRows.get(0) : 0, 0);
                final long tsLo = masterRecord.getTimestamp(tsIndex);
                masterRecord.setFilteredRowIndex(masterRows != null ? masterRows.get(masterRowCount - 1) : masterRowCount - 1, masterRowCount - 1);
                final long tsHi = masterRecord.getTimestamp(tsIndex);
                final long rowIdLo = slaveTimeFrameHelper.findAsOfRow(scaleTimestamp(HorizonTimestampIterator.addTimestampAndOffset(tsLo, minOffset), scale), circuitBreaker);
                final long rowIdHi = slaveTimeFrameHelper.findAsOfRow(scaleTimestamp(HorizonTimestampIterator.addTimestampAndOffset(tsHi, maxOffset), scale), circuitBreaker);
                slaveTimeFrameHelper.decideIndexOnlyWalk(masterRowCount * atom.getOffsetCount(), slaveTimeFrameHelper.countSlaveRows(rowIdLo, rowIdHi));
                // the estimate moved the helper's bookmarks
                slaveTimeFrameHelper.toTop();
            }
        }

        final long masterTsScale = atom.getMasterTimestampScale();

        while (horizonIterator.next()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            final long horizonTs = horizonIterator.getHorizonTimestamp();
            final long masterRowIdx = horizonIterator.getMasterRowIndex();
            final int offsetIdx = horizonIterator.getOffsetIndex();
            final long offset = atom.getOffset(offsetIdx);

            masterRecord.setFilteredRowIndex(masterRowIdx, horizonIterator.getMasterRowCompactIndex());
            final long masterRowId = baseRowId + masterRowIdx;

            final long scaledHorizonTs = scaleTimestamp(horizonTs, masterTsScale);
            long asOfRowId = slaveTimeFrameHelper.findAsOfRow(scaledHorizonTs, circuitBreaker);

            long matchRowId;
            if (keyedAsOfJoin) {
                matchRowId = slaveTimeFrameHelper.findKeyedAsOfMatch(
                        asOfRowId,
                        masterKeyRecord,
                        masterAsOfJoinMapSink,
                        slaveAsOfJoinMapSink,
                        asOfJoinMap,
                        symbolTranslatingRecord,
                        circuitBreaker
                );
            } else {
                matchRowId = slaveTimeFrameHelper.findNotKeyedAsOfMatch(asOfRowId, circuitBreaker);
            }

            Record matchedSlaveRecord = null;
            if (matchRowId != Long.MIN_VALUE) {
                slaveTimeFrameHelper.recordAt(matchRowId);
                matchedSlaveRecord = slaveRecord;
            }
            horizonJoinRecord.of(masterRecord, offset, horizonTs, matchedSlaveRecord);
            aggregateRecord(horizonJoinRecord, masterRowId, value, functionUpdater);
        }
    }

    /**
     * Page frame reducer for non-keyed markout GROUP BY.
     * <p>
     * Uses sorted horizon timestamp iteration for efficient sequential ASOF lookups.
     * For each (horizonTs, masterRowIdx, offsetIdx) tuple in sorted order,
     * performs ASOF JOIN lookup and aggregates results into a single value.
     * Supports both keyed and timestamp-only ASOF JOIN modes.
     */
    private static void reduce(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            int frameIndex,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @NotNull UnorderedPageFrameSequence<?> frameSequence,
            @Nullable UnorderedPageFrameSequence<?> stealingFrameSequence
    ) {
        final long frameRowCount = frameSequence.getFrameRowCount(frameIndex);
        assert frameRowCount > 0;

        @SuppressWarnings("unchecked") final AsyncHorizonJoinNotKeyedAtom atom =
                ((UnorderedPageFrameSequence<AsyncHorizonJoinNotKeyedAtom>) frameSequence).getAtom();

        final long offsetCount = atom.getOffsetCount();
        if (offsetCount == 0) {
            return;
        }

        final boolean owner = stealingFrameSequence == frameSequence;
        final int slotId = atom.maybeAcquire(workerId, owner, circuitBreaker);

        final AsyncFilterContext filterCtx = atom.getFilterContext();
        final PageFrameMemoryPool frameMemoryPool = filterCtx.getMemoryPool(slotId);

        // navigateTo()/populateFrameMemory() decode the frame and can throw, so they must sit
        // inside the try that releases the slot, see PerWorkerLocks.acquireSlot().
        try {
            final PageFrameMemory frameMemory = frameMemoryPool.navigateTo(frameIndex);
            record.init(frameMemory);

            final GroupByFunctionsUpdater functionUpdater = atom.getFunctionUpdater(slotId);
            final SimpleMapValue value = atom.getMapValue(slotId);
            final int masterTimestampColumnIndex = atom.getMasterTimestampColumnIndex();
            final HorizonJoinRecord horizonJoinRecord = atom.getHorizonJoinRecord(slotId);

            // Get ASOF join resources
            final HorizonJoinTimeFrameHelper slaveTimeFrameHelper = atom.getSlaveTimeFrameHelper(slotId);
            final Map asOfJoinMap = atom.getAsOfJoinMap(slotId);  // Cache: joinKey -> rowId
            final RecordSink masterAsOfJoinMapSink = atom.getMasterAsOfJoinSink(slotId);
            final RecordSink slaveAsOfJoinMapSink = atom.getSlaveAsOfJoinMapSink(slotId);
            final Record slaveRecord = slaveTimeFrameHelper.getRecord();
            final Record masterKeyRecord = atom.getMasterKeyRecord(slotId, record);

            // Get horizon timestamp iterator and initialize for this frame
            final AsyncHorizonTimestampIterator horizonIterator = atom.getHorizonIterator(slotId);
            long baseRowId = Rows.toRowID(frameIndex, 0);
            horizonIterator.of(frameMemory.getPageAddress(masterTimestampColumnIndex), 0, frameRowCount);

            // Process horizon timestamps in sorted order for sequential ASOF lookups
            processHorizonTimestamps(
                    horizonIterator,
                    record,
                    masterKeyRecord,
                    baseRowId,
                    null,
                    frameRowCount,
                    atom,
                    slaveTimeFrameHelper,
                    asOfJoinMap,
                    masterAsOfJoinMapSink,
                    slaveAsOfJoinMapSink,
                    slaveRecord,
                    horizonJoinRecord,
                    value,
                    functionUpdater,
                    circuitBreaker
            );
        } finally {
            try {
                frameMemoryPool.releaseDecodedFrameBuffers();
            } finally {
                atom.release(slotId);
            }
        }
    }

    @Override
    protected void _close() {
        final AsyncHorizonJoinNotKeyedRecordCursor cursor = this.cursor;
        this.cursor = null;
        final UnorderedPageFrameSequence<AsyncHorizonJoinNotKeyedAtom> frameSequence = this.frameSequence;
        this.frameSequence = null;
        final ObjList<GroupByFunction> groupByFunctions = this.groupByFunctions;
        this.groupByFunctions = null;
        final JoinRecordMetadata horizonJoinMetadata = this.horizonJoinMetadata;
        this.horizonJoinMetadata = null;
        final RecordCursorFactory masterFactory = this.masterFactory;
        this.masterFactory = null;
        final AsyncHorizonJoinResources resources = this.resources;
        this.resources = null;
        final RecordCursorFactory slaveFactory = this.slaveFactory;
        this.slaveFactory = null;

        Throwable cleanupFailure = null;
        // Free cursor before frameSequence: a cursor left half-open by a failed
        // getCursor() still references frameSequence and reset()s it on close().
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, cursor);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, frameSequence);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, masterFactory);
        if (slaveFactory != masterFactory) {
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, slaveFactory);
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, horizonJoinMetadata);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, resources);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, groupByFunctions);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }
}
