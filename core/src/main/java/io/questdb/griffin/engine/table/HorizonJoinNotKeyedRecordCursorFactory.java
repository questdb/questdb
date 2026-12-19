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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByAllocatorFactory;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;

/**
 * Single-threaded factory for non-keyed HORIZON JOIN (single output row).
 * <p>
 * Uses globally sorted horizon timestamp iteration via
 * {@link HorizonTimestampIterator} for efficient monotonic ASOF scans
 * through the slave. Requires the master cursor to support random access.
 */
public class HorizonJoinNotKeyedRecordCursorFactory extends AbstractRecordCursorFactory {
    private HorizonJoinNotKeyedRecordCursor cursor;
    private ObjList<GroupByFunction> groupByFunctions;
    private JoinRecordMetadata horizonJoinMetadata;
    private @Nullable Function keyCheck;
    private RecordCursorFactory masterFactory;
    private final long[] offsets;
    private RecordCursorFactory slaveFactory;
    private @Nullable Function slaveFilter;
    private SimpleMapValue value;

    public HorizonJoinNotKeyedRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @Transient @NotNull BytecodeAssembler asm,
            @NotNull RecordMetadata metadata,
            @NotNull JoinRecordMetadata horizonJoinMetadata,
            @NotNull RecordCursorFactory masterFactory,
            @NotNull RecordCursorFactory slaveFactory,
            @Nullable Function slaveFilter,
            long @NotNull [] offsets,
            int masterTimestampColumnIndex,
            @NotNull ObjList<GroupByFunction> groupByFunctions,
            int valueCount,
            @Nullable ColumnTypes asOfJoinKeyTypes,
            @Nullable RecordSink masterAsOfJoinMapSink,
            @Nullable RecordSink slaveAsOfJoinMapSink,
            int masterColumnCount,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            @Nullable Function keyCheck,
            int @NotNull [] columnSources,
            int @NotNull [] columnIndexes
    ) {
        super(metadata);
        try {
            this.horizonJoinMetadata = horizonJoinMetadata;
            this.masterFactory = masterFactory;
            this.slaveFactory = slaveFactory;
            this.slaveFilter = slaveFilter;
            this.keyCheck = keyCheck;
            this.offsets = offsets;
            this.groupByFunctions = groupByFunctions;
            this.value = new SimpleMapValue(valueCount);

            // Compute timestamp scale factors for cross-resolution support
            final int masterTsType = masterFactory.getMetadata().getTimestampType();
            final int slaveTsType = slaveFactory.getMetadata().getTimestampType();
            long masterTsScale = 1;
            long slaveTsScale = 1;
            if (masterTsType != slaveTsType) {
                masterTsScale = ColumnType.getTimestampDriver(masterTsType).toNanosScale();
                slaveTsScale = ColumnType.getTimestampDriver(slaveTsType).toNanosScale();
            }

            this.cursor = new HorizonJoinNotKeyedRecordCursor(
                    configuration,
                    groupByFunctions,
                    asm,
                    masterTimestampColumnIndex,
                    offsets,
                    asOfJoinKeyTypes,
                    masterAsOfJoinMapSink,
                    slaveAsOfJoinMapSink,
                    masterColumnCount,
                    masterSymbolKeyColumnIndices,
                    slaveSymbolKeyColumnIndices,
                    columnSources,
                    columnIndexes,
                    masterTsScale,
                    slaveTsScale
            );
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return masterFactory;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor masterCursor = masterFactory.getCursor(executionContext);
        TimeFrameCursor slaveCursor = null;
        try {
            slaveCursor = slaveFactory.getTimeFrameCursor(executionContext);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
            cursor.of(masterCursor, slaveCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            Misc.free(masterCursor, th);
            Misc.free(slaveCursor, th);
            // of() binds the per-query tracker and reopens the allocator and ASOF map before it can throw;
            // close() frees them under that tracker and resets isOpen so the factory stays reusable.
            Misc.free(cursor, th);
            throw th;
        }
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Horizon Join");
        sink.meta("offsets").val(offsets.length);
        sink.setMetadata(horizonJoinMetadata);
        sink.optAttr("values", groupByFunctions);
        sink.setMetadata(null);
        sink.child(masterFactory);
        sink.optAttr("keyCheck", keyCheck, masterFactory);
        sink.optAttr("slave filter", slaveFilter, slaveFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final HorizonJoinNotKeyedRecordCursor cursor = this.cursor;
        this.cursor = null;
        final ObjList<GroupByFunction> groupByFunctions = this.groupByFunctions;
        this.groupByFunctions = null;
        final JoinRecordMetadata horizonJoinMetadata = this.horizonJoinMetadata;
        this.horizonJoinMetadata = null;
        final RecordCursorFactory masterFactory = this.masterFactory;
        this.masterFactory = null;
        final RecordCursorFactory slaveFactory = this.slaveFactory;
        this.slaveFactory = null;
        final Function slaveFilter = this.slaveFilter;
        this.slaveFilter = null;
        final Function keyCheck = this.keyCheck;
        this.keyCheck = null;
        final SimpleMapValue value = this.value;
        this.value = null;

        Throwable cleanupFailure = Misc.freeBestEffort(null, value);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, cursor);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, masterFactory);
        if (slaveFactory != masterFactory) {
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, slaveFactory);
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, slaveFilter);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, keyCheck);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, horizonJoinMetadata);
        cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, groupByFunctions);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    private class HorizonJoinNotKeyedRecordCursor implements NoRandomAccessRecordCursor {
        private final Map asOfJoinMap;
        private final GroupByAllocator groupByAllocator;
        private final ObjList<GroupByFunction> groupByFunctions;
        private final GroupByFunctionsUpdater groupByFunctionsUpdater;
        private final HorizonTimestampIterator horizonIterator;
        private final HorizonJoinRecord horizonJoinRecord;
        private final HorizonJoinSymbolTableSource horizonJoinSymbolTableSource;
        private final @Nullable Function keyCheck;
        private final RecordSink masterAsOfJoinMapSink;
        private final int masterTimestampColumnIndex;
        private final long masterTsScale;
        private final long[] offsets;
        private final VirtualRecord recordA;
        private final RecordSink slaveAsOfJoinMapSink;
        private final @Nullable Function slaveFilter;
        private final HorizonJoinTimeFrameHelper slaveTimeFrameHelper;
        private final SymbolTranslatingRecord symbolTranslatingRecord;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isExhausted;
        private boolean isOpen;
        private boolean isSlaveFilterInitialized;
        private boolean isValueBuilt;
        private RecordCursor masterCursor;
        private TimeFrameCursor slaveCursor;

        HorizonJoinNotKeyedRecordCursor(
                CairoConfiguration configuration,
                ObjList<GroupByFunction> groupByFunctions,
                @Transient BytecodeAssembler asm,
                int masterTimestampColumnIndex,
                long[] offsets,
                @Nullable ColumnTypes asOfJoinKeyTypes,
                @Nullable RecordSink masterAsOfJoinMapSink,
                @Nullable RecordSink slaveAsOfJoinMapSink,
                int masterColumnCount,
                int @Nullable [] masterSymbolKeyColumnIndices,
                int @Nullable [] slaveSymbolKeyColumnIndices,
                int[] columnSources,
                int[] columnIndexes,
                long masterTsScale,
                long slaveTsScale
        ) {
            this.slaveFilter = HorizonJoinNotKeyedRecordCursorFactory.this.slaveFilter;
            this.keyCheck = HorizonJoinNotKeyedRecordCursorFactory.this.keyCheck;
            this.groupByFunctions = groupByFunctions;
            this.masterTimestampColumnIndex = masterTimestampColumnIndex;
            this.offsets = offsets;
            this.masterTsScale = masterTsScale;
            this.masterAsOfJoinMapSink = masterAsOfJoinMapSink;
            this.slaveAsOfJoinMapSink = slaveAsOfJoinMapSink;

            this.recordA = new VirtualRecord(groupByFunctions);
            this.horizonJoinRecord = new HorizonJoinRecord();
            this.horizonJoinRecord.init(columnSources, columnIndexes);
            this.horizonJoinSymbolTableSource = new HorizonJoinSymbolTableSource(columnSources, columnIndexes);
            this.horizonIterator = new HorizonTimestampIterator(offsets);

            Class<? extends GroupByFunctionsUpdater> updaterClass = GroupByFunctionsUpdaterFactory.getInstanceClass(asm, groupByFunctions.size());
            this.groupByFunctionsUpdater = GroupByFunctionsUpdaterFactory.getInstance(updaterClass, groupByFunctions);
            this.groupByAllocator = GroupByAllocatorFactory.createAllocator(configuration, false);
            GroupByUtils.setAllocator(groupByFunctions, groupByAllocator);

            if (asOfJoinKeyTypes != null) {
                SingleColumnType asOfValueTypes = new SingleColumnType(ColumnType.LONG);
                this.asOfJoinMap = MapFactory.createUnorderedMap(configuration, asOfJoinKeyTypes, asOfValueTypes, false, false);
            } else {
                this.asOfJoinMap = null;
            }

            if (masterSymbolKeyColumnIndices != null) {
                this.symbolTranslatingRecord = new SymbolTranslatingRecord(configuration, masterColumnCount, masterSymbolKeyColumnIndices, slaveSymbolKeyColumnIndices);
            } else {
                this.symbolTranslatingRecord = null;
            }

            this.slaveTimeFrameHelper = new HorizonJoinTimeFrameHelper(
                    configuration,
                    configuration.getSqlAsOfJoinLookAhead(), slaveTsScale,
                    configuration.getSqlHorizonJoinBwdScanAbsoluteThreshold(),
                    configuration.getSqlHorizonJoinBwdScanMinGap(),
                    configuration.getSqlHorizonJoinBwdScanSwitchFactor(),
                    slaveFilter,
                    asOfJoinKeyTypes,
                    keyCheck
            );
            this.isOpen = false;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (!isExhausted) {
                counter.inc();
                isExhausted = true;
            }
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                final RecordCursor master = masterCursor;
                masterCursor = null;
                final TimeFrameCursor slave = slaveCursor;
                slaveCursor = null;
                Throwable cleanupFailure = Misc.freeBestEffort(null, master);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, slave);
                cleanupFailure = Misc.clearObjListBestEffort(cleanupFailure, groupByFunctions);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, groupByAllocator);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, asOfJoinMap);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, slaveTimeFrameHelper);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, symbolTranslatingRecord);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, horizonIterator);
                if (isSlaveFilterInitialized) {
                    isSlaveFilterInitialized = false;
                    cleanupFailure = Function.cursorClosedBestEffort(cleanupFailure, slaveFilter);
                }
                cleanupFailure = Function.cursorClosedBestEffort(cleanupFailure, keyCheck);
                cleanupFailure = Function.cursorClosedBestEffort(cleanupFailure, groupByFunctions);
                CairoException.rethrowCleanupFailure(cleanupFailure);
            }
        }

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return (SymbolTable) groupByFunctions.getQuick(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (isExhausted) {
                return false;
            }
            if (!isValueBuilt) {
                buildValue();
            }
            isExhausted = true;
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return ((SymbolFunction) groupByFunctions.getQuick(columnIndex)).newSymbolTable();
        }

        @Override
        public long preComputedStateSize() {
            return RecordCursor.fromBool(isValueBuilt);
        }

        @Override
        public long size() {
            return 1;
        }

        @Override
        public void toTop() {
            isExhausted = false;
        }

        private void buildValue() {
            // Consult the breaker before iterating, so an empty master still observes cancellation.
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            final boolean keyedAsOfJoin = asOfJoinMap != null;

            if (slaveFilter != null) {
                slaveFilter.toTop();
            }
            if (keyCheck != null) {
                keyCheck.toTop();
            }
            slaveTimeFrameHelper.toTop();
            if (keyedAsOfJoin) {
                asOfJoinMap.clear();
            }

            final Record slaveRecord = slaveTimeFrameHelper.getRecord();

            while (horizonIterator.next()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

                final long horizonTs = horizonIterator.getHorizonTimestamp();
                final long masterRowId = horizonIterator.getMasterRowId();
                final long outputRowId = horizonIterator.getOutputRowId();
                final int offsetIdx = horizonIterator.getOffsetIndex();
                final long offset = offsets[offsetIdx];

                masterCursor.recordAt(masterCursor.getRecordB(), masterRowId);
                Record masterRecord = masterCursor.getRecordB();

                final long scaledHorizonTs = scaleTimestamp(horizonTs, masterTsScale);
                long asOfRowId = slaveTimeFrameHelper.findAsOfRow(scaledHorizonTs, circuitBreaker);

                long matchRowId;
                if (keyedAsOfJoin) {
                    Record masterKeyRecord = masterRecord;
                    if (symbolTranslatingRecord != null) {
                        symbolTranslatingRecord.of(masterRecord);
                        masterKeyRecord = symbolTranslatingRecord;
                    }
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
                if (value.isNew()) {
                    groupByFunctionsUpdater.updateNew(value, horizonJoinRecord, outputRowId);
                    value.setNew(false);
                } else {
                    groupByFunctionsUpdater.updateExisting(value, horizonJoinRecord, outputRowId);
                }
            }

            isValueBuilt = true;
        }

        void of(RecordCursor masterCursor, TimeFrameCursor slaveCursor, SqlExecutionContext executionContext) throws SqlException {
            if (!isOpen) {
                isOpen = true;
                groupByAllocator.setMemoryTracker(executionContext.getMemoryTracker());
                groupByAllocator.reopen();
                if (asOfJoinMap != null) {
                    asOfJoinMap.setMemoryTracker(executionContext.getMemoryTracker());
                    asOfJoinMap.reopen();
                }
            }
            this.circuitBreaker = executionContext.getCircuitBreaker();
            if (slaveFilter != null) {
                isSlaveFilterInitialized = true;
                slaveFilter.init(slaveCursor, executionContext);
            }
            if (keyCheck != null) {
                keyCheck.init(masterCursor, executionContext);
            }
            slaveTimeFrameHelper.of(slaveCursor, executionContext.getMemoryTracker());

            // Initialize horizon timestamp iterator with master cursor
            Record recordB = masterCursor.getRecordB();
            horizonIterator.of(masterCursor, recordB, masterTimestampColumnIndex);

            // Initialize symbol table sources
            horizonJoinSymbolTableSource.of(masterCursor, slaveCursor);

            // Initialize symbol translating record
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.setMemoryTracker(executionContext.getMemoryTracker());
                symbolTranslatingRecord.initSources(masterCursor, slaveCursor);
            }

            // Initialize group by functions
            for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                groupByFunctions.getQuick(i).init(horizonJoinSymbolTableSource, executionContext);
            }

            // Reset value
            recordA.of(value);
            groupByFunctionsUpdater.updateEmpty(value);
            value.setNew(true);

            isValueBuilt = false;
            isExhausted = false;

            // Adopt master/slave last so an init() throw above can't double-free them via the getCursor() catch.
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
