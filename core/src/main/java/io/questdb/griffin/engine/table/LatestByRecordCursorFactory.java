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
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;

/**
 * Used only in the latest by over sub-query case.
 */
public class LatestByRecordCursorFactory extends AbstractRecordCursorFactory {

    private static final int RECORD_INDEX_VALUE_IDX = 0;
    private static final int TIMESTAMP_VALUE_IDX = 1;

    private final RecordSink recordSink;
    private final long rowIndexesInitialCapacity;
    private RecordCursorFactory base;
    private LatestByRecordCursor cursor;
    private DirectLongList rowIndexes;

    public LatestByRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordCursorFactory base,
            @NotNull RecordSink recordSink,
            @NotNull ColumnTypes columnTypes,
            int timestampIndex
    ) {
        super(base.getMetadata());
        this.base = base;
        this.recordSink = recordSink;
        Map latestByMap = null;
        try {
            ArrayColumnTypes mapValueTypes = new ArrayColumnTypes();
            mapValueTypes.add(RECORD_INDEX_VALUE_IDX, ColumnType.LONG);
            mapValueTypes.add(TIMESTAMP_VALUE_IDX, base.getMetadata().getColumnType(timestampIndex));
            // openOnInit=false: the cursor binds the per-query tracker and reopens the map in of(),
            // so the first allocation is charged to the per-query counter.
            latestByMap = MapFactory.createOrderedMap(configuration, columnTypes, mapValueTypes, false);
            this.cursor = new LatestByRecordCursor(latestByMap, timestampIndex);
            latestByMap = null; // cursor owns the map now
            this.rowIndexesInitialCapacity = configuration.getSqlLatestByRowCount();
            // keepClosed=true: rowIndexes is allocated lazily on the first reopen() under the bound tracker.
            this.rowIndexes = new DirectLongList(rowIndexesInitialCapacity, MemoryTag.NATIVE_LATEST_BY_LONG_LIST, true);
        } catch (Throwable th) {
            Misc.free(latestByMap);
            close();
            throw th;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            cursor.of(baseCursor, recordSink, rowIndexes, rowIndexesInitialCapacity, executionContext.getCircuitBreaker(), executionContext.getMemoryTracker());
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    // Unlike the light sibling, this cursor sorts the retained row indexes and then REPLAYS the
    // base cursor in base order, so it emits a subset of the base's rows in the base's own order -
    // and it keeps base.getMetadata() verbatim, designated timestamp included. Its scan direction
    // is therefore exactly the base's, and hard-coding FORWARD laundered a BACKWARD base into an
    // ascending claim: LatestBy [FORWARD] over HashJoinLight [BACKWARD] measured 199 of 199
    // adjacent steps descending and 199 of 200 ASOF invariant violations, against 0 and 0 over a
    // forward base. Every sibling wrapper (Filtered, Selected, Limit) already delegates.
    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return base.recordCursorSupportsRandomAccess();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("LatestBy");
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final LatestByRecordCursor cursor = this.cursor;
        this.cursor = null;
        final DirectLongList rowIndexes = this.rowIndexes;
        this.rowIndexes = null;
        Throwable failure = Misc.freeBestEffort(null, rowIndexes);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, base);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class LatestByRecordCursor implements RecordCursor {

        // contains <[latest_by columns...], [row index, timestamp column]> pairs
        private final Map latestByMap;
        private final int timestampIndex;
        private RecordCursor baseCursor;
        private Record baseRecord;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private long index = 0;
        private boolean isMapBuilt;
        private boolean isOpen;
        private RecordSink recordSink;
        private DirectLongList rowIndexes;
        private long rowIndexesCapacityThreshold;
        private long rowIndexesPos = 0;

        public LatestByRecordCursor(Map latestByMap, int timestampIndex) {
            this.latestByMap = latestByMap;
            this.timestampIndex = timestampIndex;
            this.isOpen = true;
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                baseCursor = Misc.free(baseCursor);
                // Free rowIndexes (and the map) here, under the per-query tracker bound in of(),
                // so the next cursor reallocates from zero against its own tracker.
                Misc.free(rowIndexes);
                latestByMap.close();
            }
        }

        @Override
        public Record getRecord() {
            return baseRecord;
        }

        @Override
        public Record getRecordB() {
            return baseCursor.getRecordB();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                buildMap();
                toTop();
                isMapBuilt = true;
            }

            if (rowIndexesPos == rowIndexes.size()) {
                return false;
            }

            final long nextIndex = rowIndexes.get(rowIndexesPos);
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (index++ == nextIndex) {
                    rowIndexesPos++;
                    return true;
                }
            }
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnIndex);
        }

        public void of(
                RecordCursor baseCursor,
                RecordSink recordSink,
                DirectLongList rowIndexes,
                long rowIndexesCapacityThreshold,
                SqlExecutionCircuitBreaker circuitBreaker,
                MemoryTracker memoryTracker
        ) {
            this.baseCursor = baseCursor;
            baseRecord = baseCursor.getRecord();
            isOpen = true;
            // Bind the per-query tracker before (re)allocating either the map (dominant allocator,
            // one entry per distinct key) or the rowIndexes list, so both are charged to the
            // per-query counter and freed against it at close.
            latestByMap.setMemoryTracker(memoryTracker);
            latestByMap.reopen();
            this.recordSink = recordSink;
            this.rowIndexes = rowIndexes;
            rowIndexes.setMemoryTracker(memoryTracker);
            rowIndexes.reopen();
            this.circuitBreaker = circuitBreaker;
            this.rowIndexesCapacityThreshold = rowIndexesCapacityThreshold;
            rowIndexesPos = 0;
            index = 0;
            isMapBuilt = false;
        }

        @Override
        public long preComputedStateSize() {
            return RecordCursor.fromBool(isMapBuilt) + baseCursor.preComputedStateSize();
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            baseCursor.recordAt(record, atRowId);
        }

        @Override
        public long size() {
            return isMapBuilt ? rowIndexes.size() : -1;
        }

        @Override
        public void toTop() {
            baseCursor.toTop();
            index = 0;
            rowIndexesPos = 0;
        }

        private void buildMap() {
            final Record baseRecord = baseCursor.getRecord();
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

                final MapKey key = latestByMap.withKey();
                recordSink.copy(baseRecord, key);
                final MapValue value = key.createValue();

                if (value.isNew()) {
                    value.putLong(RECORD_INDEX_VALUE_IDX, index);
                    value.putTimestamp(TIMESTAMP_VALUE_IDX, baseRecord.getTimestamp(timestampIndex));
                } else {
                    long prevTimestamp = value.getTimestamp(TIMESTAMP_VALUE_IDX);
                    long newTimestamp = baseRecord.getTimestamp(timestampIndex);
                    if (newTimestamp >= prevTimestamp) {
                        value.putLong(RECORD_INDEX_VALUE_IDX, index);
                        value.putTimestamp(TIMESTAMP_VALUE_IDX, newTimestamp);
                    }
                }

                index++;
            }

            // Copy row indexes into the long list.
            try (final RecordCursor mapCursor = latestByMap.getCursor()) {
                final MapRecord mapRecord = (MapRecord) mapCursor.getRecord();
                while (mapCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final MapValue value = mapRecord.getValue();
                    final long rowId = value.getLong(RECORD_INDEX_VALUE_IDX);
                    rowIndexes.add(rowId);
                }
            }

            // Sort the indexes, so that we can use them when iterating the base cursor.
            rowIndexes.sortAsUnsigned();
            // Map is no longer needed, deallocate native memory.
            latestByMap.close();
        }
    }
}
