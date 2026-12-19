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
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.RecordChain;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;

/**
 * LATEST BY over a sub-query: reads the input once and copies each row, reading each of its values once, so the
 * winners hold the values they were chosen with even when reading the input again would compute others. It emits the
 * winners in input order. The copies of rows that do not win go once they outnumber the winners.
 */
public class LatestByRecordCursorFactory extends AbstractRecordCursorFactory {

    private static final int CHAIN_OFFSET_VALUE_IDX = 0;
    private static final int MIN_COMPACTED_ROWS = 1024;
    private static final int TIMESTAMP_VALUE_IDX = 1;

    private final long rowOffsetsInitialCapacity;
    private RecordCursorFactory base;
    private LatestByRecordCursor cursor;
    private DirectLongList rowOffsets;
    private DirectLongList spareOffsets;

    public LatestByRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordCursorFactory base,
            @NotNull RecordSink keySink,
            @NotNull ColumnTypes keyTypes,
            int timestampIndex
    ) {
        this(configuration, base, keySink, createRowSink(configuration, base), keyTypes, timestampIndex);
    }

    /**
     * {@code keySink} copies the keys of a row into a map of {@code keyTypes}; {@code rowSink} copies the whole row.
     */
    public LatestByRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordCursorFactory base,
            @NotNull RecordSink keySink,
            @NotNull RecordSink rowSink,
            @NotNull ColumnTypes keyTypes,
            int timestampIndex
    ) {
        super(base.getMetadata());
        this.base = base;
        Map latestByMap = null;
        RecordChain rows = null;
        RecordChain spareRows = null;
        try {
            ArrayColumnTypes mapValueTypes = new ArrayColumnTypes();
            mapValueTypes.add(CHAIN_OFFSET_VALUE_IDX, ColumnType.LONG);
            mapValueTypes.add(TIMESTAMP_VALUE_IDX, base.getMetadata().getColumnType(timestampIndex));
            // openOnInit=false: the cursor binds the per-query tracker and reopens the map in of(),
            // so the first allocation is charged to the per-query counter.
            latestByMap = MapFactory.createOrderedMap(configuration, keyTypes, mapValueTypes, false);
            rows = newChain(configuration, base.getMetadata(), rowSink);
            spareRows = newChain(configuration, base.getMetadata(), rowSink);
            this.cursor = new LatestByRecordCursor(latestByMap, rows, spareRows, keySink, timestampIndex);
            latestByMap = null; // cursor owns the map and the chains now
            rows = null;
            spareRows = null;
            this.rowOffsetsInitialCapacity = configuration.getSqlLatestByRowCount();
            // keepClosed=true: the lists are allocated lazily on the first reopen() under the bound tracker.
            this.rowOffsets = new DirectLongList(rowOffsetsInitialCapacity, MemoryTag.NATIVE_LATEST_BY_LONG_LIST, true);
            this.spareOffsets = new DirectLongList(rowOffsetsInitialCapacity, MemoryTag.NATIVE_LATEST_BY_LONG_LIST, true);
        } catch (Throwable th) {
            Misc.free(latestByMap);
            Misc.free(rows);
            Misc.free(spareRows);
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
            cursor.of(baseCursor, rowOffsets, spareOffsets, executionContext.getCircuitBreaker(), executionContext.getMemoryTracker());
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    @Override
    public boolean isRewindRecomputing() {
        return false;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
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

    private static RecordSink createRowSink(CairoConfiguration configuration, RecordCursorFactory base) {
        try {
            final RecordMetadata metadata = base.getMetadata();
            final EntityColumnFilter filter = new EntityColumnFilter();
            filter.of(metadata.getColumnCount());
            return RecordSinkFactory.getInstance(configuration, new BytecodeAssembler(), metadata, filter);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
    }

    private static RecordChain newChain(CairoConfiguration configuration, ColumnTypes columnTypes, RecordSink rowSink) {
        return new RecordChain(
                columnTypes,
                rowSink,
                configuration.getSqlHashJoinLightValuePageSize(),
                configuration.getSqlHashJoinValuePageSize(),
                configuration.getSqlHashJoinValueMaxPages()
        );
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final LatestByRecordCursor cursor = this.cursor;
        this.cursor = null;
        final DirectLongList rowOffsets = this.rowOffsets;
        this.rowOffsets = null;
        final DirectLongList spareOffsets = this.spareOffsets;
        this.spareOffsets = null;
        Throwable failure = Misc.freeBestEffort(null, rowOffsets);
        failure = Misc.freeBestEffort(failure, spareOffsets);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, base);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class LatestByRecordCursor implements NoRandomAccessRecordCursor {
        // contains <[latest_by columns...], [chain offset of the copied row, timestamp column]> pairs
        private final Map latestByMap;
        private final RecordSink keySink;
        private final Record record;
        private final RecordChain rows;
        private final RecordChain spareRows;
        private final int timestampIndex;
        private RecordCursor baseCursor;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private long compactionThreshold;
        private boolean isMapBuilt;
        private boolean isOpen;
        private long rowCount;
        private DirectLongList rowOffsets;
        private long rowOffsetsPos;
        private DirectLongList spareOffsets;

        public LatestByRecordCursor(Map latestByMap, RecordChain rows, RecordChain spareRows, RecordSink keySink, int timestampIndex) {
            this.latestByMap = latestByMap;
            this.rows = rows;
            this.spareRows = spareRows;
            this.keySink = keySink;
            this.timestampIndex = timestampIndex;
            this.record = rows.getRecord();
            this.isOpen = true;
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                baseCursor = Misc.free(baseCursor);
                // Free the lists, the chains and the map here, under the per-query tracker bound in of(),
                // so the next cursor reallocates from zero against its own tracker.
                Misc.free(rowOffsets);
                Misc.free(spareOffsets);
                rows.close();
                spareRows.close();
                latestByMap.close();
            }
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                buildMap();
                isMapBuilt = true;
            }
            if (rowOffsetsPos == rowOffsets.size()) {
                return false;
            }
            rows.recordAt(record, rowOffsets.get(rowOffsetsPos++));
            return true;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnIndex);
        }

        public void of(
                RecordCursor baseCursor,
                DirectLongList rowOffsets,
                DirectLongList spareOffsets,
                SqlExecutionCircuitBreaker circuitBreaker,
                MemoryTracker memoryTracker
        ) {
            this.baseCursor = baseCursor;
            isOpen = true;
            // Bind the per-query tracker before (re)allocating the map, the chains and the lists, so all of them
            // are charged to the per-query counter and freed against it at close.
            latestByMap.setMemoryTracker(memoryTracker);
            latestByMap.reopen();
            rows.setMemoryTracker(memoryTracker);
            rows.clear();
            spareRows.setMemoryTracker(memoryTracker);
            spareRows.clear();
            rows.setSymbolTableResolver(baseCursor);
            spareRows.setSymbolTableResolver(baseCursor);
            this.rowOffsets = rowOffsets;
            rowOffsets.setMemoryTracker(memoryTracker);
            rowOffsets.reopen();
            this.spareOffsets = spareOffsets;
            spareOffsets.setMemoryTracker(memoryTracker);
            spareOffsets.reopen();
            this.circuitBreaker = circuitBreaker;
            rowOffsetsPos = 0;
            rowCount = 0;
            compactionThreshold = MIN_COMPACTED_ROWS;
            isMapBuilt = false;
        }

        @Override
        public long preComputedStateSize() {
            return RecordCursor.fromBool(isMapBuilt) + baseCursor.preComputedStateSize();
        }

        @Override
        public long size() {
            return isMapBuilt ? rowOffsets.size() : -1;
        }

        @Override
        public void toTop() {
            rowOffsetsPos = 0;
        }

        private void buildMap() {
            final Record baseRecord = baseCursor.getRecord();
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                // The key and the timestamp come from the copy, which reads every value of the row once.
                final long offset = rows.put(baseRecord, -1);
                rows.recordAt(record, offset);
                final MapKey key = latestByMap.withKey();
                keySink.copy(record, key);
                final MapValue value = key.createValue();
                final long timestamp = record.getTimestamp(timestampIndex);
                if (value.isNew() || timestamp >= value.getTimestamp(TIMESTAMP_VALUE_IDX)) {
                    value.putLong(CHAIN_OFFSET_VALUE_IDX, offset);
                    value.putTimestamp(TIMESTAMP_VALUE_IDX, timestamp);
                }
                if (++rowCount == compactionThreshold) {
                    compact();
                }
            }
            collectWinners(rowOffsets);
            // the chain offsets grow with the input, so their order is the input order of the winners
            rowOffsets.sortAsUnsigned();
            // Map is no longer needed, deallocate native memory.
            latestByMap.close();
        }

        private void collectWinners(DirectLongList offsets) {
            offsets.clear();
            try (RecordCursor mapCursor = latestByMap.getCursor()) {
                final MapRecord mapRecord = (MapRecord) mapCursor.getRecord();
                while (mapCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    offsets.add(mapRecord.getValue().getLong(CHAIN_OFFSET_VALUE_IDX));
                }
            }
        }

        // Drops the copies of rows that do not win: copies the winners, in input order, to the spare chain and back.
        private void compact() {
            collectWinners(rowOffsets);
            rowOffsets.sortAsUnsigned();
            spareRows.clear();
            spareOffsets.clear();
            for (long i = 0, n = rowOffsets.size(); i < n; i++) {
                rows.recordAt(record, rowOffsets.get(i));
                spareOffsets.add(spareRows.put(record, -1));
            }
            rows.clear();
            final Record spareRecord = spareRows.getRecord();
            for (long i = 0, n = spareOffsets.size(); i < n; i++) {
                spareRows.recordAt(spareRecord, spareOffsets.get(i));
                spareOffsets.set(i, rows.put(spareRecord, -1));
            }
            spareRows.clear();
            try (RecordCursor mapCursor = latestByMap.getCursor()) {
                final MapRecord mapRecord = (MapRecord) mapCursor.getRecord();
                while (mapCursor.hasNext()) {
                    final MapValue value = mapRecord.getValue();
                    final long index = rowOffsets.binarySearch(value.getLong(CHAIN_OFFSET_VALUE_IDX), Vect.BIN_SEARCH_SCAN_UP);
                    value.putLong(CHAIN_OFFSET_VALUE_IDX, spareOffsets.get(index));
                }
            }
            rowCount = rowOffsets.size();
            compactionThreshold = Math.max(MIN_COMPACTED_ROWS, 2 * rowCount);
        }
    }
}
