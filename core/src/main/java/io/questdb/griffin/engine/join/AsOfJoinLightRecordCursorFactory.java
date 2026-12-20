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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.nullSlaveTimestamp;
import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;

public class AsOfJoinLightRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    private static final ArrayColumnTypes TYPES_VALUE = new ArrayColumnTypes();

    private final @Nullable Function keyCheck;
    private final RecordSink masterKeyCopier;
    private final RecordSink slaveKeyCopier;
    private final @Nullable SymbolJoinKeyMapping symbolJoinKeyMapping;
    private final long toleranceInterval;
    private AsOfLightJoinRecordCursor cursor;
    private @Nullable SymbolTranslatingRecord symbolTranslatingRecord;

    public AsOfJoinLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            RecordSink masterKeyCopier,
            RecordSink slaveKeyCopier,
            @Nullable SymbolJoinKeyMapping symbolJoinKeyMapping,
            int columnSplit,
            Plannable joinCondition,
            long toleranceInterval,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            @Nullable Function keyCheck
    ) {
        super(metadata, joinCondition, masterFactory, slaveFactory);
        this.keyCheck = keyCheck;
        this.symbolJoinKeyMapping = symbolJoinKeyMapping;
        Map joinKeyMap = null;
        try {
            this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                    ? new SymbolTranslatingRecord(configuration, masterFactory.getMetadata().getColumnCount(), masterSymbolKeyColumnIndices, slaveSymbolKeyColumnIndices)
                    : null;
            this.masterKeyCopier = masterKeyCopier;
            this.slaveKeyCopier = slaveKeyCopier;
            this.toleranceInterval = toleranceInterval;

            joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, TYPES_VALUE, false, false);
            this.cursor = new AsOfLightJoinRecordCursor(
                    columnSplit,
                    joinKeyMap,
                    NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                    masterFactory.getMetadata().getTimestampIndex(),
                    slaveFactory.getMetadata().getTimestampIndex(),
                    masterFactory.getMetadata().getTimestampType(),
                    slaveFactory.getMetadata().getTimestampType()
            );
        } catch (Throwable th) {
            Misc.free(joinKeyMap, th);
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor masterCursor = masterFactory.getCursor(executionContext);
        RecordCursor slaveCursor = null;
        try {
            slaveCursor = slaveFactory.getCursor(executionContext);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
            cursor.of(masterCursor, slaveCursor, executionContext);
        } catch (Throwable ex) {
            Misc.free(masterCursor);
            Misc.free(slaveCursor);
            // of() binds the per-query tracker and reopens the join map before it can throw;
            // close() frees it under that tracker and resets isOpen so the factory is reusable.
            Misc.free(cursor);
            throw ex;
        }
        return cursor;
    }

    @Override
    public int getScanDirection() {
        return masterFactory.getScanDirection();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("AsOf Join Light");
        sink.attr("condition").val(joinCondition);
        sink.optAttr("keyCheck", keyCheck, masterFactory);
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final AsOfLightJoinRecordCursor cursor = this.cursor;
        this.cursor = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
        failure = Misc.freeBestEffort(failure, keyCheck);
        CairoException.rethrowCleanupFailure(failure);
    }

    private class AsOfLightJoinRecordCursor extends AbstractJoinCursor {
        private final Map joinKeyToRowId;
        private final int masterTimestampIndex;
        private final long masterTimestampScale;
        private final OuterJoinRecord record;
        private final int slaveTimestampIndex;
        private final long slaveTimestampScale;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isOpen;
        private long lastSlaveRowID = Long.MIN_VALUE;
        private Record masterRecord;
        private Record slaveRecord;
        private long slaveTimestamp = Long.MIN_VALUE;

        public AsOfLightJoinRecordCursor(
                int columnSplit,
                Map joinKeyToRowId,
                Record nullRecord,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType
        ) {
            super(columnSplit);
            record = new OuterJoinRecord(columnSplit, nullRecord);
            this.joinKeyToRowId = joinKeyToRowId;
            this.masterTimestampIndex = masterTimestampIndex;
            this.slaveTimestampIndex = slaveTimestampIndex;
            isOpen = false;
            if (masterTimestampType == slaveTimestampType) {
                masterTimestampScale = slaveTimestampScale = 1L;
            } else {
                masterTimestampScale = ColumnType.getTimestampDriver(masterTimestampType).toNanosScale();
                slaveTimestampScale = ColumnType.getTimestampDriver(slaveTimestampType).toNanosScale();
            }
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            masterCursor.calculateSize(circuitBreaker, counter);
        }

        @Override
        protected boolean isSlaveNullExtended() {
            return true;
        }

        @Override
        public void close() {
            Throwable failure = null;
            if (isOpen) {
                isOpen = false;
                failure = Misc.freeBestEffort(null, joinKeyToRowId);
                failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
                failure = Misc.freeBestEffort(failure, symbolJoinKeyMapping);
                try {
                    super.close();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                failure = Function.cursorClosedBestEffort(failure, keyCheck);
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (masterCursor.hasNext()) {
                final long masterTimestamp = scaleTimestamp(masterRecord.getTimestamp(masterTimestampIndex), masterTimestampScale);
                final long minSlaveTimestamp = toleranceInterval == Numbers.LONG_NULL ? Long.MIN_VALUE : masterTimestamp - toleranceInterval;
                MapKey key;
                MapValue value;
                long slaveTimestamp = this.slaveTimestamp;
                long slaveRowID = this.lastSlaveRowID;
                if (slaveTimestamp <= masterTimestamp) {
                    if (lastSlaveRowID != Numbers.LONG_NULL) {
                        slaveCursor.recordAt(slaveRecord, lastSlaveRowID);
                        slaveTimestamp = scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                        if (slaveTimestamp >= minSlaveTimestamp) {
                            key = joinKeyToRowId.withKey();
                            key.put(slaveRecord, slaveKeyCopier);
                            value = key.createValue();
                            value.putLong(0, lastSlaveRowID);
                        }
                    } else {
                        if (!hasFirstSlaveRow(masterTimestamp, minSlaveTimestamp)) {
                            record.hasSlave(false);
                            return true;
                        }
                        slaveTimestamp = this.slaveTimestamp;
                        slaveRowID = this.lastSlaveRowID;
                    }

                    // NOTE: unlike full fat ASOF JOIN, we don't evacuate joinKeyMap here.
                    // Reasoning: The joinKeyMap here contains only rowNo, so evacuation
                    // would require to dereference rowNo to record to get a timestamp
                    // to decide whether to keep the record or not. This could be expensive.
                    // Given map values are just row IDs, I decided not to evacuate
                    // maps in Light ASOF JOINs

                    final Record rec = slaveCursor.getRecord();
                    while (slaveCursor.hasNext()) {
                        slaveTimestamp = scaleTimestamp(rec.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                        slaveRowID = rec.getRowId();
                        if (slaveTimestamp <= masterTimestamp) {
                            if (slaveTimestamp >= minSlaveTimestamp) {
                                key = joinKeyToRowId.withKey();
                                key.put(rec, slaveKeyCopier);
                                value = key.createValue();
                                value.putLong(0, rec.getRowId());
                            }
                        } else {
                            break;
                        }
                    }

                    // now we have dangling slave record, which we need to hold on to
                    this.slaveTimestamp = slaveTimestamp;
                    this.lastSlaveRowID = slaveRowID;
                }

                if (keyCheck != null && !keyCheck.getBool(masterRecord)) {
                    record.hasSlave(false);
                    return true;
                }
                key = joinKeyToRowId.withKey();
                // Use the translating record (if available) so that getInt() on symbol
                // key columns returns slave symbol IDs for integer-based map lookup.
                if (symbolTranslatingRecord != null) {
                    symbolTranslatingRecord.resetNonExistentKeyFlag();
                    key.put(symbolTranslatingRecord, masterKeyCopier);
                    // Skip map probe when master symbol keys don't exist in slave.
                    if (symbolTranslatingRecord.hadNonExistentKey()) {
                        record.hasSlave(false);
                        return true;
                    }
                } else {
                    key.put(masterRecord, masterKeyCopier);
                }

                value = key.findValue();
                if (value != null) {
                    slaveCursor.recordAt(slaveRecord, value.getLong(0));
                    slaveTimestamp = scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                    record.hasSlave(slaveTimestamp >= minSlaveTimestamp);
                } else {
                    record.hasSlave(false);
                }

                return true;
            }
            return false;
        }

        @Override
        public boolean isSizeCheap() {
            return masterCursor == null || masterCursor.isSizeCheap();
        }

        @Override
        public long preComputedStateSize() {
            return masterCursor.preComputedStateSize() + slaveCursor.preComputedStateSize();
        }

        @Override
        public long size() {
            return masterCursor.size();
        }

        @Override
        public long sizeEstimate() {
            return masterCursor != null ? masterCursor.sizeEstimate() : -1;
        }

        @Override
        public long sizeUpperBound() {
            return masterCursor != null ? masterCursor.sizeUpperBound() : -1;
        }

        @Override
        public void toTop() {
            joinKeyToRowId.clear();
            slaveTimestamp = Long.MIN_VALUE;
            lastSlaveRowID = Long.MIN_VALUE;
            masterCursor.toTop();
            slaveCursor.toTop();
            if (keyCheck != null) {
                keyCheck.toTop();
            }
        }

        /**
         * Reads the first slave row and keeps it, false when there is none at or before the master row.
         */
        private boolean hasFirstSlaveRow(long masterTimestamp, long minSlaveTimestamp) {
            if (!slaveCursor.hasNext()) {
                return false;
            }
            final Record rec = slaveCursor.getRecord();
            slaveTimestamp = scaleTimestamp(rec.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
            if (slaveTimestamp == Numbers.LONG_NULL) {
                throw nullSlaveTimestamp();
            }
            lastSlaveRowID = rec.getRowId();
            if (slaveTimestamp > masterTimestamp) {
                return false;
            }
            if (slaveTimestamp >= minSlaveTimestamp) {
                final MapKey key = joinKeyToRowId.withKey();
                key.put(rec, slaveKeyCopier);
                key.createValue().putLong(0, lastSlaveRowID);
            }
            return true;
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) throws SqlException {
            if (!isOpen) {
                isOpen = true;
                joinKeyToRowId.setMemoryTracker(executionContext.getMemoryTracker());
                joinKeyToRowId.reopen();
                if (symbolJoinKeyMapping != null) {
                    symbolJoinKeyMapping.setMemoryTracker(executionContext.getMemoryTracker());
                    symbolJoinKeyMapping.reopen();
                }
            }
            this.circuitBreaker = executionContext.getCircuitBreaker();
            if (keyCheck != null) {
                keyCheck.init(masterCursor, executionContext);
            }
            if (symbolJoinKeyMapping != null) {
                symbolJoinKeyMapping.of(slaveCursor);
            }
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.setMemoryTracker(executionContext.getMemoryTracker());
                symbolTranslatingRecord.initSources(masterCursor, slaveCursor);
            }
            slaveTimestamp = Long.MIN_VALUE;
            lastSlaveRowID = Long.MIN_VALUE;
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
            masterRecord = masterCursor.getRecord();
            slaveRecord = slaveCursor.getRecordB();
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(masterRecord);
            }
            record.of(masterRecord, slaveRecord);
        }
    }

    static {
        TYPES_VALUE.add(ColumnType.LONG);
    }
}
