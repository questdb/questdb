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
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.RecordIdSink;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.CompressedOffsets;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.JoinContext;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Same as HashOuterJoinLightRecordCursorFactory but with added filtering (for non-equality
 * or complex join conditions that use functions).
 */
public class HashOuterJoinFilteredLightRecordCursorFactory extends AbstractJoinRecordCursorFactory implements OuterJoinRecordSource {

    private final int columnSplit;
    private final JoinSymbolTableSource filterSymbolTableSource;
    // true when SqlOptimiser promoted join keys from a later INNER join or WHERE predicate
    private final boolean isImpliedKey;
    // the filter reads no slave column, so the cursor evaluates it once per master row
    private final boolean isMasterOnlyFilter;
    // the filter reads no master column, so the implied-key cursor evaluates slave existence once during build
    private final boolean isSlaveOnlyFilter;
    private final int joinType;
    private final RecordSink masterKeySink;
    private final int @Nullable [] masterNullKeyColIndices;
    private final int @Nullable [] masterNullKeyColTypes;
    private final int @Nullable [] masterSymbolKeyColumnIndices;
    private final boolean preservesScanOrder;
    private final RecordSink slaveKeySink;
    private final int @Nullable [] slaveSymbolKeyColumnIndices;
    private final @Nullable CoalescedTagSpec coalescedTagSpec;
    private AbstractHashOuterJoinLightRecordCursor cursor;
    private Function filter;
    private @Nullable ObjList<JoinKeyFilter> joinKeyFilters;
    private Map joinKeyMap;
    private @Nullable ObjList<JoinKeyFilter> masterOnlyJoinKeyFilters;
    private Map matchIdsMap;
    private LongChain slaveChain;
    private @Nullable SymbolTranslatingRecord symbolTranslatingRecord;

    public HashOuterJoinFilteredLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // this expected to be just INT + optional BOOLEAN, we store chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            int columnSplit,
            @NotNull Function filter,
            boolean isMasterOnlyFilter,
            boolean isSlaveOnlyFilter,
            int @Nullable [] masterNullKeyColIndices,
            int @Nullable [] masterNullKeyColTypes,
            JoinContext joinContext,
            int joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices
    ) {
        this(
                configuration,
                metadata,
                masterFactory,
                slaveFactory,
                joinColumnTypes,
                valueTypes,
                masterKeySink,
                slaveKeySink,
                columnSplit,
                filter,
                isMasterOnlyFilter,
                isSlaveOnlyFilter,
                masterNullKeyColIndices,
                masterNullKeyColTypes,
                joinContext,
                joinType,
                masterSymbolKeyColumnIndices,
                slaveSymbolKeyColumnIndices,
                true
        );
    }

    public HashOuterJoinFilteredLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // this expected to be just INT + optional BOOLEAN, we store chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            int columnSplit,
            @NotNull Function filter,
            boolean isMasterOnlyFilter,
            boolean isSlaveOnlyFilter,
            int @Nullable [] masterNullKeyColIndices,
            int @Nullable [] masterNullKeyColTypes,
            JoinContext joinContext,
            int joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            boolean preservesScanOrder
    ) {
        this(
                configuration,
                metadata,
                masterFactory,
                slaveFactory,
                joinColumnTypes,
                valueTypes,
                masterKeySink,
                slaveKeySink,
                columnSplit,
                filter,
                isMasterOnlyFilter,
                isSlaveOnlyFilter,
                masterNullKeyColIndices,
                masterNullKeyColTypes,
                joinContext,
                joinType,
                masterSymbolKeyColumnIndices,
                slaveSymbolKeyColumnIndices,
                preservesScanOrder,
                null
        );
    }

    public HashOuterJoinFilteredLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // this expected to be just INT + optional BOOLEAN, we store chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            int columnSplit,
            @NotNull Function filter,
            boolean isMasterOnlyFilter,
            boolean isSlaveOnlyFilter,
            int @Nullable [] masterNullKeyColIndices,
            int @Nullable [] masterNullKeyColTypes,
            JoinContext joinContext,
            int joinType,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            boolean preservesScanOrder,
            @Nullable CoalescedTagSpec tagSpec
    ) {
        super(metadata, joinContext, masterFactory, slaveFactory);
        this.isMasterOnlyFilter = isMasterOnlyFilter;
        this.isSlaveOnlyFilter = isSlaveOnlyFilter;
        this.isImpliedKey = masterNullKeyColIndices != null;
        assert !isImpliedKey || (masterNullKeyColTypes != null && masterNullKeyColIndices.length == masterNullKeyColTypes.length && masterNullKeyColIndices.length > 0);
        this.masterNullKeyColIndices = masterNullKeyColIndices;
        this.masterNullKeyColTypes = masterNullKeyColTypes;
        this.masterSymbolKeyColumnIndices = masterSymbolKeyColumnIndices;
        this.preservesScanOrder = preservesScanOrder;
        this.slaveSymbolKeyColumnIndices = slaveSymbolKeyColumnIndices;
        this.coalescedTagSpec = tagSpec;
        this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                ? new SymbolTranslatingRecord(
                configuration,
                Math.max(masterFactory.getMetadata().getColumnCount(), slaveFactory.getMetadata().getColumnCount()),
                masterSymbolKeyColumnIndices.length
        )
                : null;
        try {
            this.masterKeySink = masterKeySink;
            this.slaveKeySink = slaveKeySink;
            this.joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
            this.slaveChain = new LongChain(configuration.getSqlHashJoinLightValuePageSize(), configuration.getSqlHashJoinLightValueMaxPages(), true);
            this.columnSplit = columnSplit;
            this.joinType = joinType;
            if (joinType != IQueryModel.JOIN_LEFT_OUTER) {
                matchIdsMap = MapFactory.createUnorderedMap(configuration, RecordIdSink.RECORD_ID_COLUMN_TYPE, ArrayColumnTypes.EMPTY, false, false);
            }
            this.filter = filter;
            this.filterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public void addJoinKeyFilter(@NotNull JoinKeyFilter filter, boolean isMasterOnly) {
        assert isImpliedKey;
        if (joinKeyFilters == null) {
            joinKeyFilters = new ObjList<>(2);
        }
        joinKeyFilters.add(filter);
        if (isMasterOnly) {
            if (masterOnlyJoinKeyFilters == null) {
                masterOnlyJoinKeyFilters = new ObjList<>(2);
            }
            masterOnlyJoinKeyFilters.add(filter);
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER && masterFactory.followedOrderByAdvice();
    }

    public int getColumnSplit() {
        return columnSplit;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor == null) {
            if (isImpliedKey) {
                cursor = new ImpliedKeyHashOuterJoinLightRecordCursor(
                        columnSplit,
                        NullRecordFactory.getInstance(masterFactory.getMetadata()),
                        NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                        joinKeyMap,
                        matchIdsMap,
                        slaveChain
                );
            } else {
                switch (joinType) {
                    case IQueryModel.JOIN_LEFT_OUTER:
                        cursor = new HashLeftOuterJoinLightRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                                joinKeyMap,
                                slaveChain

                        );
                        break;
                    case IQueryModel.JOIN_RIGHT_OUTER:
                        cursor = new HashRightOuterJoinLightRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(masterFactory.getMetadata()),
                                joinKeyMap,
                                matchIdsMap,
                                slaveChain
                        );
                        break;
                    case IQueryModel.JOIN_FULL_OUTER:
                        cursor = new HashFullOuterJoinLightRecordCursor(
                                columnSplit,
                                NullRecordFactory.getInstance(masterFactory.getMetadata()),
                                NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                                joinKeyMap,
                                matchIdsMap,
                                slaveChain
                        );
                        break;
                    default:
                        assert false : "invalid join type " + joinType;
                }
            }
            this.joinKeyMap = null;
            this.slaveChain = null;
            this.matchIdsMap = null;
        }

        RecordCursor slaveCursor = slaveFactory.getCursor(executionContext);
        RecordCursor masterCursor = null;
        try {
            masterCursor = masterFactory.getCursor(executionContext);
            if (joinType == IQueryModel.JOIN_FULL_OUTER && !isImpliedKey) {
                boolean swapped = false;
                if (masterFactory.recordCursorSupportsRandomAccess()) {
                    long masterSize = masterCursor.sizeEstimate();
                    long slaveSize = slaveCursor.sizeEstimate();

                    if (masterSize > 0 && slaveSize > 0 && masterSize < slaveSize) {
                        RecordCursor temp = masterCursor;
                        masterCursor = slaveCursor;
                        slaveCursor = temp;
                        swapped = true;
                    }
                }
                if (swapped) {
                    slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                    ((HashFullOuterJoinLightRecordCursor) cursor).of(masterCursor, slaveCursor, executionContext, true);
                    return cursor;
                }
            }
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext);
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor);
            Misc.free(masterCursor);
            // of() binds the per-query tracker and reopens the slave chain, join map and match-ids map
            // before it can throw; close() frees them under that tracker and resets isOpen for reuse.
            Misc.free(cursor);
            throw e;
        }
    }

    // The record of the RIGHT or FULL join's cursor, see OuterJoinNullCheck.
    @Override
    public @Nullable Record getOuterJoinRecord() {
        return cursor != null ? cursor.getRecord() : null;
    }

    @Override
    public int getScanDirection() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER ? masterFactory.getScanDirection() : SCAN_DIRECTION_OTHER;
    }

    @Override
    public @Nullable RecordCursorFactory getTailWindowBase() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER && filter.isStableWithinExecution() ? masterFactory : null;
    }

    @Override
    public boolean isTailWindowBlocking() {
        return preservesScanOrder && joinType == IQueryModel.JOIN_LEFT_OUTER;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Hash ").val(outerJoinTypeToString(joinType)).val(" Outer Join Light");
        sink.optAttr("condition", joinContext);
        if (isImpliedKey) {
            sink.attr("impliedKey").val(true);
        }
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.attr("filter").val(filter);
        sink.child(masterFactory);
        sink.child("Hash", slaveFactory);
    }

    static boolean hasColumnTypeTag(int[] colTypes, int tag) {
        for (int colType : colTypes) {
            if (ColumnType.tagOf(colType) == tag) {
                return true;
            }
        }
        return false;
    }

    // Returns true when every implied key column of record equals the NULL-extension value of its
    // type (NULL for nullable types, 0/false for BYTE/SHORT/CHAR/BOOLEAN). Covers every key type
    // accepted by SqlOptimiser.isFilterEqualToKeyMatch() and isDerivedOuterJoinKeyEligible().
    // FLOAT and DOUBLE compare raw NaN bits to match DoubleConstant.NULL / FloatConstant.NULL
    // written into joinKeyMap by OrderedMap.
    static boolean isNullKey(
            Record record,
            int[] colIndices,
            int[] colTypes,
            @Nullable Decimal128 decimal128,
            @Nullable Decimal256 decimal256
    ) {
        for (int i = 0, n = colIndices.length; i < n; i++) {
            final int col = colIndices[i];
            final boolean isNull = switch (ColumnType.tagOf(colTypes[i])) {
                case ColumnType.BOOLEAN -> !record.getBool(col);
                case ColumnType.BYTE -> record.getByte(col) == 0;
                case ColumnType.SHORT -> record.getShort(col) == 0;
                case ColumnType.CHAR -> record.getChar(col) == 0;
                case ColumnType.INT -> record.getInt(col) == Numbers.INT_NULL;
                case ColumnType.LONG -> record.getLong(col) == Numbers.LONG_NULL;
                case ColumnType.DATE -> record.getDate(col) == Numbers.LONG_NULL;
                case ColumnType.TIMESTAMP -> record.getTimestamp(col) == Numbers.LONG_NULL;
                case ColumnType.FLOAT ->
                        Float.floatToRawIntBits(record.getFloat(col)) == Float.floatToRawIntBits(Float.NaN);
                case ColumnType.DOUBLE ->
                        Double.doubleToRawLongBits(record.getDouble(col)) == Double.doubleToRawLongBits(Double.NaN);
                case ColumnType.SYMBOL -> record.getSymA(col) == null;
                case ColumnType.STRING -> record.getStrA(col) == null;
                case ColumnType.VARCHAR -> record.getVarcharA(col) == null;
                case ColumnType.UUID, ColumnType.LONG128 -> record.getLong128Lo(col) == Numbers.LONG_NULL
                        && record.getLong128Hi(col) == Numbers.LONG_NULL;
                case ColumnType.IPv4 -> record.getIPv4(col) == Numbers.IPv4_NULL;
                case ColumnType.LONG256 -> Long256Impl.isNull(record.getLong256A(col));
                case ColumnType.GEOBYTE -> record.getGeoByte(col) == GeoHashes.BYTE_NULL;
                case ColumnType.GEOSHORT -> record.getGeoShort(col) == GeoHashes.SHORT_NULL;
                case ColumnType.GEOINT -> record.getGeoInt(col) == GeoHashes.INT_NULL;
                case ColumnType.GEOLONG -> record.getGeoLong(col) == GeoHashes.NULL;
                case ColumnType.DECIMAL8 -> record.getDecimal8(col) == Decimals.DECIMAL8_NULL;
                case ColumnType.DECIMAL16 -> record.getDecimal16(col) == Decimals.DECIMAL16_NULL;
                case ColumnType.DECIMAL32 -> record.getDecimal32(col) == Decimals.DECIMAL32_NULL;
                case ColumnType.DECIMAL64 -> record.getDecimal64(col) == Decimals.DECIMAL64_NULL;
                case ColumnType.DECIMAL128 -> {
                    assert decimal128 != null;
                    record.getDecimal128(col, decimal128);
                    yield decimal128.isNull();
                }
                case ColumnType.DECIMAL256 -> {
                    assert decimal256 != null;
                    record.getDecimal256(col, decimal256);
                    yield decimal256.isNull();
                }
                default ->
                        throw new AssertionError("unexpected implied outer join key type: " + ColumnType.nameOf(colTypes[i]));
            };
            if (!isNull) {
                return false;
            }
        }
        return true;
    }

    protected static CharSequence outerJoinTypeToString(int joinType) {
        return switch (joinType) {
            case IQueryModel.JOIN_LEFT_OUTER -> "Left";
            case IQueryModel.JOIN_RIGHT_OUTER -> "Right";
            case IQueryModel.JOIN_FULL_OUTER -> "Full";
            default -> "Unknown";
        };
    }

    @Override
    protected void _close() {
        final AbstractHashOuterJoinLightRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        final Map joinKeyMap = this.joinKeyMap;
        this.joinKeyMap = null;
        final Map matchIdsMap = this.matchIdsMap;
        this.matchIdsMap = null;
        final LongChain slaveChain = this.slaveChain;
        this.slaveChain = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, joinKeyMap);
        failure = Misc.freeBestEffort(failure, slaveChain);
        if (matchIdsMap != joinKeyMap) {
            failure = Misc.freeBestEffort(failure, matchIdsMap);
        }
        failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
        CairoException.rethrowCleanupFailure(failure);
    }

    // The cursors call this from close() to release what filter.init() built. _close() nulls the
    // filter before it closes the cursor.
    private void filterCursorClosed() {
        if (filter != null) {
            filter.cursorClosed();
        }
    }

    private class HashFullOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private final Map matchIdsMap;
        private final FullOuterJoinRecord record;
        // Tells the master scan from the sweep of unmatched slave rows. record.hasMaster() cannot:
        // when the sides are swapped, it reports the slave side, which the sweep keeps present.
        private boolean isScanningMaster;
        private MapRecordCursor mapCursor;
        private RecordSink masterCursorSink;
        private RecordSink slaveCursorSink;
        private boolean swapped;

        public HashFullOuterJoinLightRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                Map matchIdsMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec, true);
            record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            this.matchIdsMap = matchIdsMap;
            isOpen = false;
        }

        @Override
        public void close() {
            if (isOpen) {
                matchIdsMap.close();
            }
            super.close();
            mapCursor = Misc.free(mapCursor);
            filterCursorClosed();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (tagSpec != null && columnIndex >= tagSpec.getTagBase()) {
                return getCoalescedTagSymbolTable(columnIndex - tagSpec.getTagBase());
            }
            if (columnIndex < columnSplit) {
                RecordCursor cursor = swapped ? slaveCursor : masterCursor;
                return cursor.getSymbolTable(columnIndex);
            } else {
                RecordCursor cursor = swapped ? masterCursor : slaveCursor;
                return cursor.getSymbolTable(columnIndex - columnSplit);
            }
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveCursorSink, slaveChain, keyRecord);
                isMapBuilt = true;
                hasMaster(true);
                isScanningMaster = true;
            }

            if (slaveChainCursor != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    if (isScanningMaster) {
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    } else {
                        MapKey keys = matchIdsMap.withKey();
                        keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                        if (keys.findValue() == null) {
                            return true;
                        }
                    }
                }
                slaveChainCursor = null;
            }

            if (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterCursorSink);
                MapValue value = key.findValue();
                if (value != null) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    while (slaveChainCursor.hasNext()) {
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        hasSlave(true);
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    }
                }
                slaveChainCursor = null;
                hasSlave(false);
                return true;
            }

            hasMaster(false);
            hasSlave(true);
            isScanningMaster = false;
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapRecord mapRecord = mapCursor.getRecord();
                slaveChainCursor = slaveChain.getCursor(mapRecord.getValue().getInt(0));
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
                        return true;
                    }
                }
            }

            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (tagSpec != null && columnIndex >= tagSpec.getTagBase()) {
                return newCoalescedTagSymbolTable(columnIndex - tagSpec.getTagBase());
            }
            if (columnIndex < columnSplit) {
                RecordCursor cursor = swapped ? slaveCursor : masterCursor;
                return cursor.newSymbolTable(columnIndex);
            } else {
                RecordCursor cursor = swapped ? masterCursor : slaveCursor;
                return cursor.newSymbolTable(columnIndex - columnSplit);
            }
        }

        @Override
        public void toTop() {
            super.toTop();
            filter.toTop();
            // The next probe can grow the map, so hasNext() takes a fresh cursor after it.
            mapCursor = null;
            hasMaster(true);
            isScanningMaster = true;
            if (!isMapBuilt) {
                matchIdsMap.clear();
            }
        }

        private void hasMaster(boolean value) {
            if (swapped) {
                record.hasSlave(value);
            } else {
                record.hasMaster(value);
            }
        }

        private void hasSlave(boolean value) {
            if (swapped) {
                record.hasMaster(value);
            } else {
                record.hasSlave(value);
            }
        }

        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext, boolean swapped) throws SqlException {
            if (!isOpen) {
                matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            this.swapped = swapped;
            // The filter source mirrors this cursor's getSymbolTable(): when swapped, master/slave
            // columns resolve against the swapped-back cursors.
            if (swapped) {
                record.of(slaveRecord, masterRecord);
                this.masterCursorSink = slaveKeySink;
                this.slaveCursorSink = masterKeySink;
                filterSymbolTableSource.of(slaveCursor, masterCursor);
            } else {
                record.of(masterRecord, slaveRecord);
                this.masterCursorSink = masterKeySink;
                this.slaveCursorSink = slaveKeySink;
                filterSymbolTableSource.of(masterCursor, slaveCursor);
            }
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                if (swapped) {
                    symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                            masterSymbolKeyColumnIndices, slaveSymbolKeyColumnIndices);
                } else {
                    symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                            slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
                }
            }
            // Adopt master/slave last so an init() throw above leaves them unset for the getCursor() catch.
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            this.mapCursor = Misc.free(mapCursor);
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            of(masterCursor, slaveCursor, sqlExecutionContext, false);
        }
    }

    private class HashLeftOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private final OuterJoinRecord record;
        private boolean isKnownEmpty;

        public HashLeftOuterJoinLightRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec);
            record = tagSpec != null
                    ? new CoalescedTagOuterJoinRecord(columnSplit, nullRecord, tagSpec, getDynamicSymbolDicts())
                    : new OuterJoinRecord(columnSplit, nullRecord);
            isOpen = false;
        }

        @Override
        public void close() {
            super.close();
            filterCursorClosed();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
            }

            if (slaveChainCursor != null && slaveChainCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                record.hasSlave(true);
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    // a master-only filter passed for this master row before the chain walk began
                    if (isMasterOnlyFilter || filter.getBool(record)) {
                        return true;
                    }
                }
            }

            if (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterKeySink);
                MapValue value = key.findValue();
                // A filter that reads master columns only has one value per master row, so one
                // evaluation decides the whole chain: skip it or return every entry unfiltered.
                if (value != null && (!isMasterOnlyFilter || isFilterTrueForMasterRow())) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    record.hasSlave(true);
                    while (slaveChainCursor.hasNext()) {
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (isMasterOnlyFilter || filter.getBool(record)) {
                            return true;
                        }
                    }
                }
                slaveChainCursor = null;
                record.hasSlave(false);
                return true;
            }

            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return isKnownEmpty;
        }

        @Override
        public void toTop() {
            super.toTop();
            filter.toTop();
        }

        private boolean isFilterTrueForMasterRow() {
            // the filter reads no slave column, so the null slave side cannot change its value
            record.hasSlave(false);
            return filter.getBool(record);
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            // A LEFT join returns no row without a master row, so a master that knows it has none, see
            // RecordCursor.isKnownEmpty(), empties the join. The hash table then stays empty, and the cursor
            // leaves the slave unread.
            isKnownEmpty = masterCursor.isKnownEmpty();
            if (isKnownEmpty) {
                isMapBuilt = true;
            }
            record.of(masterRecord, slaveRecord);
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                        slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    private class HashRightOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private final Map matchIdsMap;
        private final RightOuterJoinRecord record;
        private MapRecordCursor mapCursor;

        public HashRightOuterJoinLightRecordCursor(
                int columnSplit,
                Record nullRecord,
                Map joinKeyMap,
                Map matchIdsMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord);
            record = new RightOuterJoinRecord(columnSplit, nullRecord);
            this.matchIdsMap = matchIdsMap;
            isOpen = false;
        }

        @Override
        public void close() {
            if (isOpen) {
                matchIdsMap.close();
            }
            super.close();
            mapCursor = Misc.free(mapCursor);
            filterCursorClosed();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
                record.hasMaster(true);
            }

            if (slaveChainCursor != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    if (record.hasMaster()) {
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    } else {
                        MapKey keys = matchIdsMap.withKey();
                        keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                        if (keys.findValue() == null) {
                            return true;
                        }
                    }
                }
            }

            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterKeySink);
                MapValue value = key.findValue();
                if (value != null) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    while (slaveChainCursor.hasNext()) {
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (filter.getBool(record)) {
                            MapKey keys = matchIdsMap.withKey();
                            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                            keys.createValue();
                            return true;
                        }
                    }
                }
            }

            record.hasMaster(false);
            // Take the cursor only now: the probe's withKey() can grow the map and move its memory.
            if (mapCursor == null) {
                mapCursor = joinKeyMap.getCursor();
            }
            while (mapCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapRecord mapRecord = mapCursor.getRecord();
                slaveChainCursor = slaveChain.getCursor(mapRecord.getValue().getInt(0));
                while (slaveChainCursor.hasNext()) {
                    slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                    MapKey keys = matchIdsMap.withKey();
                    keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
                    if (keys.findValue() == null) {
                        return true;
                    }
                }
            }
            return false;
        }

        @Override
        public void toTop() {
            super.toTop();
            filter.toTop();
            // The next probe can grow the map, so hasNext() takes a fresh cursor after it.
            mapCursor = null;
            record.hasMaster(true);
            if (!isMapBuilt) {
                matchIdsMap.clear();
            }
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen) {
                matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            record.of(masterRecord, slaveRecord);
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            mapCursor = Misc.free(mapCursor);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                        slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    // Executes an outer join whose keys SqlOptimiser promoted from a later INNER join or WHERE
    // predicate rather than its written ON clause. The cursor probes joinKeyMap in O(1) for matched
    // pairs and emits a NULL-extended row only when its key equals the opposite side's NULL sentinel
    // AND the written ON filter finds no match on the opposite side.
    private class ImpliedKeyHashOuterJoinLightRecordCursor extends AbstractHashOuterJoinLightRecordCursor {
        private static final int SINGLE_PASS_EMIT_MATCH = 1;
        private static final int SINGLE_PASS_EMIT_NULL_EXTENDED = 2;
        private static final int SINGLE_PASS_NULL_MISS_THRESHOLD = 2;
        private static final int SINGLE_PASS_SUPPRESSED = 0;
        private final boolean isPreservingMaster;
        private final boolean isPreservingSlave;
        private final Record masterNullRecord;
        private final ImpliedKeyFilterGate masterOnlyFilterGate = new ImpliedKeyFilterGate();
        private final @Nullable Map matchIdsMap;
        private final @Nullable Decimal128 nullCheckDecimal128;
        private final @Nullable Decimal256 nullCheckDecimal256;
        private final FullOuterJoinRecord record;
        private int consecutiveNullMisses;
        private boolean hasAnyMasterRow;
        private boolean hasAnyNonNullMasterRow;
        private boolean isCurrentMasterKeyNull;
        private boolean isKnownEmpty;
        private boolean isMasterHintScattered;
        private boolean isMasterNullChecked;
        private boolean isPhase3PrunedByMasterNull;
        private boolean isScanningUnmatchedSlave;
        private boolean isSlaveEmpty;
        private boolean isUnmatchedSlaveBucketProbed;
        private boolean lastSlaveScanReverse;
        private boolean masterHasAnyFilterMatch;
        private int phase2ChainSteps;
        private boolean slaveHasAnyFilterMatch;

        public ImpliedKeyHashOuterJoinLightRecordCursor(
                int columnSplit,
                Record masterNullRecord,
                Record slaveNullRecord,
                Map joinKeyMap,
                @Nullable Map matchIdsMap,
                LongChain slaveChain
        ) {
            super(columnSplit, joinKeyMap, slaveChain, symbolTranslatingRecord, coalescedTagSpec, true);
            assert masterNullKeyColTypes != null;
            this.masterNullRecord = masterNullRecord;
            this.matchIdsMap = matchIdsMap;
            this.nullCheckDecimal128 = hasColumnTypeTag(masterNullKeyColTypes, ColumnType.DECIMAL128) ? new Decimal128() : null;
            this.nullCheckDecimal256 = hasColumnTypeTag(masterNullKeyColTypes, ColumnType.DECIMAL256) ? new Decimal256() : null;
            this.isPreservingMaster = joinType == IQueryModel.JOIN_LEFT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.isPreservingSlave = joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
            this.record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            isOpen = false;
        }

        @Override
        public void close() {
            if (isOpen && matchIdsMap != null) {
                matchIdsMap.close();
            }
            super.close();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (!isMapBuilt) {
                final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                buildSlaveMap(keyRecord);
                masterOnlyFilterGate.setBucketStats(slaveChain.size(), joinKeyMap.size());
                isMapBuilt = true;
            }

            if (slaveChainCursor != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (!isScanningUnmatchedSlave) {
                    while (slaveChainCursor.hasNext()) {
                        if (masterOnlyJoinKeyFilters != null
                                && !masterOnlyFilterGate.isActive()
                                && phase2ChainSteps < ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                && ++phase2ChainSteps == ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                && canPruneCurrentMasterRow()
                                && masterOnlyFilterGate.isRowDroppedOnLongChain(masterOnlyJoinKeyFilters, record)) {
                            break;
                        }
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (isMasterOnlyFilter || filter.getBool(record)) {
                            if (isPreservingSlave && isCurrentMasterKeyNull) {
                                markSlaveMatched(slaveRecord);
                            }
                            return true;
                        }
                    }
                    slaveChainCursor = null;
                    lastSlaveScanReverse = true;
                } else {
                    while (slaveChainCursor.hasNext()) {
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (shouldEmitUnmatchedSlave()) {
                            return true;
                        }
                    }
                    slaveChainCursor = null;
                    return false;
                }
            }

            if (!isScanningUnmatchedSlave) {
                assert masterNullKeyColIndices != null && masterNullKeyColTypes != null;
                if (isPreservingSlave && masterOnlyJoinKeyFilters != null && !isMasterNullChecked) {
                    isMasterNullChecked = true;
                    record.hasMaster(false);
                    record.hasSlave(false);
                    isPhase3PrunedByMasterNull = !ImpliedKeyFilterGate.matchesAll(masterOnlyJoinKeyFilters, record);
                }
                while (masterCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    hasAnyMasterRow = true;
                    record.hasMaster(true);

                    if (masterOnlyJoinKeyFilters != null
                            && (!isPreservingSlave || isPhase3PrunedByMasterNull)
                            && masterOnlyFilterGate.isRowDropped(masterOnlyJoinKeyFilters, record)) {
                        continue;
                    }

                    boolean masterOnlyPassed = true;
                    if (isMasterOnlyFilter) {
                        record.hasSlave(false);
                        masterOnlyPassed = filter.getBool(record);
                        if (masterOnlyPassed) {
                            masterHasAnyFilterMatch = true;
                        }
                    }

                    isCurrentMasterKeyNull = isNullKey(
                            masterRecord,
                            masterNullKeyColIndices,
                            masterNullKeyColTypes,
                            nullCheckDecimal128,
                            nullCheckDecimal256
                    );
                    if (!isCurrentMasterKeyNull) {
                        hasAnyNonNullMasterRow = true;
                        if (isPreservingSlave
                                && !isPhase3PrunedByMasterNull
                                && masterOnlyJoinKeyFilters != null
                                && masterOnlyFilterGate.isRowDropped(masterOnlyJoinKeyFilters, record)) {
                            continue;
                        }
                    }
                    int skippedChainHead = LongChain.CHAIN_END;
                    boolean masterDroppedInChain = false;
                    boolean nullExtendedRejectedByFilters = false;
                    if (masterOnlyPassed) {
                        MapKey key = joinKeyMap.withKey();
                        key.put(masterRecord, masterKeySink);
                        MapValue value = key.findValue();
                        if (value != null) {
                            final int chainHead = value.getInt(0);
                            if (isCurrentMasterKeyNull) {
                                skippedChainHead = chainHead;
                                if (isPreservingMaster
                                        && !isMasterOnlyFilter
                                        && !isSlaveOnlyFilter
                                        && consecutiveNullMisses >= SINGLE_PASS_NULL_MISS_THRESHOLD
                                        && joinKeyMap.size() > 1) {
                                    if (canEmitNullExtendedByJoinKeyFilters()) {
                                        // Merge Phase 2 (NULL-bucket matching) and Phase 2b (NULL-extension
                                        // suppression) into a single backwards pass over slaveChain's
                                        // contiguous append-order heap so unmatched NULL/0/false master rows
                                        // decode each Parquet frame once instead of twice.
                                        final int outcome = scanNullKeySinglePass(chainHead);
                                        if (outcome == SINGLE_PASS_EMIT_NULL_EXTENDED) {
                                            record.hasSlave(false);
                                            return true;
                                        }
                                        if (outcome == SINGLE_PASS_EMIT_MATCH) {
                                            return true;
                                        }
                                        continue;
                                    }
                                    nullExtendedRejectedByFilters = true;
                                }
                            }
                            slaveChainCursor = slaveChain.getCursor(chainHead);
                            phase2ChainSteps = 0;
                            record.hasSlave(true);
                            while (slaveChainCursor.hasNext()) {
                                if (masterOnlyJoinKeyFilters != null
                                        && !masterOnlyFilterGate.isActive()
                                        && phase2ChainSteps < ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                        && ++phase2ChainSteps == ImpliedKeyFilterGate.CHAIN_STEP_RECHECK
                                        && canPruneCurrentMasterRow()
                                        && masterOnlyFilterGate.isRowDroppedOnLongChain(masterOnlyJoinKeyFilters, record)) {
                                    masterDroppedInChain = true;
                                    break;
                                }
                                slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                                if (isMasterOnlyFilter || filter.getBool(record)) {
                                    if (isCurrentMasterKeyNull) {
                                        consecutiveNullMisses = 0;
                                        if (isPreservingSlave) {
                                            markSlaveMatched(slaveRecord);
                                        }
                                    }
                                    return true;
                                }
                            }
                            slaveChainCursor = null;
                            lastSlaveScanReverse = true;
                        }
                    }

                    if (!masterDroppedInChain
                            && !nullExtendedRejectedByFilters
                            && isPreservingMaster
                            && isCurrentMasterKeyNull
                            && shouldEmitNullExtendedMaster(masterOnlyPassed, skippedChainHead)) {
                        record.hasSlave(false);
                        return true;
                    }
                }
            }

            if (!isPreservingSlave || isPhase3PrunedByMasterNull) {
                return false;
            }
            isScanningUnmatchedSlave = true;
            if (!isUnmatchedSlaveBucketProbed) {
                isUnmatchedSlaveBucketProbed = true;
                record.hasMaster(false);
                record.hasSlave(true);
                MapKey key = joinKeyMap.withKey();
                key.put(masterNullRecord, masterKeySink);
                MapValue value = key.findValue();
                if (value != null) {
                    slaveChainCursor = slaveChain.getCursor(value.getInt(0));
                    while (slaveChainCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                        if (shouldEmitUnmatchedSlave()) {
                            return true;
                        }
                    }
                    slaveChainCursor = null;
                }
            }
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return isKnownEmpty;
        }

        @Override
        public void toTop() {
            super.toTop();
            filter.toTop();
            consecutiveNullMisses = 0;
            hasAnyMasterRow = false;
            hasAnyNonNullMasterRow = false;
            masterHasAnyFilterMatch = false;
            isCurrentMasterKeyNull = false;
            isMasterNullChecked = false;
            isPhase3PrunedByMasterNull = false;
            isScanningUnmatchedSlave = false;
            isUnmatchedSlaveBucketProbed = false;
            lastSlaveScanReverse = false;
            phase2ChainSteps = 0;
            masterOnlyFilterGate.reset(masterOnlyJoinKeyFilters);
            record.hasMaster(true);
            record.hasSlave(true);
            if (matchIdsMap != null) {
                matchIdsMap.clear();
            }
            if (!isMapBuilt) {
                isSlaveEmpty = false;
                slaveHasAnyFilterMatch = false;
            }
        }

        private void buildSlaveMap(Record keyRecord) {
            if (!isSlaveOnlyFilter) {
                populateRowIDHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
            } else {
                final Record rawSlaveRecord = slaveCursor.getRecord();
                record.of(masterRecord, rawSlaveRecord);
                record.hasMaster(false);
                record.hasSlave(true);
                try {
                    while (slaveCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        if (!slaveHasAnyFilterMatch && filter.getBool(record)) {
                            slaveHasAnyFilterMatch = true;
                        }
                        MapKey key = joinKeyMap.withKey();
                        key.put(keyRecord, slaveKeySink);
                        MapValue value = key.createValue();
                        if (value.isNew()) {
                            value.putInt(0, slaveChain.put(rawSlaveRecord.getRowId(), -1));
                        } else {
                            value.putInt(0, slaveChain.put(rawSlaveRecord.getRowId(), value.getInt(0)));
                        }
                    }
                } finally {
                    record.of(masterRecord, slaveRecord);
                    record.hasMaster(true);
                    record.hasSlave(true);
                }
            }
            isSlaveEmpty = joinKeyMap.size() == 0;
            lastSlaveScanReverse = false;
        }

        private boolean canEmitNullExtendedByJoinKeyFilters() {
            if (joinKeyFilters == null) {
                return true;
            }
            record.hasMaster(true);
            record.hasSlave(false);
            return matchesJoinKeyFilters();
        }

        private boolean canPruneCurrentMasterRow() {
            return !isPreservingSlave || isPhase3PrunedByMasterNull || !isCurrentMasterKeyNull;
        }

        private void markSlaveMatched(Record matchedSlave) {
            assert matchIdsMap != null;
            MapKey keys = matchIdsMap.withKey();
            keys.put(matchedSlave, RecordIdSink.RECORD_ID_SINK);
            keys.createValue();
        }

        private boolean matchesJoinKeyFilters() {
            assert joinKeyFilters != null;
            return ImpliedKeyFilterGate.matchesAll(joinKeyFilters, record);
        }

        private int scanNullKeySinglePass(int chainHead) {
            record.hasMaster(true);
            record.hasSlave(true);
            int nextSkipOffset = chainHead;
            long skipRawOff = CompressedOffsets.uncompressAligned4(chainHead);
            final long usedBytes = slaveChain.getUsedBytes();
            for (long rawOff = usedBytes - LongChain.CHAIN_VALUE_SIZE; rawOff >= 0; rawOff -= LongChain.CHAIN_VALUE_SIZE) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveCursor.recordAt(slaveRecord, slaveChain.getValueAtRawOffset(rawOff));
                if (rawOff == skipRawOff) {
                    nextSkipOffset = slaveChain.getParentAtRawOffset(rawOff);
                    skipRawOff = nextSkipOffset != LongChain.CHAIN_END
                            ? CompressedOffsets.uncompressAligned4(nextSkipOffset)
                            : -1L;
                    if (filter.getBool(record)) {
                        consecutiveNullMisses = 0;
                        if (isPreservingSlave) {
                            markSlaveMatched(slaveRecord);
                        }
                        if (nextSkipOffset != LongChain.CHAIN_END) {
                            slaveChainCursor = slaveChain.getCursor(nextSkipOffset);
                            phase2ChainSteps = 0;
                        }
                        return SINGLE_PASS_EMIT_MATCH;
                    }
                } else if (filter.getBool(record)) {
                    // A non-NULL slave row satisfied ON, so this master row cannot be NULL-extended.
                    // Finish testing any remaining NULL-bucket slave rows via the normal Phase 2 chain.
                    if (nextSkipOffset != LongChain.CHAIN_END) {
                        slaveChainCursor = slaveChain.getCursor(nextSkipOffset);
                        phase2ChainSteps = 0;
                        while (slaveChainCursor.hasNext()) {
                            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                            slaveCursor.recordAt(slaveRecord, slaveChainCursor.next());
                            if (filter.getBool(record)) {
                                consecutiveNullMisses = 0;
                                if (isPreservingSlave) {
                                    markSlaveMatched(slaveRecord);
                                }
                                return SINGLE_PASS_EMIT_MATCH;
                            }
                        }
                        slaveChainCursor = null;
                        lastSlaveScanReverse = true;
                    }
                    return SINGLE_PASS_SUPPRESSED;
                }
            }
            assert nextSkipOffset == LongChain.CHAIN_END && skipRawOff == -1L;
            lastSlaveScanReverse = true;
            return SINGLE_PASS_EMIT_NULL_EXTENDED;
        }

        private boolean shouldEmitNullExtendedMaster(boolean masterOnlyPassed, int skippedChainHead) {
            if (isSlaveEmpty) {
                return true;
            }
            if (isMasterOnlyFilter) {
                return !masterOnlyPassed;
            }
            if (isSlaveOnlyFilter) {
                return !slaveHasAnyFilterMatch;
            }
            if (joinKeyFilters != null) {
                record.hasMaster(true);
                record.hasSlave(false);
                if (!matchesJoinKeyFilters()) {
                    return false;
                }
            }
            // Phase 2 already evaluated every slave row in the NULL-sentinel bucket against this
            // master row and found no match; skip that bucket so volatile ON predicates are never
            // double-evaluated (and deterministic filters avoid redundant work).
            if (skippedChainHead != LongChain.CHAIN_END && joinKeyMap.size() == 1) {
                return true;
            }
            record.hasMaster(true);
            record.hasSlave(true);
            if (skippedChainHead == LongChain.CHAIN_END) {
                // No NULL-sentinel rows in slave: alternate scan direction across calls so
                // consecutive unmatched NULL master rows (and interleaved Phase 2 reverse walks)
                // reuse the LRU-warm end of Parquet frames instead of cycling through evictions.
                if (lastSlaveScanReverse) {
                    final long usedBytes = slaveChain.getUsedBytes();
                    for (long rawOff = 0; rawOff < usedBytes; rawOff += LongChain.CHAIN_VALUE_SIZE) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        slaveCursor.recordAt(slaveRecord, slaveChain.getValueAtRawOffset(rawOff));
                        if (filter.getBool(record)) {
                            return false;
                        }
                    }
                    lastSlaveScanReverse = false;
                    return true;
                }
            } else if (consecutiveNullMisses < SINGLE_PASS_NULL_MISS_THRESHOLD) {
                consecutiveNullMisses++;
            }
            // Walk slaveChain in reverse insertion order (skipping the NULL-sentinel chain in O(1)
            // memory) so multi-partition Parquet slaves visit each frame monotonically at most once
            // instead of thrashing the decode cache bucket by bucket.
            final LongChain.ReverseExcludingCursor revCursor = slaveChain.getReverseCursorExcluding(skippedChainHead);
            while (revCursor.hasNext(circuitBreaker)) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                slaveCursor.recordAt(slaveRecord, revCursor.next());
                if (filter.getBool(record)) {
                    return false;
                }
            }
            lastSlaveScanReverse = true;
            return true;
        }

        private boolean shouldEmitUnmatchedSlave() {
            assert matchIdsMap != null;
            MapKey keys = matchIdsMap.withKey();
            keys.put(slaveRecord, RecordIdSink.RECORD_ID_SINK);
            if (keys.findValue() != null) {
                return false;
            }
            if (!hasAnyMasterRow) {
                record.hasMaster(false);
                record.hasSlave(true);
                return true;
            }
            if (isSlaveOnlyFilter) {
                record.hasMaster(false);
                record.hasSlave(true);
                return !filter.getBool(record);
            }
            if (isMasterOnlyFilter) {
                record.hasMaster(false);
                record.hasSlave(true);
                return !masterHasAnyFilterMatch;
            }
            if (joinKeyFilters != null) {
                record.hasMaster(false);
                record.hasSlave(true);
                if (!matchesJoinKeyFilters()) {
                    return false;
                }
            }
            // Phase 2 already evaluated every NULL-key master row against this NULL-key slave row
            // (and would have marked it in matchIdsMap on any match); only non-NULL master rows
            // remain untested, avoiding double evaluation of volatile ON predicates.
            if (!hasAnyNonNullMasterRow) {
                record.hasMaster(false);
                record.hasSlave(true);
                return true;
            }
            if (!isMasterHintScattered) {
                masterCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
                isMasterHintScattered = true;
            }
            masterCursor.toTop();
            record.hasMaster(true);
            record.hasSlave(true);
            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (isNullKey(
                        masterRecord,
                        masterNullKeyColIndices,
                        masterNullKeyColTypes,
                        nullCheckDecimal128,
                        nullCheckDecimal256
                )) {
                    continue;
                }
                if (filter.getBool(record)) {
                    record.hasMaster(false);
                    return false;
                }
            }
            record.hasMaster(false);
            return true;
        }

        @Override
        protected void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
            if (!isOpen && matchIdsMap != null) {
                matchIdsMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            ofWithoutAdopt(masterCursor, slaveCursor, sqlExecutionContext);
            isKnownEmpty = !isPreservingSlave && masterCursor.isKnownEmpty();
            if (isKnownEmpty) {
                isMapBuilt = true;
            }
            isSlaveEmpty = false;
            slaveHasAnyFilterMatch = false;
            consecutiveNullMisses = 0;
            hasAnyMasterRow = false;
            hasAnyNonNullMasterRow = false;
            masterHasAnyFilterMatch = false;
            isCurrentMasterKeyNull = false;
            isMasterHintScattered = false;
            isMasterNullChecked = false;
            isPhase3PrunedByMasterNull = false;
            isScanningUnmatchedSlave = false;
            isUnmatchedSlaveBucketProbed = false;
            lastSlaveScanReverse = false;
            phase2ChainSteps = 0;
            masterOnlyFilterGate.reset(masterOnlyJoinKeyFilters);
            record.of(masterRecord, slaveRecord);
            record.hasMaster(true);
            record.hasSlave(true);
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, sqlExecutionContext);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor,
                        slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices);
            }
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
