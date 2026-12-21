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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordChain;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.JoinRecord;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.legacy.griffin.model.JoinContext;
import io.questdb.std.Misc;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

import static io.questdb.legacy.griffin.engine.join.AbstractHashOuterJoinRecordCursor.populateRecordHashMap;

public class HashJoinRecordCursorFactory extends AbstractLegacyJoinRecordCursorFactory {
    private final boolean isMasterRewindRecomputing;
    private final RecordSink masterKeySink;
    private final boolean preservesScanOrder;
    private final RecordSink slaveKeySink;
    private HashJoinRecordCursor cursor;
    private SymbolTranslatingRecord symbolTranslatingRecord;

    public HashJoinRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // this expected to be just 3 LONGs, we store chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            RecordSink slaveChainSink,
            int columnSplit,
            JoinContext joinContext,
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
                slaveChainSink,
                columnSplit,
                joinContext,
                masterSymbolKeyColumnIndices,
                slaveSymbolKeyColumnIndices,
                true
        );
    }

    public HashJoinRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes, // this expected to be just 3 LONGs, we store chain references in map
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            RecordSink slaveChainSink,
            int columnSplit,
            JoinContext joinContext,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            boolean preservesScanOrder
    ) {
        super(metadata, joinContext, masterFactory, slaveFactory);
        this.isMasterRewindRecomputing = masterFactory.isRewindRecomputing();
        this.preservesScanOrder = preservesScanOrder;
        Map joinKeyMap = null;
        RecordChain slaveChain = null;
        try {
            // Lazy variant: the map skeleton is constructed but the native backing is not
            // allocated until the first cursor's of() binds a MemoryTracker and reopens it.
            joinKeyMap = MapFactory.createUnorderedMap(configuration, joinColumnTypes, valueTypes, false, false);
            slaveChain = new RecordChain(
                    slaveFactory.getMetadata(),
                    slaveChainSink,
                    configuration.getSqlHashJoinValuePageSize(),
                    configuration.getSqlHashJoinValueMaxPages()
            );
            this.masterKeySink = masterKeySink;
            this.slaveKeySink = slaveKeySink;
            this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                    ? new SymbolTranslatingRecord(configuration, slaveFactory.getMetadata().getColumnCount(), slaveSymbolKeyColumnIndices, masterSymbolKeyColumnIndices)
                    : null;
            cursor = new HashJoinRecordCursor(columnSplit, joinKeyMap, slaveChain);
        } catch (Throwable th) {
            Misc.free(joinKeyMap, th);
            Misc.free(slaveChain, th);
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return preservesScanOrder && masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor slaveCursor = slaveFactory.getCursor(executionContext);
        RecordCursor masterCursor = null;
        try {
            masterCursor = masterFactory.getCursor(executionContext);
            cursor.of(masterCursor, slaveCursor, executionContext);
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor);
            Misc.free(masterCursor);
            // of() binds the per-query tracker and reopens the join map and caches before it adopts the cursors;
            // close() frees them under that tracker and resets isOpen so the factory is reusable.
            Misc.free(cursor);
            throw e;
        }
    }

    // The hash table that a CROSS or nested loop LEFT join reading the master side of every key consults,
    // see SqlCodeGenerator.generateJoins().
    public JoinKeyFilter getJoinKeyFilter() {
        return cursor;
    }

    @Override
    public int getScanDirection() {
        return preservesScanOrder ? masterFactory.getScanDirection() : SCAN_DIRECTION_OTHER;
    }

    @Override
    public RecordCursorFactory getTailWindowBase() {
        return preservesScanOrder ? masterFactory : null;
    }

    @Override
    public boolean isTailWindowBlocking() {
        return preservesScanOrder;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return preservesScanOrder && masterFactory.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Hash Join");
        sink.attr("condition").val(joinContext);
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.child(masterFactory);
        sink.child("Hash", slaveFactory);
    }

    private static long computeCursorSizeFromMap(RecordCursor masterCursor, Map map, RecordSink keySink) {
        final Record masterRecord = masterCursor.getRecord();
        long size = 0;
        try {
            masterCursor.toTop();
            while (masterCursor.hasNext()) {
                MapKey key = map.withKey();
                key.put(masterRecord, keySink);
                MapValue value = key.findValue();
                if (value != null) {
                    size += value.getLong(2);
                }
            }
            return size;
        } finally {
            masterCursor.toTop();
        }
    }

    @Override
    protected void _close() {
        final HashJoinRecordCursor cursor = this.cursor;
        this.cursor = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        Throwable cleanupFailure = closeJoinOwnersBestEffort();
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, cursor);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, symbolTranslatingRecord);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    @Override
    protected boolean isSlaveHashed() {
        return true;
    }

    private class HashJoinRecordCursor extends AbstractJoinCursor implements JoinKeyFilter {
        private final Map joinKeyMap;
        private final JoinRecord recordA;
        private final RecordChain slaveChain;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isKnownEmpty;
        private boolean isMapBuilt;
        private boolean isMapEmpty;
        private boolean isOpen;
        private Record masterRecord;
        private long size = -1;
        private boolean useSlaveCursor;

        public HashJoinRecordCursor(int columnSplit, Map joinKeyMap, RecordChain slaveChain) {
            super(columnSplit);
            this.recordA = new JoinRecord(columnSplit);
            this.joinKeyMap = joinKeyMap;
            this.slaveChain = slaveChain;
            // joinKeyMap was created with openOnInit=false; first cursor's of() reopens it.
            this.isOpen = false;
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                joinKeyMap.close();
                slaveChain.close();
                Misc.free(symbolTranslatingRecord);
                super.close();
            }
        }

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public boolean hasMatch(Record record) {
            // hasNext() and size() build the table before they read the master
            if (!isOpen || !isMapBuilt) {
                return true;
            }
            final MapKey key = joinKeyMap.withKey();
            key.put(record, masterKeySink);
            return key.findValue() != null;
        }

        @Override
        public boolean hasNext() {
            buildMapOfSlaveRecords();

            if (useSlaveCursor && slaveChain.hasNext()) {
                return true;
            }
            // no master row matches a key of an empty table, so the master goes unread
            if (isMapEmpty) {
                return false;
            }

            while (masterCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                MapKey key = joinKeyMap.withKey();
                key.put(masterRecord, masterKeySink);
                MapValue value = key.findValue();
                if (value != null) {
                    slaveChain.of(value.getLong(0));
                    // we know cursor has values
                    // advance to get first value
                    slaveChain.hasNext();
                    useSlaveCursor = true;
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean isKnownEmpty() {
            return isKnownEmpty;
        }

        @Override
        public long preComputedStateSize() {
            return isMapBuilt ? 1 : 0;
        }

        @Override
        public long size() {
            if (size != -1 || isMasterRewindRecomputing) {
                return size;
            }
            buildMapOfSlaveRecords();
            return size = isMapEmpty ? 0 : computeCursorSizeFromMap(masterCursor, joinKeyMap, masterKeySink);
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            useSlaveCursor = false;
            if (!isMapBuilt) {
                slaveCursor.toTop();
                joinKeyMap.clear();
                slaveChain.clear();
            }
        }

        private void buildMapOfSlaveRecords() {
            if (!isMapBuilt) {
                final Record keyRecord = symbolTranslatingRecord != null ? symbolTranslatingRecord : slaveCursor.getRecord();
                populateRecordHashMap(circuitBreaker, slaveCursor, joinKeyMap, slaveKeySink, slaveChain, keyRecord);
                isMapBuilt = true;
                isMapEmpty = joinKeyMap.size() == 0;
            }
        }

        private void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) {
            if (!isOpen) {
                isOpen = true;
                joinKeyMap.setMemoryTracker(executionContext.getMemoryTracker());
                joinKeyMap.reopen();
            }
            // Bind the tracker on every of(); the chain's inner MemoryCARW is
            // lazy, so the first chain.put() inside buildMapOfSlaveRecords()
            // triggers a malloc under the bound tracker. After the cursor's
            // close(), the chain's backing is freed against the same tracker.
            slaveChain.setMemoryTracker(executionContext.getMemoryTracker());
            this.circuitBreaker = executionContext.getCircuitBreaker();
            masterRecord = masterCursor.getRecord();
            Record slaveRecord = slaveChain.getRecord();
            recordA.of(masterRecord, slaveRecord);
            slaveChain.setSymbolTableResolver(slaveCursor);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(slaveCursor.getRecord());
                symbolTranslatingRecord.setMemoryTracker(executionContext.getMemoryTracker());
                symbolTranslatingRecord.initSources(slaveCursor, masterCursor);
            }
            useSlaveCursor = false;
            size = -1;
            isMapBuilt = false;
            // A side that knows it has no rows, see RecordCursor.isKnownEmpty(), empties the join. The hash table
            // of the slave then stays empty, and the cursor reads neither side.
            isKnownEmpty = masterCursor.isKnownEmpty() || slaveCursor.isKnownEmpty();
            if (isKnownEmpty) {
                isMapBuilt = true;
                isMapEmpty = true;
            }
            // Adopt the cursors last so an initSources() breach above leaves them unset for the getCursor() catch.
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
