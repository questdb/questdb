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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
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
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Transient;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;

/**
 * Splice join compares time series that do not always align on timestamp. Consider
 * the following: we have two engines, X and Y, that produce FX prices. We need to verify
 * that prices are the same or similar. When engine X produces price A, we need to tell
 * what was the last price produced by Y at the time of A and vice versa, when engine Y
 * produced price B what was the last price produced by X at the time of B.
 * <p>
 * Splice join does exactly that. If engines produce prices for multiple currency pairs
 * splice join optionally join on "tags", which in above example is currency pair field.
 * The join result will match rows where value of currency pair is the same.
 * <p>
 * The join emits the rows of each key as a splice join of only that key's rows would: in
 * timestamp order, each row pairs with the latest row of the other side at or before it, and
 * at a timestamp both sides hold, the n-th master row of a key pairs with the n-th slave row
 * of the key, while the rows past the shorter run pair with the last row of the other run.
 */
public class SpliceJoinLightRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    // an entry of pendingMasters: the row id of a master row, NULL_ROWID once a slave row took it, the next entry of
    // its key's queue, and the state of its key
    private static final int ENTRY_KEY_STATE = 2;
    private static final int ENTRY_NEXT = 1;
    private static final int ENTRY_SIZE = 3;
    private static final int KEY_STATES_CAPACITY = 64;
    private static final long NULL_ROWID = -1;
    private static final int PENDING_MASTERS_CAPACITY = 48;
    // the state of a key in keyStates: the timestamp group whose master rows the key's queue holds, the first and the
    // last entry of that queue, and the latest master and slave rows of the key the join has passed
    private static final int STATE_GROUP = 2;
    private static final int STATE_HEAD = 3;
    private static final int STATE_MASTER = 0;
    private static final int STATE_SIZE = 5;
    private static final int STATE_SLAVE = 1;
    private static final int STATE_TAIL = 4;
    private final RecordSink masterKeySink;
    private final RecordSink slaveKeySink;
    private SpliceJoinLightRecordCursor cursor;

    public SpliceJoinLightRecordCursorFactory(
            CairoConfiguration cairoConfiguration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes joinColumnTypes,
            @Transient ColumnTypes valueTypes,
            RecordSink masterSink,
            RecordSink slaveSink,
            int columnSplit,
            Plannable joinCondition
    ) {
        super(metadata, joinCondition, masterFactory, slaveFactory);
        Map joinKeyMap = null;
        try {
            this.masterKeySink = masterSink;
            this.slaveKeySink = slaveSink;
            joinKeyMap = MapFactory.createUnorderedMap(
                    cairoConfiguration,
                    joinColumnTypes,
                    valueTypes,
                    false,
                    false
            );
            cursor = new SpliceJoinLightRecordCursor(
                    joinKeyMap,
                    columnSplit,
                    masterFactory.getMetadata().getTimestampIndex(),
                    slaveFactory.getMetadata().getTimestampIndex(),
                    masterFactory.getMetadata().getTimestampType(),
                    slaveFactory.getMetadata().getTimestampType(),
                    NullRecordFactory.getInstance(masterFactory.getMetadata()),
                    NullRecordFactory.getInstance(slaveFactory.getMetadata())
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
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor, e);
            Misc.free(masterCursor, e);
            // of() binds the per-query tracker and reopens the join map before it can throw;
            // close() frees it under that tracker and resets isOpen so the factory is reusable.
            Misc.free(cursor, e);
            throw e;
        }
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
        sink.type("Splice Join");
        sink.optAttr("condition", joinCondition);
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final SpliceJoinLightRecordCursor cursor = this.cursor;
        this.cursor = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, cursor);
        CairoException.rethrowCleanupFailure(failure);
    }

    private class SpliceJoinLightRecordCursor extends AbstractJoinCursor {
        // the join key map holds the offset of each key's state in keyStates
        private final Map joinKeyMap;
        private final DirectLongList keyStates;
        private final int masterTimestampIndex;
        private final long masterTimestampScale;
        private final Record nullMasterRecord;
        private final Record nullSlaveRecord;
        // the master rows of the open timestamp group that wait for a slave row of their key
        private final DirectLongList pendingMasters;
        private final JoinRecord record;
        private final int slaveTimestampIndex;
        private final long slaveTimestampScale;
        private SqlExecutionCircuitBreaker circuitBreaker;
        // the next entry of pendingMasters the flush emits once the slave rows of the open timestamp group run out,
        // -1 outside that flush
        private long flushIndex;
        private long groupId;
        private long groupTimestamp;
        private boolean hasMaster;
        private boolean hasSlave;
        private boolean isGroupOpen;
        private boolean isMasterConsumed;
        private boolean isOpen;
        private boolean isSlaveConsumed;
        // the state of the key of the pending master row, -1 until the join reads the key
        private long masterKeyState;
        private Record masterRecord;
        private Record masterRecord2;
        private long masterTimestamp;
        // the state of the key of the pending slave row, -1 until the join reads the key
        private long slaveKeyState;
        private Record slaveRecord;
        private Record slaveRecord2;
        private long slaveTimestamp;

        public SpliceJoinLightRecordCursor(
                Map joinKeyMap,
                int columnSplit,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType,
                Record nullMasterRecord,
                Record nullSlaveRecord
        ) {
            super(columnSplit);
            record = new JoinRecord(columnSplit);
            this.joinKeyMap = joinKeyMap;
            this.keyStates = new DirectLongList(KEY_STATES_CAPACITY, MemoryTag.NATIVE_JOIN_MAP, true);
            this.pendingMasters = new DirectLongList(PENDING_MASTERS_CAPACITY, MemoryTag.NATIVE_JOIN_MAP, true);
            this.masterTimestampIndex = masterTimestampIndex;
            this.slaveTimestampIndex = slaveTimestampIndex;
            this.nullMasterRecord = nullMasterRecord;
            this.nullSlaveRecord = nullSlaveRecord;
            isOpen = false;
            if (masterTimestampType == slaveTimestampType) {
                masterTimestampScale = slaveTimestampScale = 1L;
            } else {
                masterTimestampScale = ColumnType.getTimestampDriver(masterTimestampType).toNanosScale();
                slaveTimestampScale = ColumnType.getTimestampDriver(slaveTimestampType).toNanosScale();
            }
        }

        @Override
        public void close() {
            if (isOpen) {
                isOpen = false;
                joinKeyMap.close();
                keyStates.close();
                pendingMasters.close();
                super.close();
            }
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (flushIndex > -1) {
                    if (nextPendingMaster()) {
                        return true;
                    }
                    continue;
                }
                if (isMasterConsumed) {
                    hasMaster = masterCursor.hasNext();
                    isMasterConsumed = false;
                    masterKeyState = -1;
                    if (hasMaster) {
                        masterTimestamp = scaleTimestamp(masterRecord.getTimestamp(masterTimestampIndex), masterTimestampScale);
                    }
                }
                if (isSlaveConsumed) {
                    hasSlave = slaveCursor.hasNext();
                    isSlaveConsumed = false;
                    slaveKeyState = -1;
                    if (hasSlave) {
                        slaveTimestamp = scaleTimestamp(slaveRecord.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                    }
                }
                if (isGroupOpen) {
                    final boolean isMasterInGroup = hasMaster && masterTimestamp == groupTimestamp;
                    final boolean isSlaveInGroup = hasSlave && slaveTimestamp == groupTimestamp;
                    if (isMasterInGroup && isSlaveInGroup) {
                        if (pairGroupRows()) {
                            return true;
                        }
                        continue;
                    }
                    if (isSlaveInGroup) {
                        slaveLeads();
                        return true;
                    }
                    // no slave row of the group is left to take a queued master row, so the queued rows come out
                    // before the later master rows of the group, which keeps each key's master rows in stored order
                    if (pendingMasters.size() > 0) {
                        flushIndex = 0;
                        continue;
                    }
                    if (isMasterInGroup) {
                        masterLeads();
                        return true;
                    }
                    isGroupOpen = false;
                }
                if (hasMaster && (!hasSlave || masterTimestamp < slaveTimestamp)) {
                    masterLeads();
                    return true;
                }
                if (hasSlave && (!hasMaster || slaveTimestamp < masterTimestamp)) {
                    slaveLeads();
                    return true;
                }
                if (!hasMaster) {
                    return false;
                }
                isGroupOpen = true;
                groupTimestamp = masterTimestamp;
                groupId++;
            }
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            slaveCursor.toTop();
            resetState();
        }

        // the offset of the state of the record's key in keyStates; a key the join meets first gets a new state
        private long keyState(Record keyRecord, RecordSink keySink) {
            final MapKey key = joinKeyMap.withKey();
            key.put(keyRecord, keySink);
            final MapValue value = key.createValue();
            if (!value.isNew()) {
                return value.getLong(0);
            }
            final long state = keyStates.size();
            value.putLong(0, state);
            keyStates.add(NULL_ROWID);
            keyStates.add(NULL_ROWID);
            keyStates.add(-1);
            keyStates.add(-1);
            keyStates.add(-1);
            return state;
        }

        private long masterKeyState() {
            if (masterKeyState == -1) {
                masterKeyState = keyState(masterRecord, masterKeySink);
            }
            return masterKeyState;
        }

        // emits the pending master row with the latest slave row of its key
        private void masterLeads() {
            final long state = masterKeyState();
            keyStates.set(state + STATE_MASTER, masterRecord.getRowId());
            ofMaster(masterRecord, keyStates.get(state + STATE_SLAVE));
            isMasterConsumed = true;
        }

        // emits the next queued master row of the open timestamp group that no slave row of its key took
        private boolean nextPendingMaster() {
            for (long n = pendingMasters.size(); flushIndex < n; flushIndex += ENTRY_SIZE) {
                final long rowId = pendingMasters.get(flushIndex);
                if (rowId != NULL_ROWID) {
                    final long state = pendingMasters.get(flushIndex + ENTRY_KEY_STATE);
                    flushIndex += ENTRY_SIZE;
                    masterCursor.recordAt(masterRecord2, rowId);
                    ofMaster(masterRecord2, keyStates.get(state + STATE_SLAVE));
                    return true;
                }
            }
            pendingMasters.clear();
            flushIndex = -1;
            return false;
        }

        private void ofMaster(Record master, long slaveRowId) {
            if (slaveRowId == NULL_ROWID) {
                record.of(master, nullSlaveRecord);
            } else {
                slaveCursor.recordAt(slaveRecord2, slaveRowId);
                record.of(master, slaveRecord2);
            }
        }

        private void ofSlave(long masterRowId) {
            if (masterRowId == NULL_ROWID) {
                record.of(nullMasterRecord, slaveRecord);
            } else {
                masterCursor.recordAt(masterRecord2, masterRowId);
                record.of(masterRecord2, slaveRecord);
            }
        }

        // pairs a pending master row and a pending slave row of the open timestamp group, or queues the master row
        // until a slave row of its key arrives; returns whether it emits a row
        private boolean pairGroupRows() {
            final long slaveState = slaveKeyState();
            final long queuedRowId = takePendingMaster(slaveState);
            if (queuedRowId != NULL_ROWID) {
                keyStates.set(slaveState + STATE_SLAVE, slaveRecord.getRowId());
                ofSlave(queuedRowId);
                isSlaveConsumed = true;
                return true;
            }
            final long state = masterKeyState();
            final long masterRowId = masterRecord.getRowId();
            keyStates.set(state + STATE_MASTER, masterRowId);
            isMasterConsumed = true;
            if (state == slaveState) {
                keyStates.set(state + STATE_SLAVE, slaveRecord.getRowId());
                record.of(masterRecord, slaveRecord);
                isSlaveConsumed = true;
                return true;
            }
            final long entry = pendingMasters.size();
            pendingMasters.add(masterRowId);
            pendingMasters.add(-1);
            pendingMasters.add(state);
            if (keyStates.get(state + STATE_GROUP) == groupId && keyStates.get(state + STATE_HEAD) > -1) {
                pendingMasters.set(keyStates.get(state + STATE_TAIL) + ENTRY_NEXT, entry);
            } else {
                keyStates.set(state + STATE_GROUP, groupId);
                keyStates.set(state + STATE_HEAD, entry);
            }
            keyStates.set(state + STATE_TAIL, entry);
            return false;
        }

        private void resetState() {
            joinKeyMap.clear();
            keyStates.clear();
            pendingMasters.clear();
            flushIndex = -1;
            groupId = 0;
            hasMaster = false;
            hasSlave = false;
            isGroupOpen = false;
            isMasterConsumed = true;
            isSlaveConsumed = true;
        }

        private long slaveKeyState() {
            if (slaveKeyState == -1) {
                slaveKeyState = keyState(slaveRecord, slaveKeySink);
            }
            return slaveKeyState;
        }

        // emits the pending slave row with the first queued master row of its key in the open timestamp group, else
        // with the latest master row of its key
        private void slaveLeads() {
            final long state = slaveKeyState();
            final long queuedRowId = isGroupOpen ? takePendingMaster(state) : NULL_ROWID;
            ofSlave(queuedRowId != NULL_ROWID ? queuedRowId : keyStates.get(state + STATE_MASTER));
            keyStates.set(state + STATE_SLAVE, slaveRecord.getRowId());
            isSlaveConsumed = true;
        }

        // removes the first master row of the key's queue in the open timestamp group and returns its row id,
        // NULL_ROWID when the queue is empty
        private long takePendingMaster(long state) {
            if (keyStates.get(state + STATE_GROUP) != groupId) {
                return NULL_ROWID;
            }
            final long head = keyStates.get(state + STATE_HEAD);
            if (head < 0) {
                return NULL_ROWID;
            }
            final long rowId = pendingMasters.get(head);
            pendingMasters.set(head, NULL_ROWID);
            keyStates.set(state + STATE_HEAD, pendingMasters.get(head + ENTRY_NEXT));
            return rowId;
        }

        @Override
        protected boolean isMasterNullExtended() {
            return true;
        }

        @Override
        protected boolean isSlaveNullExtended() {
            return true;
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) {
            this.circuitBreaker = executionContext.getCircuitBreaker();
            if (!isOpen) {
                isOpen = true;
                joinKeyMap.setMemoryTracker(executionContext.getMemoryTracker());
                joinKeyMap.reopen();
                keyStates.setMemoryTracker(executionContext.getMemoryTracker());
                keyStates.reopen();
                pendingMasters.setMemoryTracker(executionContext.getMemoryTracker());
                pendingMasters.reopen();
            }
            // avoid resetting these
            if (this.masterCursor == null) {
                this.masterCursor = masterCursor;
                this.slaveCursor = slaveCursor;
                masterRecord = masterCursor.getRecord();
                slaveRecord = slaveCursor.getRecord();
                masterRecord2 = masterCursor.getRecordB();
                slaveRecord2 = slaveCursor.getRecordB();
            }
            resetState();
        }
    }
}
