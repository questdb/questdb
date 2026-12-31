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

import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

public abstract class AbstractHashOuterJoinLightRecordCursor extends AbstractJoinCursor {
    protected final Map joinKeyMap;
    protected final LongChain slaveChain;
    // Owned by the factory; the cursor releases its native caches on close()
    // and binds the per-query tracker before the subclass calls initSources().
    @Nullable
    private final SymbolTranslatingRecord translatingRecord;
    protected SqlExecutionCircuitBreaker circuitBreaker;
    protected boolean isMapBuilt;
    protected boolean isOpen;
    protected Record masterRecord;
    protected LongChain.Cursor slaveChainCursor;
    protected Record slaveRecord;

    public AbstractHashOuterJoinLightRecordCursor(
            int columnSplit,
            Map joinKeyMap,
            LongChain slaveChain,
            @Nullable SymbolTranslatingRecord translatingRecord
    ) {
        this(columnSplit, joinKeyMap, slaveChain, translatingRecord, null);
    }

    public AbstractHashOuterJoinLightRecordCursor(
            int columnSplit,
            Map joinKeyMap,
            LongChain slaveChain,
            @Nullable SymbolTranslatingRecord translatingRecord,
            @Nullable CoalescedTagSpec tagSpec
    ) {
        this(columnSplit, joinKeyMap, slaveChain, translatingRecord, tagSpec, false);
    }

    public AbstractHashOuterJoinLightRecordCursor(
            int columnSplit,
            Map joinKeyMap,
            LongChain slaveChain,
            @Nullable SymbolTranslatingRecord translatingRecord,
            @Nullable CoalescedTagSpec tagSpec,
            boolean isFullOuterJoin
    ) {
        super(columnSplit, tagSpec, isFullOuterJoin);
        isOpen = false;
        this.joinKeyMap = joinKeyMap;
        this.slaveChain = slaveChain;
        this.translatingRecord = translatingRecord;
    }

    @Override
    public void close() {
        if (isOpen) {
            isOpen = false;
            joinKeyMap.close();
            slaveChain.close();
            Misc.free(translatingRecord);
            super.close();
        }
    }

    @Override
    public long preComputedStateSize() {
        return RecordCursor.fromBool(isMapBuilt);
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void toTop() {
        masterCursor.toTop();
        slaveChainCursor = null;
        if (!isMapBuilt) {
            slaveCursor.toTop();
            joinKeyMap.clear();
            slaveChain.clear();
        }
    }

    protected static void populateRowIDHashMap(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map keyMap,
            RecordSink recordSink,
            LongChain rowIDChain,
            Record keyRecord
    ) {
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

            MapKey key = keyMap.withKey();
            key.put(keyRecord, recordSink);
            MapValue value = key.createValue();
            if (value.isNew()) {
                value.putInt(0, rowIDChain.put(record.getRowId(), -1));
            } else {
                value.putInt(0, rowIDChain.put(record.getRowId(), value.getInt(0)));
            }
        }
    }

    protected static void populateRowIDHashMapWithFilterState(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map keyMap,
            RecordSink recordSink,
            LongChain rowIDChain,
            Record keyRecord
    ) {
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

            MapKey key = keyMap.withKey();
            key.put(keyRecord, recordSink);
            MapValue value = key.createValue();
            if (value.isNew()) {
                value.putInt(0, rowIDChain.put(record.getRowId(), LongChain.CHAIN_END));
                value.putInt(1, HashOuterJoinFilteredLightRecordCursorFactory.BUCKET_UNFILTERED);
            } else {
                value.putInt(0, rowIDChain.put(record.getRowId(), value.getInt(0)));
            }
        }
    }

    protected static void populateRowIDHashMapWithMatchedFlag(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map keyMap,
            RecordSink recordSink,
            LongChain rowIDChain,
            Record keyRecord
    ) {
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

            MapKey key = keyMap.withKey();
            key.put(keyRecord, recordSink);
            MapValue value = key.createValue();
            if (value.isNew()) {
                value.putInt(0, rowIDChain.put(record.getRowId(), -1));
                value.putBool(1, false);
            } else {
                value.putInt(0, rowIDChain.put(record.getRowId(), value.getInt(0)));
            }
        }
    }

    // A subclass opens its own state and calls ofWithoutAdopt() before it adopts the cursors into
    // masterCursor and slaveCursor, which it does last. When of() throws, the factory's getCursor()
    // catch frees the child cursors and then closes this cursor, so a cursor that had already adopted
    // them would free them twice.
    protected abstract void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException;

    // Sets up the per-run join state from the master/slave cursors without adopting them into the owned
    // fields, letting a filtered subclass run its throwing filter.init() and adopt the cursors last.
    protected void ofWithoutAdopt(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (!isOpen) {
            isOpen = true;
            slaveChain.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
            slaveChain.reopen();
            joinKeyMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
            joinKeyMap.reopen();
        }
        initDynamicSymbolDicts(sqlExecutionContext);
        if (translatingRecord != null) {
            translatingRecord.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
        }
        this.circuitBreaker = sqlExecutionContext.getCircuitBreaker();
        masterRecord = masterCursor.getRecord();
        slaveRecord = slaveCursor.getRecordB();
        slaveChainCursor = null;
        isMapBuilt = false;
    }
}
