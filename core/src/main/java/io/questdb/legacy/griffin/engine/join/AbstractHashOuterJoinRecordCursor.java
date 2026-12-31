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

import io.questdb.cairo.RecordChain;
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

public abstract class AbstractHashOuterJoinRecordCursor extends AbstractJoinCursor {
    protected final Map joinKeyMap;
    protected final RecordChain slaveChain;
    // Owned by the factory; the cursor releases its native caches on close()
    // and binds the per-query tracker before the subclass calls initSources().
    @Nullable
    private final SymbolTranslatingRecord translatingRecord;
    protected SqlExecutionCircuitBreaker circuitBreaker;
    protected boolean isMapBuilt;
    protected boolean isOpen;
    protected Record masterRecord;
    protected Record slaveRecord;
    protected boolean useSlaveCursor;

    public AbstractHashOuterJoinRecordCursor(
            int columnSplit,
            Map joinKeyMap,
            RecordChain slaveChain,
            @Nullable SymbolTranslatingRecord translatingRecord
    ) {
        this(columnSplit, joinKeyMap, slaveChain, translatingRecord, null);
    }

    public AbstractHashOuterJoinRecordCursor(
            int columnSplit,
            Map joinKeyMap,
            RecordChain slaveChain,
            @Nullable SymbolTranslatingRecord translatingRecord,
            @Nullable CoalescedTagSpec tagSpec
    ) {
        this(columnSplit, joinKeyMap, slaveChain, translatingRecord, tagSpec, false);
    }

    public AbstractHashOuterJoinRecordCursor(
            int columnSplit,
            Map joinKeyMap,
            RecordChain slaveChain,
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
        useSlaveCursor = false;
        if (!isMapBuilt) {
            slaveCursor.toTop();
            joinKeyMap.clear();
            slaveChain.clear();
        }
    }

    protected static long populateRecordHashMap(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map map,
            RecordSink recordSink,
            RecordChain chain,
            Record keyRecord
    ) {
        final Record record = cursor.getRecord();
        long rowCount = 0;
        // Consult the breaker before the build loop, so an empty build side still observes cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

            MapKey key = map.withKey();
            key.put(keyRecord, recordSink);
            MapValue value = key.createValue();
            if (value.isNew()) {
                long offset = chain.put(record, -1);
                value.putLong(0, offset); // chain head offset
                value.putLong(1, offset); // chain tail offset
                value.putLong(2, 1); // record count for the key
            } else {
                value.putLong(1, chain.put(record, value.getLong(1)));
                value.addLong(2, 1);
            }
            rowCount++;
        }
        return rowCount;
    }

    protected static long populateRecordHashMapWithFilterState(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map map,
            RecordSink recordSink,
            RecordChain chain,
            Record keyRecord
    ) {
        final Record record = cursor.getRecord();
        long rowCount = 0;
        // Consult the breaker before the build loop, so an empty build side still observes cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

            MapKey key = map.withKey();
            key.put(keyRecord, recordSink);
            MapValue value = key.createValue();
            if (value.isNew()) {
                long offset = chain.put(record, -1);
                value.putLong(0, offset); // chain head offset
                value.putLong(1, offset); // chain tail offset
                value.putLong(2, HashOuterJoinFilteredLightRecordCursorFactory.BUCKET_UNFILTERED);
            } else {
                value.putLong(1, chain.put(record, value.getLong(1)));
            }
            rowCount++;
        }
        return rowCount;
    }

    protected static void populateRecordHashMapWithMatchFlag(
            SqlExecutionCircuitBreaker circuitBreaker,
            RecordCursor cursor,
            Map map,
            RecordSink recordSink,
            RecordChain chain,
            Record keyRecord
    ) {
        final Record record = cursor.getRecord();
        // Consult the breaker before the build loop, so an empty build side still observes cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        while (cursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

            MapKey key = map.withKey();
            key.put(keyRecord, recordSink);
            MapValue value = key.createValue();
            if (value.isNew()) {
                long offset = chain.put(record, -1);
                value.putLong(0, offset); // chain head offset
                value.putLong(1, offset); // chain tail offset
                value.putLong(2, 1); // record count for the key
                value.putBool(3, false);
            } else {
                value.putLong(1, chain.put(record, value.getLong(1)));
                value.addLong(2, 1);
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
            joinKeyMap.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
            joinKeyMap.reopen();
        }
        initDynamicSymbolDicts(sqlExecutionContext);
        // Bind the per-query tracker before any slaveChain write. The chain's
        // inner MemoryCARW is lazy by construction, so the next chain.put()
        // triggers a malloc that lands under this tracker. After the cursor's
        // close(), the chain's backing is freed against the same tracker.
        slaveChain.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
        if (translatingRecord != null) {
            translatingRecord.setMemoryTracker(sqlExecutionContext.getMemoryTracker());
        }
        this.circuitBreaker = sqlExecutionContext.getCircuitBreaker();
        masterRecord = masterCursor.getRecord();
        slaveRecord = slaveChain.getRecord();
        slaveChain.setSymbolTableResolver(slaveCursor);
        useSlaveCursor = false;
        isMapBuilt = false;
    }
}
