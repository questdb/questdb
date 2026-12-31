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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordIdSink;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Nested Loop with filter join.
 * Iterates on master factory in outer loop and on slave factory in inner loop
 * and returns all row pairs matching filter plus all unmatched rows from master and slave factory.
 */
public class NestedLoopFullJoinRecordCursorFactory extends AbstractLegacyJoinRecordCursorFactory implements OuterJoinRecordSource {
    private NestedLoopFullRecordCursor cursor;
    private Function filter;
    private boolean isCursorOpened;

    public NestedLoopFullJoinRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record masterNullRecord,
            @NotNull Record slaveNullRecord
    ) {
        this(configuration, metadata, masterFactory, slaveFactory, columnSplit, filter, masterNullRecord, slaveNullRecord, null);
    }

    public NestedLoopFullJoinRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record masterNullRecord,
            @NotNull Record slaveNullRecord,
            @Nullable CoalescedTagSpec tagSpec
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        this.filter = filter;
        Map matchIdsMap = null;
        try {
            matchIdsMap = MapFactory.createUnorderedMap(configuration, RecordIdSink.RECORD_ID_COLUMN_TYPE, ArrayColumnTypes.EMPTY, false, false);
            this.cursor = new NestedLoopFullRecordCursor(columnSplit, filter, matchIdsMap, masterNullRecord, slaveNullRecord, tagSpec);
        } catch (Throwable e) {
            // the code generator frees the master, the slave and the filter when the constructor fails
            Misc.free(matchIdsMap);
            throw e;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return slaveFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor masterCursor = masterFactory.getCursor(executionContext);
        RecordCursor slaveCursor = null;
        try {
            slaveCursor = slaveFactory.getCursor(executionContext);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext);
            isCursorOpened = true;
            return cursor;
        } catch (Throwable ex) {
            Misc.free(masterCursor);
            Misc.free(slaveCursor);
            // of() reopens the match-ids map before it assigns the master/slave cursors, so a
            // breach there leaves them unset; close() frees the map and resets isOpen for reuse.
            Misc.free(cursor);
            throw ex;
        }
    }

    @Override
    public @Nullable Record getOuterJoinRecord() {
        return isCursorOpened && cursor != null ? cursor.getRecord() : null;
    }

    @Override
    public int getScanDirection() {
        return masterFactory.getScanDirection();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return super.isStableAcrossRewinds() && filter.isStableWithinExecution();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return masterFactory.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Nested Loop Full Join");
        sink.attr("filter").val(filter);
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        isCursorOpened = false;
        final NestedLoopFullRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        Throwable failure = closeJoinOwnersBestEffort();
        // the cursor releases the filter's cursor state on close, so it closes before the filter
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class NestedLoopFullRecordCursor extends AbstractJoinCursor {
        private final Function filter;
        private final JoinSymbolTableSource filterSymbolTableSource;
        // Holds the indexes of the slave rows that matched at least one master row. The index is the
        // position of the row in a pass over the slave cursor. A row id does not identify a slave row:
        // a join record returns the row id of its master row, so all rows joined to one master row share
        // an id, and a join record with a NULL-extended master side or a UNION record has no row id.
        private final Map matchIdsMap;
        private final FullOuterJoinRecord record;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isMasterHasNextPending;
        private boolean isMatch;
        private boolean isOpen;
        private boolean masterHasNext;
        // position of the next slave row in the current pass over the slave cursor
        private long slaveRowIndex;

        public NestedLoopFullRecordCursor(
                int columnSplit,
                Function filter,
                Map matchIdsMap,
                Record masterNullRecord,
                Record slaveNullRecord,
                @Nullable CoalescedTagSpec tagSpec
        ) {
            super(columnSplit, tagSpec, true);
            this.record = tagSpec != null
                    ? new CoalescedTagFullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord, tagSpec, getDynamicSymbolDicts())
                    : new FullOuterJoinRecord(columnSplit, masterNullRecord, slaveNullRecord);
            this.filter = filter;
            this.filterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
            this.isMatch = false;
            this.matchIdsMap = matchIdsMap;
            isOpen = false;
        }

        @Override
        public void close() {
            if (isOpen) {
                super.close();
                Misc.free(matchIdsMap);
                isOpen = false;
            }
            filter.cursorClosed();
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (isMasterHasNextPending) {
                    masterHasNext = masterCursor.hasNext();
                    isMasterHasNextPending = false;
                }

                if (!masterHasNext) {
                    while (slaveCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        MapKey keys = matchIdsMap.withKey();
                        keys.putLong(slaveRowIndex++);
                        if (keys.findValue() == null) {
                            record.hasMaster(false);
                            return true;
                        }
                    }
                    return false;
                }

                while (slaveCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final long rowIndex = slaveRowIndex++;
                    if (filter.getBool(record)) {
                        MapKey keys = matchIdsMap.withKey();
                        keys.putLong(rowIndex);
                        keys.createValue();
                        isMatch = true;
                        return true;
                    }
                }

                if (!isMatch) {
                    isMatch = true;
                    record.hasSlave(false);
                    return true;
                }

                isMatch = false;
                slaveCursor.toTop();
                slaveRowIndex = 0;
                record.hasSlave(true);
                isMasterHasNextPending = true;
            }
        }

        @Override
        public long preComputedStateSize() {
            return masterCursor.preComputedStateSize() + slaveCursor.preComputedStateSize();
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            slaveCursor.toTop();
            slaveRowIndex = 0;
            filter.toTop();
            isMatch = false;
            isMasterHasNextPending = true;
            // A read that stopped right after a NULL-extended row left one side on its NULL record, and the
            // filter of the first master row reads both sides.
            record.hasMaster(true);
            record.hasSlave(true);
            matchIdsMap.clear();
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) throws SqlException {
            if (!isOpen) {
                isOpen = true;
                matchIdsMap.setMemoryTracker(executionContext.getMemoryTracker());
                matchIdsMap.reopen();
            }
            initDynamicSymbolDicts(executionContext);
            // filter.init() resolves symbols through a source over the master/slave cursors. Adopt the
            // cursors last so an init() throw above leaves them unset for the getCursor() catch.
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, executionContext);
            record.of(masterCursor.getRecord(), slaveCursor.getRecord());
            slaveRowIndex = 0;
            // a reader can close the previous cursor right after a row, with the match of its master row still set
            isMatch = false;
            isMasterHasNextPending = true;
            circuitBreaker = executionContext.getCircuitBreaker();
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
