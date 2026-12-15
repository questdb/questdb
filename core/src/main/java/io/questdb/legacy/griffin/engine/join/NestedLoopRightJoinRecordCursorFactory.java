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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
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
 * Iterates on slave factory in outer loop and on master factory in inner loop
 * and returns all row pairs matching filter plus all unmatched rows from slave factory.
 */
public class NestedLoopRightJoinRecordCursorFactory extends AbstractLegacyJoinRecordCursorFactory implements OuterJoinRecordSource {
    private NestedLoopRightRecordCursor cursor;
    private Function filter;
    private boolean isCursorOpened;

    public NestedLoopRightJoinRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record nullRecord
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        this.filter = filter;
        this.cursor = new NestedLoopRightRecordCursor(columnSplit, filter, nullRecord);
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
            masterCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            slaveCursor = slaveFactory.getCursor(executionContext);
            cursor.of(masterCursor, slaveCursor, executionContext);
            isCursorOpened = true;
            return cursor;
        } catch (Throwable ex) {
            cursor.masterCursor = null;
            cursor.slaveCursor = null;
            Misc.free(masterCursor);
            Misc.free(slaveCursor);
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
        sink.type("Nested Loop Right Join");
        sink.attr("filter").val(filter);
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        isCursorOpened = false;
        final NestedLoopRightRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        Throwable failure = closeJoinOwnersBestEffort();
        // the cursor releases the filter's cursor state on close, so it closes before the filter
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class NestedLoopRightRecordCursor extends AbstractJoinCursor {
        private final Function filter;
        private final JoinSymbolTableSource filterSymbolTableSource;
        private final RightOuterJoinRecord record;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isMatch;
        private boolean isSlaveHasNextPending;
        private boolean slaveHasNext;

        public NestedLoopRightRecordCursor(int columnSplit, Function filter, Record nullRecord) {
            super(columnSplit);
            this.record = new RightOuterJoinRecord(columnSplit, nullRecord);
            this.filter = filter;
            this.filterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
            this.isMatch = false;
        }

        @Override
        public void close() {
            super.close();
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
                if (isSlaveHasNextPending) {
                    slaveHasNext = slaveCursor.hasNext();
                    isSlaveHasNextPending = false;
                }

                if (!slaveHasNext) {
                    return false;
                }

                while (masterCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (filter.getBool(record)) {
                        isMatch = true;
                        return true;
                    }
                }

                if (!isMatch) {
                    isMatch = true;
                    record.hasMaster(false);
                    return true;
                }

                isMatch = false;
                masterCursor.toTop();
                record.hasMaster(true);
                isSlaveHasNextPending = true;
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
            filter.toTop();
            isMatch = false;
            isSlaveHasNextPending = true;
            record.hasMaster(true);
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) throws SqlException {
            // filter.init() resolves symbols through a source over the master/slave cursors. Adopt the
            // cursors last so an init() throw leaves them unset: the getCursor() catch closes them, and
            // close() must not close them again after the child factories freed their functions.
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, executionContext);
            record.of(masterCursor.getRecord(), slaveCursor.getRecord());
            // a reader can close the previous cursor right after a row, with the match of its slave row still set
            isMatch = false;
            isSlaveHasNextPending = true;
            circuitBreaker = executionContext.getCircuitBreaker();
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
