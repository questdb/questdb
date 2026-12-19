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
 * Iterates on master factory in outer loop and on slave factory in inner loop
 * and returns all row pairs matching filter plus all unmatched rows from master factory.
 */
public class NestedLoopLeftJoinRecordCursorFactory extends AbstractLegacyJoinRecordCursorFactory {
    private final boolean preservesScanOrder;
    private NestedLoopLeftRecordCursor cursor;
    private Function filter;

    public NestedLoopLeftJoinRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record nullRecord
    ) {
        this(metadata, masterFactory, slaveFactory, columnSplit, filter, nullRecord, true);
    }

    public NestedLoopLeftJoinRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record nullRecord,
            boolean preservesScanOrder
    ) {
        this(metadata, masterFactory, slaveFactory, columnSplit, filter, nullRecord, preservesScanOrder, null);
    }

    public NestedLoopLeftJoinRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record nullRecord,
            boolean preservesScanOrder,
            @Nullable CoalescedTagSpec tagSpec
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        this.preservesScanOrder = preservesScanOrder;
        this.filter = filter;
        this.cursor = new NestedLoopLeftRecordCursor(columnSplit, filter, nullRecord, tagSpec);
    }

    @Override
    public boolean followedOrderByAdvice() {
        return preservesScanOrder && masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor masterCursor = masterFactory.getCursor(executionContext);
        RecordCursor slaveCursor = null;
        try {
            slaveCursor = slaveFactory.getCursor(executionContext);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext);
            return cursor;
        } catch (Throwable ex) {
            cursor.clearDynamicSymbolDicts();
            cursor.masterCursor = null;
            cursor.slaveCursor = null;
            Misc.free(masterCursor);
            Misc.free(slaveCursor);
            throw ex;
        }
    }

    @Override
    public int getScanDirection() {
        return preservesScanOrder ? masterFactory.getScanDirection() : SCAN_DIRECTION_OTHER;
    }

    @Override
    public @Nullable RecordCursorFactory getTailWindowBase() {
        return preservesScanOrder
                && filter.isStableWithinExecution()
                && cursor.outerJoinCheck == null
                && !slaveFactory.isRewindRecomputing()
                && slaveFactory.isLegacyStableWithinExecution()
                ? masterFactory : null;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return super.isStableAcrossRewinds() && filter.isStableWithinExecution();
    }

    @Override
    public boolean isTailWindowBlocking() {
        return preservesScanOrder;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    // Skips the master rows whose key the INNER hash join that reads this join's rows cannot match, see
    // SqlCodeGenerator.generateJoins(). The hash join drops every row of such a master row, matched or
    // NULL-extended alike.
    public void setJoinKeyFilter(JoinKeyFilter filter) {
        cursor.keyFilterGate.setFilter(filter);
    }

    // Returns a master row that a RIGHT or FULL join written after this join NULL-extended once, with NULL in
    // the slave columns, without reading the slave, see OuterJoinNullCheck. SqlCodeGenerator.generateJoins()
    // sets the check when this join runs after such outer joins.
    public void setOuterJoinCheck(OuterJoinNullCheck check) {
        cursor.outerJoinCheck = check;
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return preservesScanOrder && masterFactory.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Nested Loop Left Join");
        sink.attr("filter").val(filter);
        if (cursor.keyFilterGate.hasFilter()) {
            sink.attr("joinKeyCheck").val(true);
        }
        if (cursor.outerJoinCheck != null) {
            sink.attr("outerJoinCheck").val(true);
        }
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final NestedLoopLeftRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        Throwable failure = closeJoinOwnersBestEffort();
        // the cursor releases the filter's cursor state on close, so it closes before the filter
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class NestedLoopLeftRecordCursor extends AbstractJoinCursor {
        private final Function filter;
        private final JoinSymbolTableSource filterSymbolTableSource;
        private final JoinKeyFilterGate keyFilterGate = new JoinKeyFilterGate();
        private final OuterJoinRecord record;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isMasterHasNextPending;
        private boolean isMatch;
        // the current row is a master row that an outer join NULL-extended, see setOuterJoinCheck()
        private boolean isOuterJoinNullRow;
        private boolean masterHasNext;
        private OuterJoinNullCheck outerJoinCheck;
        // the slave rows that the scan of the current master row has read, which JoinKeyFilterGate takes as
        // the slave's row count once a scan finishes
        private long slaveRowsInPass;

        public NestedLoopLeftRecordCursor(int columnSplit, Function filter, Record nullRecord, @Nullable CoalescedTagSpec tagSpec) {
            super(columnSplit, tagSpec);
            this.record = tagSpec != null
                    ? new CoalescedTagOuterJoinRecord(columnSplit, nullRecord, tagSpec, getDynamicSymbolDicts())
                    : new OuterJoinRecord(columnSplit, nullRecord);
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
                if (isMasterHasNextPending) {
                    if (isOuterJoinNullRow) {
                        isOuterJoinNullRow = false;
                        record.hasSlave(true);
                    }
                    masterHasNext = nextMasterRow();
                    isMasterHasNextPending = false;
                    slaveRowsInPass = 0;
                    if (masterHasNext && outerJoinCheck != null && outerJoinCheck.isNullExtended()) {
                        isOuterJoinNullRow = true;
                        isMasterHasNextPending = true;
                        record.hasSlave(false);
                        return true;
                    }
                }

                if (!masterHasNext) {
                    return false;
                }

                while (slaveCursor.hasNext()) {
                    slaveRowsInPass++;
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (filter.getBool(record)) {
                        isMatch = true;
                        return true;
                    }
                }
                if (keyFilterGate.isCountingSlaveRows()) {
                    keyFilterGate.setSlaveRowCount(slaveRowsInPass);
                }

                if (!isMatch) {
                    isMatch = true;
                    record.hasSlave(false);
                    return true;
                }

                isMatch = false;
                slaveCursor.toTop();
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
            filter.toTop();
            isMatch = false;
            isOuterJoinNullRow = false;
            isMasterHasNextPending = true;
            record.hasSlave(true);
        }

        private boolean nextMasterRow() {
            while (masterCursor.hasNext()) {
                if (!keyFilterGate.isRowDropped(record)) {
                    return true;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            }
            return false;
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) throws SqlException {
            // filter.init() resolves symbols through a source over the master/slave cursors. Adopt the
            // cursors last so an init() throw leaves them unset: the getCursor() catch closes them, and
            // close() must not close them again after the child factories freed their functions.
            initDynamicSymbolDicts(executionContext);
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, executionContext);
            if (outerJoinCheck != null) {
                outerJoinCheck.of();
            }
            record.of(masterCursor.getRecord(), slaveCursor.getRecord());
            // a reader can close the previous cursor right after a row, with the match of its master row still set
            isMatch = false;
            isOuterJoinNullRow = false;
            isMasterHasNextPending = true;
            // not the slave's size: a parent may still be opening its other cursors, see JoinKeyFilterGate
            keyFilterGate.of(slaveCursor);
            circuitBreaker = executionContext.getCircuitBreaker();
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }
}
