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
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SingleRecordSink;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TimeFrame;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.SymbolTranslatingRecord;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Specialized ASOF join cursor factory usable when the slave table supports TimeFrameRecordCursor.
 * <p>
 * It conceptually extends {@link AsOfJoinFastRecordCursorFactory} by adding a filter function to the slave records
 * to be applied before the join. It also optionally supports crossindex projection of the slave records.
 * <p>
 * <strong>Important</strong>: the filter is tested <strong>before</strong> applying the crossindex projection!
 */
public final class FilteredAsOfJoinFastRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    private final FilteredAsOfJoinKeyedFastRecordCursor cursor;
    private final RecordSink masterKeySink;
    private final SelectedRecordCursorFactory.SelectedTimeFrameCursor selectedTimeFrameCursor;
    private final RecordSink slaveKeySink;
    private final long toleranceInterval;
    private @Nullable Function keyCheck;
    private boolean origHasSlave;
    private Function slaveRecordFilter;
    private @Nullable SymbolTranslatingRecord symbolTranslatingRecord;

    /**
     * Creates a new instance with filtered slave record support and optional crossindex projection.
     *
     * @param configuration         configuration
     * @param metadata              metadata of the resulting record factory
     * @param masterFactory         master record factory
     * @param masterKeySink         master key sink
     * @param slaveFactory          slave record factory
     * @param slaveKeySink          slave key sink
     * @param slaveRecordFilter     filter function for slave records (applied before projection)
     * @param columnSplit           number of columns to be split between master and slave
     * @param slaveNullRecord       null record to be used when the slave record is not found, projection is NOT applied on this record
     * @param slaveColumnCrossIndex optional crossindex for projecting the slave records, can be null
     * @param slaveTimestampIndex   timestamp column index in slave table after projection
     * @param keyCheck              the predicate over the master row that a slave row can match it, which the
     *                              factory owns, or null when the join looks up every key
     */
    public FilteredAsOfJoinFastRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull RecordCursorFactory masterFactory,
            @NotNull RecordSink masterKeySink,
            @NotNull RecordCursorFactory slaveFactory,
            @NotNull RecordSink slaveKeySink,
            @NotNull Function slaveRecordFilter,
            int columnSplit,
            @NotNull Record slaveNullRecord,
            @Nullable IntList slaveColumnCrossIndex,
            int slaveTimestampIndex,
            long toleranceInterval,
            int @Nullable [] masterSymbolKeyColumnIndices,
            int @Nullable [] slaveSymbolKeyColumnIndices,
            @Nullable Function keyCheck
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        assert slaveFactory.supportsTimeFrameCursor();
        this.keyCheck = keyCheck;
        this.slaveRecordFilter = slaveRecordFilter;
        this.masterKeySink = masterKeySink;
        this.slaveKeySink = slaveKeySink;
        try {
            long maxSinkTargetHeapSize = (long) configuration.getSqlHashJoinValuePageSize() * configuration.getSqlHashJoinValueMaxPages();
            this.cursor = new FilteredAsOfJoinKeyedFastRecordCursor(
                    columnSplit,
                    slaveNullRecord,
                    masterFactory.getMetadata().getTimestampIndex(),
                    new SingleRecordSink(maxSinkTargetHeapSize, MemoryTag.NATIVE_RECORD_CHAIN, SingleRecordSink.OWNER_ASOF_JOIN,
                            SingleRecordSink.CONFIG_KEYS_ASOF_JOIN),
                    slaveTimestampIndex,
                    new SingleRecordSink(maxSinkTargetHeapSize, MemoryTag.NATIVE_RECORD_CHAIN, SingleRecordSink.OWNER_ASOF_JOIN,
                            SingleRecordSink.CONFIG_KEYS_ASOF_JOIN),
                    masterFactory.getMetadata().getTimestampType(),
                    slaveFactory.getMetadata().getTimestampType(),
                    configuration.getSqlAsOfJoinLookAhead()
            );
            if (slaveColumnCrossIndex != null && SelectedRecordCursorFactory.isCrossedIndex(slaveColumnCrossIndex)) {
                this.selectedTimeFrameCursor = new SelectedRecordCursorFactory.SelectedTimeFrameCursor(slaveColumnCrossIndex, slaveFactory.recordCursorSupportsRandomAccess(), slaveTimestampIndex);
            } else {
                this.selectedTimeFrameCursor = null;
            }
            this.toleranceInterval = toleranceInterval;
            this.symbolTranslatingRecord = masterSymbolKeyColumnIndices != null
                    ? new SymbolTranslatingRecord(configuration, masterFactory.getMetadata().getColumnCount(), masterSymbolKeyColumnIndices, slaveSymbolKeyColumnIndices)
                    : null;
        } catch (Throwable th) {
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
        TimeFrameCursor baseTimeFrameCursor = null;
        TimeFrameCursor slaveCursor = null;
        try {
            baseTimeFrameCursor = slaveFactory.getTimeFrameCursor(executionContext);
            Record filterRecord = baseTimeFrameCursor.getRecordB();
            slaveRecordFilter.init(baseTimeFrameCursor, executionContext);
            if (keyCheck != null) {
                keyCheck.init(masterCursor, executionContext);
            }
            slaveCursor = selectedTimeFrameCursor == null ? baseTimeFrameCursor : selectedTimeFrameCursor.of(baseTimeFrameCursor);
            // Bind the per-query tracker before of(); the cursor's of()
            // reopens its SingleRecordSinks, so the first malloc lands
            // under the bound tracker.
            cursor.setMemoryTracker(executionContext.getMemoryTracker());
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
            cursor.of(masterCursor, slaveCursor, filterRecord, executionContext.getCircuitBreaker());
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor != null ? slaveCursor : baseTimeFrameCursor);
            Misc.free(masterCursor);
            // of() reopens the sinks and caches before adopting the cursors, so close() here frees
            // only the partial heap.
            Misc.free(cursor);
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
        sink.type("Filtered AsOf Join Fast");
        sink.attr("filter").val(slaveRecordFilter, slaveFactory);
        sink.optAttr("keyCheck", keyCheck, masterFactory);
        if (symbolTranslatingRecord != null) {
            sink.attr("symbolKeyJoin").val(true);
        }
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final Function slaveRecordFilter = this.slaveRecordFilter;
        this.slaveRecordFilter = null;
        final Function keyCheck = this.keyCheck;
        this.keyCheck = null;
        final SymbolTranslatingRecord symbolTranslatingRecord = this.symbolTranslatingRecord;
        this.symbolTranslatingRecord = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, slaveRecordFilter);
        failure = Misc.freeBestEffort(failure, symbolTranslatingRecord);
        failure = Misc.freeBestEffort(failure, keyCheck);
        CairoException.rethrowCleanupFailure(failure);
    }

    // The cursor calls this from close() to release what slaveRecordFilter.init() and
    // keyCheck.init() built. _close() nulls them before freeing them.
    private void filterCursorClosed() {
        Throwable failure = Function.cursorClosedBestEffort(null, slaveRecordFilter);
        failure = Function.cursorClosedBestEffort(failure, keyCheck);
        CairoException.rethrowCleanupFailure(failure);
    }

    private class FilteredAsOfJoinKeyedFastRecordCursor extends AbstractAsOfJoinFastRecordCursor {
        private final SingleRecordSink masterSinkTarget;
        private final SingleRecordSink slaveSinkTarget;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private Record filterRecord;
        // Record used for master key serialization. Set once in of() to either
        // masterRecord or SymbolTranslatingRecord wrapping it, so that getInt()
        // on symbol key columns returns slave symbol IDs.
        private Record masterKeyRecord;
        private int unfilteredCursorFrameIndex = -1;
        private long unfilteredRecordRowId = -1;

        public FilteredAsOfJoinKeyedFastRecordCursor(
                int columnSplit,
                Record nullRecord,
                int masterTimestampIndex,
                SingleRecordSink masterSinkTarget,
                int slaveTimestampIndex,
                SingleRecordSink slaveSinkTarget,
                int masterTimestampType,
                int slaveTimestampType,
                int lookahead
        ) {
            super(columnSplit, nullRecord, masterTimestampIndex, masterTimestampType, slaveTimestampIndex, slaveTimestampType, lookahead);
            this.masterSinkTarget = masterSinkTarget;
            this.slaveSinkTarget = slaveSinkTarget;
        }

        @Override
        public void close() {
            super.close();
            masterSinkTarget.close();
            slaveSinkTarget.close();
            Misc.free(symbolTranslatingRecord);
            filterCursorClosed();
        }

        @Override
        public boolean hasNext() {
            if (!masterCursor.hasNext()) {
                return false;
            }

            final long masterTimestamp = scaleTimestamp(masterRecord.getTimestamp(masterTimestampIndex), masterTimestampScale);
            TimeFrame timeFrame = slaveTimeFrameCursor.getTimeFrame();
            record.hasSlave(origHasSlave);
            if (unfilteredRecordRowId != -1 && slaveRecB.getRowId() != unfilteredRecordRowId) {
                slaveTimeFrameCursor.recordAt(slaveRecB, unfilteredRecordRowId);
            }
            if (unfilteredCursorFrameIndex != -1 && (timeFrame.getFrameIndex() != unfilteredCursorFrameIndex || !timeFrame.isOpen())) {
                slaveTimeFrameCursor.jumpTo(unfilteredCursorFrameIndex);
                slaveTimeFrameCursor.open();
            }

            if (masterTimestamp >= lookaheadTimestamp) {
                nextSlave(masterTimestamp);
                origHasSlave = record.hasSlave();
                unfilteredRecordRowId = slaveRecB.getRowId();
                unfilteredCursorFrameIndex = timeFrame.getFrameIndex();
            }

            if (!record.hasSlave()) {
                // the non-filtering algo did not find a matching record in the slave table.
                // this means the slave table does not have a single record with a timestamp that is less than or equal
                // to the master record's timestamp.
                return true;
            }

            // ok, the non-keyed matcher found a record with a matching timestamp.
            // we have to make sure the JOIN keys match as well.
            if (keyCheck != null && !keyCheck.getBool(masterRecord)) {
                record.hasSlave(false);
                return true;
            }
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.resetNonExistentKeyFlag();
            }
            masterSinkTarget.clear();
            masterKeySink.copy(masterKeyRecord, masterSinkTarget);
            if (symbolTranslatingRecord != null && symbolTranslatingRecord.hadNonExistentKey()) {
                record.hasSlave(false);
                return true;
            }

            // first, we have to set the time frame cursor to the record found by the non-filtering algo
            // and then we have to traverse the slave cursor backwards until we find a match
            long rowId = slaveRecB.getRowId();
            final int initialFilteredFrameIndex = Rows.toPartitionIndex(rowId);
            final long initialFilteredRowId = Rows.toLocalRowID(rowId);

            slaveTimeFrameCursor.jumpTo(initialFilteredFrameIndex);
            slaveTimeFrameCursor.open();

            long currentFrameLo = timeFrame.getRowLo();
            long filteredRowId = initialFilteredRowId;

            for (; ; ) {
                long slaveTimestamp = scaleTimestamp(slaveRecB.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                if (toleranceInterval != Numbers.LONG_NULL && slaveTimestamp < masterTimestamp - toleranceInterval) {
                    // we are past the tolerance interval, no need to traverse the slave cursor any further
                    record.hasSlave(false);
                    break;
                }

                if (slaveRecordFilter.getBool(filterRecord)) {
                    slaveSinkTarget.clear();
                    slaveKeySink.copy(slaveRecB, slaveSinkTarget);
                    if (masterSinkTarget.memeq(slaveSinkTarget)) {
                        // we have a match, that's awesome, no need to traverse the slave cursor!
                        break;
                    }
                }

                filteredRowId--;
                if (filteredRowId < currentFrameLo) {
                    // ops, we exhausted this frame, let's try the previous one
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield(); // check if we are still alive

                    if (!slaveTimeFrameCursor.prev()) {
                        // there is no previous frame, we are done, no match :(
                        // if we are here, chances are we are also pretty slow because we are scanning the entire slave cursor
                        // until we either exhaust the cursor or find a matching record
                        record.hasSlave(false);
                        break;
                    }

                    slaveTimeFrameCursor.open();
                    int filteredFrameIndex = timeFrame.getFrameIndex();
                    filteredRowId = timeFrame.getRowHi() - 1;
                    currentFrameLo = timeFrame.getRowLo();

                    // invariant: when exiting from this branch then either we fully exhausted the slave cursor
                    // or slaveRecB is set to the current filteredFrameIndex so the outside loop can continue
                    // searching for a match by just moving filteredRowId down
                    slaveTimeFrameCursor.recordAt(slaveRecB, Rows.toRowID(filteredFrameIndex, filteredRowId));
                }
                slaveTimeFrameCursor.recordAtRowIndex(slaveRecB, filteredRowId);
            }

            return true;
        }

        public void of(RecordCursor masterCursor, TimeFrameCursor slaveCursor, Record filterRecord, SqlExecutionCircuitBreaker circuitBreaker) {
            // Reopen the sinks and the translation caches before super.of() adopts the cursors
            // so an open-time breach frees each exactly once.
            masterSinkTarget.reopen();
            slaveSinkTarget.reopen();
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.initSources(masterCursor, slaveCursor);
            }
            super.of(masterCursor, slaveCursor);
            this.circuitBreaker = circuitBreaker;
            this.filterRecord = filterRecord;
            this.masterKeyRecord = masterRecord;
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.of(masterRecord);
                masterKeyRecord = symbolTranslatingRecord;
            }
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void setMemoryTracker(@Nullable MemoryTracker tracker) {
            masterSinkTarget.setMemoryTracker(tracker);
            slaveSinkTarget.setMemoryTracker(tracker);
            if (symbolTranslatingRecord != null) {
                symbolTranslatingRecord.setMemoryTracker(tracker);
            }
        }

        @Override
        public void toTop() {
            super.toTop();
            slaveRecordFilter.toTop();
            if (keyCheck != null) {
                keyCheck.toTop();
            }
            unfilteredRecordRowId = -1;
            unfilteredCursorFrameIndex = -1;
            origHasSlave = false;
        }
    }
}
