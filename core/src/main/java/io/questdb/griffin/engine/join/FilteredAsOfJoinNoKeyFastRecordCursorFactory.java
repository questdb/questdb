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
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Rows;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Specialized ASOF join cursor factory usable when the slave table supports TimeFrameRecordCursor.
 * <p>
 * It conceptually extends {@link AsOfJoinNoKeyFastRecordCursorFactory} by adding a filter function to the slave records
 * to be applied before the join. It also optionally supports crossindex projection of the slave records.
 * <p>
 * <strong>Important</strong>: the filter is tested <strong>before</strong> applying the crossindex projection!
 */
public final class FilteredAsOfJoinNoKeyFastRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    private final FilteredAsOfJoinKeyedFastRecordCursor cursor;
    private final SelectedRecordCursorFactory.SelectedTimeFrameCursor selectedTimeFrameCursor;
    private final long toleranceInterval;
    private Function slaveRecordFilter;

    /**
     * Creates a new instance with filtered slave record support and optional crossindex projection.
     *
     * @param configuration         configuration
     * @param metadata              metadata of the resulting record factory
     * @param masterFactory         master record factory
     * @param slaveFactory          slave record factory
     * @param slaveRecordFilter     filter function for slave records (applied before projection)
     * @param columnSplit           number of columns to be split between master and slave
     * @param slaveNullRecord       null record to be used when the slave record is not found, projection is NOT applied on this record
     * @param slaveColumnCrossIndex optional crossindex for projecting the slave records, can be null
     * @param slaveTimestampIndex   timestamp column index in slave table after projection
     */
    public FilteredAsOfJoinNoKeyFastRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            @NotNull RecordMetadata metadata,
            @NotNull RecordCursorFactory masterFactory,
            @NotNull RecordCursorFactory slaveFactory,
            @NotNull Function slaveRecordFilter,
            int columnSplit,
            @NotNull Record slaveNullRecord,
            @Nullable IntList slaveColumnCrossIndex,
            int slaveTimestampIndex,
            long toleranceInterval
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        assert slaveFactory.supportsTimeFrameCursor();
        this.slaveRecordFilter = slaveRecordFilter;
        try {
            this.cursor = new FilteredAsOfJoinKeyedFastRecordCursor(
                    columnSplit,
                    slaveNullRecord,
                    masterFactory.getMetadata().getTimestampIndex(),
                    slaveTimestampIndex,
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
            slaveCursor = selectedTimeFrameCursor == null ? baseTimeFrameCursor : selectedTimeFrameCursor.of(baseTimeFrameCursor);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
            cursor.of(masterCursor, slaveCursor, filterRecord, executionContext.getCircuitBreaker());
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor != null ? slaveCursor : baseTimeFrameCursor);
            Misc.free(masterCursor);
            throw e;
        }
    }

    @Override
    public int getScanDirection() {
        return masterFactory.getScanDirection();
    }

    @Override
    public @Nullable RecordCursorFactory getTailWindowBase() {
        return slaveRecordFilter.isStableWithinExecution() ? masterFactory : null;
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return super.isStableAcrossRewinds() && slaveRecordFilter.isStableWithinExecution();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Filtered AsOf Join Fast");
        sink.attr("filter").val(slaveRecordFilter, slaveFactory);
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final Function slaveRecordFilter = this.slaveRecordFilter;
        this.slaveRecordFilter = null;
        Throwable failure = closeJoinOwnersBestEffort();
        failure = Misc.freeBestEffort(failure, slaveRecordFilter);
        CairoException.rethrowCleanupFailure(failure);
    }

    // The cursor calls this from close() to release what slaveRecordFilter.init() built. _close()
    // nulls the filter before it closes the cursor.
    private void filterCursorClosed() {
        CairoException.rethrowCleanupFailure(Function.cursorClosedBestEffort(null, slaveRecordFilter));
    }

    private class FilteredAsOfJoinKeyedFastRecordCursor extends AbstractAsOfJoinFastRecordCursor {
        // Cross-pass filter-only cache (of() resets it; toTop() also resets it when !isFilterStable).
        // emptyGap invariant: every slave row strictly between (emptyAfterFrameIndex, emptyAfterRowId)
        // and (emptyUntilFrameIndex, emptyUntilRowId) fails slaveRecordFilter. emptyUntilFrameIndex == -1
        // marks the gap absent. Within a pass it is the gap found last, the one the next master rows search through.
        private int emptyAfterFrameIndex = -1;
        private long emptyAfterRowId = -1;
        private int emptyUntilFrameIndex = -1;
        private long emptyUntilRowId = -1;
        private Record filterRecord;
        // The earliest gap of the pass once the pass found a later one; toTop() makes it the gap again, as the next
        // pass may read older master rows.
        private int frontierAfterFrameIndex = -1;
        private long frontierAfterRowId = -1;
        private int frontierUntilFrameIndex = -1;
        private long frontierUntilRowId = -1;
        // globalNoMatch invariant: every slave row strictly before (globalNoMatchFrameIndex, globalNoMatchRowId)
        // fails slaveRecordFilter. It grows monotonically and never takes a tolerance cutoff.
        private int globalNoMatchFrameIndex = 0;
        private long globalNoMatchRowId = 0;
        private boolean hasCrossPassCache;
        // Whether the row at emptyAfter passed slaveRecordFilter; the tolerance cutoff ends a gap at an untested row.
        private boolean isEmptyAfterMatch;
        private boolean isFilterStable;
        private boolean isFrontierAfterMatch;
        // Per-pass forward watermark (toTop() resets it): within the current non-decreasing master pass,
        // no slave row strictly before (passNoMatchFrameIndex, passNoMatchRowId) can match (it either fails
        // slaveRecordFilter or lies below masterTimestamp - toleranceInterval for all later master rows).
        private int passNoMatchFrameIndex = 0;
        private long passNoMatchRowId = 0;
        private int unfilteredCursorFrameIndex = -1;
        private long unfilteredRecordRowId = -1;

        public FilteredAsOfJoinKeyedFastRecordCursor(
                int columnSplit,
                Record nullRecord,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType,
                int lookahead
        ) {
            super(columnSplit, nullRecord, masterTimestampIndex, masterTimestampType, slaveTimestampIndex, slaveTimestampType, lookahead);
        }

        @Override
        public void close() {
            try {
                super.close();
            } finally {
                filterCursorClosed();
            }
        }

        @Override
        public boolean hasNext() {
            if (!masterCursor.hasNext()) {
                return false;
            }

            final long masterTimestamp = scaleTimestamp(masterRecord.getTimestamp(masterTimestampIndex), masterTimestampScale);
            TimeFrame timeFrame = slaveTimeFrameCursor.getTimeFrame();
            if (masterTimestamp >= lookaheadTimestamp) {
                if (unfilteredRecordRowId != -1 && slaveRecB.getRowId() != unfilteredRecordRowId) {
                    slaveTimeFrameCursor.recordAt(slaveRecB, unfilteredRecordRowId);
                }
                if (unfilteredCursorFrameIndex != -1 && (timeFrame.getFrameIndex() != unfilteredCursorFrameIndex || !timeFrame.isOpen())) {
                    slaveTimeFrameCursor.jumpTo(unfilteredCursorFrameIndex);
                    slaveTimeFrameCursor.open();
                }

                nextSlave(masterTimestamp);

                unfilteredRecordRowId = slaveRecB.getRowId();
                unfilteredCursorFrameIndex = timeFrame.getFrameIndex();
            }

            if (!record.hasSlave()) {
                // the non-filtering algo did not find a matching record in the slave table.
                // this means the slave table does not have a single record with a timestamp that is less than or equal
                // to the master record's timestamp.
                return true;
            }

            if (toleranceInterval != Numbers.LONG_NULL && scaleTimestamp(slaveRecB.getTimestamp(slaveTimestampIndex), slaveTimestampScale) < masterTimestamp - toleranceInterval) {
                // we are past the tolerance interval, no need to traverse the slave cursor any further
                record.hasSlave(false);
                return true;
            }

            if (hasCrossPassCache) {
                final long rowId = slaveRecB.getRowId();
                final int initialFrameIndex = Rows.toPartitionIndex(rowId);
                final long initialRowId = Rows.toLocalRowID(rowId);
                if (isPosLess(initialFrameIndex, initialRowId, globalNoMatchFrameIndex, globalNoMatchRowId)) {
                    record.hasSlave(false);
                    setPassNoMatch(initialFrameIndex, initialRowId + 1);
                    return true;
                }
                if (emptyUntilFrameIndex >= 0
                        && isPosLess(initialFrameIndex, initialRowId, emptyUntilFrameIndex, emptyUntilRowId)
                        && isPosLess(emptyAfterFrameIndex, emptyAfterRowId, initialFrameIndex, initialRowId)) {
                    // Every row in (emptyAfter, initial] already failed slaveRecordFilter.
                    if (isPosLess(emptyAfterFrameIndex, emptyAfterRowId, passNoMatchFrameIndex, passNoMatchRowId)) {
                        record.hasSlave(false);
                        setPassNoMatch(initialFrameIndex, initialRowId + 1);
                        return true;
                    }
                    return searchBackwardsFrom(
                            timeFrame,
                            masterTimestamp,
                            initialFrameIndex,
                            initialRowId,
                            emptyAfterFrameIndex,
                            emptyAfterRowId,
                            true
                    );
                }
            }

            if (slaveRecordFilter.getBool(filterRecord)) {
                // we have a match, that's awesome, no need to traverse the slave cursor!
                return true;
            }

            // ok, the current record in the slave cursor does not match the filter, let's try to find a match
            // first, we have to set the time frame cursor to the record found by the non-filtering algo
            // and then we have to traverse the slave cursor backwards until we find a match
            final long rowId = slaveRecB.getRowId();
            final int initialFilteredFrameIndex = Rows.toPartitionIndex(rowId);
            final long initialFilteredRowId = Rows.toLocalRowID(rowId);
            return searchBackwardsFrom(
                    timeFrame,
                    masterTimestamp,
                    initialFilteredFrameIndex,
                    initialFilteredRowId,
                    initialFilteredFrameIndex,
                    initialFilteredRowId,
                    false
            );
        }

        public void of(RecordCursor masterCursor, TimeFrameCursor slaveCursor, Record filterRecord, SqlExecutionCircuitBreaker circuitBreaker) {
            this.isFilterStable = slaveRecordFilter.isStableWithinExecution();
            resetCrossPassCache();
            super.of(masterCursor, slaveCursor, circuitBreaker);
            this.filterRecord = filterRecord;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void toTop() {
            super.toTop();
            slaveRecordFilter.toTop();
            unfilteredRecordRowId = -1;
            unfilteredCursorFrameIndex = -1;
            passNoMatchFrameIndex = 0;
            passNoMatchRowId = 0;
            if (!isFilterStable) {
                resetCrossPassCache();
            } else if (frontierUntilFrameIndex >= 0) {
                emptyAfterFrameIndex = frontierAfterFrameIndex;
                emptyAfterRowId = frontierAfterRowId;
                emptyUntilFrameIndex = frontierUntilFrameIndex;
                emptyUntilRowId = frontierUntilRowId;
                isEmptyAfterMatch = isFrontierAfterMatch;
                frontierUntilFrameIndex = -1;
            }
        }

        private static boolean isPosLess(int f1, long r1, int f2, long r2) {
            return f1 < f2 || (f1 == f2 && r1 < r2);
        }

        private long computeFrameStopRow(int frameIndex, long currentRowId) {
            assert frameIndex >= passNoMatchFrameIndex && frameIndex >= globalNoMatchFrameIndex;
            assert !(emptyUntilFrameIndex >= 0
                    && frameIndex < emptyUntilFrameIndex
                    && (frameIndex > emptyAfterFrameIndex || (frameIndex == emptyAfterFrameIndex && currentRowId > emptyAfterRowId)));
            long stop = (frameIndex == passNoMatchFrameIndex) ? passNoMatchRowId : 0;
            if (frameIndex == globalNoMatchFrameIndex && globalNoMatchRowId > stop) {
                stop = globalNoMatchRowId;
            }
            if (frameIndex == emptyUntilFrameIndex
                    && (frameIndex > emptyAfterFrameIndex || currentRowId > emptyAfterRowId)
                    && emptyUntilRowId > stop) {
                stop = emptyUntilRowId;
            }
            return stop;
        }

        private void promoteGlobalNoMatch(int untilFrameIndex, long untilRowId) {
            assert isPosLess(globalNoMatchFrameIndex, globalNoMatchRowId, untilFrameIndex, untilRowId);
            globalNoMatchFrameIndex = untilFrameIndex;
            globalNoMatchRowId = untilRowId;
            hasCrossPassCache = true;
            if (emptyUntilFrameIndex >= 0
                    && isPosLess(emptyAfterFrameIndex, emptyAfterRowId, globalNoMatchFrameIndex, globalNoMatchRowId)) {
                if (isPosLess(globalNoMatchFrameIndex, globalNoMatchRowId, emptyUntilFrameIndex, emptyUntilRowId)) {
                    globalNoMatchFrameIndex = emptyUntilFrameIndex;
                    globalNoMatchRowId = emptyUntilRowId;
                }
                emptyAfterFrameIndex = -1;
                emptyAfterRowId = -1;
                emptyUntilFrameIndex = -1;
                emptyUntilRowId = -1;
            }
        }

        private void recordEmptyGap(int afterFrameIndex, long afterRowId, int untilFrameIndex, long untilRowId, boolean isAfterMatch) {
            if (!isFilterStable) {
                return;
            }
            if (afterFrameIndex < 0) {
                promoteGlobalNoMatch(untilFrameIndex, untilRowId);
                return;
            }
            assert !isPosLess(afterFrameIndex, afterRowId, globalNoMatchFrameIndex, globalNoMatchRowId);
            assert afterFrameIndex < untilFrameIndex || (afterFrameIndex == untilFrameIndex && afterRowId + 1 < untilRowId);
            // Exclusive intervals (a1, b1) and (a2, b2) overlap/connect iff a2 < b1 && a1 < b2.
            if (emptyUntilFrameIndex >= 0
                    && isPosLess(emptyAfterFrameIndex, emptyAfterRowId, untilFrameIndex, untilRowId)
                    && isPosLess(afterFrameIndex, afterRowId, emptyUntilFrameIndex, emptyUntilRowId)) {
                if (isPosLess(afterFrameIndex, afterRowId, emptyAfterFrameIndex, emptyAfterRowId)) {
                    emptyAfterFrameIndex = afterFrameIndex;
                    emptyAfterRowId = afterRowId;
                    isEmptyAfterMatch = isAfterMatch;
                }
                if (isPosLess(emptyUntilFrameIndex, emptyUntilRowId, untilFrameIndex, untilRowId)) {
                    emptyUntilFrameIndex = untilFrameIndex;
                    emptyUntilRowId = untilRowId;
                }
                return;
            }
            if (emptyUntilFrameIndex >= 0 && frontierUntilFrameIndex < 0
                    && isPosLess(emptyAfterFrameIndex, emptyAfterRowId, afterFrameIndex, afterRowId)) {
                frontierAfterFrameIndex = emptyAfterFrameIndex;
                frontierAfterRowId = emptyAfterRowId;
                frontierUntilFrameIndex = emptyUntilFrameIndex;
                frontierUntilRowId = emptyUntilRowId;
                isFrontierAfterMatch = isEmptyAfterMatch;
            }
            emptyAfterFrameIndex = afterFrameIndex;
            emptyAfterRowId = afterRowId;
            emptyUntilFrameIndex = untilFrameIndex;
            emptyUntilRowId = untilRowId;
            isEmptyAfterMatch = isAfterMatch;
            hasCrossPassCache = true;
        }

        private void resetCrossPassCache() {
            globalNoMatchFrameIndex = 0;
            globalNoMatchRowId = 0;
            emptyAfterFrameIndex = -1;
            emptyAfterRowId = -1;
            emptyUntilFrameIndex = -1;
            emptyUntilRowId = -1;
            frontierUntilFrameIndex = -1;
            hasCrossPassCache = false;
        }

        private boolean searchBackwardsFrom(
                TimeFrame timeFrame,
                long masterTimestamp,
                int initialFilteredFrameIndex,
                long initialFilteredRowId,
                int startFrameIndex,
                long startRowId,
                boolean isTestStart
        ) {
            slaveTimeFrameCursor.jumpTo(startFrameIndex);
            slaveTimeFrameCursor.open();

            long currentFrameLo = timeFrame.getRowLo();
            long filteredRowId = startRowId;
            int filteredFrameIndex = startFrameIndex;
            if (isTestStart) {
                slaveTimeFrameCursor.recordAt(slaveRecB, filteredFrameIndex, filteredRowId);
                if (toleranceInterval != Numbers.LONG_NULL
                        && scaleTimestamp(slaveRecB.getTimestamp(slaveTimestampIndex), slaveTimestampScale) < masterTimestamp - toleranceInterval) {
                    record.hasSlave(false);
                    setPassNoMatch(initialFilteredFrameIndex, initialFilteredRowId + 1);
                    recordEmptyGap(filteredFrameIndex, filteredRowId, initialFilteredFrameIndex, initialFilteredRowId + 1, isEmptyAfterMatch);
                    return true;
                }
                if (isEmptyAfterMatch || slaveRecordFilter.getBool(filterRecord)) {
                    isEmptyAfterMatch = true;
                    recordEmptyGap(filteredFrameIndex, filteredRowId, initialFilteredFrameIndex, initialFilteredRowId + 1, true);
                    return true;
                }
            }

            long stopUnderRowId = computeFrameStopRow(filteredFrameIndex, filteredRowId);

            for (; ; ) {
                // let's try to move backwards in the slave cursor until we have a match
                filteredRowId--;
                boolean isKnownMatch = false;

                if (filteredRowId < currentFrameLo) {
                    // ops, we exhausted this frame, let's try the previous one
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield(); // check if we are still alive

                    if (!slaveTimeFrameCursor.prev()) {
                        // there is no previous frame, we are done, no match :(
                        // if we are here, chances are we are also pretty slow because we are scanning the entire slave cursor
                        // until we either exhaust the cursor or find a matching record
                        record.hasSlave(false);
                        setPassNoMatch(initialFilteredFrameIndex, initialFilteredRowId + 1);
                        recordEmptyGap(-1, -1, initialFilteredFrameIndex, initialFilteredRowId + 1, false);
                        return true;
                    }

                    slaveTimeFrameCursor.open();
                    filteredFrameIndex = timeFrame.getFrameIndex();
                    filteredRowId = timeFrame.getRowHi() - 1;
                    currentFrameLo = timeFrame.getRowLo();
                    stopUnderRowId = computeFrameStopRow(filteredFrameIndex, filteredRowId);

                    // invariant: when exiting from this branch then either we fully exhausted the slave cursor
                    // or slaveRecB is set to the current filteredFrameIndex so the outside loop can continue
                    // searching for a match by just moving filteredRowId down
                    slaveTimeFrameCursor.recordAt(slaveRecB, filteredFrameIndex, filteredRowId);
                }

                if (filteredRowId < stopUnderRowId) {
                    if (isPosLess(filteredFrameIndex, filteredRowId, globalNoMatchFrameIndex, globalNoMatchRowId)) {
                        record.hasSlave(false);
                        setPassNoMatch(initialFilteredFrameIndex, initialFilteredRowId + 1);
                        recordEmptyGap(-1, -1, initialFilteredFrameIndex, initialFilteredRowId + 1, false);
                        return true;
                    }
                    if (isPosLess(filteredFrameIndex, filteredRowId, passNoMatchFrameIndex, passNoMatchRowId)) {
                        record.hasSlave(false);
                        setPassNoMatch(initialFilteredFrameIndex, initialFilteredRowId + 1);
                        if (toleranceInterval == Numbers.LONG_NULL) {
                            recordEmptyGap(-1, -1, initialFilteredFrameIndex, initialFilteredRowId + 1, false);
                        } else {
                            recordEmptyGap(filteredFrameIndex, filteredRowId, initialFilteredFrameIndex, initialFilteredRowId + 1, false);
                        }
                        return true;
                    }
                    assert emptyUntilFrameIndex >= 0
                            && isPosLess(filteredFrameIndex, filteredRowId, emptyUntilFrameIndex, emptyUntilRowId)
                            && isPosLess(emptyAfterFrameIndex, emptyAfterRowId, filteredFrameIndex, filteredRowId);
                    if (isPosLess(emptyAfterFrameIndex, emptyAfterRowId, passNoMatchFrameIndex, passNoMatchRowId)) {
                        record.hasSlave(false);
                        setPassNoMatch(initialFilteredFrameIndex, initialFilteredRowId + 1);
                        recordEmptyGap(emptyAfterFrameIndex, emptyAfterRowId, initialFilteredFrameIndex, initialFilteredRowId + 1, isEmptyAfterMatch);
                        return true;
                    }
                    if (filteredFrameIndex != emptyAfterFrameIndex) {
                        slaveTimeFrameCursor.jumpTo(emptyAfterFrameIndex);
                        slaveTimeFrameCursor.open();
                        filteredFrameIndex = emptyAfterFrameIndex;
                        currentFrameLo = timeFrame.getRowLo();
                        slaveTimeFrameCursor.recordAt(slaveRecB, filteredFrameIndex, emptyAfterRowId);
                    }
                    filteredRowId = emptyAfterRowId;
                    isKnownMatch = isEmptyAfterMatch;
                    stopUnderRowId = computeFrameStopRow(filteredFrameIndex, filteredRowId);
                }

                slaveTimeFrameCursor.recordAtRowIndex(slaveRecB, filteredRowId);
                if (toleranceInterval != Numbers.LONG_NULL && scaleTimestamp(slaveRecB.getTimestamp(slaveTimestampIndex), slaveTimestampScale) < masterTimestamp - toleranceInterval) {
                    // we are past the tolerance interval, no need to traverse the slave cursor any further
                    record.hasSlave(false);
                    setPassNoMatch(initialFilteredFrameIndex, initialFilteredRowId + 1);
                    recordEmptyGap(filteredFrameIndex, filteredRowId, initialFilteredFrameIndex, initialFilteredRowId + 1, isKnownMatch);
                    return true;
                }
                if (isKnownMatch || slaveRecordFilter.getBool(filterRecord)) {
                    // we have a match, that's awesome, no need to traverse the slave cursor!
                    recordEmptyGap(filteredFrameIndex, filteredRowId, initialFilteredFrameIndex, initialFilteredRowId + 1, true);
                    return true;
                }
            }
        }

        private void setPassNoMatch(int frameIndex, long rowId) {
            assert !isPosLess(frameIndex, rowId, passNoMatchFrameIndex, passNoMatchRowId);
            passNoMatchFrameIndex = frameIndex;
            passNoMatchRowId = rowId;
        }
    }
}
