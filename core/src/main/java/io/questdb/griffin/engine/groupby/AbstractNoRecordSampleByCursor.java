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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;

public abstract class AbstractNoRecordSampleByCursor extends AbstractSampleByCursor {
    protected final ObjList<GroupByFunction> groupByFunctions;
    protected final GroupByFunctionsUpdater groupByFunctionsUpdater;
    protected final ObjList<Function> recordFunctions;
    protected final int timestampIndex;
    private final GroupByAllocator allocator;
    protected RecordCursor baseCursor;
    protected Record baseRecord;
    protected SqlExecutionCircuitBreaker circuitBreaker;
    protected long nextSampleLocalEpoch;
    protected long sampleLocalEpoch;
    private boolean areTimestampsInitialized;
    // True from of() until close() releases what the functions' init() built
    private boolean isFunctionsInitialized;
    private boolean isNotKeyedLoopInitialized;
    private long rowId;
    private long topLocalEpoch;

    static CairoException bucketBelowRangeException() {
        return CairoException.nonCritical().put("SAMPLE BY FILL bucket starts below the smallest timestamp");
    }

    static CairoException nullTimestampException() {
        return CairoException.nonCritical().put("SAMPLE BY designated timestamp cannot be NULL");
    }

    public AbstractNoRecordSampleByCursor(
            CairoConfiguration configuration,
            ObjList<Function> recordFunctions,
            int timestampIndex, // index of timestamp column in base cursor
            int timestampType,
            TimestampSampler timestampSampler,
            ObjList<GroupByFunction> groupByFunctions,
            GroupByFunctionsUpdater groupByFunctionsUpdater,
            Function timezoneNameFunc,
            int timezoneNameFuncPos,
            Function offsetFunc,
            int offsetFuncPos,
            Function sampleFromFunc,
            int sampleFromFuncPos,
            Function sampleToFunc,
            int sampleToFuncPos,
            char samplingIntervalUnit
    ) {
        super(
                timestampSampler,
                timestampType,
                timezoneNameFunc,
                timezoneNameFuncPos,
                offsetFunc,
                offsetFuncPos,
                sampleFromFunc,
                sampleFromFuncPos,
                sampleToFunc,
                sampleToFuncPos,
                samplingIntervalUnit
        );
        this.timestampIndex = timestampIndex;
        this.recordFunctions = recordFunctions;
        this.groupByFunctions = groupByFunctions;
        this.groupByFunctionsUpdater = groupByFunctionsUpdater;
        // Lazy variant: the allocator's chunk index is not allocated until the
        // first cursor's of() binds a MemoryTracker and calls reopen(), keeping
        // per-query alloc/free accounting symmetric from the very first cursor.
        this.allocator = GroupByAllocatorFactory.createAllocator(configuration, false);
        GroupByUtils.setAllocator(groupByFunctions, allocator);
    }

    @Override
    public void close() {
        baseCursor = Misc.free(baseCursor);
        Misc.free(allocator);
        Misc.clearObjList(groupByFunctions);
        circuitBreaker = null;
        // the factory closes the cursor once more when it closes, so only the first close after
        // of() releases what the functions' init() built
        if (isFunctionsInitialized) {
            isFunctionsInitialized = false;
            Throwable failure = Function.cursorClosedBestEffort(null, recordFunctions);
            failure = cursorClosedTemporalFunctions(failure);
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return (SymbolTable) recordFunctions.getQuick(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return ((SymbolFunction) recordFunctions.getQuick(columnIndex)).newSymbolTable();
    }

    public void of(RecordCursor baseCursor, SqlExecutionContext executionContext) throws SqlException {
        // the factory initialized the record functions before of(), and of() initializes the
        // temporal parameter functions
        isFunctionsInitialized = true;
        this.baseCursor = baseCursor;
        baseRecord = baseCursor.getRecord();
        parseParams(baseCursor, executionContext);
        circuitBreaker = executionContext.getCircuitBreaker();
        // Consult the breaker at open, so an empty base scan (whose row loops never run) stays cancellable.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        rowId = 0;
        isNotKeyedLoopInitialized = false;
        areTimestampsInitialized = false;
        sampleFromFunc.init(baseCursor, executionContext);
        sampleToFunc.init(baseCursor, executionContext);
        allocator.setMemoryTracker(executionContext.getMemoryTracker());
        allocator.reopen();
    }

    @Override
    public long preComputedStateSize() {
        return baseCursor.preComputedStateSize();
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void toTop() {
        GroupByUtils.toTop(recordFunctions);
        baseCursor.toTop();
        localEpoch = topLocalEpoch;
        sampleLocalEpoch = nextSampleLocalEpoch = topLocalEpoch;
        baseRecord = baseCursor.getRecord();
        rowId = 0;
        isNotKeyedLoopInitialized = false;
        areTimestampsInitialized = false;
    }

    /**
     * Aggregates the leading rows with a NULL designated timestamp into a bucket of their own, starting with the
     * current row. Returns true when it stopped at the first row with a timestamp, false when the base ran out.
     * Only the cursors without FILL aggregate them: a filled grid has no place for these rows.
     */
    protected boolean aggregateNullTimestampRows() {
        throw nullTimestampException();
    }

    /**
     * The UTC label of a bucket for a FILL, which reads NULL as the end of the rows: a bucket that starts below the
     * smallest timestamp has no place on the filled grid.
     */
    protected long bucketLabel(long localEpoch) {
        final long label = CommonUtils.shiftWithinRange(localEpoch, -tzOffset);
        if (label == Numbers.LONG_NULL) {
            throw bucketBelowRangeException();
        }
        return label;
    }

    protected long getBaseRecordTimestamp() {
        return CommonUtils.shiftWithinRange(baseRecord.getTimestamp(timestampIndex), tzOffset);
    }

    /**
     * Returns true when the call also aggregated the NULL bucket, which the caller emits first.
     */
    protected boolean initTimestamps() {
        if (areTimestampsInitialized) {
            return false;
        }

        if (!baseCursor.hasNext()) {
            baseRecord = null;
            return false;
        }

        long timestamp = baseRecord.getTimestamp(timestampIndex);
        final boolean hasNullBucket = timestamp == Numbers.LONG_NULL;
        if (hasNullBucket) {
            if (!aggregateNullTimestampRows()) {
                baseRecord = null;
                setNullBucketLabel();
                areTimestampsInitialized = true;
                return true;
            }
            timestamp = baseRecord.getTimestamp(timestampIndex);
        }

        long from = Long.MIN_VALUE;
        if (!isCalendarAligned()) {
            // this is the default path, we align time intervals to the first observation
            timestampSampler.setStart(timestamp);
        } else {
            from = anchorCalendarGrid();
        }

        if (from != Long.MIN_VALUE) {
            // the top epoch is the bucket of FROM
            topLocalEpoch = calendarBucket(timestampSampler.localAnchorAsUtc(localFrom(from)));
            localEpoch = calendarBucket(CommonUtils.shiftWithinRange(timestamp, tzOffset));
        } else {
            topLocalEpoch = localEpoch = timestampSampler.round(CommonUtils.shiftWithinRange(timestamp, tzOffset));
        }
        sampleLocalEpoch = nextSampleLocalEpoch = topLocalEpoch;
        if (hasNullBucket) {
            GroupByUtils.toTop(groupByFunctions);
            setNullBucketLabel();
        }
        areTimestampsInitialized = true;
        return hasNullBucket;
    }

    /**
     * Moves to the bucket of the timestamp, keeping the state the group-by functions hold for earlier buckets.
     */
    protected void moveToSamplePeriod(long timestamp) {
        localEpoch = timestampSampler.round(timestamp);
    }

    protected void nextSamplePeriod(long timestamp) {
        moveToSamplePeriod(timestamp);
        GroupByUtils.toTop(groupByFunctions);
    }

    protected boolean notKeyedLoop(MapValue mapValue) {
        if (!isNotKeyedLoopInitialized) {
            sampleLocalEpoch = localEpoch;
            nextSampleLocalEpoch = localEpoch;
            // looks like we need to populate key map
            // at the start of this loop 'lastTimestamp' will be set to timestamp
            // of first record in base cursor
            groupByFunctionsUpdater.updateNew(mapValue, baseRecord, rowId++);
            isNotKeyedLoopInitialized = true;
        }

        final long next = timestampSampler.nextTimestamp(localEpoch);
        while (baseCursor.hasNext()) {
            final long timestamp = getBaseRecordTimestamp();
            if (timestamp < next) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                groupByFunctionsUpdater.updateExisting(mapValue, baseRecord, rowId++);
            } else {
                nextSamplePeriod(timestamp);
                isNotKeyedLoopInitialized = false;
                return true;
            }
        }
        // opportunity, after we stream map that's it
        baseRecord = null;
        isNotKeyedLoopInitialized = false;
        return true;
    }

    protected boolean notKeyedNullLoop(MapValue mapValue) {
        groupByFunctionsUpdater.updateNew(mapValue, baseRecord, rowId++);
        while (baseCursor.hasNext()) {
            if (baseRecord.getTimestamp(timestampIndex) != Numbers.LONG_NULL) {
                return true;
            }
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            groupByFunctionsUpdater.updateExisting(mapValue, baseRecord, rowId++);
        }
        return false;
    }

    // TimestampFunc keeps NULL when it shifts the label back by tzOffset
    private void setNullBucketLabel() {
        sampleLocalEpoch = Numbers.LONG_NULL;
    }

    protected class TimestampFunc extends TimestampFunction implements Function {

        public TimestampFunc(int timestampType) {
            super(timestampType);
        }

        @Override
        public long getTimestamp(Record rec) {
            return CommonUtils.shiftWithinRange(sampleLocalEpoch, -tzOffset);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("Timestamp");
        }
    }
}
