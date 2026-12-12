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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;

class SampleByFillNoneNotKeyedRecordCursor extends AbstractVirtualRecordSampleByCursor implements SampleByFillSource {
    private final SimpleMapValue value;
    private int gapRowCount;

    public SampleByFillNoneNotKeyedRecordCursor(
            CairoConfiguration configuration,
            SimpleMapValue value,
            ObjList<GroupByFunction> groupByFunctions,
            GroupByFunctionsUpdater groupByFunctionsUpdater,
            ObjList<Function> recordFunctions,
            int timestampIndex, // index of timestamp column in base cursor
            int timestampType,
            TimestampSampler timestampSampler,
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
                configuration,
                recordFunctions,
                timestampIndex,
                timestampType,
                timestampSampler,
                groupByFunctions,
                groupByFunctionsUpdater,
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
        this.value = value;
        record.of(value);
    }

    @Override
    public boolean hasNext() {
        return initTimestamps() || (baseRecord != null && notKeyedLoop(value));
    }

    /**
     * Moves to the row {@link #peekNextTimestamp()} reported and returns the timestamp
     * of the row after it, or LONG_NULL when no row is left.
     */
    public long nextRowAndPeek() {
        notKeyedLoop(value);
        return baseRecord != null ? CommonUtils.shiftWithinRange(localEpoch, -tzOffset) : Numbers.LONG_NULL;
    }

    @Override
    public void of(RecordCursor base, SqlExecutionContext executionContext) throws SqlException {
        super.of(base, executionContext);
        gapRowCount = 0;
        setNullValue();
    }

    @Override
    public long peekNextTimestamp() {
        if (initTimestamps()) {
            throw nullTimestampException();
        }
        return baseRecord != null ? bucketLabel(localEpoch) : Numbers.LONG_NULL;
    }

    @Override
    public void toTop() {
        super.toTop();
        gapRowCount = 0;
        setNullValue();
    }

    boolean hasNextWithPrev() {
        if (baseRecord == null || localEpoch == Numbers.LONG_NULL) {
            return false;
        }
        final long next = timestampSampler.nextTimestamp(nextSampleLocalEpoch);
        if (next < localEpoch) {
            if ((++gapRowCount & 0x3FF) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            }
            sampleLocalEpoch = nextSampleLocalEpoch = next;
            return true;
        }
        if (localEpoch < next) {
            throw SampleByFillGrid.dataRowBeforeBucket(localEpoch, next);
        }
        return next < Long.MAX_VALUE && notKeyedLoop(value);
    }

    @Override
    protected boolean aggregateNullTimestampRows() {
        return notKeyedNullLoop(value);
    }

    private void setNullValue() {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            groupByFunctions.getQuick(i).setNull(value);
        }
    }
}
