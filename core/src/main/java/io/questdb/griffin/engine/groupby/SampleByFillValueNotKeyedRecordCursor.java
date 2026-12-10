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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

public class SampleByFillValueNotKeyedRecordCursor extends AbstractSampleByFillRecordCursor {
    private final ObjList<FillValueSymbolTable> fillSymbolTables = new ObjList<>(0);
    private final ObjList<NullIncludingSymbolTable> nullSymbolTables = new ObjList<>(0);
    private final SimpleMapValuePeeker peeker;
    private final ObjList<Function> placeholderFunctions;
    private final SimpleMapValue value;
    // the group-by functions of the FILL(PREV) and FILL(LINEAR) columns, which read the value in the gaps
    private final ObjList<GroupByFunction> valueFunctions = new ObjList<>();
    private boolean endFill = false;
    private boolean firstRun = true;
    private boolean gapFill = false;
    private int gapRowCount;
    private int nextBucketPoolSlot = 0;
    private long upperBound = Long.MAX_VALUE;

    public SampleByFillValueNotKeyedRecordCursor(
            CairoConfiguration configuration,
            ObjList<GroupByFunction> groupByFunctions,
            GroupByFunctionsUpdater groupByFunctionsUpdater,
            ObjList<Function> recordFunctions,
            ObjList<Function> placeholderFunctions,
            SimpleMapValuePeeker peeker,
            int timestampIndex, // index of timestamp column in base cursor
            int timestampType,
            TimestampSampler timestampSampler,
            SimpleMapValue value,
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
                placeholderFunctions,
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
        this.peeker = peeker;
        this.placeholderFunctions = placeholderFunctions;
        this.value = value;
        record.of(value);
        for (int i = 0, n = placeholderFunctions.size(); i < n; i++) {
            if (placeholderFunctions.getQuick(i) instanceof GroupByFunction function) {
                valueFunctions.add(function);
            }
        }
    }

    @Override
    public void close() {
        fillSymbolTables.clear();
        nullSymbolTables.clear();
        super.close();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final SymbolTable st = super.getSymbolTable(columnIndex);
        final CharSequence fillValue = nonNullSymbolFillValue(columnIndex);
        if (fillValue != null) {
            return record.getResolvedSymbolFillKey(columnIndex) < 0
                    ? FillValueSymbolTable.wrapBorrowed(st, fillValue, columnIndex, fillSymbolTables)
                    : st;
        }
        return isNullSynthesizable(columnIndex)
                ? NullIncludingSymbolTable.wrapBorrowed(st, columnIndex, nullSymbolTables)
                : st;
    }

    @Override
    public boolean hasNext() {
        initTimestamps();

        if (baseRecord == null && !gapFill && !endFill) {
            firstRun = true;
            return false;
        }

        // the next sample epoch could be different from current sample epoch due to DST transition,
        // e.g. clock going backward
        // we need to ensure we do not fill time transition
        long expectedLocalEpoch;
        if (firstRun) {
            expectedLocalEpoch = nextSampleLocalEpoch;
        } else {
            expectedLocalEpoch = timestampSampler.nextTimestamp(nextSampleLocalEpoch);
        }
        // is data timestamp ahead of next expected timestamp?
        if (expectedLocalEpoch < localEpoch) {
            if ((++gapRowCount & 0x3FF) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            }
            setActiveB(expectedLocalEpoch);
            firstRun = false;
            sampleLocalEpoch = expectedLocalEpoch;
            nextSampleLocalEpoch = expectedLocalEpoch;
            return true;
        }
        firstRun = false;

        if (endFill) {
            if ((++gapRowCount & 0x3FF) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            }
            // the bucket that TO ends can follow the last bucket with rows without a gap
            setActiveB(expectedLocalEpoch);
            sampleLocalEpoch = expectedLocalEpoch;
            nextSampleLocalEpoch = expectedLocalEpoch;
            endFill = false;
            gapFill = false;
            return expectedLocalEpoch < upperBound;
        }
        final boolean hasNext;
        if (setActiveA()) {
            // the peek after a gap may have read the last row, so the end fill can start after this bucket
            hasNext = peeker.reset();
        } else {
            hasNext = notKeyedLoop(value);
        }

        if (baseRecord == null && !endFill) {
            final long to = sampleToFunc.getTimestamp(null);
            if (to != Numbers.LONG_NULL) {
                endFill = true;
                upperBound = timestampSampler.localAnchorAsUtc(localBound(timestampDriver.from(to, sampleToFuncType)));
                // we must not re-initialize baseRecord after base cursor has been exhausted
                nextSamplePeriod(upperBound);
            }
        }
        return hasNext;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final SymbolTable st = super.newSymbolTable(columnIndex);
        final CharSequence fillValue = nonNullSymbolFillValue(columnIndex);
        if (fillValue != null) {
            return record.getResolvedSymbolFillKey(columnIndex) < 0
                    ? FillValueSymbolTable.wrapOwned(st, fillValue)
                    : st;
        }
        return isNullSynthesizable(columnIndex) ? NullIncludingSymbolTable.wrapOwned(st) : st;
    }

    @Override
    public void of(RecordCursor baseCursor, SqlExecutionContext executionContext) throws SqlException {
        super.of(baseCursor, executionContext);
        record.resolveSymbolFillKeys();
        endFill = false;
        gapFill = false;
        gapRowCount = 0;
        nextBucketPoolSlot = 0;
        upperBound = Long.MAX_VALUE;
        firstRun = true;
        peeker.clear();
        setValuesToNull();
        record.setActiveA();
    }

    @Override
    public void toTop() {
        super.toTop();
        endFill = false;
        gapFill = false;
        gapRowCount = 0;
        nextBucketPoolSlot = 0;
        upperBound = Long.MAX_VALUE;
        firstRun = true;
        peeker.clear();
        setValuesToNull();
        record.setActiveA();
    }

    // A gap reads the bucket before it after peek() aggregated the bucket after it, so the group state that functions
    // such as string_agg() keep in a pool alternates between two slots.
    @Override
    protected void nextSamplePeriod(long timestamp) {
        moveToSamplePeriod(timestamp);
        nextBucketPoolSlot = 1 - nextBucketPoolSlot;
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            groupByFunctions.getQuick(i).toTopAtPoolSlot(nextBucketPoolSlot);
        }
    }

    private boolean isNullSynthesizable(int columnIndex) {
        return ColumnType.isSymbol(recordFunctions.getQuick(columnIndex).getType());
    }

    private CharSequence nonNullSymbolFillValue(int columnIndex) {
        final Function placeholder = placeholderFunctions.getQuick(columnIndex);
        if (placeholder != recordFunctions.getQuick(columnIndex)
                && placeholder != null
                && !placeholder.isNullConstant()
                && ColumnType.isSymbol(recordFunctions.getQuick(columnIndex).getType())) {
            return placeholder.getSymbol(null);
        }
        return null;
    }

    // peeker.reset() restores the bucket start that the loop left
    private boolean setActiveA() {
        if (gapFill) {
            gapFill = false;
            record.setActiveA();
            return true;
        }
        return false;
    }

    // The end fill has no bucket to interpolate towards: a LINEAR column shows the last bucket's value. The leading
    // gap, between FROM and the first row, has no bucket to interpolate from: a LINEAR column shows NULL. Each
    // subsequent bucket of a gap passes its start timestamp to the interpolation, so the interpolated values depend
    // neither on bucket lengths (month and year strides) nor on how many times, if at all, the getters run for a
    // bucket (#7932).
    private void setActiveB(long expectedLocalEpoch) {
        if (!gapFill) {
            if (endFill) {
                record.setActiveB();
            } else if (firstRun) {
                record.setActiveB();
                peeker.peek();
            } else {
                record.setActiveB(sampleLocalEpoch, expectedLocalEpoch, localEpoch);
                record.setInterpolationTarget(peeker.peek());
            }
            gapFill = true;
        } else if (!endFill) {
            record.setInterpolationTimestamp(expectedLocalEpoch);
        }
    }

    // The buckets between FROM and the first row read the zeroed value; the PREV and LINEAR columns show NULL there.
    private void setValuesToNull() {
        for (int i = 0, n = valueFunctions.size(); i < n; i++) {
            valueFunctions.getQuick(i).setNull(value);
        }
    }
}
