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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.SampleByTimezone;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimezoneFloorTimestampSampler;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.TimeZoneRules;
import org.jetbrains.annotations.Nullable;

/**
 * Appends the SAMPLE BY bucket of each row to its input rows, which arrive in timestamp order, on the grid of legacy's
 * SAMPLE BY cursor: anchored at the first row with a timestamp, or at FROM or OFFSET on the calendar of the TIME ZONE,
 * as legacy's interpolating cursor does for interpolated buckets. Rows before that first one have a NULL timestamp and
 * take the NULL bucket.
 */
public final class BatchSampleByBucket implements BatchOperator {
    // each input row in order, with its bucket; the grid anchors at the first row, so no row evaluates ahead
    static final BatchTraits TRAITS = BatchTraits.sameRows();
    private final TimestampSampler calendarSampler;
    private final int columnCount;
    private final TimestampDriver driver;
    private final Function from;
    private final int fromType;
    private final ObjList<Function> functions;
    private final ObjList<Function> startedFunctions = new ObjList<>(4);
    private final boolean hasInputBuckets;
    private final boolean carriesPartialStates;
    private final boolean isInterpolated;
    private final boolean isOpenWaiting;
    private final boolean isSubDay;
    private final Function offset;
    private final int offsetPosition;
    private final BatchRecord record = new BatchRecord();
    private final SampleByTimezone timezone = new SampleByTimezone();
    private final Function timezoneName;
    private final int timezonePosition;
    private final int timestampIndex;
    private final Function to;
    private final char unit;
    private long firstBucket;
    private long fixedOffset;
    private long fromValue;
    private SymbolTableSource input;
    private boolean isAnchored;
    private boolean sharedAnchor;
    private long localEpoch;
    private long nextLocalEpoch;
    private TimeZoneRules rules;
    private TimestampSampler sampler;
    private long tzOffset;
    private TimezoneFloorTimestampSampler zonedSampler;

    /**
     * Owns {@code functions}, which hold the time zone, the offset and FROM. {@code hasInputBuckets}: the input rows
     * carry their buckets, which the partial aggregates of the drivers appended; the bucket anchors the grid alone.
     * {@code isOpenWaiting}: one of the functions can wait for WAL progress as the bucket opens, see
     * {@link #waitsAtOpen}.
     */
    BatchSampleByBucket(
            int columnCount,
            int timestampIndex,
            int timestampType,
            TimestampSampler sampler,
            char unit,
            Function timezoneName,
            int timezonePosition,
            Function offset,
            int offsetPosition,
            Function from,
            Function to,
            ObjList<Function> functions,
            boolean isInterpolated,
            boolean hasInputBuckets,
            boolean isOpenWaiting,
            boolean carriesPartialStates
    ) {
        this.columnCount = columnCount;
        this.timestampIndex = timestampIndex;
        this.driver = ColumnType.getTimestampDriver(timestampType);
        this.calendarSampler = sampler;
        this.unit = unit;
        this.isSubDay = CommonUtils.isSubDayUnit(unit);
        this.timezoneName = timezoneName;
        this.timezonePosition = timezonePosition;
        this.offset = offset;
        this.offsetPosition = offsetPosition;
        this.from = from;
        this.to = to;
        this.fromType = ColumnType.getTimestampType(from.getType());
        this.functions = functions;
        this.isInterpolated = isInterpolated;
        this.hasInputBuckets = hasInputBuckets;
        this.carriesPartialStates = carriesPartialStates;
        this.isOpenWaiting = isOpenWaiting;
    }

    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, record);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, functions));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        final int rowCount = input.getRowCount();
        for (int i = 0; i < columnCount; i++) {
            output.getColumn(i).copyFrom(input.getColumn(i));
        }
        output.passRows(input);
        if (hasInputBuckets) {
            if (!isAnchored) {
                final long timestamp = firstTimestamp(input);
                if (timestamp != Numbers.LONG_NULL) {
                    anchor(timestamp);
                }
            }
            output.getColumn(columnCount).copyFrom(input.getColumn(columnCount));
            if (carriesPartialStates) {
                output.getColumn(columnCount + 1).copyFrom(input.getColumn(columnCount + 1));
            }
            return Progress.NEED_INPUT;
        }
        final ColumnBuffer buckets = output.getBuffer(columnCount, driver.getTimestampType());
        buckets.clear();
        record.of(input);
        for (int row = 0; row < rowCount; row++) {
            record.setRow(row);
            final long timestamp = record.getTimestamp(timestampIndex);
            if ((!isAnchored || sharedAnchor) && timestamp == Numbers.LONG_NULL) {
                buckets.appendLong(Numbers.LONG_NULL);
                continue;
            }
            if (!isAnchored) {
                anchor(timestamp);
            } else if (isInterpolated) {
                final long rowEpoch = sampler.round(CommonUtils.shiftWithinRange(timestamp, tzOffset));
                if (rowEpoch < localEpoch) {
                    throw CairoException.nonCritical().put("SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order");
                }
                localEpoch = rowEpoch;
            } else {
                final long local = CommonUtils.shiftWithinRange(timestamp, tzOffset);
                if (local >= nextLocalEpoch) {
                    localEpoch = sampler.round(local);
                    nextLocalEpoch = sampler.nextTimestamp(localEpoch);
                }
            }
            buckets.appendLong(CommonUtils.shiftWithinRange(localEpoch, -tzOffset));
        }
        buckets.publish(output.getColumn(columnCount), null);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount + (carriesPartialStates ? 2 : 1);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    long getFirstBucket() {
        return firstBucket;
    }

    long firstTimestamp(BatchView batch) {
        record.of(batch);
        for (int row = 0; row < batch.getRowCount(); row++) {
            record.setRow(row);
            final long timestamp = record.getTimestamp(timestampIndex);
            if (timestamp != Numbers.LONG_NULL) {
                return timestamp;
            }
        }
        return Numbers.LONG_NULL;
    }

    void setFirstTimestamp(long timestamp) {
        sharedAnchor = true;
        anchor(timestamp);
    }

    /**
     * The preparation of a segment whose drivers bucket the rows of its scan on one grid: before the drivers start, it
     * reads the first observation of the execution through the stages of the preparation, over the rows of the scan's
     * open snapshot, see {@link SerialScanSource}, starts the scan over, and anchors the grid of the bucket stage of
     * each driver of the execution there. Owns the preparation's pipeline.
     */
    static final class Anchor implements SegmentSpec.Preparation {
        // the bucket stage of each driver the segment prepared, by driver
        private final ObjList<BatchSampleByBucket> buckets;
        private final BatchPipeline pipeline;
        private final TableScan scan;
        private final SegmentSpec spec;
        private boolean isOpen;

        Anchor(SegmentSpec spec, TableScan scan, BatchPipeline pipeline, ObjList<BatchSampleByBucket> buckets) {
            this.spec = spec;
            this.scan = scan;
            this.pipeline = pipeline;
            this.buckets = buckets;
        }

        @Override
        public void close() {
            pipeline.close();
        }

        @Override
        public void open(SqlExecutionContext context) throws SqlException {
            // an open that fails leaves the stages it opened to the release
            isOpen = true;
            BatchOpen.openInPlace(pipeline, context);
        }

        @Override
        public boolean prepare() {
            long anchor = Numbers.LONG_NULL;
            BatchView batch;
            while (anchor == Numbers.LONG_NULL && (batch = pipeline.next()) != null) {
                anchor = buckets.getQuick(0).firstTimestamp(batch);
            }
            CairoException.rethrowCleanupFailure(release(null));
            scan.rewind();
            if (anchor != Numbers.LONG_NULL) {
                for (int i = 0, n = spec.getActiveDriverCount(); i < n; i++) {
                    buckets.getQuick(i).setFirstTimestamp(anchor);
                }
            }
            return true;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (!isOpen) {
                return failure;
            }
            isOpen = false;
            return pipeline.release(failure);
        }
    }

    long getTo() {
        final long bound = to.getTimestamp(null);
        return bound == Long.MIN_VALUE ? Long.MAX_VALUE
                : sampler.localAnchorAsUtc(driver.from(bound, ColumnType.getTimestampType(to.getType())) + (isSubDay ? tzOffset : 0)) - tzOffset;
    }

    /**
     * The bucket after {@code bucket} on the grid the rows anchored.
     */
    public long nextBucket(long bucket) {
        return CommonUtils.shiftWithinRange(sampler.nextTimestamp(CommonUtils.shiftWithinRange(bucket, tzOffset)), -tzOffset);
    }

    /**
     * Resolves the time zone and the offset for the execution, as legacy's cursors do: a sub-day stride steps in the
     * zone's standard offset, a longer one on the zone's local calendar, which interpolation also leaves for a zone of
     * a fixed offset, and for a sub-day stride from FROM in UTC.
     */
    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        timezone.of(timezoneName, timezonePosition, offset, offsetPosition, driver, input, executionContext, startedFunctions);
        Function.initTracked(startedFunctions, from, input, executionContext);
        Function.initTracked(startedFunctions, to, input, executionContext);
        rules = timezone.getRules();
        fixedOffset = timezone.getFixedOffset();
        sampler = calendarSampler;
        tzOffset = timezone.getTzOffset();
        fromValue = driver.from(from.getTimestamp(null), fromType);
        if (isInterpolated && fromValue != Long.MIN_VALUE && isSubDay) {
            fromValue = rules == null ? CommonUtils.shiftWithinRange(fromValue, -tzOffset) : driver.toUTC(fromValue, rules);
            tzOffset = 0;
        } else if (rules != null) {
            if (isSubDay || isInterpolated && rules.hasFixedOffset()) {
                tzOffset = rules.getStandardOffset();
            } else {
                if (zonedSampler == null) {
                    zonedSampler = new TimezoneFloorTimestampSampler(calendarSampler, rules, unit);
                } else {
                    zonedSampler.setTzRules(rules);
                }
                sampler = zonedSampler;
            }
        }
        reset();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        record.of(null);
        failure = Function.cursorClosed(failure, startedFunctions);
        startedFunctions.clear();
        return failure;
    }

    /**
     * Anchors the grid at the first timestamp: the first observation itself without a time zone or an offset,
     * otherwise FROM, or the offset on the calendar.
     */
    private void anchor(long timestamp) {
        isAnchored = true;
        final long local = CommonUtils.shiftWithinRange(timestamp, tzOffset);
        final long calendarOffset = fixedOffset != Long.MIN_VALUE ? fixedOffset : 0;
        final boolean isCalendarAligned = timezone.isCalendarAligned() || from != driver.getTimestampConstantNull();
        final boolean hasFrom = from != driver.getTimestampConstantNull() && fromValue != Long.MIN_VALUE;
        if (isInterpolated) {
            if (!isCalendarAligned) {
                sampler.setStart(timestamp);
            } else if (hasFrom) {
                sampler.setLocalAnchor(fromValue);
            } else {
                sampler.setOffset(calendarOffset);
            }
            localEpoch = sampler.round(local);
        } else if (!isCalendarAligned) {
            sampler.setStart(timestamp);
            localEpoch = sampler.round(local);
        } else if (hasFrom) {
            final long localFrom = isSubDay ? CommonUtils.shiftWithinRange(fromValue, tzOffset) : fromValue;
            final long anchor = sampler.anchorAtLocal(localFrom + calendarOffset);
            firstBucket = CommonUtils.shiftWithinRange(sampler.roundFromAnchor(anchor, sampler.localAnchorAsUtc(localFrom)), -tzOffset);
            localEpoch = sampler.roundFromAnchor(anchor, local);
        } else {
            sampler.setOffset(calendarOffset);
            localEpoch = sampler.round(local);
        }
        if (isInterpolated || !hasFrom) {
            firstBucket = CommonUtils.shiftWithinRange(localEpoch, -tzOffset);
        }
        nextLocalEpoch = sampler.nextTimestamp(localEpoch);
    }

    private void reset() {
        isAnchored = false;
        sharedAnchor = false;
    }
}
