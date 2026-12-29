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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.SampleByTimezone;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimezoneFloorTimestampSampler;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.TimeZoneRules;
import org.jetbrains.annotations.Nullable;

/**
 * The grid of the buckets of a SAMPLE BY, that of legacy's SAMPLE BY cursor: anchored at the first row with a timestamp,
 * or at FROM or OFFSET on the calendar of the TIME ZONE, as legacy's interpolating cursor does for interpolated buckets.
 * Each execution opens it, finds its {@link #anchor}, and describes it to the kernels.
 */
final class SampleByGrid implements QuietCloseable {
    private final TimestampSampler calendarSampler;
    private final TimestampDriver driver;
    private final Function from;
    private final int fromType;
    private final ObjList<Function> functions;
    private final boolean isInterpolated;
    private final boolean isSubDay;
    private final Function offset;
    private final int offsetPosition;
    private final ObjList<Function> startedFunctions = new ObjList<>(4);
    private final long stride;
    private final SampleByTimezone timezone = new SampleByTimezone();
    private final Function timezoneName;
    private final int timezonePosition;
    private final Function to;
    private final char unit;
    private long firstBucket;
    private long fixedOffset;
    private long fromValue;
    // whether FROM anchored the grid, so that the rows between it and the first bucket are in that bucket
    private boolean isAnchoredByFrom;
    private long localOrigin;
    private TimestampSampler sampler;
    private long tzOffset;
    private TimezoneFloorTimestampSampler zonedSampler;

    /**
     * Owns {@code functions}, which hold the time zone, the offset, FROM and TO.
     */
    SampleByGrid(
            int timestampType,
            TimestampSampler sampler,
            long stride,
            char unit,
            Function timezoneName,
            int timezonePosition,
            Function offset,
            int offsetPosition,
            Function from,
            Function to,
            ObjList<Function> functions,
            boolean isInterpolated
    ) {
        this.driver = ColumnType.getTimestampDriver(timestampType);
        this.calendarSampler = sampler;
        this.stride = stride;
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
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(release(null), functions));
    }

    /**
     * Anchors the grid at {@code timestamp}, the first one of the rows: the first observation itself without a time zone or
     * an offset, otherwise FROM, or the offset on the calendar.
     */
    void anchor(long timestamp) {
        final long calendarOffset = fixedOffset != Long.MIN_VALUE ? fixedOffset : 0;
        final boolean hasFromClause = from != driver.getTimestampConstantNull();
        final boolean hasFrom = hasFromClause && fromValue != Long.MIN_VALUE;
        isAnchoredByFrom = hasFrom && !isInterpolated;
        if (!timezone.isCalendarAligned() && !hasFromClause) {
            localOrigin = timestamp;
            sampler.setStart(timestamp);
        } else if (!hasFrom) {
            localOrigin = CommonUtils.originFromOffset(calendarOffset);
            sampler.setOffset(calendarOffset);
        } else if (isInterpolated) {
            localOrigin = fromValue;
            sampler.setLocalAnchor(fromValue);
        } else {
            final long localFrom = isSubDay ? CommonUtils.shiftWithinRange(fromValue, tzOffset) : fromValue;
            localOrigin = CommonUtils.shiftWithinRange(localFrom, calendarOffset);
            final long anchor = sampler.anchorAtLocal(localOrigin);
            firstBucket = CommonUtils.shiftWithinRange(sampler.roundFromAnchor(anchor, sampler.localAnchorAsUtc(localFrom)), -tzOffset);
            return;
        }
        firstBucket = CommonUtils.shiftWithinRange(sampler.round(CommonUtils.shiftWithinRange(timestamp, tzOffset)), -tzOffset);
    }

    /**
     * Describes the anchored grid to the kernel of a fill, see {@link GridDescription#describe}.
     */
    long describe(GridDescription description, long first, long end) {
        // the TIME ZONE whose local time the grid follows, or none for a time that runs a fixed offset ahead of UTC
        return description.describe(sampler == zonedSampler ? timezoneName.getStrA(null) : null, tzOffset, localOrigin, first, end);
    }

    /**
     * Describes the anchored grid to the kernel that finds the buckets of the rows. It has a first bucket where FROM
     * anchored it. Elsewhere a row may have a bucket before that of the row that anchored it.
     */
    long describeRows(GridDescription description) {
        final long first;
        if (isAnchoredByFrom) {
            first = firstBucket;
        } else if (!isInterpolated && unit == 'w' && localOrigin != Numbers.LONG_NULL && timezone.isCalendarAligned()) {
            first = CommonUtils.shiftWithinRange(sampler.localAnchorAsUtc(localOrigin), -tzOffset);
        } else {
            first = Numbers.LONG_NULL;
        }
        return describe(description, first, Numbers.LONG_NULL);
    }

    /**
     * The first bucket of the anchored grid: that of FROM, or of the first row.
     */
    long getFirstBucket() {
        return firstBucket;
    }

    /**
     * The end of the buckets that a fill returns, or {@link Long#MAX_VALUE} for those up to the last row.
     */
    long getTo() {
        final long bound = to.getTimestamp(null);
        if (bound == Long.MIN_VALUE) {
            return Long.MAX_VALUE;
        }
        final long toValue = driver.from(bound, ColumnType.getTimestampType(to.getType()));
        final long localTo = isSubDay ? CommonUtils.shiftWithinRange(toValue, tzOffset) : toValue;
        final long end = CommonUtils.shiftWithinRange(sampler.localAnchorAsUtc(localTo), -tzOffset);
        // When FROM + OFFSET pushes firstBucket at or past TO (offset longer than the FROM..TO range),
        // data rows clamped into firstBucket must still be emitted with no trailing gap fill, matching LEGACY.
        return end <= firstBucket ? Long.MAX_VALUE : end;
    }

    /**
     * Whether the open grid anchors its origin at the first observed timestamp rather than on the calendar or FROM.
     */
    boolean isFirstObservationAligned() {
        return !timezone.isCalendarAligned() && from == driver.getTimestampConstantNull();
    }

    GridDescription newDescription(@Nullable ExecutionMemory memory) {
        return new GridDescription(ColumnType.isTimestampNano(driver.getTimestampType()), stride, unit, memory);
    }

    /**
     * Resolves the time zone and the offset for the execution, as legacy's cursors do: a sub-day stride steps in the
     * zone's standard offset, a longer one on the zone's local calendar, which interpolation also leaves for a zone of
     * a fixed offset, and for a sub-day stride from FROM in UTC.
     */
    void open(SymbolTableSource input, SqlExecutionContext executionContext) throws SqlException {
        timezone.of(timezoneName, timezonePosition, offset, offsetPosition, driver, input, executionContext, startedFunctions);
        Function.initTracked(startedFunctions, from, input, executionContext);
        Function.initTracked(startedFunctions, to, input, executionContext);
        final TimeZoneRules rules = timezone.getRules();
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
    }

    /**
     * Ends the execution.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = Function.cursorClosed(failure, startedFunctions);
        startedFunctions.clear();
        return failure;
    }
}
