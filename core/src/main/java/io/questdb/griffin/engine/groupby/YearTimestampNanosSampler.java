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

import io.questdb.cairo.ColumnType;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;

public class YearTimestampNanosSampler implements TimestampSampler {
    private final int stepYears;
    // grid anchor: buckets start every stepYears years from this year; defaults to 1970, as in Nanos.floorYYYY()
    private int anchorYear = Nanos.EPOCH_YEAR_0;
    // Time of day of the bucket starts. A negative value comes from setOffset() and places each bucket start that
    // long before the start of its calendar year, on the last day of the previous year.
    private long dayMod;
    private int startDay;
    private int startMonth;

    public YearTimestampNanosSampler(int stepYears) {
        this.stepYears = stepYears;
    }

    @Override
    public long getApproxBucketSize() {
        return Nanos.YEAR_NANOS_NONLEAP * stepYears;
    }

    @Override
    public int getTimestampType() {
        return ColumnType.TIMESTAMP_NANO;
    }

    @Override
    public long nextTimestamp(long timestamp) {
        return addYears(timestamp, stepYears);
    }

    @Override
    public long nextTimestamp(long timestamp, long numSteps) {
        final long years;
        try {
            years = Math.multiplyExact(numSteps, stepYears);
        } catch (ArithmeticException e) {
            return numSteps > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
        }
        return addYears(timestamp, years);
    }

    @Override
    public long previousTimestamp(long timestamp) {
        return addYears(timestamp, -(long) stepYears);
    }

    @Override
    public long round(long value) {
        // Returns the last bucket start at or before the value. A negative offset moves bucket starts into the
        // previous year, so use the year of the value shifted by the offset; max() keeps the value as is when the
        // shift overflows near Long.MAX_VALUE. When the grid bucket falls in an earlier year than the value, its
        // start strictly precedes the value (setStart() keeps the time of day under a day, and setOffset() uses
        // offsets far shorter than a year). When it falls in the same year, the candidate starts after the value
        // only when the value lies earlier in its year than the grid's month, day, and time.
        final int y = Nanos.getYear(dayMod < 0 ? Math.max(value, value - dayMod) : value);
        final long bucketYear = stepYears == 1
                ? y
                : (long) anchorYear + (long) Math.floorDiv(y - anchorYear, stepYears) * stepYears;
        if (bucketYear < y) {
            return bucketStart(bucketYear);
        }
        final int month = startMonth > 0 ? startMonth : 1;
        final int day = startDay > 0 ? startDay : 1;
        final long candidate = Nanos.toNanos(y, CommonUtils.isLeapYear(y), month, day) + dayMod;
        if (Integer.compareUnsigned(y - (Nanos.MIN_YEAR + 1), (Nanos.MAX_YEAR - 1) - (Nanos.MIN_YEAR + 1)) <= 0) {
            return value < candidate ? bucketStart(bucketYear - stepYears) : candidate;
        }
        if (y == Nanos.MIN_YEAR) {
            return candidate >= 0 || value < candidate ? Long.MIN_VALUE : candidate;
        }
        return candidate <= 0 || value < candidate ? bucketStart(bucketYear - stepYears) : candidate;
    }

    @Override
    public void setOffset(long timestamp) {
        // the offset applies to the calendar grid, which starts on the first day of the year
        this.anchorYear = Nanos.EPOCH_YEAR_0;
        this.startMonth = 0;
        this.startDay = 0;
        this.dayMod = timestamp;
    }

    @Override
    public void setStart(long timestamp) {
        final int y = Nanos.getYear(timestamp);
        final boolean leap = CommonUtils.isLeapYear(y);
        this.anchorYear = y;
        this.startMonth = Nanos.getMonthOfYear(timestamp, y, leap);
        this.startDay = Nanos.getDayOfMonth(timestamp, y, startMonth, leap);
        long dayMod = timestamp % Nanos.DAY_NANOS;
        if (dayMod < 0) {
            dayMod += Nanos.DAY_NANOS;
        }
        this.dayMod = dayMod;
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii("YearTsSampler");
    }

    private long addYears(long timestamp, long numYears) {
        if (numYears == 0) {
            return timestamp;
        }
        final long baseYear;
        if (timestamp == Long.MIN_VALUE) {
            if (numYears < 0) {
                return Long.MIN_VALUE;
            }
            // Long.MIN_VALUE represents a clamped bucket whose true calendar start is at or before Long.MIN_VALUE.
            // Snap to that grid year so stepping forward lands on the exact calendar grid.
            long y = stepYears == 1
                    ? Nanos.MIN_YEAR
                    : (long) anchorYear + (long) Math.floorDiv(Nanos.MIN_YEAR - anchorYear, stepYears) * stepYears;
            if (bucketStart(y) > Long.MIN_VALUE) {
                y -= stepYears;
            }
            baseYear = y;
        } else {
            if (timestamp == Long.MAX_VALUE && numYears > 0) {
                return Long.MAX_VALUE;
            }
            // the calendar year of a bucket start that a negative offset moved into the previous year
            baseYear = Nanos.getYear(dayMod < 0 ? Math.max(timestamp, timestamp - dayMod) : timestamp);
        }
        if (numYears > Nanos.MAX_YEAR - baseYear) {
            return Long.MAX_VALUE;
        }
        if (numYears < Nanos.MIN_YEAR - baseYear) {
            return Long.MIN_VALUE;
        }
        return bucketStart(baseYear + numYears);
    }

    // Returns the bucket start in the given year, saturating out-of-range instants to [Long.MIN_VALUE, Long.MAX_VALUE].
    // Nanos.toNanosClamped() clamps a start day past the end of the month to its last day.
    private long bucketStart(long year) {
        return Nanos.toNanosClamped(year, startMonth > 0 ? startMonth : 1, startDay > 0 ? startDay : 1, dayMod);
    }
}
