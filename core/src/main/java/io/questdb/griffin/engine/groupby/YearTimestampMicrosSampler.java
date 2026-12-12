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
import io.questdb.std.Numbers;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;

public class YearTimestampMicrosSampler implements TimestampSampler {
    private final int stepYears;
    // grid anchor: buckets start every stepYears years from this year; defaults to 1970, as in Micros.floorYYYY()
    private int anchorYear = Micros.EPOCH_YEAR_0;
    // Time of day of the bucket starts. A negative value comes from setOffset() and places each bucket start that
    // long before the start of its calendar year, on the last day of the previous year.
    private long dayMod;
    private int startDay;
    private int startMonth;

    public YearTimestampMicrosSampler(int stepYears) {
        this.stepYears = stepYears;
    }

    @Override
    public long getApproxBucketSize() {
        return Micros.YEAR_MICROS_NONLEAP * stepYears;
    }

    @Override
    public int getTimestampType() {
        return ColumnType.TIMESTAMP_MICRO;
    }

    @Override
    public long nextTimestamp(long timestamp) {
        return addYears(timestamp, stepYears);
    }

    @Override
    public long nextTimestamp(long timestamp, long numSteps) {
        try {
            return addYears(timestamp, Math.toIntExact(Math.multiplyExact(numSteps, stepYears)));
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    @Override
    public long previousTimestamp(long timestamp) {
        return addYears(timestamp, -stepYears);
    }

    @Override
    public long round(long value) {
        return bucketStart(bucketYear(value));
    }

    @Override
    public void setOffset(long timestamp) {
        // the offset applies to the calendar grid, which starts on the first day of the year
        this.anchorYear = Micros.EPOCH_YEAR_0;
        this.startMonth = 0;
        this.startDay = 0;
        this.dayMod = timestamp;
    }

    @Override
    public void setStart(long timestamp) {
        final int y = Micros.getYear(timestamp);
        final boolean leap = CommonUtils.isLeapYear(y);
        this.anchorYear = y;
        this.startMonth = Micros.getMonthOfYear(timestamp, y, leap);
        this.startDay = Micros.getDayOfMonth(timestamp, y, startMonth, leap);
        long dayMod = timestamp % Micros.DAY_MICROS;
        if (dayMod < 0) {
            dayMod += Micros.DAY_MICROS;
        }
        this.dayMod = dayMod;
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii("YearTsSampler");
    }

    private long addYears(long timestamp, int numYears) {
        if (timestamp == Numbers.LONG_NULL) {
            // steps from the NULL bucket, which starts below the smallest timestamp
            return bucketStart(bucketYear(Long.MIN_VALUE + 1) + numYears);
        }
        if (numYears == 0) {
            return timestamp;
        }
        // the calendar year of a bucket start that a negative offset moved into the previous year
        final int y = Micros.getYear(dayMod < 0 ? Math.max(timestamp, timestamp - dayMod) : timestamp);
        return bucketStart((long) y + numYears);
    }

    // Returns the bucket start in the given year: NULL below the smallest timestamp and the largest timestamp above it.
    private long bucketStart(long year) {
        final int y = Math.clamp(year, Integer.MIN_VALUE, Integer.MAX_VALUE);
        final boolean leap = CommonUtils.isLeapYear(y);
        return Micros.atYearPosition(y, leap, bucketPosition(leap));
    }

    private long bucketYear(long value) {
        // Returns the year of the last bucket start at or before the value. A negative offset moves bucket starts into
        // the previous year, so use the year of the value shifted by the offset; max() keeps the value as is when the
        // shift overflows near Long.MAX_VALUE. The candidate bucket in that year starts after the value when the value
        // lies earlier in its year than the grid's month, day and time. In that case, the bucket one stride back is the
        // answer: setStart() keeps the time of day under a day, and setOffset() uses offsets far shorter than a year.
        final int y = Micros.getYear(dayMod < 0 ? Math.max(value, value - dayMod) : value);
        final long bucketYear = stepYears == 1 ? y : anchorYear + Math.floorDiv((long) y - anchorYear, stepYears) * stepYears;
        if (bucketYear == y) {
            // compare positions in the year, which stay exact where the bucket start passes a bound of a LONG
            final boolean isLeap = CommonUtils.isLeapYear(y);
            return bucketPosition(isLeap) > Micros.yearPosition(value, y, isLeap) ? bucketYear - stepYears : bucketYear;
        }
        return bucketStart(bucketYear) > value ? bucketYear - stepYears : bucketYear;
    }

    // Returns the position of the bucket start from the start of its year. A start day past the end of the month is
    // clamped to its last day.
    private long bucketPosition(boolean leap) {
        final int month = startMonth > 0 ? startMonth : 1;
        final int day = startDay > 0 ? Math.min(startDay, CommonUtils.getDaysPerMonth(month, leap)) : 1;
        return Micros.monthOfYearMicros(month, leap) + (day - 1) * Micros.DAY_MICROS + dayMod;
    }
}
