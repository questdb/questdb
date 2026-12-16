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

import static io.questdb.std.datetime.nanotime.Nanos.toNanos;

public class MonthTimestampNanosSampler implements TimestampSampler {
    // month index (12 * year + month - 1) of January 1970, the default grid anchor, as in Nanos.floorMM()
    private static final long EPOCH_MONTH_INDEX = Nanos.EPOCH_YEAR_0 * 12L;
    // month index (12 * year + month - 1) of April 2262, which contains Long.MAX_VALUE (2262-04-11)
    private static final long MAX_MONTH_INDEX = Nanos.MAX_YEAR * 12L + 3;
    // month index (12 * year + month - 1) of September 1677, which contains Long.MIN_VALUE (1677-09-21)
    private static final long MIN_MONTH_INDEX = Nanos.MIN_YEAR * 12L + 8;
    // Bucket month of each month of the year, at indexes 1 to 12, when the stride divides 12. 12 * year is then a
    // multiple of the stride, so the bucket month depends only on the month and anchorPhase.
    private final int[] bucketMonths = new int[13];
    // true when the stride divides 12, so round() can read bucket months from bucketMonths
    private final boolean isYearAligned;
    private final int stepMonths;
    // Bucket starts fall on the months whose index (12 * year + month - 1) modulo stepMonths equals this value.
    private int anchorPhase;
    // Time of day of the bucket starts. A negative value comes from setOffset() and places each bucket start that
    // long before the start of its calendar month, on the last day of the previous month.
    private long dayMod;
    private int startDay;

    public MonthTimestampNanosSampler(int stepMonths) {
        this.stepMonths = stepMonths;
        this.isYearAligned = 12 % stepMonths == 0;
        setAnchorPhase(Math.floorMod(EPOCH_MONTH_INDEX, stepMonths));
    }

    @Override
    public long getApproxBucketSize() {
        return Nanos.MONTH_NANOS_APPROX * stepMonths;
    }

    @Override
    public int getTimestampType() {
        return ColumnType.TIMESTAMP_NANO;
    }

    @Override
    public long nextTimestamp(long timestamp) {
        return addMonth(timestamp, stepMonths);
    }

    @Override
    public long nextTimestamp(long timestamp, long numSteps) {
        final long months;
        try {
            months = Math.multiplyExact(numSteps, stepMonths);
        } catch (ArithmeticException e) {
            return numSteps > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
        }
        return addMonth(timestamp, months);
    }

    @Override
    public long previousTimestamp(long timestamp) {
        return addMonth(timestamp, -(long) stepMonths);
    }

    @Override
    public long round(long value) {
        // Returns the last bucket start at or before the value. A negative offset moves bucket starts into the
        // previous month, so use the month of the value shifted by the offset; max() keeps the value as is when
        // the shift overflows near Long.MAX_VALUE. When the grid bucket falls in an earlier month than the value,
        // its start strictly precedes the value (setStart() keeps the time of day under a day, and setOffset()
        // uses offsets far shorter than a month). When it falls in the same month, the candidate starts after the
        // value only when the value lies earlier in its month than the grid's day and time.
        final long shifted = dayMod < 0 ? Math.max(value, value - dayMod) : value;
        final int y = Nanos.getYear(shifted);
        final boolean isLeap = CommonUtils.isLeapYear(y);
        final int m = Nanos.getMonthOfYear(shifted, y, isLeap);
        // Stride 1 uses the month itself, and other strides that divide 12 read the bucket month from the table,
        // which skips the division. The remaining strides compute it from the 64-bit month index;
        // bucketMonth < 1 means that the bucket starts in an earlier year.
        final long bucketMonth = stepMonths == 1 ? m
                : isYearAligned ? bucketMonths[m]
                  : (long) m - Math.floorMod(12L * y + m - 1 - anchorPhase, stepMonths);
        final int day = startDay > 0 ? startDay : 1;
        if (bucketMonth < m) {
            if (bucketMonth <= 0) {
                return bucketStart(12L * y + bucketMonth - 1);
            }
            final long bucketStart = toNanos(y, isLeap, (int) bucketMonth, day) + dayMod;
            return y == Nanos.MIN_YEAR && bucketStart >= 0 ? Long.MIN_VALUE : bucketStart;
        }
        final long candidate = toNanos(y, isLeap, m, day) + dayMod;
        if (Integer.compareUnsigned(y - (Nanos.MIN_YEAR + 1), (Nanos.MAX_YEAR - 1) - (Nanos.MIN_YEAR + 1)) <= 0) {
            return value < candidate ? bucketStart(12L * y + m - 1 - stepMonths) : candidate;
        }
        if (y == Nanos.MIN_YEAR) {
            return candidate >= 0 ? Long.MIN_VALUE
                    : value < candidate ? bucketStart(12L * y + m - 1 - stepMonths) : candidate;
        }
        return candidate <= 0 || value < candidate ? bucketStart(12L * y + m - 1 - stepMonths) : candidate;
    }

    @Override
    public void setOffset(long timestamp) {
        // the offset applies to the calendar grid, which starts on the first day of the month
        setAnchorPhase(Math.floorMod(EPOCH_MONTH_INDEX, stepMonths));
        this.startDay = 0;
        this.dayMod = timestamp;
    }

    @Override
    public void setStart(long timestamp) {
        final int y = Nanos.getYear(timestamp);
        final boolean leap = CommonUtils.isLeapYear(y);
        final int m = Nanos.getMonthOfYear(timestamp, y, leap);
        setAnchorPhase(Math.floorMod(12L * y + m - 1, stepMonths));
        this.startDay = Nanos.getDayOfMonth(timestamp, y, m, leap);
        long dayMod = timestamp % Nanos.DAY_NANOS;
        if (dayMod < 0) {
            dayMod += Nanos.DAY_NANOS;
        }
        this.dayMod = dayMod;
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii("MonthTsSampler");
    }

    private long addMonth(long timestamp, long monthCount) {
        if (monthCount == 0) {
            return timestamp;
        }
        final long baseMonthIndex;
        if (timestamp == Long.MIN_VALUE) {
            if (monthCount < 0) {
                return Long.MIN_VALUE;
            }
            // Long.MIN_VALUE represents a clamped bucket whose true calendar start is at or before Long.MIN_VALUE.
            // Snap to that grid month so stepping forward lands on the exact calendar grid.
            long m = stepMonths == 1
                    ? MIN_MONTH_INDEX
                    : MIN_MONTH_INDEX - Math.floorMod(MIN_MONTH_INDEX - anchorPhase, stepMonths);
            if (bucketStart(m) > Long.MIN_VALUE) {
                m -= stepMonths;
            }
            baseMonthIndex = m;
        } else {
            if (timestamp == Long.MAX_VALUE && monthCount > 0) {
                return Long.MAX_VALUE;
            }
            // the calendar month of a bucket start that a negative offset moved into the previous month
            final long shifted = dayMod < 0 ? Math.max(timestamp, timestamp - dayMod) : timestamp;
            final int y = Nanos.getYear(shifted);
            final boolean leap = CommonUtils.isLeapYear(y);
            final int m = Nanos.getMonthOfYear(shifted, y, leap);
            baseMonthIndex = 12L * y + m - 1;
        }
        if (monthCount > MAX_MONTH_INDEX - baseMonthIndex) {
            return Long.MAX_VALUE;
        }
        if (monthCount < MIN_MONTH_INDEX - baseMonthIndex) {
            return Long.MIN_VALUE;
        }
        return bucketStart(baseMonthIndex + monthCount);
    }

    // Returns the bucket start in the month with the given index (12 * year + month - 1), saturating
    // out-of-range instants to [Long.MIN_VALUE, Long.MAX_VALUE]. Nanos.toNanosClamped() clamps a start
    // day past the end of the month to its last day.
    private long bucketStart(long monthIndex) {
        final long y = Math.floorDiv(monthIndex, 12);
        final int m = Math.floorMod(monthIndex, 12) + 1;
        return Nanos.toNanosClamped(y, m, startDay > 0 ? startDay : 1, dayMod);
    }

    // The only writer of anchorPhase. It rebuilds bucketMonths along with it, so the table never goes stale.
    private void setAnchorPhase(int anchorPhase) {
        this.anchorPhase = anchorPhase;
        if (isYearAligned) {
            for (int m = 1; m <= 12; m++) {
                bucketMonths[m] = m - Math.floorMod(m - 1 - anchorPhase, stepMonths);
            }
        }
    }
}
