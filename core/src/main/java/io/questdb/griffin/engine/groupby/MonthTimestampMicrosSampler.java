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


public class MonthTimestampMicrosSampler implements TimestampSampler {
    // month index (12 * year + month - 1) of January 1970, the default grid anchor, as in Micros.floorMM()
    private static final long EPOCH_MONTH_INDEX = Micros.EPOCH_YEAR_0 * 12L;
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

    public MonthTimestampMicrosSampler(int stepMonths) {
        this.stepMonths = stepMonths;
        this.isYearAligned = 12 % stepMonths == 0;
        setAnchorPhase(Math.floorMod(EPOCH_MONTH_INDEX, stepMonths));
    }

    @Override
    public long getApproxBucketSize() {
        return Micros.MONTH_MICROS_APPROX * stepMonths;
    }

    @Override
    public int getTimestampType() {
        return ColumnType.TIMESTAMP_MICRO;
    }

    @Override
    public long nextTimestamp(long timestamp) {
        return addMonth(timestamp, stepMonths);
    }

    @Override
    public long nextTimestamp(long timestamp, long numSteps) {
        try {
            return addMonth(timestamp, Math.toIntExact(Math.multiplyExact(numSteps, stepMonths)));
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    @Override
    public long previousTimestamp(long timestamp) {
        return addMonth(timestamp, -stepMonths);
    }

    @Override
    public long round(long value) {
        return bucketStart(bucketIndex(value));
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
        final int y = Micros.getYear(timestamp);
        final boolean leap = CommonUtils.isLeapYear(y);
        final int m = Micros.getMonthOfYear(timestamp, y, leap);
        setAnchorPhase(Math.floorMod(12L * y + m - 1, stepMonths));
        this.startDay = Micros.getDayOfMonth(timestamp, y, m, leap);
        long dayMod = timestamp % Micros.DAY_MICROS;
        if (dayMod < 0) {
            dayMod += Micros.DAY_MICROS;
        }
        this.dayMod = dayMod;
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii("MonthTsSampler");
    }

    private long addMonth(long timestamp, int monthCount) {
        if (timestamp == Numbers.LONG_NULL) {
            // steps from the NULL bucket, which starts below the smallest timestamp
            return bucketStart(bucketIndex(Long.MIN_VALUE + 1) + monthCount);
        }
        // the calendar month of a bucket start that a negative offset moved into the previous month
        final long shifted = dayMod < 0 ? Math.max(timestamp, timestamp - dayMod) : timestamp;
        final int y = Micros.getYear(shifted);
        return bucketStart(12L * y + Micros.getMonthOfYear(shifted, y, CommonUtils.isLeapYear(y)) - 1 + monthCount);
    }

    // Returns the bucket start in the month with the given index (12 * year + month - 1): NULL below the smallest
    // timestamp and the largest timestamp above it.
    private long bucketStart(long monthIndex) {
        final int y = (int) Math.floorDiv(monthIndex, 12);
        final boolean leap = CommonUtils.isLeapYear(y);
        return Micros.atYearPosition(y, leap, bucketPosition(leap, (int) Math.floorMod(monthIndex, 12) + 1));
    }

    private long bucketIndex(long value) {
        // Returns the month index (12 * year + month - 1) of the last bucket start at or before the value. A negative
        // offset moves bucket starts into the previous month, so use the month of the value shifted by the offset; max()
        // keeps the value as is when the shift overflows near Long.MAX_VALUE. The candidate bucket in that month starts
        // after the value when the value lies earlier in its month than the grid's day and time. In that case, the
        // bucket one stride back is the answer: setStart() keeps the time of day under a day, and setOffset() uses
        // offsets far shorter than a month.
        final long shifted = dayMod < 0 ? Math.max(value, value - dayMod) : value;
        final int y = Micros.getYear(shifted);
        final boolean isLeap = CommonUtils.isLeapYear(y);
        final int m = Micros.getMonthOfYear(shifted, y, isLeap);
        // Stride 1 uses the month itself, and other strides that divide 12 read the bucket month from the table,
        // which skips the division. The remaining strides compute it from the month index, where
        // 12 * y + m - 1 - anchorPhase fits an int for any timestamp year. bucketMonth < 1 means that the bucket
        // starts in an earlier year.
        final int bucketMonth = stepMonths == 1 ? m
                : isYearAligned ? bucketMonths[m]
                  : m - Math.floorMod(12 * y + m - 1 - anchorPhase, stepMonths);
        final long index = 12L * y + bucketMonth - 1;
        if (bucketMonth > 0) {
            // compare positions in the year, which stay exact where the bucket start passes a bound of a LONG
            return bucketPosition(isLeap, bucketMonth) > Micros.yearPosition(value, y, isLeap) ? index - stepMonths : index;
        }
        return bucketStart(index) > value ? index - stepMonths : index;
    }

    // Returns the position of the bucket start in the given month from the start of its year. A start day past the
    // end of the month is clamped to its last day.
    private long bucketPosition(boolean leap, int month) {
        final int day = startDay > 0 ? Math.min(startDay, CommonUtils.getDaysPerMonth(month, leap)) : 1;
        return Micros.monthOfYearMicros(month, leap) + (day - 1) * Micros.DAY_MICROS + dayMod;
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
