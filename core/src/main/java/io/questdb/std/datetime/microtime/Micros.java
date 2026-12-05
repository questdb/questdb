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

package io.questdb.std.datetime.microtime;

import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Os;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.str.Utf16Sink;
import org.jetbrains.annotations.NotNull;

import static io.questdb.std.datetime.CommonUtils.DAYS_PER_MONTH;
import static io.questdb.std.datetime.TimeZoneRuleFactory.RESOLUTION_MICROS;

public final class Micros {
    public static final long DAY_MICROS = 86_400_000_000L; // 24 * 60 * 60 * 1000 * 1000L
    public static final long AVG_YEAR_MICROS = (long) (365.2425 * DAY_MICROS);
    public static final long DAY_SECONDS = 86400L;
    public static final long FIRST_CENTURY_MICROS = -62135596800000000L;
    public static final long HOUR_MICROS = 3600000000L;
    public static final long HOUR_SECONDS = 3600L;
    public static final int MAX_YEAR = 294_247;
    public static final long MICRO_NANOS = 1000L;
    public static final long MILLI_MICROS = 1000L;
    public static final int MIN_YEAR = -290_308;
    public static final long MINUTE_MICROS = 60000000L;
    public static final long MINUTE_SECONDS = 60L;
    public static final long MONTH_MICROS_APPROX = 30 * DAY_MICROS;
    public static final long SECOND_MICROS = 1000000L;
    public static final int SECOND_MILLIS = 1000;
    public static final long STARTUP_TIMESTAMP;
    public static final int WEEK_DAYS = 7;
    public static final long WEEK_MICROS = 7 * DAY_MICROS;
    public static final long YEAR_10000 = 253_402_300_800_000_000L;
    public static final long YEAR_MICROS_NONLEAP = 365 * DAY_MICROS;
    private static final int DAYS_0000_TO_1970 = 719527;
    private static final long[] MAX_MONTH_OF_YEAR_MICROS = new long[12];
    private static final long[] MIN_MONTH_OF_YEAR_MICROS = new long[12];
    private static final long YEAR_MICROS_LEAP = 366 * DAY_MICROS;
    public static final int EPOCH_YEAR_0 = getYear(0);

    private Micros() {
    }

    public static long addDays(long micros, int days) {
        return micros + days * DAY_MICROS;
    }

    public static long addHours(long micros, int hours) {
        return micros + hours * HOUR_MICROS;
    }

    public static long addMicros(long micros, int moreMicros) {
        return micros + moreMicros;
    }

    public static long addMillis(long micros, int millis) {
        return micros + millis * MILLI_MICROS;
    }

    public static long addMinutes(long micros, int minutes) {
        return micros + minutes * MINUTE_MICROS;
    }

    public static long addMonths(long micros, int months) {
        if (months == 0) {
            return micros;
        }
        int y = Micros.getYear(micros);
        boolean l = CommonUtils.isLeapYear(y);
        int m = getMonthOfYear(micros, y, l);
        int _y;
        int _m = m - 1 + months;
        if (_m > -1) {
            _y = y + _m / 12;
            _m = (_m % 12) + 1;
        } else {
            _y = y + _m / 12 - 1;
            _m = -_m % 12;
            if (_m == 0) {
                _m = 12;
            }
            _m = 12 - _m + 1;
            if (_m == 1) {
                _y += 1;
            }
        }
        if (_y < MIN_YEAR) {
            return Long.MIN_VALUE;
        }
        int _d = getDayOfMonth(micros, y, m, l);
        int maxDay = CommonUtils.getDaysPerMonth(_m, CommonUtils.isLeapYear(_y));
        if (_d > maxDay) {
            _d = maxDay;
        }
        long res = toMicros(_y, _m, _d) + getTimeMicros(micros);
        return _y == MIN_YEAR && res >= 0 ? Long.MIN_VALUE : res;
    }

    public static long addNanos(long micros, int nanos) {
        return micros + nanos / 1000L;
    }

    public static long addPeriod(long lo, char type, int period) {
        return switch (type) {
            case 'u' -> Micros.addMicros(lo, period);
            case 'T' -> Micros.addMillis(lo, period);
            case 's' -> Micros.addSeconds(lo, period);
            case 'm' -> Micros.addMinutes(lo, period);
            case 'h' -> Micros.addHours(lo, period);
            case 'd' -> Micros.addDays(lo, period);
            case 'w' -> Micros.addWeeks(lo, period);
            case 'M' -> Micros.addMonths(lo, period);
            case 'y' -> Micros.addYears(lo, period);
            case 'n' -> Micros.addNanos(lo, period);
            default -> Numbers.LONG_NULL;
        };
    }

    public static long addSeconds(long micros, int seconds) {
        return micros + seconds * SECOND_MICROS;
    }

    public static long addWeeks(long micros, int weeks) {
        return micros + weeks * WEEK_MICROS;
    }

    public static long addYears(long micros, int years) {
        if (years == 0) {
            return micros;
        }

        int y = getYear(micros);
        long targetYear = (long) y + years;
        if (targetYear < MIN_YEAR) {
            return Long.MIN_VALUE;
        }
        int ny = (int) targetYear;
        boolean leap1 = CommonUtils.isLeapYear(y);
        boolean leap2 = CommonUtils.isLeapYear(ny);
        int m = getMonthOfYear(micros, y, leap1);
        int d = getDayOfMonth(micros, y, m, leap1);
        int maxDay = CommonUtils.getDaysPerMonth(m, leap2);
        if (d > maxDay) {
            d = maxDay;
        }
        long res = yearMicrosRaw(ny, leap2)
                + monthOfYearMicros(m, leap2)
                + (d - 1) * DAY_MICROS
                + getTimeMicros(micros);
        return ny == MIN_YEAR && res >= 0 ? Long.MIN_VALUE : res;
    }

    public static long ceilDD(long micros) {
        return floorDD(micros) + DAY_MICROS;
    }

    public static long ceilHH(long micros) {
        return floorHH(micros) + HOUR_MICROS;
    }

    public static long ceilMC(long micros) {
        return micros;
    }

    public static long ceilMI(long micros) {
        return floorMI(micros) + MINUTE_MICROS;
    }

    public static long ceilMM(long micros) {
        int y = getYear(micros);
        boolean l = CommonUtils.isLeapYear(y);
        int m = getMonthOfYear(micros, y, l);
        return yearMicrosRaw(y, l)
                + monthOfYearMicros(m, l)
                + (CommonUtils.getDaysPerMonth(m, l)) * DAY_MICROS;
    }

    public static long ceilMS(long micros) {
        return floorMS(micros) + MILLI_MICROS;
    }

    public static long ceilNS(long micros) {
        return micros;
    }

    public static long ceilSS(long micros) {
        return floorSS(micros) + SECOND_MICROS;
    }

    public static long ceilWW(long micros) {
        return floorWW(micros) + WEEK_MICROS;
    }

    public static long ceilYYYY(long micros) {
        int y = getYear(micros);
        boolean l = CommonUtils.isLeapYear(y);
        return yearMicrosRaw(y, l)
                + monthOfYearMicros(12, l)
                + (DAYS_PER_MONTH[11]) * DAY_MICROS;
    }

    public static long endOfYear(int year) {
        return toMicros(year, 12, 31, 23, 59) + 59 * SECOND_MILLIS + 999999L;
    }

    /**
     * Floor timestamp to the first day of the century and set to time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-01-01T04:15:11.123Z will be floored to
     * 2001-01-01T00:00:00.000Z
     *
     * @param micros timestamp to floor in microseconds since epoch
     * @return given timestamp floored to the first day of the century with time set to 00:00:00.000
     */
    public static long floorCentury(long micros) {
        int year = getYear(micros);
        int centuryFirstYear = (((year + 99) / 100) * 100) - 99;
        boolean leapYear = CommonUtils.isLeapYear(centuryFirstYear);
        return yearMicros(centuryFirstYear, leapYear);
    }

    public static long floorDD(long micros) {
        return micros - getTimeMicros(micros);
    }

    public static long floorDD(long micros, int stride) {
        return micros - getTimeMicros(micros, stride);
    }

    public static long floorDD(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorDD(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return micros - getTimeMicros(micros, stride, offset);
    }

    /**
     * Floor timestamp to Monday of the same week and set time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-01-01T04:15:11.123Z (=Tuesday) will be floored to
     * 2007-12-31T00:00:00.000Z (=Monday of the same week)
     *
     * @param micros timestamp to floor in microseconds since epoch
     * @return given timestamp floored to Monday of the same week and time set to 00:00:00.000Z
     */
    public static long floorDOW(long micros) {
        long l = previousOrSameDayOfWeek(micros, 1);
        return floorDD(l);
    }

    /**
     * Floor timestamp to the first day of the decade and set to time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-01-01T04:15:11.123Z will be floored to
     * 2000-01-01T00:00:00.000Z
     *
     * @param micros timestamp to floor in microseconds since epoch
     * @return given timestamp floored to the first day of the decade with time set to 00:00:00.000
     */
    public static long floorDecade(long micros) {
        int year = getYear(micros);
        int decadeFirstYear = (year / 10) * 10;
        boolean leapYear = CommonUtils.isLeapYear(decadeFirstYear);
        return yearMicros(decadeFirstYear, leapYear);
    }

    public static long floorHH(long micros) {
        return micros - getRemainderMicros(micros, HOUR_MICROS);
    }

    public static long floorHH(long micros, int stride) {
        return micros - getRemainderMicros(micros, stride * HOUR_MICROS);
    }

    public static long floorHH(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorHH(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return micros - getRemainderMicros(micros - offset, stride * HOUR_MICROS);
    }

    public static long floorMC(long micros) {
        return micros;
    }

    /**
     * Floors timestamp value to the nearest microsecond.
     *
     * @param micros the input value to floor
     * @param stride the number of microseconds to floor to.
     * @return floored value.
     */
    public static long floorMC(long micros, int stride) {
        return micros - getRemainderMicros(micros, stride);
    }

    public static long floorMC(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorMC(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return micros - getRemainderMicros(micros - offset, stride);
    }

    public static long floorMI(long micros) {
        return micros - getRemainderMicros(micros, MINUTE_MICROS);
    }

    public static long floorMI(long micros, int stride) {
        return micros - getRemainderMicros(micros, stride * MINUTE_MICROS);
    }

    public static long floorMI(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorMI(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return micros - getRemainderMicros(micros - offset, stride * MINUTE_MICROS);
    }

    public static long floorMM(long micros) {
        int y = getYear(micros);
        boolean l = CommonUtils.isLeapYear(y);
        long monthStart = yearMicrosRaw(y, l) + monthOfYearMicros(getMonthOfYear(micros, y, l), l);
        return micros < 0 && monthStart > 0 ? Long.MIN_VALUE : monthStart;
    }

    @SuppressWarnings("unused")
    public static long floorMM(long micros, long offset) {
        return floorMM(micros, 1, offset);
    }

    public static long floorMM(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorMM(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        // Splits the offset into calendar fields once and counts calendar months from the offset to the value.
        // The candidate bucket in the value's month starts after the value when the value lies earlier in its
        // month, and the value then belongs to the previous bucket. Like addMonths(), this method and
        // monthBucketStart() clamp the offset's day to the last day of shorter months. getMonthsBetween() lacks
        // that clamping, so it can't be used here: for the offset 1969-12-31T23:00, it puts 2024-04-30T23:45
        // before the bucket starting at 2024-04-30T23:00 (#7798). For the value's own month, the check compares
        // positions within the month, so it never builds a bucket start after the value, which could overflow.
        final int offsetYear = getYear(offset);
        final boolean isOffsetLeap = CommonUtils.isLeapYear(offsetYear);
        final int offsetMonth = getMonthOfYear(offset, offsetYear, isOffsetLeap);
        // inlined getDayOfMonth(), as in Nanos.floorMM(long, int, long), where the call measured slower in the
        // TIMESTAMP_NS month floor benchmark
        final int offsetDay = (int) ((offset - yearMicrosRaw(offsetYear, isOffsetLeap)
                - monthOfYearMicros(offsetMonth, isOffsetLeap)) / DAY_MICROS) + 1;
        final long offsetTime = getTimeMicros(offset);
        final int year = getYear(micros);
        final boolean isLeap = CommonUtils.isLeapYear(year);
        final long yearStart = yearMicrosRaw(year, isLeap);
        final int month = getMonthOfYear(micros, year, isLeap);
        final long months = 12L * (year - offsetYear) + month - offsetMonth;
        final long monthsPastBucket = months % stride;
        final long monthsToAdd = months - monthsPastBucket;
        if (monthsToAdd == 0) {
            return offset;
        }
        if (monthsPastBucket == 0) {
            final long monthStart = yearStart + monthOfYearMicros(month, isLeap);
            final long bucketInMonth = (Math.min(offsetDay, CommonUtils.getDaysPerMonth(month, isLeap)) - 1)
                    * DAY_MICROS + offsetTime;
            if (bucketInMonth <= micros - monthStart) {
                return monthStart + bucketInMonth;
            }
        } else {
            final long bucketStart = monthBucketStart(
                    year, isLeap, yearStart, month - monthsPastBucket, offsetDay, offsetTime
            );
            if (bucketStart <= micros) {
                return bucketStart;
            }
        }
        if (monthsToAdd == stride) {
            return offset;
        }
        return monthBucketStart(year, isLeap, yearStart, month - monthsPastBucket - stride, offsetDay, offsetTime);
    }

    public static long floorMM(long micros, int stride) {
        final int y0 = getYear(micros);
        final boolean l0 = CommonUtils.isLeapYear(y0);
        final int m0 = getMonthOfYear(micros, y0, l0);
        final long mdiff = 12L * (y0 - EPOCH_YEAR_0) + (m0 - 1);

        final long m = Math.floorDiv(mdiff, stride) * stride;
        final long y = EPOCH_YEAR_0 + Math.floorDiv(m, 12);
        if (y <= MIN_YEAR) {
            return Long.MIN_VALUE;
        }
        final int yi = (int) y;
        final int mm = Math.floorMod(m, 12);
        final boolean l = CommonUtils.isLeapYear(yi);
        return yearMicrosRaw(yi, l) + (mm > 0 ? monthOfYearMicros(mm + 1, l) : 0);
    }

    public static long floorMS(long micros) {
        return micros - getRemainderMicros(micros, MILLI_MICROS);
    }

    public static long floorMS(long micros, int stride) {
        return micros - getRemainderMicros(micros, stride * MILLI_MICROS);
    }

    public static long floorMS(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorMS(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return micros - getRemainderMicros(micros - offset, stride * MILLI_MICROS);
    }

    /**
     * Floor timestamp to the first day of the millennia and set to time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2108-01-01T04:15:11.123Z will be floored to
     * 2001-01-01T00:00:00.000Z
     *
     * @param micros timestamp to floor in microseconds since epoch
     * @return given timestamp floored to the first day of the millennia with time set to 00:00:00.000
     */
    public static long floorMillennium(long micros) {
        int year = getYear(micros);
        int millenniumFirstYear = (((year + 999) / 1000) * 1000) - 999;
        boolean leapYear = CommonUtils.isLeapYear(millenniumFirstYear);
        return yearMicros(millenniumFirstYear, leapYear);
    }

    public static long floorNS(long micros) {
        return micros;
    }

    public static long floorNS(long micros, int stride) {
        final long nanos = micros * MICRO_NANOS;
        return (nanos - getRemainderMicros(nanos, stride)) / MICRO_NANOS;
    }

    public static long floorNS(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorNS(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        final long nanos = micros * MICRO_NANOS;
        return (nanos - getRemainderMicros((micros - offset) * MICRO_NANOS, stride)) / MICRO_NANOS;
    }

    /**
     * Floor timestamp to the first day of the quarter and set time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-05-21T04:15:11.123Z will be floored to
     * 2008-04-01T00:00:00.000Z as that's the 1st day of the same quarter as the original date.
     *
     * @param micros timestamp to floor in microseconds since epoch
     * @return given timestamp floored to the first day of the quarter with time set to 00:00:00.000Z
     */
    public static long floorQuarter(long micros) {
        int year = getYear(micros);
        boolean leapYear = CommonUtils.isLeapYear(year);
        int monthOfYear = getMonthOfYear(micros, year, leapYear);
        int q = (monthOfYear - 1) / 3;
        int month = (3 * q) + 1;
        final long quarterStart = yearMicrosRaw(year, leapYear) + monthOfYearMicros(month, leapYear);
        return micros < 0 && quarterStart > 0 ? Long.MIN_VALUE : quarterStart;
    }

    public static long floorSS(long micros) {
        return micros - getRemainderMicros(micros, SECOND_MICROS);
    }

    public static long floorSS(long micros, int stride) {
        return micros - getRemainderMicros(micros, stride * SECOND_MICROS);
    }

    public static long floorSS(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorSS(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return micros - getRemainderMicros(micros - offset, stride * SECOND_MICROS);
    }

    public static long floorWW(long micros) {
        return floorWW(micros, 1);
    }

    public static long floorWW(long micros, int stride) {
        // Epoch 1 Jan 1970 is a Thursday.
        // Shift 3 days to find offset in the week.
        long weekOffset = (micros + 3 * Micros.DAY_MICROS) % (stride * WEEK_MICROS);
        if (weekOffset < 0) {
            // Floor value must be always below or equal to the original value.
            // If offset is negative, we need to add stride to it so that the result is
            // Monday before the original value.
            weekOffset += stride * WEEK_MICROS;
        }
        return micros - weekOffset;
    }

    public static long floorWW(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorWW(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        long numWeeksToAdd = getWeeksBetween(offset, micros);
        long modulo = numWeeksToAdd % stride;
        if (numWeeksToAdd < 1) {
            return offset;
        } else {
            return addWeeks(offset, (int) (numWeeksToAdd - modulo));
        }
    }

    public static long floorYYYY(long micros) {
        final int y = getYear(micros);
        return yearMicros(y, CommonUtils.isLeapYear(y));
    }

    public static long floorYYYY(long micros, int stride) {
        final long y = EPOCH_YEAR_0 + (long) Math.floorDiv(getYear(micros) - EPOCH_YEAR_0, stride) * stride;
        return y <= MIN_YEAR ? Long.MIN_VALUE : yearMicrosRaw((int) y, CommonUtils.isLeapYear((int) y));
    }

    @SuppressWarnings("unused")
    public static long floorYYYY(long micros, long offset) {
        return floorYYYY(micros, 1, offset);
    }

    public static long floorYYYY(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorYYYY(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        // Counts calendar years, as floorMM() counts months. Like addYears(), this method and yearBucketStart()
        // clamp a Feb 29 offset to Feb 28 in non-leap years. getYearsBetween() lacks that clamping, so it can't be
        // used here: it puts a value on Feb 28 after the clamped bucket start into the previous bucket. For the
        // value's own year, the check compares positions within the year, so it never builds a bucket start after
        // the value.
        final int offsetYear = getYear(offset);
        final boolean isOffsetLeap = CommonUtils.isLeapYear(offsetYear);
        final int offsetMonth = getMonthOfYear(offset, offsetYear, isOffsetLeap);
        // inlined getDayOfMonth(), as in Nanos.floorMM(long, int, long), where the call measured slower in the
        // TIMESTAMP_NS month floor benchmark
        final int offsetDay = (int) ((offset - yearMicrosRaw(offsetYear, isOffsetLeap)
                - monthOfYearMicros(offsetMonth, isOffsetLeap)) / DAY_MICROS) + 1;
        final long offsetTime = getTimeMicros(offset);
        final int year = getYear(micros);
        final int years = year - offsetYear;
        final int yearsPastBucket = years % stride;
        final int yearsToAdd = years - yearsPastBucket;
        if (yearsToAdd == 0) {
            return offset;
        }
        if (yearsPastBucket == 0) {
            final boolean isLeap = CommonUtils.isLeapYear(year);
            final long yearStart = yearMicrosRaw(year, isLeap);
            final long bucketInYear = monthOfYearMicros(offsetMonth, isLeap)
                    + (Math.min(offsetDay, CommonUtils.getDaysPerMonth(offsetMonth, isLeap)) - 1) * DAY_MICROS
                    + offsetTime;
            if (bucketInYear <= micros - yearStart) {
                return yearStart + bucketInYear;
            }
        } else {
            final long bucketStart = yearBucketStart(year - yearsPastBucket, offsetMonth, offsetDay, offsetTime);
            if (bucketStart <= micros) {
                return bucketStart;
            }
        }
        if (yearsToAdd == stride) {
            return offset;
        }
        return yearBucketStart(year - yearsPastBucket - stride, offsetMonth, offsetDay, offsetTime);
    }

    public static int getCentury(long micros) {
        final int year = getYear(micros);
        int century = year / 100;

        if (year > century * 100) {
            century++;
        }

        if (micros >= Micros.FIRST_CENTURY_MICROS) {
            return century;
        }
        return century - 1;
    }

    public static int getDayOfMonth(long micros, int year, int month, boolean leap) {
        long yearMicros = yearMicrosRaw(year, leap);
        yearMicros += monthOfYearMicros(month, leap);
        return (int) ((micros - yearMicros) / DAY_MICROS) + 1;
    }

    public static int getDayOfTheWeekOfEndOfYear(int year) {
        return (year + Math.abs(year / 4) - Math.abs(year / 100) + Math.abs(year / 400)) % 7;
    }

    public static int getDayOfWeek(long micros) {
        // 1970-01-01 is Thursday.
        long d;
        if (micros > -1) {
            d = micros / DAY_MICROS;
        } else {
            d = (micros - (DAY_MICROS - 1)) / DAY_MICROS;
            if (d < -3) {
                return 7 + (int) ((d + 4) % 7);
            }
        }
        return 1 + (int) ((d + 3) % 7);
    }

    public static int getDayOfWeekSundayFirst(long micros) {
        // 1970-01-01 is Thursday.
        long d;
        if (micros > -1) {
            d = micros / DAY_MICROS;
        } else {
            d = (micros - (DAY_MICROS - 1)) / DAY_MICROS;
            if (d < -4) {
                return 7 + (int) ((d + 5) % 7);
            }
        }
        return 1 + (int) ((d + 4) % 7);
    }

    public static int getDayOfYear(long micros) {
        int year = getYear(micros);
        boolean leap = CommonUtils.isLeapYear(year);
        long yearStart = yearMicrosRaw(year, leap);
        return (int) ((micros - yearStart) / DAY_MICROS) + 1;
    }

    public static long getDaysBetween(long a, long b) {
        return Math.abs(a - b) / DAY_MICROS;
    }

    public static int getDecade(long micros) {
        return getYear(micros) / 10;
    }

    public static int getDow(long micros) {
        return getDayOfWeekSundayFirst(micros) - 1;
    }

    public static int getDoy(long micros) {
        final int year = getYear(micros);
        final boolean leap = CommonUtils.isLeapYear(year);
        final long yearStart = yearMicrosRaw(year, leap);
        return (int) ((micros - yearStart) / DAY_MICROS) + 1;
    }

    public static int getHourOfDay(long micros) {
        if (micros > -1) {
            return (int) ((micros / HOUR_MICROS) % CommonUtils.DAY_HOURS);
        } else {
            return CommonUtils.DAY_HOURS - 1 + (int) (((micros + 1) / HOUR_MICROS) % CommonUtils.DAY_HOURS);
        }
    }

    public static long getHoursBetween(long a, long b) {
        return Math.abs(a - b) / HOUR_MICROS;
    }

    // Each ISO 8601 week-numbering year begins with the Monday of the week containing the 4th of January,
    // so in early January or late December the ISO year may be different from the Gregorian year.
    // See the getWeek() method for more information.
    public static int getIsoYear(long micros) {
        int w = (10 + getDoy(micros) - getDayOfWeek(micros)) / 7;
        int y = getYear(micros);
        if (w < 1) {
            return y - 1;
        }

        if (w > CommonUtils.getWeeks(y)) {
            return y + 1;
        }

        return y;
    }

    public static long getMicrosBetween(long a, long b) {
        return Math.abs(a - b);
    }

    public static int getMicrosOfMilli(long micros) {
        if (micros > -1) {
            return (int) (micros % MILLI_MICROS);
        } else {
            return (int) (MILLI_MICROS - 1 + ((micros + 1) % MILLI_MICROS));
        }
    }

    public static int getMicrosOfSecond(long micros) {
        if (micros > -1) {
            return (int) (micros % SECOND_MICROS);
        } else {
            return (int) (SECOND_MICROS - 1 + ((micros + 1) % SECOND_MICROS));
        }
    }

    // Years in the 1900s are in the second millennium. The third millennium started January 1, 2001.
    public static int getMillennium(long micros) {
        int year = getYear(micros);
        int millenniumFirstYear = (((year + 999) / 1000) * 1000) - 999;
        return millenniumFirstYear / 1000 + 1;
    }

    public static long getMillisBetween(long a, long b) {
        return Math.abs(a - b) / MILLI_MICROS;
    }

    public static int getMillisOfSecond(long micros) {
        if (micros > -1) {
            return (int) ((micros / MILLI_MICROS) % SECOND_MILLIS);
        } else {
            return SECOND_MILLIS - 1 + (int) (((micros + 1) / MILLI_MICROS) % SECOND_MILLIS);
        }
    }

    public static int getMinuteOfHour(long micros) {
        if (micros > -1) {
            return (int) ((micros / MINUTE_MICROS) % CommonUtils.HOUR_MINUTES);
        } else {
            return CommonUtils.HOUR_MINUTES - 1 + (int) (((micros + 1) / MINUTE_MICROS) % CommonUtils.HOUR_MINUTES);
        }
    }

    public static long getMinutesBetween(long a, long b) {
        return Math.abs(a - b) / MINUTE_MICROS;
    }

    public static int getMonthOfYear(long micros) {
        final int y = Micros.getYear(micros);
        final boolean leap = CommonUtils.isLeapYear(y);
        return getMonthOfYear(micros, y, leap);
    }

    /**
     * Calculates month of year from absolute micros.
     *
     * @param micros micros since 1970
     * @param year   year of month
     * @param leap   true if year was leap
     * @return month of year
     */
    public static int getMonthOfYear(long micros, int year, boolean leap) {
        int i = (int) (((micros - yearMicrosRaw(year, leap)) / 1000) >> 10);
        return leap
                ? ((i < 182 * 84375)
                   ? ((i < 91 * 84375)
                      ? ((i < 31 * 84375) ? 1 : (i < 60 * 84375) ? 2 : 3)
                      : ((i < 121 * 84375) ? 4 : (i < 152 * 84375) ? 5 : 6))
                   : ((i < 274 * 84375)
                      ? ((i < 213 * 84375) ? 7 : (i < 244 * 84375) ? 8 : 9)
                      : ((i < 305 * 84375) ? 10 : (i < 335 * 84375) ? 11 : 12)))
                : ((i < 181 * 84375)
                   ? ((i < 90 * 84375)
                      ? ((i < 31 * 84375) ? 1 : (i < 59 * 84375) ? 2 : 3)
                      : ((i < 120 * 84375) ? 4 : (i < 151 * 84375) ? 5 : 6))
                   : ((i < 273 * 84375)
                      ? ((i < 212 * 84375) ? 7 : (i < 243 * 84375) ? 8 : 9)
                      : ((i < 304 * 84375) ? 10 : (i < 334 * 84375) ? 11 : 12)));
    }

    public static long getMonthsBetween(long a, long b) {
        if (b < a) {
            return getMonthsBetween(b, a);
        }

        int aYear = getYear(a);
        int bYear = getYear(b);
        boolean aLeap = CommonUtils.isLeapYear(aYear);
        boolean bLeap = CommonUtils.isLeapYear(bYear);
        int aMonth = getMonthOfYear(a, aYear, aLeap);
        int bMonth = getMonthOfYear(b, bYear, bLeap);

        long aResidual = a - yearMicrosRaw(aYear, aLeap) - monthOfYearMicros(aMonth, aLeap);
        long bResidual = b - yearMicrosRaw(bYear, bLeap) - monthOfYearMicros(bMonth, bLeap);
        long months = 12L * (bYear - aYear) + (bMonth - aMonth);

        if (aResidual > bResidual) {
            return months - 1;
        } else {
            return months;
        }
    }

    public static long getNanosBetween(long a, long b) {
        return Math.abs(a - b) * MICRO_NANOS;
    }

    public static int getNanosOfSecond(long micros) {
        if (micros > -1) {
            return (int) ((micros % SECOND_MICROS) * MICRO_NANOS);
        } else {
            return (int) ((SECOND_MICROS - 1 + ((micros + 1) % SECOND_MICROS)) * MICRO_NANOS);
        }
    }

    public static long getPeriodBetween(char type, long start, long end) {
        return switch (type) {
            case 'n' -> Micros.getNanosBetween(start, end);
            case 'u' -> Micros.getMicrosBetween(start, end);
            case 'T' -> Micros.getMillisBetween(start, end);
            case 's' -> Micros.getSecondsBetween(start, end);
            case 'm' -> Micros.getMinutesBetween(start, end);
            case 'h' -> Micros.getHoursBetween(start, end);
            case 'd' -> Micros.getDaysBetween(start, end);
            case 'w' -> Micros.getWeeksBetween(start, end);
            case 'M' -> Micros.getMonthsBetween(start, end);
            case 'y' -> Micros.getYearsBetween(start, end);
            default -> Numbers.LONG_NULL;
        };
    }

    // The quarter of the year (1–4) that the date is in
    public static int getQuarter(long micros) {
        final int month = getMonthOfYear(micros);
        return ((month - 1) / 3) + 1;
    }

    public static int getSecondOfMinute(long micros) {
        if (micros > -1) {
            return (int) ((micros / SECOND_MICROS) % MINUTE_SECONDS);
        } else {
            return (int) (MINUTE_SECONDS - 1 + (int) (((micros + 1) / SECOND_MICROS) % MINUTE_SECONDS));
        }
    }

    public static long getSecondsBetween(long a, long b) {
        return Math.abs(a - b) / SECOND_MICROS;
    }

    public static TimeZoneRules getTimezoneRules(@NotNull DateLocale locale, @NotNull CharSequence timezone) throws NumericException {
        return getTimezoneRules(locale, timezone, 0, timezone.length());
    }

    public static TimeZoneRules getTimezoneRules(
            DateLocale locale,
            CharSequence timezone,
            int lo,
            int hi
    ) throws NumericException {
        long l = Dates.parseOffset(timezone, lo, hi);
        if (l == Long.MIN_VALUE) {
            return locale.getZoneRules(
                    Numbers.decodeLowInt(locale.matchZone(timezone, lo, hi)),
                    RESOLUTION_MICROS
            );
        }
        return new FixedTimeZoneRule(Numbers.decodeLowInt(l) * MINUTE_MICROS);
    }

    // https://en.wikipedia.org/wiki/ISO_week_date
    public static int getWeek(long micros) {
        int w = (10 + getDoy(micros) - getDayOfWeek(micros)) / 7;
        int y = getYear(micros);
        if (w < 1) {
            return CommonUtils.getWeeks(y - 1);
        }

        if (w > CommonUtils.getWeeks(y)) {
            return 1;
        }

        return w;
    }

    public static int getWeekOfMonth(long micros) {
        int year = getYear(micros);
        boolean leap = CommonUtils.isLeapYear(year);
        return getDayOfMonth(micros, year, getMonthOfYear(micros, year, leap), leap) / 7 + 1;
    }

    public static int getWeekOfYear(long micros) {
        return getDayOfYear(micros) / 7 + 1;
    }

    public static long getWeeksBetween(long a, long b) {
        return Math.abs(a - b) / WEEK_MICROS;
    }

    public static int getYear(long micros) {
        // Floor-divide so negative timestamps stay within one year of yearEstimate.
        int yearEstimate = 1970 + (int) Math.floorDiv(micros, AVG_YEAR_MICROS);
        boolean leap = CommonUtils.isLeapYear(yearEstimate);
        long yearStart = yearMicrosRaw(yearEstimate, leap);

        long diff = micros - yearStart;
        if (diff < 0) {
            yearEstimate--;
        } else {
            long yearLength = leap ? YEAR_MICROS_LEAP : YEAR_MICROS_NONLEAP;
            if (diff >= yearLength) {
                yearEstimate++;
            }
        }

        return yearEstimate;
    }

    public static long getYearsBetween(long a, long b) {
        return getMonthsBetween(a, b) / 12;
    }

    public static long monthOfYearMicros(int month, boolean leap) {
        return leap ? MAX_MONTH_OF_YEAR_MICROS[month - 1] : MIN_MONTH_OF_YEAR_MICROS[month - 1];
    }

    public static long nextOrSameDayOfWeek(long millis, int dow) {
        int thisDow = getDayOfWeek(millis);
        if (thisDow == dow) {
            return millis;
        }

        if (thisDow < dow) {
            return millis + (dow - thisDow) * DAY_MICROS;
        } else {
            return millis + (7 - (thisDow - dow)) * DAY_MICROS;
        }
    }

    public static long parseNanosAsMicrosGreedy(CharSequence sequence, final int p, int lim) throws NumericException {
        if (lim == p) {
            throw NumericException.instance();
        }

        boolean negative = sequence.charAt(p) == '-';
        int i = p;
        if (negative) {
            i++;
        }

        if (i >= lim || Numbers.notDigit(sequence.charAt(i))) {
            throw NumericException.instance();
        }

        int val = 0;
        for (; i < lim; i++) {
            char c = sequence.charAt(i);

            if (Numbers.notDigit(c)) {
                break;
            }

            // val * 10 + (c - '0')
            int r = (val << 3) + (val << 1) - (c - '0');
            if (r > val) {
                throw NumericException.instance();
            }
            val = r;
        }

        final int len = i - p;

        if (len > 9 || val == Integer.MIN_VALUE && !negative) {
            throw NumericException.instance();
        }

        while (i - p < 9) {
            val *= 10;
            i++;
        }

        val /= 1000;

        return Numbers.encodeLowHighInts(negative ? val : -val, len);
    }

    public static long previousOrSameDayOfWeek(long micros, int dow) {
        int thisDow = getDayOfWeek(micros);
        if (thisDow == dow) {
            return micros;
        }

        if (thisDow < dow) {
            return micros - (7 + (thisDow - dow)) * DAY_MICROS;
        } else {
            return micros - (thisDow - dow) * DAY_MICROS;
        }
    }

    public static long toMicros(int y, int m, int d, int h, int mi) {
        return toMicros(y, CommonUtils.isLeapYear(y), m, d, h, mi);
    }

    public static long toMicros(int y, boolean leap, int m, int d, int h, int mi) {
        return yearMicrosRaw(y, leap) + monthOfYearMicros(m, leap) + (d - 1) * DAY_MICROS + h * HOUR_MICROS + mi * MINUTE_MICROS;
    }

    public static long toMicros(
            int y,
            boolean leap,
            int day,
            int month,
            int hour,
            int min,
            int sec,
            int millis,
            int micros
    ) {
        int minDay = Math.min(day, CommonUtils.getDaysPerMonth(month, leap)) - 1;
        return yearMicrosRaw(y, leap)
                + monthOfYearMicros(month, leap)
                + minDay * DAY_MICROS
                + hour * HOUR_MICROS
                + min * MINUTE_MICROS
                + sec * SECOND_MICROS
                + millis * MILLI_MICROS
                + micros;
    }

    /**
     * Returns the unclamped 64-bit modular microsecond timestamp for the given date, clamping {@code day}
     * to the length of {@code month}. For boundary years {@link #MIN_YEAR} and {@link #MAX_YEAR}, the
     * result wraps modulo 2^64 so callers that add an in-year offset obtain the exact instant by
     * two's-complement arithmetic. Callers that need out-of-range dates saturated to
     * {@code [Long.MIN_VALUE, Long.MAX_VALUE]} should call {@link #toMicrosClamped(long, int, int, long)}.
     */
    public static long toMicros(
            int y,
            boolean leap,
            int month,
            int day
    ) {
        int maxDay = Math.min(day, CommonUtils.getDaysPerMonth(month, leap)) - 1;
        return yearMicrosRaw(y, leap) + monthOfYearMicros(month, leap) + maxDay * DAY_MICROS;
    }

    public static long toMicros(int y, int m, int d) {
        boolean l = CommonUtils.isLeapYear(y);
        return yearMicrosRaw(y, l) + monthOfYearMicros(m, l) + (d - 1) * DAY_MICROS;
    }

    /**
     * Converts a calendar date plus a sub-year {@code offset} (such as a time-of-day or timezone offset
     * within +/-9 days) to epoch microseconds. This method clamps {@code day} to the length of {@code month}
     * and saturates out-of-range instants to {@link Long#MIN_VALUE} or {@link Long#MAX_VALUE}.
     */
    public static long toMicrosClamped(long year, int month, int day, long offset) {
        if (Long.compareUnsigned(year - (MIN_YEAR + 1L), (MAX_YEAR - 1L) - (MIN_YEAR + 1L)) <= 0) {
            final int y = (int) year;
            return toMicros(y, CommonUtils.isLeapYear(y), month, day) + offset;
        }
        if (year < MIN_YEAR) {
            return Long.MIN_VALUE;
        }
        if (year > MAX_YEAR) {
            return Long.MAX_VALUE;
        }
        final int y = (int) year;
        final long ts = toMicros(y, CommonUtils.isLeapYear(y), month, day) + offset;
        if (y == MIN_YEAR) {
            return ts >= 0 ? Long.MIN_VALUE : ts;
        }
        return ts <= 0 ? Long.MAX_VALUE : ts;
    }

    public static String toString(long micros) {
        Utf16Sink sink = Misc.getThreadLocalSink();
        MicrosFormatUtils.appendDateTime(sink, micros);
        return sink.toString();
    }

    public static long toTimezone(long utcTimestamp, DateLocale locale, CharSequence timezone) throws NumericException {
        return toTimezone(utcTimestamp, locale, timezone, 0, timezone.length());
    }

    public static long toTimezone(
            long utc,
            DateLocale locale,
            CharSequence timezone,
            int lo,
            int hi
    ) throws NumericException {
        final long offset;
        long l = Dates.parseOffset(timezone, lo, hi);
        if (l == Long.MIN_VALUE) {
            return utc + locale.getZoneRules(
                    Numbers.decodeLowInt(locale.matchZone(timezone, lo, hi)),
                    RESOLUTION_MICROS
            ).getOffset(utc);
        }
        offset = Numbers.decodeLowInt(l) * MINUTE_MICROS;
        return utc + offset;
    }

    public static String toUSecString(long micros) {
        Utf16Sink sink = Misc.getThreadLocalSink();
        MicrosFormatUtils.appendDateTimeUSec(sink, micros);
        return sink.toString();
    }

    public static long toUTC(long localTimestamp, DateLocale locale, CharSequence timezone) throws NumericException {
        return toUTC(localTimestamp, locale, timezone, 0, timezone.length());
    }

    public static long toUTC(
            long localTimestamp,
            DateLocale locale,
            CharSequence timezone,
            int lo,
            int hi
    ) throws NumericException {
        long offset;
        long l = Dates.parseOffset(timezone, lo, hi);
        if (l == Long.MIN_VALUE) {
            TimeZoneRules zoneRules = locale.getZoneRules(
                    Numbers.decodeLowInt(locale.matchZone(timezone, lo, hi)),
                    RESOLUTION_MICROS
            );
            offset = zoneRules.getLocalOffset(localTimestamp);
            return localTimestamp - offset;
        }
        offset = Numbers.decodeLowInt(l) * MINUTE_MICROS;
        return localTimestamp - offset;
    }

    public static long toUTC(long localTimestamp, TimeZoneRules zoneRules) {
        return localTimestamp - zoneRules.getLocalOffset(localTimestamp);
    }

    /**
     * Calculated epoch offset in microseconds of the beginning of the year. For example of year 2008 this is
     * equivalent to parsing "2008-01-01T00:00:00.000Z", except this method is faster.
     *
     * @param year the year
     * @param leap true if given year is leap year
     * @return epoch offset in micros.
     */
    public static long yearMicros(int year, boolean leap) {
        if (year <= MIN_YEAR) {
            return Long.MIN_VALUE;
        }
        return yearMicrosRaw(year, leap);
    }

    /**
     * Returns the unclamped 64-bit modular microsecond offset of {@code year-01-01T00:00:00Z}.
     * For year -290308, whose start precedes {@link Long#MIN_VALUE}, the value wraps positive so
     * subtracting it from a representable -290308 timestamp (or adding an in-year offset that
     * reaches {@code [Long.MIN_VALUE + 1, -290308-12-31]}) yields the exact offset by two's-complement arithmetic.
     */
    public static long yearMicrosRaw(int year, boolean leap) {
        return yearEpochDays(year, leap) * DAY_MICROS;
    }

    private static long yearEpochDays(int year, boolean leap) {
        int leapYears = year / 100;
        if (year < 0) {
            leapYears = ((year + 3) >> 2) - leapYears + ((leapYears + 3) >> 2) - 1;
        } else {
            leapYears = (year >> 2) - leapYears + (leapYears >> 2);
            if (leap) {
                leapYears--;
            }
        }
        return year * 365L + (leapYears - DAYS_0000_TO_1970);
    }

    private static long getRemainderMicros(long micros, long interval) {
        final long rem = micros % interval;
        return rem < 0 ? interval + rem : rem;
    }

    private static long getTimeMicros(long micros) {
        return getRemainderMicros(micros, DAY_MICROS);
    }

    private static long getTimeMicros(long micros, int strideDays) {
        return getRemainderMicros(micros, strideDays * DAY_MICROS);
    }

    private static long getTimeMicros(long micros, int strideDays, long offset) {
        return getRemainderMicros(micros - offset, strideDays * DAY_MICROS);
    }

    // Returns the bucket start in the given month of the year; a zero or negative monthOfYear refers to a month
    // of an earlier year. The day is clamped to the last day of a shorter month.
    private static long monthBucketStart(
            int year,
            boolean isLeap,
            long yearStart,
            long monthOfYear,
            int day,
            long time
    ) {
        if (monthOfYear > 0) {
            final int month = (int) monthOfYear;
            return yearStart + monthOfYearMicros(month, isLeap)
                    + (Math.min(day, CommonUtils.getDaysPerMonth(month, isLeap)) - 1) * DAY_MICROS + time;
        }
        final long monthIndex = 12L * year + monthOfYear - 1;
        final int bucketYear = (int) Math.floorDiv(monthIndex, 12);
        final int bucketMonth = (int) Math.floorMod(monthIndex, 12) + 1;
        return toMicros(bucketYear, CommonUtils.isLeapYear(bucketYear), bucketMonth, day) + time;
    }

    // Returns the start of the bucket in the given year, with the day clamped to the length of the month.
    private static long yearBucketStart(int year, int month, int day, long time) {
        return toMicros(year, CommonUtils.isLeapYear(year), month, day) + time;
    }

    static {
        STARTUP_TIMESTAMP = Os.currentTimeMicros();
        long minSum = 0;
        long maxSum = 0;
        for (int i = 0; i < 11; i++) {
            minSum += DAYS_PER_MONTH[i] * DAY_MICROS;
            MIN_MONTH_OF_YEAR_MICROS[i + 1] = minSum;
            maxSum += CommonUtils.getDaysPerMonth(i + 1, true) * DAY_MICROS;
            MAX_MONTH_OF_YEAR_MICROS[i + 1] = maxSum;
        }
    }
}
