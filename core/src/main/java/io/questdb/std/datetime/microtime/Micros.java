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
    public static final long MICRO_NANOS = 1000L;
    public static final long MILLI_MICROS = 1000L;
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
    // the year of the smallest non-NULL value, whose start lies below the long range
    private static final int MAX_YEAR = getYear(Long.MAX_VALUE);
    private static final int MIN_YEAR = getYear(Long.MIN_VALUE + 1);
    private static final long MIN_YEAR_END = yearMicros(MIN_YEAR + 1, CommonUtils.isLeapYear(MIN_YEAR + 1));
    // the Monday before the epoch, where the week grid starts
    private static final long WEEK_ORIGIN = -3 * DAY_MICROS;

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
        int _d = getDayOfMonth(micros, y, m, l);
        int maxDay = CommonUtils.getDaysPerMonth(_m, CommonUtils.isLeapYear(_y));
        if (_d > maxDay) {
            _d = maxDay;
        }
        return toMicros(_y, _m, _d) + getTimeMicros(micros);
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
        boolean leap1 = CommonUtils.isLeapYear(y);
        boolean leap2 = CommonUtils.isLeapYear(y + years);
        int m = getMonthOfYear(micros, y, leap1);
        int d = getDayOfMonth(micros, y, m, leap1);
        int maxDay = CommonUtils.getDaysPerMonth(m, leap2);
        if (d > maxDay) {
            d = maxDay;
        }
        return yearMicros(y + years, leap2)
                + monthOfYearMicros(m, leap2)
                + (d - 1) * DAY_MICROS
                + getTimeMicros(micros);
    }

    /**
     * Returns the value at {@code position} from the start of {@code year}: NULL when it lies below the smallest
     * non-NULL value, and the largest value when it lies above it. The start of the first year of the range lies
     * below the long range, so there the value counts back from the end of the year.
     */
    public static long atYearPosition(int year, boolean leap, long position) {
        if (year <= MIN_YEAR) {
            if (year < MIN_YEAR) {
                return Numbers.LONG_NULL;
            }
            final long back = yearLength(leap) - position;
            return back > 0 ? CommonUtils.floorWithRemainder(MIN_YEAR_END, back) : MIN_YEAR_END - back;
        }
        if (year > MAX_YEAR) {
            return Long.MAX_VALUE;
        }
        final long yearStart = yearMicros(year, leap);
        return position < 0 ? CommonUtils.floorWithRemainder(yearStart, -position) : CommonUtils.ceilWithStep(yearStart, position);
    }

    public static long ceilDD(long micros) {
        return CommonUtils.ceilToGrid(micros, DAY_MICROS);
    }

    public static long ceilHH(long micros) {
        return CommonUtils.ceilToGrid(micros, HOUR_MICROS);
    }

    public static long ceilMC(long micros) {
        return micros;
    }

    public static long ceilMI(long micros) {
        return CommonUtils.ceilToGrid(micros, MINUTE_MICROS);
    }

    public static long ceilMM(long micros) {
        final int y = getYear(micros);
        final boolean l = CommonUtils.isLeapYear(y);
        final long position = yearPosition(micros, y, l);
        final int m = monthOfYearPosition(position, l);
        return CommonUtils.ceilWithStep(micros, (m < 12 ? monthOfYearMicros(m + 1, l) : yearLength(l)) - position);
    }

    public static long ceilMS(long micros) {
        return CommonUtils.ceilToGrid(micros, MILLI_MICROS);
    }

    public static long ceilNS(long micros) {
        return micros;
    }

    public static long ceilSS(long micros) {
        return CommonUtils.ceilToGrid(micros, SECOND_MICROS);
    }

    public static long ceilWW(long micros) {
        return CommonUtils.ceilToGrid(micros, WEEK_MICROS, WEEK_ORIGIN);
    }

    public static long ceilYYYY(long micros) {
        final int y = getYear(micros);
        final boolean l = CommonUtils.isLeapYear(y);
        return CommonUtils.ceilWithStep(micros, yearLength(l) - yearPosition(micros, y, l));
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
        return yearStart(Math.floorDiv(getYear(micros) - 1, 100) * 100 + 1);
    }

    public static long floorDD(long micros) {
        return CommonUtils.floorToGrid(micros, DAY_MICROS);
    }

    public static long floorDD(long micros, int stride) {
        return CommonUtils.floorToGrid(micros, stride * DAY_MICROS);
    }

    public static long floorDD(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorDD(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(micros, stride * DAY_MICROS, offset);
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
        return floorWW(micros);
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
        return yearStart(Math.floorDiv(getYear(micros), 10) * 10);
    }

    public static long floorHH(long micros) {
        return CommonUtils.floorToGrid(micros, HOUR_MICROS);
    }

    public static long floorHH(long micros, int stride) {
        return CommonUtils.floorToGrid(micros, stride * HOUR_MICROS);
    }

    public static long floorHH(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorHH(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(micros, stride * HOUR_MICROS, offset);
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
        return CommonUtils.floorToGrid(micros, stride);
    }

    public static long floorMC(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorMC(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(micros, stride, offset);
    }

    public static long floorMI(long micros) {
        return CommonUtils.floorToGrid(micros, MINUTE_MICROS);
    }

    public static long floorMI(long micros, int stride) {
        return CommonUtils.floorToGrid(micros, stride * MINUTE_MICROS);
    }

    public static long floorMI(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorMI(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(micros, stride * MINUTE_MICROS, offset);
    }

    public static long floorMM(long micros) {
        final int y = getYear(micros);
        final boolean l = CommonUtils.isLeapYear(y);
        final long position = yearPosition(micros, y, l);
        return CommonUtils.floorWithRemainder(micros, position - monthOfYearMicros(monthOfYearPosition(position, l), l));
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
        final long offsetPosition = yearPosition(offset, offsetYear, isOffsetLeap);
        final int offsetMonth = monthOfYearPosition(offsetPosition, isOffsetLeap);
        // inlined getDayOfMonth(), as in Nanos.floorMM(long, int, long), where the call measured slower in the
        // TIMESTAMP_NS month floor benchmark
        final int offsetDay = (int) ((offsetPosition - monthOfYearMicros(offsetMonth, isOffsetLeap)) / DAY_MICROS) + 1;
        final long offsetTime = getTimeMicros(offset);
        final int year = getYear(micros);
        final boolean isLeap = CommonUtils.isLeapYear(year);
        final long position = yearPosition(micros, year, isLeap);
        final int month = monthOfYearPosition(position, isLeap);
        final long months = 12L * (year - offsetYear) + month - offsetMonth;
        final long monthsPastBucket = months % stride;
        final long monthsToAdd = months - monthsPastBucket;
        if (monthsToAdd == 0) {
            return offset;
        }
        if (monthsPastBucket == 0) {
            final long monthPosition = position - monthOfYearMicros(month, isLeap);
            final long bucketInMonth = (Math.min(offsetDay, CommonUtils.getDaysPerMonth(month, isLeap)) - 1)
                    * DAY_MICROS + offsetTime;
            if (bucketInMonth <= monthPosition) {
                return micros - (monthPosition - bucketInMonth);
            }
        } else {
            final long bucketStart = monthBucketStart(year, month - monthsPastBucket, offsetDay, offsetTime);
            if (bucketStart <= micros) {
                return bucketStart;
            }
        }
        if (monthsToAdd == stride) {
            return offset;
        }
        return monthBucketStart(year, month - monthsPastBucket - stride, offsetDay, offsetTime);
    }

    public static long floorMM(long micros, int stride) {
        final int y0 = getYear(micros);
        final boolean l0 = CommonUtils.isLeapYear(y0);
        final int m0 = monthOfYearPosition(yearPosition(micros, y0, l0), l0);
        final long mdiff = 12L * (y0 - EPOCH_YEAR_0) + (m0 - 1);

        final long m = Math.floorDiv(mdiff, stride) * stride;
        final int y = EPOCH_YEAR_0 + (int) Math.floorDiv(m, 12);
        return monthStart(y, CommonUtils.isLeapYear(y), Math.floorMod(m, 12) + 1);
    }

    public static long floorMS(long micros) {
        return CommonUtils.floorToGrid(micros, MILLI_MICROS);
    }

    public static long floorMS(long micros, int stride) {
        return CommonUtils.floorToGrid(micros, stride * MILLI_MICROS);
    }

    public static long floorMS(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorMS(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(micros, stride * MILLI_MICROS, offset);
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
        return yearStart(Math.floorDiv(getYear(micros) - 1, 1000) * 1000 + 1);
    }

    public static long floorNS(long micros) {
        return micros;
    }

    public static long floorNS(long micros, int stride) {
        return floorNanosGrid(micros, stride, 0);
    }

    public static long floorNS(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorNS(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return floorNanosGrid(micros, stride, offset);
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
        final int y = getYear(micros);
        final boolean l = CommonUtils.isLeapYear(y);
        final long position = yearPosition(micros, y, l);
        final int quarterMonth = 3 * ((monthOfYearPosition(position, l) - 1) / 3) + 1;
        return CommonUtils.floorWithRemainder(micros, position - monthOfYearMicros(quarterMonth, l));
    }

    public static long floorSS(long micros) {
        return CommonUtils.floorToGrid(micros, SECOND_MICROS);
    }

    public static long floorSS(long micros, int stride) {
        return CommonUtils.floorToGrid(micros, stride * SECOND_MICROS);
    }

    public static long floorSS(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorSS(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(micros, stride * SECOND_MICROS, offset);
    }

    public static long floorWW(long micros) {
        return floorWW(micros, 1);
    }

    public static long floorWW(long micros, int stride) {
        return CommonUtils.floorToGrid(micros, stride * WEEK_MICROS, WEEK_ORIGIN);
    }

    public static long floorWW(long micros, int stride, long offset) {
        if (offset == 0) {
            return floorWW(micros, stride);
        }
        if (micros < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(micros, stride * WEEK_MICROS, offset);
    }

    public static long floorYYYY(long micros) {
        final int y = getYear(micros);
        return CommonUtils.floorWithRemainder(micros, yearPosition(micros, y, CommonUtils.isLeapYear(y)));
    }

    public static long floorYYYY(long micros, int stride) {
        return yearStart(EPOCH_YEAR_0 + Math.floorDiv(getYear(micros) - EPOCH_YEAR_0, stride) * stride);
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
        final long offsetPosition = yearPosition(offset, offsetYear, isOffsetLeap);
        final int offsetMonth = monthOfYearPosition(offsetPosition, isOffsetLeap);
        // inlined getDayOfMonth(), as in Nanos.floorMM(long, int, long), where the call measured slower in the
        // TIMESTAMP_NS month floor benchmark
        final int offsetDay = (int) ((offsetPosition - monthOfYearMicros(offsetMonth, isOffsetLeap)) / DAY_MICROS) + 1;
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
            final long position = yearPosition(micros, year, isLeap);
            final long bucketInYear = monthOfYearMicros(offsetMonth, isLeap)
                    + (Math.min(offsetDay, CommonUtils.getDaysPerMonth(offsetMonth, isLeap)) - 1) * DAY_MICROS
                    + offsetTime;
            if (bucketInYear <= position) {
                return micros - (position - bucketInYear);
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
        return (int) ((yearPosition(micros, year, leap) - monthOfYearMicros(month, leap)) / DAY_MICROS) + 1;
    }

    public static int getDayOfTheWeekOfEndOfYear(int year) {
        return (year + Math.abs(year / 4) - Math.abs(year / 100) + Math.abs(year / 400)) % 7;
    }

    public static int getDayOfWeek(long micros) {
        // 1970-01-01 is Thursday.
        return 1 + (int) Math.floorMod(Math.floorDiv(micros, DAY_MICROS) + 3, 7);
    }

    public static int getDayOfWeekSundayFirst(long micros) {
        // 1970-01-01 is Thursday.
        return 1 + (int) Math.floorMod(Math.floorDiv(micros, DAY_MICROS) + 4, 7);
    }

    public static int getDayOfYear(long micros) {
        final int year = getYear(micros);
        return (int) (yearPosition(micros, year, CommonUtils.isLeapYear(year)) / DAY_MICROS) + 1;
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
        return getDayOfYear(micros);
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
        return monthOfYearPosition(yearPosition(micros, year, leap), leap);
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

        long aResidual = a - yearMicros(aYear, aLeap) - monthOfYearMicros(aMonth, aLeap);
        long bResidual = b - yearMicros(bYear, bLeap) - monthOfYearMicros(bMonth, bLeap);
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
        // The floor of the count of average years since 1970 is within a year of the calendar year. The start of
        // the estimated year may lie outside the long range, so it wraps, and the difference from it wraps back.
        int yearEstimate = 1970 + (int) Math.floorDiv(micros, AVG_YEAR_MICROS);
        final boolean leap = CommonUtils.isLeapYear(yearEstimate);
        final long diff = micros - wrappedYearStart(yearEstimate, leap);
        if (diff < 0) {
            yearEstimate--;
        } else if (diff >= (leap ? YEAR_MICROS_LEAP : YEAR_MICROS_NONLEAP)) {
            yearEstimate++;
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
        return calendarYearStart(y, leap) + monthOfYearMicros(m, leap) + (d - 1) * DAY_MICROS + h * HOUR_MICROS + mi * MINUTE_MICROS;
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
        return calendarYearStart(y, leap) + monthOfYearMicros(month, leap)
                + minDay * DAY_MICROS
                + hour * HOUR_MICROS
                + min * MINUTE_MICROS
                + sec * SECOND_MICROS
                + millis * MILLI_MICROS
                + micros;
    }

    public static long toMicros(
            int y,
            boolean leap,
            int month,
            int day
    ) {
        int maxDay = Math.min(day, CommonUtils.getDaysPerMonth(month, leap)) - 1;
        return calendarYearStart(y, leap) + monthOfYearMicros(month, leap) + maxDay * DAY_MICROS;
    }

    public static long toMicros(int y, int m, int d) {
        boolean l = CommonUtils.isLeapYear(y);
        return calendarYearStart(y, l) + monthOfYearMicros(m, l) + (d - 1) * DAY_MICROS;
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
        final long days = yearDays(year, leap);
        final long micros = days * DAY_MICROS;
        if (days < 0 & micros > 0) {
            return Long.MIN_VALUE;
        }
        return micros;
    }

    private static long getRemainderMicros(long micros, long interval) {
        final long rem = micros % interval;
        return rem < 0 ? interval + rem : rem;
    }

    private static long getTimeMicros(long micros) {
        return getRemainderMicros(micros, DAY_MICROS);
    }

    // Returns the bucket start in the given month of the year; a zero or negative monthOfYear refers to a month
    // of an earlier year. The day is clamped to the last day of a shorter month.
    private static long monthBucketStart(int year, long monthOfYear, int day, long time) {
        if (monthOfYear > 0) {
            return yearBucketStart(year, (int) monthOfYear, day, time);
        }
        final long monthIndex = 12L * year + monthOfYear - 1;
        final int bucketYear = (int) Math.floorDiv(monthIndex, 12);
        return yearBucketStart(bucketYear, (int) Math.floorMod(monthIndex, 12) + 1, day, time);
    }

    // Returns the start of the bucket in the given year, with the day clamped to the length of the month. The
    // callers' buckets start at or after the origin, so the sum is in range even when the start of MIN_YEAR,
    // which lies below the long range, wraps.
    private static long yearBucketStart(int year, int month, int day, long time) {
        final boolean isLeap = CommonUtils.isLeapYear(year);
        final long yearStart = year != MIN_YEAR ? yearMicros(year, isLeap) : MIN_YEAR_END - yearLength(isLeap);
        return yearStart + monthOfYearMicros(month, isLeap)
                + (Math.min(day, CommonUtils.getDaysPerMonth(month, isLeap)) - 1) * DAY_MICROS + time;
    }

    // Returns floorMod(micros - origin, stride nanoseconds) in nanoseconds removed from the value, rounding the
    // nanosecond result toward zero as the division of the nanosecond floor by MICRO_NANOS does.
    private static long floorNanosGrid(long micros, int stride, long origin) {
        final long nanosRemainder = Math.floorMod(CommonUtils.gridRemainder(micros, stride, origin) * MICRO_NANOS, stride);
        final long remainder = nanosRemainder / MICRO_NANOS;
        return CommonUtils.floorWithRemainder(
                micros,
                nanosRemainder % MICRO_NANOS != 0 && micros > remainder ? remainder + 1 : remainder
        );
    }

    private static int monthOfYearPosition(long position, boolean leap) {
        final int i = (int) ((position / 1000) >> 10);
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

    // Returns the start of the month, or NULL when it lies below the smallest non-NULL value.
    private static long monthStart(int year, boolean leap, int month) {
        if (year > MIN_YEAR) {
            return yearMicros(year, leap) + monthOfYearMicros(month, leap);
        }
        if (year < MIN_YEAR) {
            return Numbers.LONG_NULL;
        }
        return CommonUtils.floorWithRemainder(MIN_YEAR_END, yearLength(leap) - monthOfYearMicros(month, leap));
    }

    private static long yearLength(boolean leap) {
        return leap ? YEAR_MICROS_LEAP : YEAR_MICROS_NONLEAP;
    }

    /**
     * Returns the position of the value from the start of {@code year}, which must be its year or a neighbouring one.
     * The start of the first year of the range lies below the long range, so there the position counts back from
     * the end of the year.
     */
    public static long yearPosition(long micros, int year, boolean leap) {
        return year != MIN_YEAR ? micros - yearMicros(year, leap) : micros - MIN_YEAR_END + yearLength(leap);
    }

    private static long yearStart(int year) {
        return monthStart(year, CommonUtils.isLeapYear(year), 1);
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

    // Returns the start of the year for the toMicros() family. The start of the first year of the range lies below the
    // long range, so it wraps, and the sum with an offset that lands in the range wraps back to the exact value.
    private static long calendarYearStart(int year, boolean leap) {
        return year != MIN_YEAR ? yearMicros(year, leap) : wrappedYearStart(year, leap);
    }

    // Returns the start of the year, wrapped when it lies outside the long range.
    private static long wrappedYearStart(int year, boolean leap) {
        return yearDays(year, leap) * DAY_MICROS;
    }

    // Returns the count of days from 1970-01-01 to the start of the year.
    private static long yearDays(int year, boolean leap) {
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
}
