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

package io.questdb.std.datetime.nanotime;

import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.str.Utf16Sink;
import org.jetbrains.annotations.NotNull;

import java.time.Duration;
import java.time.temporal.ChronoUnit;

import static io.questdb.std.datetime.TimeZoneRuleFactory.RESOLUTION_NANOS;
import static io.questdb.std.datetime.microtime.Micros.*;

public final class Nanos {
    public static final long DAY_NANOS = 86_400_000_000_000L; // 24 * 60 * 60 * 1000 * 1000L
    public static final long AVG_YEAR_NANOS = (long) (365.2425 * DAY_NANOS);
    public static final long HOUR_NANOS = 3_600_000_000_000L;
    public static final long MICRO_NANOS = 1000L;
    public static final long MILLI_NANOS = 1_000_000L;
    public static final long MINUTE_NANOS = 60_000_000_000L;
    public static final long MONTH_NANOS_APPROX = 30 * DAY_NANOS;
    public static final long SECOND_NANOS = 1_000_000_000L;
    public static final long WEEK_NANOS = 7 * DAY_NANOS;
    public static final long YEAR_NANOS_NONLEAP = 365 * DAY_NANOS;
    private static final int DAYS_0000_TO_1970 = 719527;
    private static final long YEAR_NANOS_LEAP = 366 * DAY_NANOS;
    public static final int EPOCH_YEAR_0 = getYear(0);
    // the year of the smallest non-NULL value, whose start lies below the long range
    private static final int MAX_YEAR = getYear(Long.MAX_VALUE);
    private static final int MIN_YEAR = getYear(Long.MIN_VALUE + 1);
    private static final long MIN_YEAR_END = yearNanos(MIN_YEAR + 1, CommonUtils.isLeapYear(MIN_YEAR + 1));
    // the Monday before the epoch, where the week grid starts
    private static final long WEEK_ORIGIN = -3 * DAY_NANOS;

    private Nanos() {
    }

    public static long addDays(long nanos, int days) {
        return nanos + days * DAY_NANOS;
    }

    public static long addHours(long nanos, int hours) {
        return nanos + hours * HOUR_NANOS;
    }

    public static long addMicros(long nanos, int moreMicros) {
        return nanos + moreMicros * MICRO_NANOS;
    }

    public static long addMillis(long nanos, int millis) {
        return nanos + millis * MILLI_NANOS;
    }

    public static long addMinutes(long nanos, int minutes) {
        return nanos + minutes * MINUTE_NANOS;
    }

    public static long addMonths(long nanos, int months) {
        if (months == 0) {
            return nanos;
        }
        int y = Nanos.getYear(nanos);
        boolean l = Nanos.isLeapYear(y);
        int m = getMonthOfYear(nanos, y, l);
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
        int _d = getDayOfMonth(nanos, y, m, l);
        int maxDay = CommonUtils.getDaysPerMonth(_m, isLeapYear(_y));
        if (_d > maxDay) {
            _d = maxDay;
        }
        return toNanos(_y, _m, _d) + getTimeNanos(nanos);
    }

    public static long addNanos(long nanos, int moreNanos) {
        return nanos + moreNanos;
    }

    public static long addPeriod(long nanos, char type, int period) {
        return switch (type) {
            case 'u' -> Nanos.addMicros(nanos, period);
            case 'T' -> Nanos.addMillis(nanos, period);
            case 's' -> Nanos.addSeconds(nanos, period);
            case 'm' -> Nanos.addMinutes(nanos, period);
            case 'h' -> Nanos.addHours(nanos, period);
            case 'd' -> Nanos.addDays(nanos, period);
            case 'w' -> Nanos.addWeeks(nanos, period);
            case 'M' -> Nanos.addMonths(nanos, period);
            case 'y' -> Nanos.addYears(nanos, period);
            case 'n' -> Nanos.addNanos(nanos, period);
            default -> Numbers.LONG_NULL;
        };
    }

    public static long addSeconds(long nanos, int seconds) {
        return nanos + seconds * SECOND_NANOS;
    }

    public static long addWeeks(long nanos, int weeks) {
        return nanos + weeks * WEEK_NANOS;
    }

    public static long addYears(long nanos, int years) {
        if (years == 0) {
            return nanos;
        }

        int y = getYear(nanos);
        boolean leap1 = isLeapYear(y);
        boolean leap2 = isLeapYear(y + years);
        int m = getMonthOfYear(nanos, y, leap1);
        int d = getDayOfMonth(nanos, y, m, leap1);
        int maxDay = CommonUtils.getDaysPerMonth(m, leap2);
        if (d > maxDay) {
            d = maxDay;
        }
        return yearNanos(y + years, leap2)
                + monthOfYearNanos(m, leap2)
                + (d - 1) * DAY_NANOS
                + getTimeNanos(nanos);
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
        final long yearStart = yearNanos(year, leap);
        return position < 0 ? CommonUtils.floorWithRemainder(yearStart, -position) : CommonUtils.ceilWithStep(yearStart, position);
    }

    public static long ceilDD(long nanos) {
        return CommonUtils.ceilToGrid(nanos, DAY_NANOS);
    }

    public static long ceilHH(long nanos) {
        return CommonUtils.ceilToGrid(nanos, HOUR_NANOS);
    }

    public static long ceilMC(long nanos) {
        return CommonUtils.ceilToGrid(nanos, MICRO_NANOS);
    }

    public static long ceilMI(long nanos) {
        return CommonUtils.ceilToGrid(nanos, MINUTE_NANOS);
    }

    public static long ceilMM(long nanos) {
        final int y = getYear(nanos);
        final boolean l = CommonUtils.isLeapYear(y);
        final long position = yearPosition(nanos, y, l);
        final int m = monthOfYearPosition(position, l);
        return CommonUtils.ceilWithStep(nanos, (m < 12 ? monthOfYearNanos(m + 1, l) : yearLength(l)) - position);
    }

    public static long ceilMS(long nanos) {
        return CommonUtils.ceilToGrid(nanos, MILLI_NANOS);
    }

    public static long ceilNS(long nanos) {
        return nanos;
    }

    public static long ceilSS(long nanos) {
        return CommonUtils.ceilToGrid(nanos, SECOND_NANOS);
    }

    public static long ceilWW(long nanos) {
        return CommonUtils.ceilToGrid(nanos, WEEK_NANOS, WEEK_ORIGIN);
    }

    public static long ceilYYYY(long nanos) {
        final int y = getYear(nanos);
        final boolean l = CommonUtils.isLeapYear(y);
        return CommonUtils.ceilWithStep(nanos, yearLength(l) - yearPosition(nanos, y, l));
    }

    public static long endOfYear(int year) {
        return toNanos(year, 12, 31, 23, 59) + 59 * SECOND_NANOS + 999_999_999L;
    }

    /**
     * Floor timestamp to the first day of the century and set to time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-01-01T04:15:11.123Z will be floored to
     * 2001-01-01T00:00:00.000Z
     *
     * @param nanos timestamp to floor in nanos since epoch
     * @return given timestamp floored to the first day of the century with time set to 00:00:00.000
     */
    public static long floorCentury(long nanos) {
        return yearStart(Math.floorDiv(getYear(nanos) - 1, 100) * 100 + 1);
    }

    public static long floorDD(long nanos) {
        return CommonUtils.floorToGrid(nanos, DAY_NANOS);
    }

    public static long floorDD(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride * DAY_NANOS);
    }

    public static long floorDD(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorDD(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride * DAY_NANOS, offset);
    }

    /**
     * Floor timestamp to Monday of the same week and set time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-01-01T04:15:11.123Z (=Tuesday) will be floored to
     * 2007-12-31T00:00:00.000Z (=Monday of the same week)
     *
     * @param nanos timestamp to floor in nanos since epoch
     * @return given timestamp floored to Monday of the same week and time set to 00:00:00.000Z
     */
    public static long floorDOW(long nanos) {
        return floorWW(nanos);
    }

    /**
     * Floor timestamp to the first day of the decade and set to time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-01-01T04:15:11.123Z will be floored to
     * 2000-01-01T00:00:00.000Z
     *
     * @param nanos timestamp to floor in nanos since epoch
     * @return given timestamp floored to the first day of the decade with time set to 00:00:00.000
     */
    public static long floorDecade(long nanos) {
        return yearStart(Math.floorDiv(getYear(nanos), 10) * 10);
    }

    public static long floorHH(long nanos) {
        return CommonUtils.floorToGrid(nanos, HOUR_NANOS);
    }

    public static long floorHH(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride * HOUR_NANOS);
    }

    public static long floorHH(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorHH(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride * HOUR_NANOS, offset);
    }

    public static long floorMC(long nanos) {
        return CommonUtils.floorToGrid(nanos, MICRO_NANOS);
    }

    /**
     * Floors timestamp value to the nearest microsecond.
     *
     * @param nanos  the input value to floor
     * @param stride the number of nanos to floor to.
     * @return floored value.
     */
    public static long floorMC(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride * MICRO_NANOS);
    }

    public static long floorMC(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorMC(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride * MICRO_NANOS, offset);
    }

    public static long floorMI(long nanos) {
        return CommonUtils.floorToGrid(nanos, MINUTE_NANOS);
    }

    public static long floorMI(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride * MINUTE_NANOS);
    }

    public static long floorMI(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorMI(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride * MINUTE_NANOS, offset);
    }

    public static long floorMM(long nanos) {
        final int y = getYear(nanos);
        final boolean l = CommonUtils.isLeapYear(y);
        final long position = yearPosition(nanos, y, l);
        return CommonUtils.floorWithRemainder(nanos, position - monthOfYearNanos(monthOfYearPosition(position, l), l));
    }

    @SuppressWarnings("unused")
    public static long floorMM(long nanos, long offset) {
        return floorMM(nanos, 1, offset);
    }

    public static long floorMM(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorMM(nanos, stride);
        }
        if (nanos < offset) {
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
        // inlined getDayOfMonth(): the call measured slower in the TIMESTAMP_NS month floor benchmark
        final int offsetDay = (int) ((offsetPosition - monthOfYearNanos(offsetMonth, isOffsetLeap)) / DAY_NANOS) + 1;
        final long offsetTime = getTimeNanos(offset);
        final int year = getYear(nanos);
        final boolean isLeap = CommonUtils.isLeapYear(year);
        final long position = yearPosition(nanos, year, isLeap);
        final int month = monthOfYearPosition(position, isLeap);
        final long months = 12L * (year - offsetYear) + month - offsetMonth;
        final long monthsPastBucket = months % stride;
        final long monthsToAdd = months - monthsPastBucket;
        if (monthsToAdd == 0) {
            return offset;
        }
        if (monthsPastBucket == 0) {
            final long monthPosition = position - monthOfYearNanos(month, isLeap);
            final long bucketInMonth = (Math.min(offsetDay, CommonUtils.getDaysPerMonth(month, isLeap)) - 1)
                    * DAY_NANOS + offsetTime;
            if (bucketInMonth <= monthPosition) {
                return nanos - (monthPosition - bucketInMonth);
            }
        } else {
            final long bucketStart = monthBucketStart(year, month - monthsPastBucket, offsetDay, offsetTime);
            if (bucketStart <= nanos) {
                return bucketStart;
            }
        }
        if (monthsToAdd == stride) {
            return offset;
        }
        return monthBucketStart(year, month - monthsPastBucket - stride, offsetDay, offsetTime);
    }

    public static long floorMM(long nanos, int stride) {
        final int y0 = getYear(nanos);
        final boolean l0 = CommonUtils.isLeapYear(y0);
        final int m0 = monthOfYearPosition(yearPosition(nanos, y0, l0), l0);
        final long mdiff = 12L * (y0 - EPOCH_YEAR_0) + (m0 - 1);

        final long m = Math.floorDiv(mdiff, stride) * stride;
        final int y = EPOCH_YEAR_0 + (int) Math.floorDiv(m, 12);
        return monthStart(y, CommonUtils.isLeapYear(y), Math.floorMod(m, 12) + 1);
    }

    public static long floorMS(long nanos) {
        return CommonUtils.floorToGrid(nanos, MILLI_NANOS);
    }

    public static long floorMS(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride * MILLI_NANOS);
    }

    public static long floorMS(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorMS(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride * MILLI_NANOS, offset);
    }

    /**
     * Floor timestamp to the first day of the millennia and set to time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2108-01-01T04:15:11.123Z will be floored to
     * 2001-01-01T00:00:00.000Z
     *
     * @param nanos timestamp to floor in nanos since epoch
     * @return given timestamp floored to the first day of the millennia with time set to 00:00:00.000
     */
    public static long floorMillennium(long nanos) {
        return yearStart(Math.floorDiv(getYear(nanos) - 1, 1000) * 1000 + 1);
    }

    public static long floorNS(long nanos) {
        return nanos;
    }

    public static long floorNS(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride);
    }

    public static long floorNS(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorNS(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride, offset);
    }

    /**
     * Floor timestamp to the first day of the quarter and set time to 00:00:00.000Z
     * <br>
     * Example: Timestamp representing 2008-05-21T04:15:11.123Z will be floored to
     * 2008-04-01T00:00:00.000Z as that's the 1st day of the same quarter as the original date.
     *
     * @param nanos timestamp to floor in nanos since epoch
     * @return given timestamp floored to the first day of the quarter with time set to 00:00:00.000Z
     */
    public static long floorQuarter(long nanos) {
        final int y = getYear(nanos);
        final boolean l = CommonUtils.isLeapYear(y);
        final long position = yearPosition(nanos, y, l);
        final int quarterMonth = 3 * ((monthOfYearPosition(position, l) - 1) / 3) + 1;
        return CommonUtils.floorWithRemainder(nanos, position - monthOfYearNanos(quarterMonth, l));
    }

    public static long floorSS(long nanos) {
        return CommonUtils.floorToGrid(nanos, SECOND_NANOS);
    }

    public static long floorSS(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride * SECOND_NANOS);
    }

    public static long floorSS(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorSS(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride * SECOND_NANOS, offset);
    }

    public static long floorWW(long nanos) {
        return floorWW(nanos, 1);
    }

    public static long floorWW(long nanos, int stride) {
        return CommonUtils.floorToGrid(nanos, stride * WEEK_NANOS, WEEK_ORIGIN);
    }

    public static long floorWW(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorWW(nanos, stride);
        }
        if (nanos < offset) {
            return offset;
        }
        return CommonUtils.floorToGrid(nanos, stride * WEEK_NANOS, offset);
    }

    public static long floorYYYY(long nanos) {
        final int y = getYear(nanos);
        return CommonUtils.floorWithRemainder(nanos, yearPosition(nanos, y, CommonUtils.isLeapYear(y)));
    }

    public static long floorYYYY(long nanos, int stride) {
        return yearStart(EPOCH_YEAR_0 + Math.floorDiv(getYear(nanos) - EPOCH_YEAR_0, stride) * stride);
    }

    @SuppressWarnings("unused")
    public static long floorYYYY(long nanos, long offset) {
        return floorYYYY(nanos, 1, offset);
    }

    public static long floorYYYY(long nanos, int stride, long offset) {
        if (offset == 0) {
            return floorYYYY(nanos, stride);
        }
        if (nanos < offset) {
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
        // inlined getDayOfMonth(), as in floorMM(long, int, long), where the call measured slower in the
        // TIMESTAMP_NS month floor benchmark
        final int offsetDay = (int) ((offsetPosition - monthOfYearNanos(offsetMonth, isOffsetLeap)) / DAY_NANOS) + 1;
        final long offsetTime = getTimeNanos(offset);
        final int year = getYear(nanos);
        final int years = year - offsetYear;
        final int yearsPastBucket = years % stride;
        final int yearsToAdd = years - yearsPastBucket;
        if (yearsToAdd == 0) {
            return offset;
        }
        if (yearsPastBucket == 0) {
            final boolean isLeap = CommonUtils.isLeapYear(year);
            final long position = yearPosition(nanos, year, isLeap);
            final long bucketInYear = monthOfYearNanos(offsetMonth, isLeap)
                    + (Math.min(offsetDay, CommonUtils.getDaysPerMonth(offsetMonth, isLeap)) - 1) * DAY_NANOS
                    + offsetTime;
            if (bucketInYear <= position) {
                return nanos - (position - bucketInYear);
            }
        } else {
            final long bucketStart = yearBucketStart(year - yearsPastBucket, offsetMonth, offsetDay, offsetTime);
            if (bucketStart <= nanos) {
                return bucketStart;
            }
        }
        if (yearsToAdd == stride) {
            return offset;
        }
        return yearBucketStart(year - yearsPastBucket - stride, offsetMonth, offsetDay, offsetTime);
    }

    public static int getCentury(long nanos) {
        final int year = Nanos.getYear(nanos);
        int century = year / 100;
        if (year > century * 100) {
            century++;
        }
        return century;
    }

    public static int getDayOfMonth(long nanos, int year, int month, boolean leap) {
        return (int) ((yearPosition(nanos, year, leap) - monthOfYearNanos(month, leap)) / DAY_NANOS) + 1;
    }

    public static int getDayOfWeek(long nanos) {
        // 1970-01-01 is Thursday.
        return 1 + (int) Math.floorMod(Math.floorDiv(nanos, DAY_NANOS) + 3, 7);
    }

    public static int getDayOfWeekSundayFirst(long nanos) {
        // 1970-01-01 is Thursday.
        return 1 + (int) Math.floorMod(Math.floorDiv(nanos, DAY_NANOS) + 4, 7);
    }

    public static int getDayOfYear(long nanos) {
        final int year = getYear(nanos);
        return (int) (yearPosition(nanos, year, isLeapYear(year)) / DAY_NANOS) + 1;
    }

    public static long getDaysBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB) / DAY_NANOS;
    }

    public static int getDecade(long nanos) {
        return getYear(nanos) / 10;
    }

    public static int getDow(long nanos) {
        return getDayOfWeekSundayFirst(nanos) - 1;
    }

    public static int getDoy(long nanos) {
        return getDayOfYear(nanos);
    }

    public static long getHoursBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB) / HOUR_NANOS;
    }

    // Each ISO 8601 week-numbering year begins with the Monday of the week containing the 4th of January,
    // so in early January or late December the ISO year may be different from the Gregorian year.
    // See the getWeek() method for more information.
    public static int getIsoYear(long nanos) {
        int w = (10 + getDoy(nanos) - getDayOfWeek(nanos)) / 7;
        int y = getYear(nanos);
        if (w < 1) {
            return y - 1;
        }

        if (w > CommonUtils.getWeeks(y)) {
            return y + 1;
        }

        return y;
    }

    public static long getMicrosBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB) / MICRO_NANOS;
    }

    public static int getMicrosOfMilli(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos / MICRO_NANOS) % MILLI_MICROS);
        } else {
            return (int) (MILLI_MICROS - 1 + (int) (((nanos + 1) / MICRO_NANOS) % MILLI_MICROS));
        }
    }

    public static int getMicrosOfSecond(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos / MICRO_NANOS) % SECOND_MICROS);
        } else {
            return (int) (SECOND_MICROS - 1 + (int) (((nanos + 1) / MICRO_NANOS) % SECOND_MICROS));
        }
    }

    // Years in the 1900s are in the second millennium. The third millennium started January 1, 2001.
    public static int getMillennium(long nanos) {
        int year = getYear(nanos);
        int millenniumFirstYear = (((year + 999) / 1000) * 1000) - 999;
        return millenniumFirstYear / 1000 + 1;
    }

    public static long getMillisBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB) / MILLI_NANOS;
    }

    public static int getMillisOfSecond(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos / MILLI_NANOS) % SECOND_MILLIS);
        } else {
            return SECOND_MILLIS - 1 + (int) (((nanos + 1) / MILLI_NANOS) % SECOND_MILLIS);
        }
    }

    public static long getMinutesBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB) / MINUTE_NANOS;
    }

    public static int getMonthOfYear(long nanos) {
        final int y = Nanos.getYear(nanos);
        final boolean leap = Nanos.isLeapYear(y);
        return getMonthOfYear(nanos, y, leap);
    }

    /**
     * Calculates month of year from absolute nanos.
     *
     * @param nanos nanos since 1970
     * @param year  year of month
     * @param leap  true if year was leap
     * @return month of year
     */
    // TODO: reuse complex code
    public static int getMonthOfYear(long nanos, int year, boolean leap) {
        return monthOfYearPosition(yearPosition(nanos, year, leap), leap);
    }

    public static long getMonthsBetween(long nanosA, long nanosB) {
        if (nanosB < nanosA) {
            return getMonthsBetween(nanosB, nanosA);
        }

        int aYear = getYear(nanosA);
        int bYear = getYear(nanosB);
        boolean aLeap = isLeapYear(aYear);
        boolean bLeap = isLeapYear(bYear);
        int aMonth = getMonthOfYear(nanosA, aYear, aLeap);
        int bMonth = getMonthOfYear(nanosB, bYear, bLeap);

        long aResidual = nanosA - yearNanos(aYear, aLeap) - monthOfYearNanos(aMonth, aLeap);
        long bResidual = nanosB - yearNanos(bYear, bLeap) - monthOfYearNanos(bMonth, bLeap);
        long months = 12L * (bYear - aYear) + (bMonth - aMonth);

        if (aResidual > bResidual) {
            return months - 1;
        } else {
            return months;
        }
    }

    public static long getNanosBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB);
    }

    public static int getNanosOfMicros(long nanos) {
        if (nanos > -1) {
            return (int) (nanos % MICRO_NANOS);
        } else {
            return (int) (MICRO_NANOS - 1 + ((nanos + 1) % MICRO_NANOS));
        }
    }

    public static int getNanosOfSecond(long nanos) {
        if (nanos > -1) {
            return (int) (nanos % SECOND_NANOS);
        } else {
            return (int) (SECOND_NANOS - 1 + ((nanos + 1) % SECOND_NANOS));
        }
    }

    public static long getPeriodBetween(char type, long start, long end) {
        return switch (type) {
            case 'n' -> Nanos.getNanosBetween(start, end);
            case 'u' -> Nanos.getMicrosBetween(start, end);
            case 'T' -> Nanos.getMillisBetween(start, end);
            case 's' -> Nanos.getSecondsBetween(start, end);
            case 'm' -> Nanos.getMinutesBetween(start, end);
            case 'h' -> Nanos.getHoursBetween(start, end);
            case 'd' -> Nanos.getDaysBetween(start, end);
            case 'w' -> Nanos.getWeeksBetween(start, end);
            case 'M' -> Nanos.getMonthsBetween(start, end);
            case 'y' -> Nanos.getYearsBetween(start, end);
            default -> Numbers.LONG_NULL;
        };
    }

    // The quarter of the year (1–4) that the date is in
    public static int getQuarter(long nanos) {
        final int month = getMonthOfYear(nanos);
        return ((month - 1) / 3) + 1;
    }

    public static long getSecondsBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB) / SECOND_NANOS;
    }

    public static char getStrideUnit(CharSequence str) throws SqlException {
        assert !str.isEmpty();
        final char unit = str.charAt(str.length() - 1);
        return switch (unit) {
            case 'M', 'y', 'w', 'd', 'h', 'm', 's', 'T', 'U' -> unit;
            default -> throw SqlException.position(-1).put("Invalid unit: ").put(unit);
        };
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
                    RESOLUTION_NANOS
            );
        }
        return new FixedTimeZoneRule(Numbers.decodeLowInt(l) * MINUTE_NANOS);
    }

    public static int getWallHours(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos / HOUR_NANOS) % CommonUtils.DAY_HOURS);
        } else {
            return CommonUtils.DAY_HOURS - 1 + (int) (((nanos + 1) / HOUR_NANOS) % CommonUtils.DAY_HOURS);
        }
    }

    public static int getWallMicros(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos % MILLI_NANOS) / MICRO_NANOS);
        } else {
            return (int) (((((nanos % Nanos.SECOND_NANOS) + Nanos.SECOND_NANOS) % Nanos.SECOND_NANOS) / Nanos.MICRO_NANOS) % Nanos.MICRO_NANOS);
        }
    }

    public static int getWallMillis(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos / MILLI_NANOS) % SECOND_MILLIS);
        } else {
            return SECOND_MILLIS - 1 + (int) (((nanos + 1) / MILLI_NANOS) % SECOND_MILLIS);
        }
    }

    public static int getWallMinutes(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos / MINUTE_NANOS) % CommonUtils.HOUR_MINUTES);
        } else {
            return CommonUtils.HOUR_MINUTES - 1 + (int) (((nanos + 1) / MINUTE_NANOS) % CommonUtils.HOUR_MINUTES);
        }
    }

    public static int getWallNanos(long nanoe) {
        if (nanoe > -1) {
            return (int) (nanoe % MICRO_NANOS);
        } else {
            return (int) (MICRO_NANOS - 1 + ((nanoe + 1) % MICRO_NANOS));
        }
    }

    public static int getWallSeconds(long nanos) {
        if (nanos > -1) {
            return (int) ((nanos / SECOND_NANOS) % CommonUtils.MINUTE_SECONDS);
        } else {
            return (int) (CommonUtils.MINUTE_SECONDS - 1 + (int) (((nanos + 1) / SECOND_NANOS) % CommonUtils.MINUTE_SECONDS));
        }
    }

    // https://en.wikipedia.org/wiki/ISO_week_date
    public static int getWeek(long nanos) {
        int w = (10 + getDoy(nanos) - getDayOfWeek(nanos)) / 7;
        int y = getYear(nanos);
        if (w < 1) {
            return CommonUtils.getWeeks(y - 1);
        }

        if (w > CommonUtils.getWeeks(y)) {
            return 1;
        }

        return w;
    }

    public static int getWeekOfMonth(long nanos) {
        int year = getYear(nanos);
        boolean leap = isLeapYear(year);
        return getDayOfMonth(nanos, year, getMonthOfYear(nanos, year, leap), leap) / 7 + 1;
    }

    public static int getWeekOfYear(long nanos) {
        return getDayOfYear(nanos) / 7 + 1;
    }

    public static long getWeeksBetween(long nanosA, long nanosB) {
        return Math.abs(nanosA - nanosB) / WEEK_NANOS;
    }

    /**
     * Calculates year number from nanos.
     *
     * @param nanos time nanos.
     * @return year
     */
    public static int getYear(long nanos) {
        // The floor of the count of average years since 1970 is within a year of the calendar year. The start of
        // the estimated year may lie outside the long range, so it wraps, and the difference from it wraps back.
        int yearEstimate = 1970 + (int) Math.floorDiv(nanos, AVG_YEAR_NANOS);
        final boolean leap = isLeapYear(yearEstimate);
        final long diff = nanos - wrappedYearStart(yearEstimate, leap);
        if (diff < 0) {
            yearEstimate--;
        } else if (diff >= (leap ? YEAR_NANOS_LEAP : YEAR_NANOS_NONLEAP)) {
            yearEstimate++;
        }
        return yearEstimate;
    }

    public static long getYearsBetween(long nanosA, long nanosB) {
        return getMonthsBetween(nanosA, nanosB) / 12;
    }

    /**
     * Calculates if year is leap year using following algorithm:
     * <p>
     * <a href="http://en.wikipedia.org/wiki/Leap_year">...</a>
     *
     * @param year the year
     * @return true if year is leap
     */
    public static boolean isLeapYear(int year) {
        return ((year & 3) == 0) && ((year % 100) != 0 || (year % 400) == 0);
    }

    public static long monthOfYearNanos(int month, boolean leap) {
        return monthOfYearMicros(month, leap) * MICRO_NANOS;
    }

    public static long nextOrSameDayOfWeek(long nanos, int dow) {
        int thisDow = getDayOfWeek(nanos);
        if (thisDow == dow) {
            return nanos;
        }

        if (thisDow < dow) {
            return nanos + (dow - thisDow) * DAY_NANOS;
        } else {
            return nanos + (7 - (thisDow - dow)) * DAY_NANOS;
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

        return Numbers.encodeLowHighInts(negative ? val : -val, len);
    }

    public static long previousOrSameDayOfWeek(long nanos, int dow) {
        int thisDow = getDayOfWeek(nanos);
        if (thisDow == dow) {
            return nanos;
        }

        if (thisDow < dow) {
            return nanos - (7 + (thisDow - dow)) * DAY_NANOS;
        } else {
            return nanos - (thisDow - dow) * DAY_NANOS;
        }
    }

    /**
     * Convert a timestamp in arbitrary units to nanoseconds.
     *
     * @param value timestamp value
     * @param unit  timestamp unit
     * @return timestamp in nanos
     */
    public static long toNanos(long value, ChronoUnit unit) {
        switch (unit) {
            case NANOS:
                return value;
            case MICROS:
                return value * MICRO_NANOS;
            case MILLIS:
                return value * MILLI_NANOS;
            case SECONDS:
                return value * SECOND_NANOS;
            default:
                Duration duration = unit.getDuration();
                long nanos = duration.getSeconds() * SECOND_NANOS;
                nanos += duration.getNano();
                return nanos * value;
        }
    }

    public static long toNanos(int y, int m, int d, int h, int mi) {
        return toNanos(y, isLeapYear(y), m, d, h, mi);
    }

    public static long toNanos(int y, boolean leap, int m, int d, int h, int mi) {
        return calendarYearStart(y, leap) + monthOfYearNanos(m, leap) + (d - 1) * DAY_NANOS + h * HOUR_NANOS + mi * MINUTE_NANOS;
    }

    public static long toNanos(
            int y,
            boolean leap,
            int month,
            int day
    ) {
        int maxDay = Math.min(day, CommonUtils.getDaysPerMonth(month, leap)) - 1;
        return calendarYearStart(y, leap) + monthOfYearNanos(month, leap) + maxDay * DAY_NANOS;
    }

    public static long toNanos(
            int y,
            boolean leap,
            int day,
            int month,
            int hour,
            int min,
            int sec,
            int millis,
            int micros,
            int nanos
    ) {
        int maxDay = Math.min(day, CommonUtils.getDaysPerMonth(month, leap)) - 1;
        return calendarYearStart(y, leap) + monthOfYearNanos(month, leap)
                + (long) maxDay * DAY_NANOS
                + (long) hour * HOUR_NANOS
                + (long) min * MINUTE_NANOS
                + (long) sec * SECOND_NANOS
                + (long) millis * MILLI_NANOS
                + (long) micros * MICRO_NANOS
                + nanos;
    }

    public static long toNanos(int y, int m, int d) {
        boolean l = isLeapYear(y);
        return calendarYearStart(y, l) + monthOfYearNanos(m, l) + (d - 1) * DAY_NANOS;
    }

    public static String toString(long nanos) {
        Utf16Sink sink = Misc.getThreadLocalSink();
        NanosFormatUtils.appendDateTime(sink, nanos);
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
                    RESOLUTION_NANOS
            ).getOffset(utc);
        }
        offset = Numbers.decodeLowInt(l) * MINUTE_NANOS;
        return utc + offset;
    }

    public static String toUSecString(long micros) {
        Utf16Sink sink = Misc.getThreadLocalSink();
        NanosFormatUtils.appendDateTimeUSec(sink, micros);
        return sink.toString();
    }

    public static long toUTC(long localTimestamp, TimeZoneRules zoneRules) {
        return localTimestamp - zoneRules.getLocalOffset(localTimestamp);
    }

    public static long toUTC(long localTimestamp, DateLocale locale, CharSequence timezone) throws NumericException {
        return toUTC(localTimestamp, locale, timezone, 0, timezone.length());
    }

    public static long toUTC(
            long tzNanos,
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
                    RESOLUTION_NANOS
            );
            offset = zoneRules.getLocalOffset(tzNanos);
            return tzNanos - offset;
        }
        offset = Numbers.decodeLowInt(l) * MINUTE_NANOS;
        return tzNanos - offset;
    }

    public static long yearNanos(int year, boolean leap) {
        final long days = yearDays(year, leap);
        final long nanos = days * DAY_NANOS;
        if (days < 0 & nanos > 0) {
            return Long.MIN_VALUE;
        }
        return nanos;
    }

    private static long getRemainderNanos(long nanos, long interval) {
        final long rem = nanos % interval;
        return rem < 0 ? interval + rem : rem;
    }

    private static long getTimeNanos(long nanos) {
        return getRemainderNanos(nanos, DAY_NANOS);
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

    private static int monthOfYearPosition(long position, boolean leap) {
        final int i = (int) ((position / MILLI_NANOS) >> 10);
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
            return yearNanos(year, leap) + monthOfYearNanos(month, leap);
        }
        if (year < MIN_YEAR) {
            return Numbers.LONG_NULL;
        }
        return CommonUtils.floorWithRemainder(MIN_YEAR_END, yearLength(leap) - monthOfYearNanos(month, leap));
    }

    // Returns the start of the bucket in the given year, with the day clamped to the length of the month. The
    // callers' buckets start at or after the origin, so the sum is in range even when the start of MIN_YEAR,
    // which lies below the long range, wraps.
    private static long yearBucketStart(int year, int month, int day, long time) {
        final boolean isLeap = CommonUtils.isLeapYear(year);
        final long yearStart = year != MIN_YEAR ? yearNanos(year, isLeap) : MIN_YEAR_END - yearLength(isLeap);
        return yearStart + monthOfYearNanos(month, isLeap)
                + (Math.min(day, CommonUtils.getDaysPerMonth(month, isLeap)) - 1) * DAY_NANOS + time;
    }

    private static long yearLength(boolean leap) {
        return leap ? YEAR_NANOS_LEAP : YEAR_NANOS_NONLEAP;
    }

    /**
     * Returns the position of the value from the start of {@code year}, which must be its year or a neighbouring one.
     * The start of the first year of the range lies below the long range, so there the position counts back from
     * the end of the year.
     */
    public static long yearPosition(long nanos, int year, boolean leap) {
        return year != MIN_YEAR ? nanos - yearNanos(year, leap) : nanos - MIN_YEAR_END + yearLength(leap);
    }

    private static long yearStart(int year) {
        return monthStart(year, CommonUtils.isLeapYear(year), 1);
    }

    // Returns the start of the year for the toNanos() family. The start of the first year of the range lies below the
    // long range, so it wraps, and the sum with an offset that lands in the range wraps back to the exact value.
    private static long calendarYearStart(int year, boolean leap) {
        return year != MIN_YEAR ? yearNanos(year, leap) : wrappedYearStart(year, leap);
    }

    // Returns the start of the year, wrapped when it lies outside the long range.
    private static long wrappedYearStart(int year, boolean leap) {
        return yearDays(year, leap) * DAY_NANOS;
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
