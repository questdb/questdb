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

package io.questdb.std.datetime;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.PartitionBy;
import io.questdb.griffin.SqlException;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Utf8Sequence;

public class CommonUtils {
    public static final int[] DAYS_PER_MONTH = {
            31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31
    };
    public static final int DAY_HOURS = 24;
    public static final String DAY_PATTERN = "yyyy-MM-dd";
    public static final String GREEDY_MILLIS1_UTC_PATTERN = "yyyy-MM-ddTHH:mm:ss.Sz";
    public static final String GREEDY_MILLIS2_UTC_PATTERN = "yyyy-MM-ddTHH:mm:ss.SSz";
    public static final int HOUR_24 = 2;
    public static final int HOUR_AM = 0;
    public static final int HOUR_MINUTES = 60;
    public static final String HOUR_PATTERN = "yyyy-MM-ddTHH";
    public static final int HOUR_PM = 1;
    // "2261-12-31 23:59:59.999999999" for nano timestamp
    public static final long MAX_TIMESTAMP = 9214646399999999999L;
    public static final String MINUTE_PATTERN = "yyyy-MM-ddTHHmm";
    public static final long MINUTE_SECONDS = 60;
    public static final String MONTH_PATTERN = "yyyy-MM";
    public static final String NSEC_UTC_PATTERN = "yyyy-MM-ddTHH:mm:ss.SSSUUUNNNz";
    public static final String PG_TIMESTAMP_MILLI_TIME_Z_PATTERN = "y-MM-dd HH:mm:ss.SSSz";
    public static final String SEC_UTC_PATTERN = "yyyy-MM-ddTHH:mm:ssz";
    public static final byte TIMESTAMP_UNIT_NANOS = 1;
    public static final byte TIMESTAMP_UNIT_MICROS = TIMESTAMP_UNIT_NANOS + 1;
    public static final byte TIMESTAMP_UNIT_MILLIS = TIMESTAMP_UNIT_MICROS + 1;
    public static final byte TIMESTAMP_UNIT_SECONDS = TIMESTAMP_UNIT_MILLIS + 1;
    public static final byte TIMESTAMP_UNIT_MINUTES = TIMESTAMP_UNIT_SECONDS + 1;
    public static final byte TIMESTAMP_UNIT_HOURS = TIMESTAMP_UNIT_MINUTES + 1;
    public static final byte TIMESTAMP_UNIT_UNSET = 0;
    public static final String USEC_UTC_PATTERN = "yyyy-MM-ddTHH:mm:ss.SSSUUUz";
    public static final String UTC_PATTERN = "yyyy-MM-ddTHH:mm:ss.SSSz";
    public static final String WEEK_PATTERN = "YYYY-Www";
    public static final int YEAR_MONTHS = 12;
    public static final String YEAR_PATTERN = "yyyy";
    private static final int DAYS_0000_TO_1970 = 719527;

    public static void assembleCheckTail(
            int assertNoTailIndex,
            BytecodeAssembler asm,
            int localPos,
            int pHi,
            int pLocale,
            int localEra,
            int localYear,
            int localMonth,
            int localDay,
            int localHour,
            int localMinute,
            int localSecond,
            int localMillis,
            int localTimezone
    ) {
        asm.iload(localPos);
        asm.iload(pHi);
        asm.invokeStatic(assertNoTailIndex);
        asm.aload(pLocale);
        asm.iload(localEra);
        asm.iload(localYear);
        asm.iload(localMonth);
        asm.iload(localDay);
        asm.iload(localHour);
        asm.iload(localMinute);
        asm.iload(localSecond);
        asm.iload(localMillis);
        asm.iload(localTimezone);
    }

    public static void assembleDefault(
            int assertStringIndex,
            int assertCharIndex,
            IntList delimIndices,
            int op,
            ObjList<String> delimiters, BytecodeAssembler asm,
            int pInputStr,
            int localPos,
            int pHi
    ) {
        String delimiter = delimiters.getQuick(-op - 1);
        int len = delimiter.length();
        if (len == 1) {
            asm.iconst(delimiter.charAt(0));
            asm.aload(pInputStr);
            asm.iload(localPos);
            asm.iinc(localPos, 1);
            asm.iload(pHi);
            asm.invokeStatic(assertCharIndex);
        } else {
            asm.ldc(delimIndices.getQuick(-op - 1));
            asm.iconst(len);
            asm.aload(pInputStr);
            asm.iload(localPos);
            asm.iload(pHi);
            asm.invokeStatic(assertStringIndex);
            asm.istore(localPos);
        }
    }

    public static void assembleTimeZone(ObjList<String> delimiters, int sinkPutStrIndex, int sinkPutChrIndex, int op, BytecodeAssembler asm, int faLocalSink, IntList delimiterIndexes) {
        if (op < 0) {
            String delimiter = delimiters.getQuick(-op - 1);
            if (delimiter.length() > 1) {
                asm.aload(faLocalSink);
                asm.ldc(delimiterIndexes.getQuick(-op - 1));
                asm.invokeInterface(sinkPutStrIndex, 1);
            } else {
                asm.aload(faLocalSink);
                asm.iconst(delimiter.charAt(0));
                asm.invokeInterface(sinkPutChrIndex, 1);
            }
            asm.pop();
        }
    }

    public static int assembleYear(
            int assertRemainingIndex,
            int parseIntIndex,
            int charAtIndex,
            int stackState,
            BytecodeAssembler asm,
            int localPos,
            int pHi,
            int pInputStr,
            int localYear,
            LongList frameOffsets
    ) {
        asm.iload(localPos);
        asm.iload(pHi);
        int b1 = asm.if_icmpge();
        asm.aload(pInputStr);
        asm.iload(localPos);
        asm.invokeInterface(charAtIndex, 1); //charAt
        asm.iconst('-');
        int b2 = asm.if_icmpne();
        asm.iload(localPos);
        asm.iconst(4);
        asm.iadd();
        asm.iload(pHi);
        asm.invokeStatic(assertRemainingIndex);
        asm.aload(pInputStr);
        asm.iload(localPos);
        asm.iconst(1);
        asm.iadd();
        asm.iinc(localPos, 5);
        asm.iload(localPos);
        asm.invokeStatic(parseIntIndex);
        asm.ineg();
        asm.istore(localYear);
        int b3 = asm.goto_();

        int p = asm.position();
        frameOffsets.add(Numbers.encodeLowHighInts(stackState, p));
        asm.setJmp(b1, p);
        asm.setJmp(b2, p);

        asm.iload(localPos);
        asm.iconst(3);
        asm.iadd();
        asm.iload(pHi);
        asm.invokeStatic(assertRemainingIndex);

        asm.aload(pInputStr);
        asm.iload(localPos);
        asm.iinc(localPos, 4);
        asm.iload(localPos);
        asm.invokeStatic(parseIntIndex);
        asm.istore(localYear);

        stackState &= ~(1 << localYear);

        p = asm.position();
        frameOffsets.add(Numbers.encodeLowHighInts(stackState, p));
        asm.setJmp(b3, p);
        return stackState;
    }

    public static void checkChar(CharSequence s, int p, int lim, char c) throws NumericException {
        if (p >= lim || s.charAt(p) != c) {
            throw NumericException.instance();
        }
    }

    public static void checkChar(Utf8Sequence s, int p, int lim, char c) throws NumericException {
        if (p >= lim || s.byteAt(p) != c) {
            throw NumericException.instance();
        }
    }

    public static boolean checkLen2(int p, int lim) throws NumericException {
        if (lim - p >= 2) {
            return true;
        }
        if (lim <= p) {
            return false;
        }

        throw NumericException.instance();
    }

    public static boolean checkLen3(int p, int lim) throws NumericException {
        if (lim - p > 2) {
            return true;
        }
        if (lim <= p) {
            return false;
        }

        throw NumericException.instance();
    }

    public static boolean checkLenStrict(int p, int lim) throws NumericException {
        if (lim - p == 2) {
            return true;
        }
        if (lim <= p) {
            return false;
        }

        throw NumericException.instance();
    }

    public static void checkRange(int x, int min, int max) throws NumericException {
        if (x < min || x > max) {
            throw NumericException.instance();
        }
    }

    public static void checkSpecialChar(CharSequence s, int p, int lim) throws NumericException {
        if (p >= lim || (s.charAt(p) != 'T' && s.charAt(p) != ' ')) {
            throw NumericException.instance();
        }
    }

    public static void checkSpecialChar(Utf8Sequence s, int p, int lim) throws NumericException {
        if (p >= lim || (s.byteAt(p) != 'T' && s.byteAt(p) != ' ')) {
            throw NumericException.instance();
        }
    }

    /**
     * Returns the first point of the grid {@code k * width} after {@code value}, or {@link Long#MAX_VALUE} when
     * that point lies beyond it. The value must not be NULL.
     */
    public static long ceilToGrid(long value, long width) {
        return ceilWithStep(value, width - Math.floorMod(value, width));
    }

    /**
     * Returns the first point of the grid {@code origin + k * width} after {@code value}, or
     * {@link Long#MAX_VALUE} when that point lies beyond it, so the result never wraps and never falls
     * below the value. The value must not be NULL.
     */
    public static long ceilToGrid(long value, long width, long origin) {
        return ceilWithStep(value, width - gridRemainder(value, width, origin));
    }

    /**
     * Returns {@code value + step} for a positive {@code step}, or {@link Long#MAX_VALUE} when the sum
     * lies beyond it.
     */
    public static long ceilWithStep(long value, long step) {
        return Numbers.saturatedAddNonNegative(step, value);
    }

    /**
     * Returns the latest point at or before {@code value} of the grid {@code origin + k * width}, or of the grid
     * {@code gridOrigin + k * width} for a NULL origin. A value below the origin floors to the origin. NULL when
     * that point lies below the smallest non-NULL value.
     */
    public static long floorFromOrigin(long value, long width, long gridOrigin, long origin) {
        if (origin == Numbers.LONG_NULL) {
            return floorToGrid(value, width, gridOrigin);
        }
        return value < origin ? origin : floorToGrid(value, width, origin);
    }

    /**
     * Returns the UTC start of the bucket at a local grid line of a {@code timestamp_floor_utc} grid. A sub-day
     * stride converts with the zone's standard offset. A longer stride starts its bucket at the first instant at
     * which the local wall clock reads the line or later: the line itself on a normal day, the transition when
     * the line falls in a spring-forward gap, and its first occurrence when a fall-back repeats it.
     */
    public static long floorLocalToUtc(TimeZoneRules tzRules, long localGridLine, char unit) {
        if (localGridLine == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (isSubDayUnit(unit)) {
            return shiftWithinRange(localGridLine, -tzRules.getStandardOffset());
        }
        return tzRules.getFirstInstantAtOrAfter(localGridLine);
    }

    /**
     * Returns the latest point of the grid {@code k * width} at or before {@code value}, or NULL when that
     * point lies below the smallest non-NULL value, so the result never wraps.
     */
    public static long floorToGrid(long value, long width) {
        return floorWithRemainder(value, Math.floorMod(value, width));
    }

    /**
     * Returns the latest point of the grid {@code origin + k * width} at or before {@code value}, or NULL when
     * that point lies below the smallest non-NULL value. Neither the shift by the origin nor the subtraction
     * overflows.
     */
    public static long floorToGrid(long value, long width, long origin) {
        return floorWithRemainder(value, gridRemainder(value, width, origin));
    }

    /**
     * Returns {@code value - remainder} for a non-negative {@code remainder}, or NULL when the difference lies
     * below the smallest non-NULL value.
     */
    public static long floorWithRemainder(long value, long remainder) {
        return value < Long.MIN_VALUE + 1 + remainder ? Numbers.LONG_NULL : value - remainder;
    }

    /**
     * Returns the local time a {@code timestamp_floor_utc} grid floors for a UTC timestamp, so that the timestamp
     * belongs to the latest bucket start, see {@link #floorLocalToUtc}, at or before it. A sub-day stride reads
     * the zone's standard time. A longer stride reads the latest wall-clock time the zone has shown up to the
     * timestamp: the interval a fall-back repeats keeps the reading from just before the transition.
     */
    public static long floorUtcToLocal(TimeZoneRules tzRules, long utcTimestamp, char unit) {
        if (isSubDayUnit(unit)) {
            return shiftWithinRange(utcTimestamp, tzRules.getStandardOffset());
        }
        return tzRules.getWallClockHighWater(utcTimestamp);
    }

    /**
     * Find the end of the interval token in the input string. The interval token is expected to be an optional sign,
     * followed by a number, followed by a single letter qualifier. Supports negative and zero values.
     *
     * @param cs       input string
     * @param position position in SQL text to report error against
     * @return index of the first character after the numeric part (the unit qualifier position)
     * @throws SqlException when input string is not a valid interval token
     */
    public static int findIntervalEndIndex(CharSequence cs, int position) throws SqlException {
        if (cs == null) {
            throw SqlException.$(position, "missing interval");
        }

        final int len = cs.length();
        if (len == 0) {
            throw SqlException.$(position, "expected interval qualifier");
        }

        // Handle optional leading sign
        int start = 0;
        if (cs.charAt(0) == '-' || cs.charAt(0) == '+') {
            start = 1;
            if (len == 1) {
                throw SqlException.$(position, "expected interval qualifier");
            }
        }

        final int k = digitRunEnd(cs, start, '9');
        if (k == start) {
            throw SqlException.$(position, "expected numeric value");
        }

        if (k == len) {
            // Allow unitless zero ("0", "+0", "-0") as a special case.
            // Return -1 as a sentinel value; the caller must handle this.
            if (len - start == 1 && cs.charAt(start) == '0') {
                return -1;
            }
            throw SqlException.$(position + len, "expected interval qualifier");
        }

        // expect 1 letter qualifier
        if (k + 1 < len) {
            throw SqlException.$(position + k, "expected single letter qualifier");
        }

        return k;
    }

    /**
     * Find the end of the interval token in the input string. The interval token is expected to be a number followed by
     * a single letter qualifier. The number may separate its digits with underscores, which
     * {@link #parsePositiveInterval} validates as {@link Numbers#parseInt} does.
     *
     * @param cs       input string
     * @param position position in SQL text to report error against
     * @param kind     kind of an interval we are parsing, used for error reporting
     * @return index of the first character after the interval token
     * @throws SqlException when input string is not a valid interval token
     */
    public static int findPositiveIntervalEndIndex(CharSequence cs, int position, CharSequence kind) throws SqlException {
        if (cs == null) {
            throw SqlException.$(position, "missing interval");
        }

        final int len = cs.length();
        if (len == 0) {
            throw SqlException.$(position, "expected interval qualifier");
        }

        final int k = digitRunEnd(cs, 0, '9');
        if (k == 0 && cs.charAt(0) == '-') {
            throw SqlException.$(position, "negative interval is not allowed");
        }

        if (k > 0 && digitRunEnd(cs, 0, '0') == k) {
            throw SqlException.$(position, "zero is not a valid ").put(kind).put(" value");
        }

        if (k == len) {
            throw SqlException.$(position + len, "expected interval qualifier");
        }

        // expect 1 letter qualifier
        if (k + 1 < len) {
            throw SqlException.$(position + k, "expected single letter qualifier");
        }

        return k;
    }

    /**
     * Days in a given month. This method expects you to know if month is in leap year.
     *
     * @param m    month from 1 to 12
     * @param leap true if this is for leap year
     * @return number of days in month.
     */
    public static int getDaysPerMonth(int m, boolean leap) {
        return leap & m == 2 ? 29 : DAYS_PER_MONTH[m - 1];
    }

    /**
     * Since ISO weeks don't always start on the first day of the year, there is an offset of days from the 1st day of the year.
     *
     * @param year of timestamp
     * @return difference in the days from the start of the year (January 1st) and the first ISO week
     */
    public static int getIsoYearDayOffset(int year) {
        int dayOfTheWeekOfEndOfPreviousYear = Micros.getDayOfTheWeekOfEndOfYear(year - 1);
        return ((dayOfTheWeekOfEndOfPreviousYear <= 3) ? 0 : 7) - dayOfTheWeekOfEndOfPreviousYear;
    }

    public static int getStrideMultiple(CharSequence str, int position) throws SqlException {
        if (str != null) {
            if (Chars.equals(str, '-')) {
                throw SqlException.position(position).put("positive number expected: ").put(str);
            }
            if (str.length() > 1) {
                try {
                    final int multiple = Numbers.parseInt(str, 0, str.length() - 1);
                    if (multiple <= 0) {
                        throw SqlException.position(position).put("positive number expected: ").put(str);
                    }
                    return multiple;
                } catch (NumericException e) {
                    // the unit is a single trailing letter, so anything before it must be a number;
                    // without this check '1min' would pass as a 1-nanosecond stride
                    throw SqlException.position(position).put("Invalid unit: ").put(str);
                }
            }
        }
        return 1;
    }

    public static char getStrideUnit(CharSequence str, int position) throws SqlException {
        if (str == null || str.isEmpty()) {
            throw SqlException.position(position).put("invalid unit '").put(str == null ? "null" : "").put('\'');
        }
        final char unit = str.charAt(str.length() - 1);
        return switch (unit) {
            case 'M', 'y', 'w', 'd', 'h', 'm', 's', 'T', 'U', 'n' -> unit;
            default -> throw SqlException.position(position).put("Invalid unit: ").put(str);
        };
    }

    public static int getWeeks(int y) {
        if (Micros.getDayOfTheWeekOfEndOfYear(y) == 4 || Micros.getDayOfTheWeekOfEndOfYear(y - 1) == 3) {
            return 53;
        }
        return 52;
    }

    /**
     * Returns {@code floorMod(value - origin, width)} without overflowing when the value and the origin lie
     * further apart than the long range.
     */
    public static long gridRemainder(long value, long width, long origin) {
        final long shifted = value - origin;
        if (((value ^ origin) & (value ^ shifted)) < 0) {
            return Math.floorMod(Math.floorMod(value, width) - Math.floorMod(origin, width), width);
        }
        return Math.floorMod(shifted, width);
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

    // Fixed-size, epoch-aligned units: their bucket boundaries fall at integer multiples of the
    // bucket size from the epoch, which the arithmetic floor/ceil inverses rely on.
    public static boolean isFixedAlignedUnit(char unit) {
        return switch (unit) {
            case 's', 'm', 'h', 'd', 'T', 'U', 'n' -> true;
            default -> false;
        };
    }

    // Fixed-length-duration units, as dateadd treats them: a week adds a constant 7 days, so it is
    // a fixed duration here, unlike isFixedAlignedUnit where week buckets are not epoch-aligned.
    public static boolean isFixedDurationUnit(char unit) {
        return unit == 'w' || isFixedAlignedUnit(unit);
    }

    public static boolean isSubDayUnit(char unit) {
        return switch (unit) {
            case 'h', 'm', 's', 'T', 'U', 'n' -> true;
            default -> false;
        };
    }

    public static long microsToNanos(long micros) {
        try {
            return micros == Numbers.LONG_NULL ? Numbers.LONG_NULL : Math.multiplyExact(micros, Micros.MICRO_NANOS);
        } catch (ArithmeticException e) {
            throw ImplicitCastException.inconvertibleValue(micros, ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO);
        }
    }

    /**
     * Returns the month of the year, from 1 to 12, at {@code millis} milliseconds from the start of the year.
     */
    public static int monthOfYearPosition(long millis, boolean leap) {
        final int i = (int) (millis >> 10);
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

    public static long nanosToMicros(long nanos) {
        return nanos == Numbers.LONG_NULL ? Numbers.LONG_NULL : nanos / 1000L;
    }

    /**
     * Returns the origin of the floor grid that an offset from the epoch anchors: the offset itself, or
     * {@link Numbers#LONG_NULL}, the calendar grid, for a zero offset.
     */
    public static long originFromOffset(long offset) {
        return offset != 0 ? offset : Numbers.LONG_NULL;
    }

    public static void parseDigits(int assertRemainingIndex, int parseIntIndex, int digitCount, BytecodeAssembler asm, int localPos, int pHi, int pInputStr) {
        asm.iload(localPos);
        if (digitCount > 1) {
            asm.iconst(digitCount - 1);
            asm.iadd();
        }
        asm.iload(pHi);
        asm.invokeStatic(assertRemainingIndex);

        asm.aload(pInputStr);
        asm.iload(localPos);
        asm.iinc(localPos, digitCount);
        asm.iload(localPos);
        asm.invokeStatic(parseIntIndex);
    }

    /**
     * Parse interval value from string. Expected to be called after {@link #findIntervalEndIndex(CharSequence, int)}
     * has been called and returned a valid index. Supports negative and zero values.
     *
     * @param cs          token to parse interval from
     * @param intervalEnd end of interval token, exclusive
     * @param position    position in SQL text to report error against
     * @return parsed interval value
     * @throws SqlException when input string is invalid
     */
    public static long parseInterval(CharSequence cs, int intervalEnd, int position) throws SqlException {
        try {
            // Skip leading '+' sign as Numbers.parseLong doesn't support it
            int start = 0;
            if (intervalEnd > 0 && cs.charAt(0) == '+') {
                start = 1;
            }
            return Numbers.parseLong(cs, start, intervalEnd);
        } catch (NumericException e) {
            throw SqlException.$(position, "invalid interval value [value=").put(cs).put(']');
        }
    }

    /**
     * Parse positive interval value from string. Expected to be called after {@link #findPositiveIntervalEndIndex(CharSequence, int, CharSequence)}
     * has been called and returned a valid index. Behavior is undefined if called with invalid index.
     *
     * @param cs          token to parse interval from
     * @param intervalEnd end of interval token, exclusive
     * @param position    position in SQL text to report error against
     * @param kind        kind of an interval we are parsing, used for error reporting
     * @param maxValue    maximum value for the interval, used for error reporting
     * @param unit        unit qualifier, used for error reporting
     * @return parsed interval value
     * @throws SqlException when input string is invalid
     */
    public static long parsePositiveInterval(CharSequence cs, int intervalEnd, int position, String kind, int maxValue, char unit) throws SqlException {
        if (intervalEnd == 0) {
            // 'SAMPLE BY m' is the same as 'SAMPLE BY 1m' etc.
            return 1;
        }
        try {
            int n = Numbers.parseInt(cs, 0, intervalEnd);
            if (n == 0) {
                throw SqlException.$(position, "zero is not a valid ").put(kind).put(" value");
            }
            if (maxValue != Numbers.INT_NULL && n > maxValue) {
                throw SqlException.$(position, kind).put(" value too high for given units [value=").put(cs).put(", maximum=").put(maxValue).put(unit).put(']');
            }
            return n;
        } catch (NumericException e) {
            SqlException ex = SqlException.$(position, "invalid ").put(kind).put(" value [value=").put(cs);
            if (maxValue != Numbers.INT_NULL) {
                ex.put(", maximum=").put(maxValue).put(unit);
            }
            ex.put(']');
            throw ex;
        }
    }

    public static int parseSign(char c) throws NumericException {
        return switch (c) {
            case '+' -> -1;
            case '-' -> 1;
            default -> throw NumericException.instance();
        };
    }

    /**
     * Returns {@code value + shift}: NULL for a NULL value and where the sum lies below the smallest non-NULL value,
     * and {@link Long#MAX_VALUE} where it lies beyond it, so the shift never wraps.
     */
    public static long shiftWithinRange(long value, long shift) {
        if (value == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        final long sum = value + shift;
        if (((value ^ sum) & (shift ^ sum)) < 0) {
            return shift < 0 ? Numbers.LONG_NULL : Long.MAX_VALUE;
        }
        return sum;
    }

    public static int tenPow(int i) throws NumericException {
        return switch (i) {
            case 0 -> 1;
            case 1 -> 10;
            case 2 -> 100;
            case 3 -> 1000;
            case 4 -> 10000;
            case 5 -> 100000;
            case 6 -> 1000000;
            case 7 -> 10000000;
            case 8 -> 100000000;
            default -> throw NumericException.instance();
        };
    }

    /**
     * Returns a duration value in TTL format: if positive, it's in hours; if negative, it's in months (and
     * the actual value is positive)
     *
     * @param value           the number of units, must be a non-negative number
     * @param partitionByUnit the time unit, one of `PartitionBy` constants
     * @param tokenPos        the position of the number token in the SQL string
     * @return the TTL value as described
     * @throws SqlException if the passed value is out of range
     */
    public static int toHoursOrMonths(int value, int partitionByUnit, int tokenPos) throws SqlException {
        if (value < 0) {
            throw new AssertionError("The value must be non-negative");
        }
        if (value == 0) {
            return 0;
        }
        switch (partitionByUnit) {
            case PartitionBy.HOUR:
                return value;
            case PartitionBy.DAY:
                int maxDays = Integer.MAX_VALUE / DAY_HOURS;
                if (value > maxDays) {
                    throw SqlException.$(tokenPos, "value out of range: ")
                            .put(value).put(" days. Max value: ").put(maxDays).put(" days");
                }
                return DAY_HOURS * value;
            case PartitionBy.WEEK:
                int maxWeeks = Integer.MAX_VALUE / Micros.WEEK_DAYS / DAY_HOURS;
                if (value > maxWeeks) {
                    throw SqlException.$(tokenPos, "value out of range: ")
                            .put(value).put(" weeks. Max value: ").put(maxWeeks).put(" weeks");
                }
                return Micros.WEEK_DAYS * DAY_HOURS * value;
            case PartitionBy.MONTH:
                return -value;
            case PartitionBy.YEAR:
                int maxYears = Integer.MAX_VALUE / YEAR_MONTHS;
                if (value > maxYears) {
                    throw SqlException.$(tokenPos, "value out of range: ")
                            .put(value).put(" years. Max value: ").put(maxYears).put(" years");
                }
                return -(YEAR_MONTHS * value);
            default:
                throw new AssertionError("invalid value for partitionByUnit: " + partitionByUnit);
        }
    }

    public static boolean isOptionalFractionStart(CharSequence sequence, int p, int lim) {
        if (p + 1 >= lim || sequence.charAt(p) != '.') {
            return false;
        }
        final char next = sequence.charAt(p + 1);
        return next >= '0' && next <= '9';
    }

    /**
     * Returns the count of days from 1970-01-01 to the start of the year.
     */
    public static long yearDays(int year, boolean leap) {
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

    /**
     * The end, exclusive, of the run of digits from '0' to {@code maxDigit} that starts at {@code lo}, where an
     * underscore after a digit of the run continues it; {@code lo} when no such digit is at {@code lo}.
     */
    private static int digitRunEnd(CharSequence cs, int lo, char maxDigit) {
        final int len = cs.length();
        for (int i = lo; i < len; i++) {
            final char c = cs.charAt(i);
            if ((c < '0' || c > maxDigit) && (c != '_' || i == lo)) {
                return i;
            }
        }
        return len;
    }

    @FunctionalInterface
    public interface TimestampUnitConverter {
        long convert(long timestamp);
    }
}
