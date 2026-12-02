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

package io.questdb.griffin.model;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.nanotime.Nanos;

/**
 * Evaluates date variable expressions like "$today + 3bd", "$yesterday", "$now - 5h".
 * <p>
 * Supported variables:
 * <ul>
 *   <li>{@code $today} - start of current day (00:00:00)</li>
 *   <li>{@code $now} - current timestamp (with time)</li>
 *   <li>{@code $yesterday} - start of yesterday</li>
 *   <li>{@code $tomorrow} - start of tomorrow</li>
 * </ul>
 * <p>
 * Supported arithmetic units:
 * <ul>
 *   <li>{@code y} - years (calendar-aware)</li>
 *   <li>{@code M} - months (calendar-aware)</li>
 *   <li>{@code w} - weeks</li>
 *   <li>{@code d} - calendar days</li>
 *   <li>{@code bd} - business days (skip Sat/Sun)</li>
 *   <li>{@code h} - hours</li>
 *   <li>{@code m} - minutes</li>
 *   <li>{@code s} - seconds</li>
 *   <li>{@code T} - milliseconds</li>
 *   <li>{@code u} - microseconds</li>
 *   <li>{@code n} - nanoseconds</li>
 * </ul>
 * <p>
 * Examples: {@code $now - 1h}, {@code $today + 30m}, {@code $now - 500T}
 */
public class DateExpressionEvaluator {
    private static final String MICRO_FULL_DAY_RANGE_ERROR =
            "Date expression day is outside valid full-day TIMESTAMP range [-290308-12-22, 294247-01-09]";
    private static final int MICRO_MAX_YEAR = 294247;
    private static final int MICRO_MIN_YEAR = -290308;
    private static final String MICRO_TIMESTAMP_RANGE_ERROR =
            "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
    private static final String NANO_FULL_DAY_RANGE_ERROR =
            "Date expression day is outside valid full-day TIMESTAMP_NS range [1677-09-22, 2262-04-10]";
    private static final int NANO_MAX_YEAR = 2262;
    private static final int NANO_MIN_YEAR = 1677;
    private static final String NANO_TIMESTAMP_RANGE_ERROR =
            "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]";
    private static final int SATURDAY = 6;
    private static final int SUNDAY = 7;

    /**
     * Evaluates a date expression and returns the resolved timestamp.
     *
     * @param timestampDriver the timestamp driver for time calculations
     * @param expression      the expression to evaluate (e.g., "$today + 3bd")
     * @param lo              start index in expression
     * @param hi              end index in expression
     * @param nowTimestamp    the current timestamp for resolving variables
     * @param errorPos        position for error reporting
     * @return resolved timestamp in driver's units (micros or nanos)
     * @throws SqlException if the expression is invalid
     */
    public static long evaluate(
            TimestampDriver timestampDriver,
            CharSequence expression,
            int lo,
            int hi,
            long nowTimestamp,
            int errorPos
    ) throws SqlException {
        // Caller already trims whitespace and verifies first char is '$'
        // Find end of variable name (until space, '+', '-', or end)
        // This supports both "$today + 5d" (with spaces) and "$today+5d" (compact)
        int varEnd = lo + 1;
        for (; varEnd < hi; varEnd++) {
            char c = expression.charAt(varEnd);
            if (c == ' ' || c == '+' || c == '-') {
                break;
            }
        }

        // Resolve base variable
        long baseTimestamp = resolveVariable(timestampDriver, expression, lo, varEnd, nowTimestamp, errorPos);

        // Check for arithmetic operator (skip any spaces first)
        int opPos = varEnd;
        while (opPos < hi && expression.charAt(opPos) == ' ') {
            opPos++;
        }

        if (opPos >= hi) {
            // No arithmetic, just return the base value
            return baseTimestamp;
        }

        char op = expression.charAt(opPos);
        if (op != '+' && op != '-') {
            throw SqlException.$(errorPos + opPos - lo, "Expected '+' or '-' operator");
        }

        // Parse the offset value (skip any spaces after operator)
        int offsetStart = opPos + 1;
        while (offsetStart < hi && expression.charAt(offsetStart) == ' ') {
            offsetStart++;
        }

        if (offsetStart >= hi) {
            throw SqlException.$(errorPos + opPos - lo, "Expected number after operator");
        }

        // Find end of number (underscores are allowed as separators, e.g. 10_000)
        int numEnd = offsetStart;
        for (; numEnd < hi; numEnd++) {
            char c = expression.charAt(numEnd);
            if (c != '_' && !Chars.isAsciiDigit(c)) {
                break;
            }
        }

        if (numEnd == offsetStart) {
            throw SqlException.$(errorPos + offsetStart - lo, "Expected number after operator");
        }

        int offsetValue;
        try {
            offsetValue = Numbers.parseInt(expression, offsetStart, numEnd);
        } catch (NumericException e) {
            throw SqlException.$(errorPos + offsetStart - lo, "Invalid number in date expression");
        }

        if (op == '-') {
            offsetValue = -offsetValue;
        }

        // Parse unit
        int unitStart = numEnd;
        while (unitStart < hi && expression.charAt(unitStart) == ' ') {
            unitStart++;
        }

        if (unitStart >= hi) {
            throw SqlException.$(errorPos + numEnd - lo, "Expected time unit after number");
        }

        // Check for 'bd' (business days) first, then single-character units
        int remaining = hi - unitStart;
        char unitChar = expression.charAt(unitStart);

        // Check for 'bd' (business days) - case insensitive
        if (remaining >= 2 && (unitChar | 32) == 'b' && (expression.charAt(unitStart + 1) | 32) == 'd') {
            // Check for unexpected trailing characters
            if (unitStart + 2 != hi) {
                throw SqlException.$(errorPos + unitStart + 2 - lo, "Unexpected characters after unit");
            }
            long result = safeAddBusinessDays(timestampDriver, baseTimestamp, offsetValue);
            if (result == Numbers.LONG_NULL) {
                throw SqlException.$(errorPos, timestampRangeErrorMessage(timestampDriver));
            }
            return result;
        }

        // Single-character units - check for trailing characters
        if (unitStart + 1 != hi) {
            throw SqlException.$(errorPos + unitStart + 1 - lo, "Unexpected characters after unit");
        }

        // Handle single-character units using timestampDriver.add()
        // Supported: y (years), M (months), w (weeks), d (days), h (hours),
        //            m (minutes), s (seconds), T (millis), u (micros), n (nanos)
        // Note: 'd' is case-insensitive for backward compatibility
        char normalizedUnit = (unitChar == 'D') ? 'd' : unitChar;
        if (timestampDriver.add(0, normalizedUnit, 1) == Numbers.LONG_NULL) {
            throw SqlException.$(errorPos + unitStart - lo, "Invalid time unit: ").put(unitChar);
        }
        long result = safeAdd(timestampDriver, baseTimestamp, normalizedUnit, offsetValue);
        if (result == Numbers.LONG_NULL) {
            throw SqlException.$(errorPos, timestampRangeErrorMessage(timestampDriver));
        }
        return result;
    }

    /**
     * Returns whether seq[lo..lim) holds a date variable anywhere. See {@link #indexOfDateVariable}.
     */
    public static boolean containsDateVariable(CharSequence seq, int lo, int lim) {
        return indexOfDateVariable(seq, lo, lim) != -1;
    }

    /**
     * Returns the canonical lowercase name ({@code "$now"}, {@code "$today"}, {@code "$tomorrow"},
     * or {@code "$yesterday"}) of the first date variable in seq[lo..lim), or {@code null} when it
     * holds none. Zero-allocation.
     */
    public static String firstDateVariableName(CharSequence seq, int lo, int lim) {
        final int idx = indexOfDateVariable(seq, lo, lim);
        if (idx < 0) {
            return null;
        }
        return switch (seq.charAt(idx + 1) | 32) {
            case 'n' -> "$now";
            case 'y' -> "$yesterday";
            case 't' -> (seq.charAt(idx + 3) | 32) == 'd' ? "$today" : "$tomorrow";
            default -> null;
        };
    }

    /**
     * Returns true if {@code seq} contains a date variable ({@code $now}, {@code $today},
     * {@code $yesterday}, {@code $tomorrow}) at any position, as recognised by
     * {@link #isDateVariable(CharSequence, int, int)}.
     */
    public static boolean hasDateVariable(CharSequence seq) {
        return containsDateVariable(seq, 0, seq.length());
    }

    /**
     * Returns the index of the first date variable in seq[lo..lim), or -1 when it holds none.
     * <p>
     * A TICK expression with a date variable resolves against the time of each execution, so a
     * plan must not fold it into constants when it compiles; it evaluates the expression on every
     * execution, through {@link IntervalUtils#compileTickExpr}, instead. Consumers that choose
     * between the two use this method, so that they agree on which expressions are which.
     */
    public static int indexOfDateVariable(CharSequence seq, int lo, int lim) {
        for (int i = lo; i < lim - 1; i++) {
            if (seq.charAt(i) == '$' && isDateVariable(seq, i, lim)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Checks whether the characters at seq[lo..lim) start with a known date
     * variable ({@code $now}, {@code $today}, {@code $yesterday}, {@code $tomorrow})
     * followed by a non-letter boundary or by the time part of a bare expression, see
     * {@link #isTimeSuffixStart}. Case-insensitive, zero-allocation.
     */
    public static boolean isDateVariable(CharSequence seq, int lo, int lim) {
        if (lo >= lim || seq.charAt(lo) != '$') {
            return false;
        }
        int varStart = lo + 1;
        int remaining = lim - varStart;
        if (remaining < 3) {
            return false;
        }
        char c0 = (char) (seq.charAt(varStart) | 32);
        char c1 = (char) (seq.charAt(varStart + 1) | 32);
        char c2 = (char) (seq.charAt(varStart + 2) | 32);
        if (c0 == 'n' && c1 == 'o' && c2 == 'w') {
            return remaining == 3 || isVarBoundary(seq, varStart + 3, lim);
        }
        if (remaining >= 5) {
            char c3 = (char) (seq.charAt(varStart + 3) | 32);
            char c4 = (char) (seq.charAt(varStart + 4) | 32);
            if (c0 == 't' && c1 == 'o' && c2 == 'd' && c3 == 'a' && c4 == 'y') {
                return remaining == 5 || isVarBoundary(seq, varStart + 5, lim);
            }
            if (remaining >= 8) {
                char c5 = (char) (seq.charAt(varStart + 5) | 32);
                char c6 = (char) (seq.charAt(varStart + 6) | 32);
                char c7 = (char) (seq.charAt(varStart + 7) | 32);
                if (c0 == 't' && c1 == 'o' && c2 == 'm' && c3 == 'o' && c4 == 'r' && c5 == 'r' && c6 == 'o' && c7 == 'w') {
                    return remaining == 8 || isVarBoundary(seq, varStart + 8, lim);
                }
                if (remaining >= 9) {
                    char c8 = (char) (seq.charAt(varStart + 8) | 32);
                    if (c0 == 'y' && c1 == 'e' && c2 == 's' && c3 == 't' && c4 == 'e' && c5 == 'r' && c6 == 'd' && c7 == 'a' && c8 == 'y') {
                        return remaining == 9 || isVarBoundary(seq, varStart + 9, lim);
                    }
                }
            }
        }
        return false;
    }

    static long evaluateVar(TimestampDriver driver, byte varType, long now) {
        return switch (varType) {
            case DateVariableExpr.VAR_NOW -> now;
            case DateVariableExpr.VAR_TODAY -> safeStartOfDay(driver, now, 0);
            case DateVariableExpr.VAR_TOMORROW -> safeStartOfDay(driver, now, 1);
            case DateVariableExpr.VAR_YESTERDAY -> safeStartOfDay(driver, now, -1);
            default -> throw new IllegalStateException("Unknown variable type: " + varType);
        };
    }

    static String fullDayRangeErrorMessage(TimestampDriver driver) {
        return ColumnType.isTimestampNano(driver.getTimestampType())
                ? NANO_FULL_DAY_RANGE_ERROR
                : MICRO_FULL_DAY_RANGE_ERROR;
    }

    /**
     * Returns whether a day midnight {@code dayStart} represents a full day whose start,
     * {@link TimestampDriver#endOfDay(long)}, and next-day midnight {@link TimestampDriver#addDays(long, int)}
     * all stay within {@code (Long.MIN_VALUE, Long.MAX_VALUE]}.
     */
    static boolean isFullDayInRange(TimestampDriver driver, long dayStart) {
        if (dayStart == Numbers.LONG_NULL) {
            return false;
        }
        final long dayDuration = driver.fromDays(1);
        final long maxDayStart = (Long.MAX_VALUE / dayDuration) * dayDuration;
        return dayStart >= -maxDayStart && dayStart <= maxDayStart - dayDuration;
    }

    /**
     * Returns whether the character at {@code index}, right after a 'T' that follows a date or a date
     * variable expression, starts the time part of the expression: a time of day, as in
     * {@code $todayT09:30}, or a bracket, as in {@code $todayT[09:00,14:30]} or
     * {@code $todayT[09..17]:30}. A variable name has neither after a 'T', so a 'T' inside a name, as
     * in {@code $TOMORROW}, does not end it.
     * <p>
     * {@link IntervalUtils} splits a bare date variable expression from its time part at such a 'T',
     * both when it parses the expression and when it compiles it, and {@link #indexOfDateVariable}
     * ends a variable name there. All of them use this method, so that the detector finds a date
     * variable in every expression that the parser resolves one in. IntervalUtils.compileMode()
     * finds the time part of a static date list element with it as well.
     */
    static boolean isTimeSuffixStart(CharSequence seq, int index, int lim) {
        if (index >= lim) {
            return false;
        }
        final char c = seq.charAt(index);
        return Chars.isAsciiDigit(c) || c == '[';
    }

    /**
     * Adds {@code offsetValue} of a known {@code normalizedUnit} to {@code base}, returning
     * {@link Numbers#LONG_NULL} if the arithmetic overflows or underflows {@code (Long.MIN_VALUE, Long.MAX_VALUE]}.
     */
    static long safeAdd(TimestampDriver driver, long base, char normalizedUnit, int offsetValue) {
        if (base == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (offsetValue == 0) {
            return base;
        }
        return switch (normalizedUnit) {
            case 'n' -> ColumnType.isTimestampNano(driver.getTimestampType())
                    ? safeAddTicks(base, offsetValue)
                    : safeAddTicks(base, offsetValue / 1000L);
            case 'u', 'T', 's', 'm', 'h', 'd', 'w' -> safeAddScaled(base, offsetValue, driver.add(0, normalizedUnit, 1));
            case 'M', 'y' -> safeAddCalendar(driver, base, normalizedUnit, offsetValue);
            default -> Numbers.LONG_NULL;
        };
    }

    /**
     * Adds {@code businessDays} (skipping Saturday and Sunday) in O(1) time, returning
     * {@link Numbers#LONG_NULL} if any step overflows or underflows {@code (Long.MIN_VALUE, Long.MAX_VALUE]}.
     */
    static long safeAddBusinessDays(TimestampDriver driver, long timestamp, int businessDays) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (businessDays == 0) {
            return timestamp;
        }
        final long dayDuration = driver.fromDays(1);
        final int direction = businessDays > 0 ? 1 : -1;
        long remaining = businessDays > 0 ? businessDays : -(long) businessDays;
        long result = timestamp;

        // Step one business day first so result is guaranteed to land on Mon..Fri.
        while (true) {
            result = safeAddDays(driver, result, direction);
            if (result == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            final int dow = dayOfWeek(result, dayDuration);
            if (dow != SATURDAY && dow != SUNDAY) {
                remaining--;
                break;
            }
        }

        // Advance full 5-business-day weeks in O(1) (5 business days == 7 calendar days).
        if (remaining >= 5) {
            final long fullWeeks = remaining / 5;
            result = safeAddDays(driver, result, direction * fullWeeks * 7L);
            if (result == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            remaining %= 5;
        }

        while (remaining > 0) {
            result = safeAddDays(driver, result, direction);
            if (result == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            final int dow = dayOfWeek(result, dayDuration);
            if (dow != SATURDAY && dow != SUNDAY) {
                remaining--;
            }
        }
        return result;
    }

    /**
     * Adds {@code days} calendar days to {@code timestamp}, returning {@link Numbers#LONG_NULL}
     * if the result overflows or underflows {@code (Long.MIN_VALUE, Long.MAX_VALUE]}.
     */
    static long safeAddDays(TimestampDriver driver, long timestamp, long days) {
        return safeAddScaled(timestamp, days, driver.fromDays(1));
    }

    /**
     * Shifts {@code timestamp} by {@code shiftDays} ({@code -1}, {@code 0}, or {@code 1}) and floors
     * it to UTC midnight, returning {@link Numbers#LONG_NULL} if the shift or floor overflows or
     * underflows {@code (Long.MIN_VALUE, Long.MAX_VALUE]}.
     */
    static long safeStartOfDay(TimestampDriver driver, long timestamp, int shiftDays) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        final long dayDuration = driver.fromDays(1);
        final long minFullDayStart = -(Long.MAX_VALUE / dayDuration) * dayDuration;
        if (shiftDays > 0) {
            if (timestamp > Long.MAX_VALUE - dayDuration) {
                return Numbers.LONG_NULL;
            }
            timestamp += dayDuration;
        } else if (shiftDays < 0) {
            if (timestamp < minFullDayStart + dayDuration) {
                return Numbers.LONG_NULL;
            }
            timestamp -= dayDuration;
        }
        if (timestamp < minFullDayStart) {
            return Numbers.LONG_NULL;
        }
        return driver.startOfDay(timestamp, 0);
    }

    static String timestampRangeErrorMessage(TimestampDriver driver) {
        return ColumnType.isTimestampNano(driver.getTimestampType())
                ? NANO_TIMESTAMP_RANGE_ERROR
                : MICRO_TIMESTAMP_RANGE_ERROR;
    }

    private static int dayOfWeek(long timestamp, long dayDuration) {
        // 1970-01-01 (day 0) is Thursday (4); floorDiv/floorMod avoid overflow near Long.MIN_VALUE.
        final long days = Math.floorDiv(timestamp, dayDuration);
        return (int) Math.floorMod(days + 3, 7) + 1;
    }

    private static boolean isVarBoundary(CharSequence seq, int pos, int lim) {
        char c = seq.charAt(pos);
        if (Chars.isAsciiLetter(c)) {
            // a 'T' that starts the time part, as in $todayT09:30 or $todayT[09:00,14:30], ends the
            // name rather than continuing it; a 't' there does too, although the parser rejects it
            return (c == 'T' || c == 't') && isTimeSuffixStart(seq, pos + 1, lim);
        }
        return true;
    }

    private static long resolveVariable(
            TimestampDriver timestampDriver,
            CharSequence expression,
            int lo,
            int hi,
            long nowTimestamp,
            int errorPos
    ) throws SqlException {
        int varStart = lo + 1; // skip '$'
        byte varType = -1;
        switch (hi - varStart) {
            case 3:
                if ((expression.charAt(varStart) | 32) == 'n'
                        && (expression.charAt(varStart + 1) | 32) == 'o'
                        && (expression.charAt(varStart + 2) | 32) == 'w') {
                    varType = DateVariableExpr.VAR_NOW;
                }
                break;
            case 5:
                if ((expression.charAt(varStart) | 32) == 't'
                        && (expression.charAt(varStart + 1) | 32) == 'o'
                        && (expression.charAt(varStart + 2) | 32) == 'd'
                        && (expression.charAt(varStart + 3) | 32) == 'a'
                        && (expression.charAt(varStart + 4) | 32) == 'y') {
                    varType = DateVariableExpr.VAR_TODAY;
                }
                break;
            case 8:
                if ((expression.charAt(varStart) | 32) == 't'
                        && (expression.charAt(varStart + 1) | 32) == 'o'
                        && (expression.charAt(varStart + 2) | 32) == 'm'
                        && (expression.charAt(varStart + 3) | 32) == 'o'
                        && (expression.charAt(varStart + 4) | 32) == 'r'
                        && (expression.charAt(varStart + 5) | 32) == 'r'
                        && (expression.charAt(varStart + 6) | 32) == 'o'
                        && (expression.charAt(varStart + 7) | 32) == 'w') {
                    varType = DateVariableExpr.VAR_TOMORROW;
                }
                break;
            case 9:
                if ((expression.charAt(varStart) | 32) == 'y'
                        && (expression.charAt(varStart + 1) | 32) == 'e'
                        && (expression.charAt(varStart + 2) | 32) == 's'
                        && (expression.charAt(varStart + 3) | 32) == 't'
                        && (expression.charAt(varStart + 4) | 32) == 'e'
                        && (expression.charAt(varStart + 5) | 32) == 'r'
                        && (expression.charAt(varStart + 6) | 32) == 'd'
                        && (expression.charAt(varStart + 7) | 32) == 'a'
                        && (expression.charAt(varStart + 8) | 32) == 'y') {
                    varType = DateVariableExpr.VAR_YESTERDAY;
                }
                break;
        }
        if (varType < 0) {
            throw SqlException.$(errorPos, "Unknown date variable: ").put(expression.subSequence(lo, hi));
        }
        final long result = evaluateVar(timestampDriver, varType, nowTimestamp);
        if (result == Numbers.LONG_NULL) {
            throw SqlException.$(errorPos, timestampRangeErrorMessage(timestampDriver));
        }
        return result;
    }

    private static long safeAddCalendar(TimestampDriver driver, long base, char unit, int offsetValue) {
        final boolean isNano = ColumnType.isTimestampNano(driver.getTimestampType());
        final int minYear = isNano ? NANO_MIN_YEAR : MICRO_MIN_YEAR;
        final int maxYear = isNano ? NANO_MAX_YEAR : MICRO_MAX_YEAR;
        final long dayDuration = driver.fromDays(1);
        final long nextMinYearStart = isNano
                ? Nanos.yearNanos(minYear + 1, false)
                : Micros.yearMicros(minYear + 1, false);

        final int baseYear;
        final int baseMonth;
        final int baseDay;
        final long timeOfDay;
        final boolean isBaseInMinYear = base < nextMinYearStart;
        if (isBaseInMinYear) {
            baseYear = minYear;
            final boolean minLeap = CommonUtils.isLeapYear(minYear);
            final long yearLen = (minLeap ? 366L : 365L) * dayDuration;
            final long offsetInYear = yearLen - (nextMinYearStart - base);
            long remDays = offsetInYear / dayDuration;
            timeOfDay = offsetInYear % dayDuration;
            int m = 1;
            while (m < 12) {
                final int md = CommonUtils.getDaysPerMonth(m, minLeap);
                if (remDays < md) {
                    break;
                }
                remDays -= md;
                m++;
            }
            baseMonth = m;
            baseDay = (int) remDays + 1;
        } else {
            baseYear = driver.getYear(base);
            final boolean baseLeap = CommonUtils.isLeapYear(baseYear);
            baseMonth = isNano
                    ? Nanos.getMonthOfYear(base, baseYear, baseLeap)
                    : Micros.getMonthOfYear(base, baseYear, baseLeap);
            baseDay = isNano
                    ? Nanos.getDayOfMonth(base, baseYear, baseMonth, baseLeap)
                    : Micros.getDayOfMonth(base, baseYear, baseMonth, baseLeap);
            timeOfDay = Math.floorMod(base, dayDuration);
        }

        final long targetYear;
        final int targetMonth;
        if (unit == 'y') {
            targetYear = (long) baseYear + offsetValue;
            targetMonth = baseMonth;
        } else {
            final long totalMonths = (long) baseYear * 12L + (baseMonth - 1) + offsetValue;
            targetYear = Math.floorDiv(totalMonths, 12L);
            targetMonth = (int) Math.floorMod(totalMonths, 12L) + 1;
        }

        if (targetYear < minYear || targetYear > maxYear) {
            return Numbers.LONG_NULL;
        }
        if (!isBaseInMinYear && targetYear > minYear && targetYear < maxYear) {
            return driver.add(base, unit, offsetValue);
        }

        final int ty = (int) targetYear;
        final boolean targetLeap = CommonUtils.isLeapYear(ty);
        final int maxDay = CommonUtils.getDaysPerMonth(targetMonth, targetLeap);
        final int targetDay = Math.min(baseDay, maxDay);
        final long monthTicks = isNano
                ? Nanos.monthOfYearNanos(targetMonth, targetLeap)
                : Micros.monthOfYearMicros(targetMonth, targetLeap);
        final long offsetInYear = monthTicks + (targetDay - 1L) * dayDuration + timeOfDay;

        if (ty == minYear) {
            final long yearLen = (targetLeap ? 366L : 365L) * dayDuration;
            final long diffBeforeNextYear = yearLen - offsetInYear;
            return safeAddTicks(nextMinYearStart, -diffBeforeNextYear);
        }
        final long yearStart = isNano
                ? Nanos.yearNanos(ty, targetLeap)
                : Micros.yearMicros(ty, targetLeap);
        return safeAddTicks(yearStart, offsetInYear);
    }

    /**
     * Adds {@code count * unitTicks} to {@code base} without intermediate multiplication overflow,
     * including cross-epoch shifts whose magnitude lies in {@code (Long.MAX_VALUE, 2 * Long.MAX_VALUE]}.
     * Returns {@link Numbers#LONG_NULL} if the exact mathematical sum lies outside
     * {@code (Long.MIN_VALUE, Long.MAX_VALUE]}.
     */
    private static long safeAddScaled(long base, long count, long unitTicks) {
        if (base == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (count == 0) {
            return base;
        }
        if (count == Long.MIN_VALUE) {
            return Numbers.LONG_NULL;
        }
        final long maxSingle = Long.MAX_VALUE / unitTicks;
        final long absCount = count < 0 ? -count : count;
        if (absCount <= maxSingle) {
            return safeAddTicks(base, count * unitTicks);
        }
        // Any valid result stays in [-Long.MAX_VALUE, +Long.MAX_VALUE], a span of 2 * Long.MAX_VALUE.
        // Since (maxSingle + 1) * unitTicks > Long.MAX_VALUE, (2 * maxSingle + 2) * unitTicks > 2 * Long.MAX_VALUE.
        // Note: unitTicks >= 2 whenever absCount > maxSingle, so 2 * maxSingle + 1 <= Long.MAX_VALUE.
        if (absCount > 2 * maxSingle + 1) {
            return Numbers.LONG_NULL;
        }
        final long stepTicks = maxSingle * unitTicks;
        final long sign = count > 0 ? 1L : -1L;
        long result = safeAddTicks(base, sign * stepTicks);
        long remaining = absCount - maxSingle;
        if (remaining > maxSingle) {
            result = safeAddTicks(result, sign * stepTicks);
            remaining -= maxSingle;
        }
        return safeAddTicks(result, sign * (remaining * unitTicks));
    }

    private static long safeAddTicks(long base, long delta) {
        if (base == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (delta > 0) {
            if (base > Long.MAX_VALUE - delta) {
                return Numbers.LONG_NULL;
            }
        } else if (delta < 0) {
            if (delta == Long.MIN_VALUE || base < Long.MIN_VALUE + 1 - delta) {
                return Numbers.LONG_NULL;
            }
        }
        return base + delta;
    }
}
