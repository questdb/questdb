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

package io.questdb.cairo;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRuleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static io.questdb.cairo.PartitionBy.*;

public interface TimestampDriver {
    /**
     * The unit {@link #add} takes for the floor unit {@code unit}: add() and dateadd spell microseconds {@code 'u'}
     * where ceil and floor spell them {@code 'U'}, and share every other unit.
     */
    static char addUnit(char unit) {
        return unit == 'U' ? 'u' : unit;
    }

    static CairoException expectedPartitionDirNameFormatCairoException(CharSequence partitionName, int lo, int hi, int partitionBy) {
        final CairoException ee = CairoException.critical(0).put('\'');
        switch (partitionBy) {
            case DAY:
                ee.put(CommonUtils.DAY_PATTERN);
                break;
            case WEEK:
                ee.put(CommonUtils.WEEK_PATTERN).put("' or '").put(CommonUtils.DAY_PATTERN);
                break;
            case MONTH:
                ee.put(CommonUtils.MONTH_PATTERN);
                break;
            case YEAR:
                ee.put(CommonUtils.YEAR_PATTERN);
                break;
            case HOUR:
                ee.put(CommonUtils.HOUR_PATTERN);
                break;
            case MINUTE_5:
            case MINUTE_10:
            case MINUTE_15:
            case MINUTE_20:
            case MINUTE_30:
                ee.put(CommonUtils.MINUTE_PATTERN);
                break;
        }
        ee.put("' expected, found [ts=").put(partitionName.subSequence(lo, hi)).put(']');
        return ee;
    }

    /**
     * The interval of a sampler that counts it in INT, as the week, month and year samplers do; an interval beyond
     * INT fails at {@code position}.
     */
    static int intSamplerInterval(long interval, int position) throws SqlException {
        if (interval != (int) interval) {
            throw invalidSampleValue(interval, position);
        }
        return (int) interval;
    }

    /**
     * The bucket of a sampler whose unit spans a fixed {@code unitSize}: the interval times that size. An interval
     * whose bucket exceeds LONG fails at {@code position}, as one beyond {@link #intSamplerInterval INT} does.
     */
    static long samplerBucket(long interval, long unitSize, int position) throws SqlException {
        if (interval > Long.MAX_VALUE / unitSize || interval < Long.MIN_VALUE / unitSize) {
            throw invalidSampleValue(interval, position);
        }
        return interval * unitSize;
    }

    private static SqlException invalidSampleValue(long interval, int position) {
        return SqlException.$(position, "invalid sample value [value=").put(interval).put(']');
    }

    /**
     * Adds a time period to a timestamp based on the specified type and stride.
     *
     * @param timestamp the base timestamp value
     * @param type      the time unit type ('s'=seconds, 'm'=minutes, 'h'=hours, 'd'=days, etc.)
     * @param stride    the number of units to add
     * @return the new timestamp after adding the specified period
     */
    long add(long timestamp, char type, int stride);

    long addDays(long timestamp, int days);

    long addMonths(long timestamp, int months);

    long addWeeks(long timestamp, int weeks);

    long addYears(long timestamp, int years);

    void append(CharSink<?> sink, long timestamp);

    /**
     * Reads a timestamp from a fixed memory address and appends its string representation to the sink.
     *
     * @param fixedAddr  the fixed memory address containing the timestamp data
     * @param stringSink the character sink to append the formatted timestamp to
     * @return true if the operation was successful, false otherwise
     */
    boolean append(long fixedAddr, CharSink<?> stringSink);

    default void appendToMem(CharSequence value, MemoryA mem) {
        try {
            mem.putLong(parseFloorLiteral(value));
        } catch (NumericException e) {
            mem.putLong(Numbers.LONG_NULL);
        }
    }

    void appendToPGWireText(CharSink<?> sink, long timestamp);

    void appendTypeToPlan(PlanSink sink);

    // returns approximate partition duration in driver unit (nanos/micros)
    long approxPartitionDuration(int partitionBy);

    /**
     * The last value at the driver's precision that a BETWEEN of two bounds, each of its own type, admits.
     */
    default long betweenHi(long from, int fromType, long to, int toType) {
        return Math.max(floorFrom(from, fromType), floorFrom(to, toType));
    }

    /**
     * The first value at the driver's precision that a BETWEEN of two bounds, each of its own type, admits.
     */
    default long betweenLo(long from, int fromType, long to, int toType) {
        return Math.min(ceilFrom(from, fromType), ceilFrom(to, toType));
    }

    /**
     * Converts a timestamp of another type, or a DATE, to the smallest value of the driver's precision
     * that is not before it; exact when the source is not finer. NULL stays NULL.
     */
    long ceilFrom(long timestamp, int timestampType);

    /**
     * The first value at the driver's precision not before the instant a TIMESTAMP or DATE function spells, given
     * {@code value}, which its {@link Function#getTimestamp} read at {@code valueType}, the timestamp type of the
     * function's type: the ceiling the function reads, see {@link Function#getTimestampCeil}, at the driver's precision.
     * The last value not before the instant is {@link #floorFrom} the value. NULL stays NULL.
     */
    default long ceilOf(Function function, long value, int valueType) {
        return ceilFrom(function.getTimestampCeil(value), valueType);
    }

    long ceilYYYY(long timestamp);

    long endOfDay(long start);

    /**
     * Converts an interval of {@code intervalType} to the driver's precision, keeping exactly the timestamps of the
     * driver's precision that the interval holds: narrowing rounds the start up and the end down, and widening fails
     * with {@link ImplicitCastException} on a bound the driver's precision cannot hold, as converting the bound fails.
     *
     * @param interval     the interval to fix/adjust
     * @param intervalType the type of interval being processed
     * @return the adjusted interval
     */
    Interval fixInterval(Interval interval, int intervalType);

    /**
     * Converts a timestamp of another type, or a DATE, to the largest value of the driver's precision
     * that is not after it; exact when the source is not finer. NULL stays NULL.
     */
    long floorFrom(long timestamp, int timestampType);

    long floorYYYY(long timestamp);

    /**
     * Converts a value from the specified {@link ChronoUnit} to the timestamp value.
     *
     * @param value the time value to convert
     * @param unit  the {@link ChronoUnit} of the input value
     * @return the timestamp value
     */
    long from(long value, ChronoUnit unit);

    /**
     * Converts a {@link Instant} to the timestamp value.
     *
     * @param instant the {@link Instant} to convert
     * @return the timestamp value
     */
    long from(Instant instant);

    /**
     * Converts a timestamp from one type to the driver's timestamp value.
     *
     * @param timestamp     the source timestamp value
     * @param timestampType the type of the source timestamp
     * @return the timestamp value
     */
    long from(long timestamp, int timestampType);

    /**
     * Converts a time value to the driver's timestamp value based on the unit character.
     *
     * @param value the time value to convert
     * @param unit  the time unit character ('n'=nanos, 'u'/'U'=micros, 'T'=millis, 's'=seconds, 'm'=minutes, 'h'/'H'=hours, 'd'=days, 'w'=weeks)
     * @return the timestamp in the driver's native value, or 0 if unit is not recognized
     */
    default long from(long value, char unit) {
        return switch (unit) {
            case 'n' -> fromNanos(value);
            case 'u', 'U' -> fromMicros(value);
            case 'T' -> fromMillis(value);
            case 's' -> fromSeconds(value);
            case 'm' -> fromMinutes((int) value);
            case 'H', 'h' -> fromHours((int) value);
            case 'd' -> fromDays((int) value);
            case 'w' -> fromWeeks((int) value);
            default -> 0;
        };
    }

    /**
     * Converts a timestamp to the driver's format based on the unit byte constant.
     *
     * @param ts   the timestamp value to convert
     * @param unit the time unit byte constant from CommonUtils.TIMESTAMP_UNIT_*
     *             supported units: nanos, micros, millis, seconds, minutes, hours
     * @return the timestamp value
     * @throws UnsupportedOperationException if the unit is not supported
     */
    default long from(long ts, byte unit) {
        return switch (unit) {
            case CommonUtils.TIMESTAMP_UNIT_NANOS -> fromNanos(ts);
            case CommonUtils.TIMESTAMP_UNIT_MICROS -> fromMicros(ts);
            case CommonUtils.TIMESTAMP_UNIT_MILLIS -> fromMillis(ts);
            case CommonUtils.TIMESTAMP_UNIT_SECONDS -> fromSeconds(ts);
            case CommonUtils.TIMESTAMP_UNIT_MINUTES -> fromMinutes((int) ts);
            case CommonUtils.TIMESTAMP_UNIT_HOURS -> fromHours((int) ts);
            default -> throw new UnsupportedOperationException();
        };
    }

    long fromDate(long timestamp);

    /**
     * Converts a DATE as {@link #fromDate} does, and throws the flyweight {@link NumericException} for a DATE that
     * {@link #fromDate} rejects, as one outside the range of TIMESTAMP_NS, rather than an {@link ImplicitCastException}.
     */
    default long fromDateChecked(long date) throws NumericException {
        return fromDate(date);
    }

    long fromDays(int days);

    long fromHours(int hours);

    long fromMicros(long micros);

    long fromMillis(long millis);

    long fromMinutes(int minutes);

    long fromNanos(long nanos);

    long fromSeconds(long seconds);

    default long fromStr(CharSequence value, int tupleIndex, int fromType, int toType) {
        try {
            return parseFloorLiteral(value);
        } catch (NumericException e) {
            throw ImplicitCastException.inconvertibleValue(tupleIndex, value, fromType, toType);
        }
    }

    // used by the row copier
    @SuppressWarnings("unused")
    long fromWeeks(int weeks);

    TimestampAddMethod getAddMethod(char c);

    int getCentury(long timestamp);

    ColumnTypeConverter.Var2FixedConverter<CharSequence> getConverterStr2Timestamp();

    ColumnTypeConverter.Fixed2VarConverter getConverterTimestamp2Str();

    /**
     * Extracts the day of month from a timestamp value.
     * This method handles the driver-specific timestamp format and precision.
     *
     * @param timestamp the timestamp value
     * @return the day of month (1-31), or Numbers.INT_NULL if timestamp is null
     */
    int getDayOfMonth(long timestamp);

    /**
     * Extracts the day of week from a timestamp value.
     * This method handles the driver-specific timestamp format and precision.
     *
     * @param timestamp the timestamp value
     * @return the day of week (1=Monday, 7=Sunday), or Numbers.INT_NULL if timestamp is null
     */
    int getDayOfWeek(long timestamp);

    /**
     * Extracts the day of week from a timestamp value with Sunday as the first day.
     * This method handles the driver-specific timestamp format and precision.
     *
     * @param timestamp the timestamp value
     * @return the day of week (1=Sunday, 7=Saturday), or Numbers.INT_NULL if timestamp is null
     */
    int getDayOfWeekSundayFirst(long timestamp);

    /**
     * Gets the number of days in the month for a timestamp value.
     * This method handles the driver-specific timestamp format and precision.
     *
     * @param timestamp the timestamp value
     * @return the number of days in the month (28-31), or Numbers.INT_NULL if timestamp is null
     */
    int getDaysPerMonth(long timestamp);

    /**
     * Gets the decade from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the decade, or Numbers.INT_NULL if timestamp is null
     */
    int getDecade(long timestamp);

    /**
     * Gets the day of week (Sunday-first) from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the day of week (0=Sunday, 6=Saturday), or Numbers.INT_NULL if timestamp is null
     */
    int getDow(long timestamp);

    /**
     * Gets the day of year from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the day of year (1-366), or Numbers.INT_NULL if timestamp is null
     */
    int getDoy(long timestamp);

    int getGKKHourInt();

    /**
     * Gets the hour of day from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the hour of day (0-23), or Numbers.INT_NULL if timestamp is null
     */
    int getHourOfDay(long timestamp);

    IntervalConstant getIntervalConstantNull();

    /**
     * Gets the ISO year from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the ISO year, or Numbers.INT_NULL if timestamp is null
     */
    int getIsoYear(long timestamp);

    /**
     * Returns the largest value a designated timestamp column of this type can hold. The write
     * path ({@code TableWriter}/{@code WalWriter} via {@link #validateBounds(long)}) rejects any
     * larger value, so no partition ever stores a timestamp above this ceiling. Micros are capped
     * at {@code 9999-12-31} and report it; nanos are capped at {@code 2261-12-31} but still report
     * {@code Long.MAX_VALUE}, because the nano cap did not reject positive values until it was
     * fixed and older tables can hold rows above it.
     *
     * @return the inclusive maximum storable designated timestamp
     */
    long getMaxDesignatedTimestamp();

    /**
     * The largest timestamp that {@link #validateBounds(long)} accepts today. Earlier writers could
     * store larger nanosecond values, so interval pruning uses {@link #getMaxDesignatedTimestamp()}.
     */
    default long getMaxValidDesignatedTimestamp() {
        return getMaxDesignatedTimestamp();
    }

    /**
     * Returns the largest magnitude, counted in {@code unit}s, that {@link #from(long, char)}
     * converts into this driver's units without losing the value. A count beyond this ceiling
     * does not fail: {@code from()} multiplies by a per-unit constant without an overflow check,
     * and narrows minutes and coarser units to {@code int} first, so the conversion wraps or
     * truncates onto a value that keeps the shape of a legal one. Callers that convert a count
     * taken from user input must test its magnitude against this ceiling and report the
     * out-of-range input themselves, because {@code from()} cannot tell them.
     * <p>
     * The ceiling is symmetric: a count in {@code [-getMaxUnitValue(unit), getMaxUnitValue(unit)]}
     * converts exactly, and every count outside it does not.
     *
     * @param unit the time unit character, as {@link #from(long, char)} reads it
     * @return the inclusive maximum magnitude for the unit, or 0 when the unit is not recognized
     */
    long getMaxUnitValue(char unit);

    /**
     * Gets the microseconds within the millisecond from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the microseconds within the millisecond (0-999), or Numbers.INT_NULL if timestamp is null
     */
    int getMicrosOfMilli(long timestamp);

    /**
     * Gets the microseconds within the second from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the microseconds within the second, or Numbers.INT_NULL if timestamp is null
     */
    int getMicrosOfSecond(long timestamp);

    /**
     * Gets the millennium from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the millennium, or Numbers.INT_NULL if timestamp is null
     */
    int getMillennium(long timestamp);

    /**
     * Gets the milliseconds within the second from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the milliseconds within the second (0-999), or Numbers.INT_NULL if timestamp is null
     */
    int getMillisOfSecond(long timestamp);

    /**
     * Gets the minute of hour from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the minute of hour (0-59), or Numbers.INT_NULL if timestamp is null
     */
    int getMinuteOfHour(long timestamp);

    /**
     * Gets the month of year from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the month of year (1-12), or Numbers.INT_NULL if timestamp is null
     */
    int getMonthOfYear(long timestamp);

    /**
     * Gets the nanoseconds within the microsecond from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the nanoseconds within the millisecond (0-999), or Numbers.INT_NULL if timestamp is null
     */
    int getNanosOfMicros(long timestamp);

    /**
     * Gets the nanoseconds within the second from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the nanoseconds within the second, or Numbers.INT_NULL if timestamp is null
     */
    int getNanosOfSecond(long timestamp);

    PartitionAddMethod getPartitionAddMethod(int partitionBy);

    TimestampCeilMethod getPartitionCeilMethod(int partitionBy);

    DateFormat getPartitionDirFormatMethod(int partitionBy);

    TimestampFloorMethod getPartitionFloorMethod(int partitionBy);

    /**
     * Calculates the period between two timestamps in the specified time unit.
     *
     * @param unit      the time unit
     * @param start     the start timestamp value
     * @param end       the end timestamp value
     * @param leftType  left column type
     * @param rightType right column type
     * @return the period between the timestamps in the specified unit
     */
    long getPeriodBetween(char unit, long start, long end, int leftType, int rightType);

    /**
     * Gets the quarter from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the quarter (1-4), or Numbers.INT_NULL if timestamp is null
     */
    int getQuarter(long timestamp);

    /**
     * Gets the second of minute from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the second of minute (0-59), or Numbers.INT_NULL if timestamp is null
     */
    int getSecondOfMinute(long timestamp);

    /**
     * Gets the time zone rule resolution {@link TimeZoneRuleFactory#RESOLUTION_MICROS} or {@link TimeZoneRuleFactory#RESOLUTION_NANOS}
     * for this timestamp driver.
     *
     * @return the time zone rule resolution
     */
    int getTZRuleResolution();

    /**
     * Gets the current timestamp ticks.
     *
     * @return the current timestamp value
     */
    long getTicks();

    TimestampCeilMethod getTimestampCeilMethod(char unit);

    ConstantFunction getTimestampConstantNull();

    TimestampDateFormatFactory getTimestampDateFormatFactory();

    TimestampDiffMethod getTimestampDiffMethod(char type);

    TimestampFloorMethod getTimestampFloorMethod(String unit);

    /**
     * The floor of {@code unit} on the grid of an origin, see {@link TimestampFloorWithOriginMethod#floor}; null for
     * an unknown unit.
     */
    TimestampFloorWithOriginMethod getTimestampFloorWithOriginMethod(char unit);

    TimestampFloorWithStrideMethod getTimestampFloorWithStrideMethod(String unit);

    /**
     * Creates a timestamp sampler instance for the given interval and time unit.
     *
     * @param interval the interval value
     * @param timeUnit the time unit qualifier ('n', 'U', 'T', 's', 'm', 'h', 'd', 'w', 'M', 'y')
     * @return a timestamp sampler instance
     */
    TimestampSampler getTimestampSampler(long interval, char timeUnit, int position) throws SqlException;

    /**
     * Gets the timestamp column type identifier for this driver.
     *
     * @return the timestamp type constant (e.g., {@link ColumnType#TIMESTAMP_MICRO} or {@link ColumnType#TIMESTAMP_NANO} )
     */
    int getTimestampType();

    /**
     * Creates a converter for designated timestamp writes from a given type to this driver's type.
     *
     * @param srcTimestampType type of the timestamp to convert from.
     * @return either converter or null. When the value is null, the long should be taken verbatim. The driver decided
     * that it is either not able to convert or the type is the same as of this driver's.
     */
    CommonUtils.TimestampUnitConverter getTimestampUnitConverter(int srcTimestampType);

    TimeZoneRules getTimezoneRules(@NotNull DateLocale locale, @NotNull CharSequence timezone);

    /**
     * Gets the week of year from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the week of year, or Numbers.INT_NULL if timestamp is null
     */
    int getWeek(long timestamp);

    /**
     * Gets the year from a timestamp value.
     *
     * @param timestamp the timestamp value
     * @return the year, or Numbers.INT_NULL if timestamp is null
     */
    int getYear(long timestamp);

    /**
     * Performs implicit casting from a character sequence to timestamp, see {@link #parseImplicitCast(CharSequence)}.
     *
     * @param value    the character sequence to cast
     * @param fromType the source column type (must be STRING or SYMBOL)
     * @return the parsed timestamp value, or Numbers.LONG_NULL if value is null
     * @throws ImplicitCastException for text that spells no timestamp of the driver's type
     */
    default long implicitCast(CharSequence value, int fromType) {
        assert fromType == ColumnType.STRING || fromType == ColumnType.SYMBOL;
        try {
            return parseImplicitCast(value);
        } catch (NumericException e) {
            throw ImplicitCastException.inconvertibleValue(value, fromType, getTimestampType());
        }
    }

    default long implicitCast(CharSequence value) {
        return implicitCast(value, ColumnType.STRING);
    }

    default long implicitCastVarchar(Utf8Sequence value) {
        try {
            return parseImplicitCast(value);
        } catch (NumericException e) {
            throw ImplicitCastException.inconvertibleValue(value, ColumnType.VARCHAR, getTimestampType());
        }
    }

    boolean inInterval(long value, int intervalType, Interval interval);

    default boolean isEndOfMonth(long timestamp) {
        return timestamp != Numbers.LONG_NULL && getDayOfMonth(timestamp) == getDaysPerMonth(timestamp);
    }

    default boolean isLeapYear(long timestamp) {
        return timestamp != Numbers.LONG_NULL && CommonUtils.isLeapYear(getYear(timestamp));
    }

    /**
     * Whether a timestamp of another type, or a DATE, equals a value of the driver's precision, which
     * {@link #ceilFrom} then returns.
     */
    default boolean isExactFrom(long timestamp, int timestampType) {
        return ceilFrom(timestamp, timestampType) == floorFrom(timestamp, timestampType);
    }

    /**
     * The longest bucket of the sampler of {@code interval} units of {@code timeUnit}, see
     * {@link #getTimestampSampler}, saturated at {@link Long#MAX_VALUE}: a month lasts up to 31 days and a year up to 366.
     */
    default long maxSamplerBucket(long interval, char timeUnit) {
        return switch (timeUnit) {
            // a nanosecond has no size on a microsecond timestamp
            case 'n' -> fromNanos(interval);
            case 'M' -> Numbers.saturatedMultiplyNonNegative(interval, fromDays(31));
            case 'y' -> Numbers.saturatedMultiplyNonNegative(interval, fromDays(366));
            default -> Numbers.saturatedMultiplyNonNegative(interval, from(1, timeUnit));
        };
    }

    long monthsBetween(long hi, long lo);

    long parseAnyFormat(CharSequence token, int start, int len) throws NumericException;

    long parseFloor(CharSequence str, int lo, int hi) throws NumericException;

    long parseFloor(Utf8Sequence str, int lo, int hi) throws NumericException;

    default long parseFloorLiteral(@Nullable CharSequence timestampLiteral) throws NumericException {
        return timestampLiteral != null ? parseFloor(timestampLiteral, 0, timestampLiteral.length()) : Numbers.LONG_NULL;
    }

    default long parseFloorLiteral(@Nullable Utf8Sequence timestampLiteral) throws NumericException {
        return timestampLiteral != null ? parseFloor(timestampLiteral, 0, timestampLiteral.size()) : Numbers.LONG_NULL;
    }

    /**
     * Reads text as an implicit conversion to the driver's type reads it, trying in order an epoch number in the
     * driver's unit, a timestamp literal ({@link #parseFloorLiteral(CharSequence)}) and a PostgreSQL date form
     * ({@link SqlUtil#parsePGDate(CharSequence, TimestampDriver)}). {@link #implicitCast(CharSequence, int)} and the
     * conversions that read text that spells no timestamp as NULL share it.
     *
     * @return the timestamp, or Numbers.LONG_NULL for null text
     * @throws NumericException the flyweight, for text that spells no timestamp of the driver's type
     */
    default long parseImplicitCast(@Nullable CharSequence value) throws NumericException {
        if (value == null) {
            return Numbers.LONG_NULL;
        }
        try {
            return Numbers.parseLong(value);
        } catch (NumericException ignore) {
        }
        try {
            return parseFloorLiteral(value);
        } catch (NumericException ignore) {
        }
        return SqlUtil.parsePGDate(value, this);
    }

    /**
     * {@link #parseImplicitCast(CharSequence)} for VARCHAR text.
     */
    default long parseImplicitCast(@Nullable Utf8Sequence value) throws NumericException {
        if (value == null) {
            return Numbers.LONG_NULL;
        }
        try {
            return Numbers.parseLong(value);
        } catch (NumericException ignore) {
        }
        try {
            return parseFloorLiteral(value);
        } catch (NumericException ignore) {
        }
        return SqlUtil.parsePGDate(value, this);
    }

    void parseInterval(CharSequence input, int pos, int lim, short operation, LongList out) throws NumericException;

    long parsePartitionDirName(@NotNull CharSequence partitionName, int partitionBy, int lo, int hi);

    default long parseQuotedLiteral(@NotNull CharSequence quotedTimestampStr) throws NumericException {
        return parseFloor(quotedTimestampStr, 1, quotedTimestampStr.length() - 1);
    }

    long startOfDay(long now, int shiftDays);

    long toDate(long timestamp);

    long toHours(long timestamp);

    String toMSecString(long timestamp);

    long toMicros(long timestamp);

    long toNanos(long timestamp);

    long toNanosScale();

    long toSeconds(long timestamp);

    long toTimezone(long utcTimestamp, DateLocale locale, CharSequence timezone) throws NumericException;

    String toUSecString(long timestamp);

    long toUTC(long localTimestamp, TimeZoneRules zoneRules);

    long toUTC(long localTimestamp, DateLocale locale, CharSequence timezone) throws NumericException;

    void validateBounds(long timestamp);

    /**
     * Raises the error {@link #getTimestampSampler} raises for {@code interval} units of {@code timeUnit} at
     * {@code position}, without building the sampler: the bucket of a unit of a fixed size must fit a LONG, see
     * {@link #samplerBucket}, and the week, month and year samplers count the interval in INT, see
     * {@link #intSamplerInterval}.
     */
    default void validateTimestampSampler(long interval, char timeUnit, int position) throws SqlException {
        switch (timeUnit) {
            case 'n', 'U', 'T', 's', 'm', 'h', 'd' -> {
                // a nanosecond has no size on a microsecond timestamp, whose sampler divides the interval instead
                final long unitSize = from(1, timeUnit);
                if (unitSize > 0) {
                    samplerBucket(interval, unitSize, position);
                }
            }
            case 'w' -> {
                samplerBucket(interval, from(1, timeUnit), position);
                intSamplerInterval(interval, position);
            }
            case 'M', 'y' -> intSamplerInterval(interval, position);
            default -> throw SqlException.$(position, "unsupported interval qualifier");
        }
    }

    @FunctionalInterface
    interface PartitionAddMethod {
        long calculate(long timestamp, int increment);
    }

    @FunctionalInterface
    interface TimestampAddMethod {
        long add(long a, int b);
    }

    @FunctionalInterface
    interface TimestampCeilMethod {
        // returns exclusive ceiling for the give timestamp
        long ceil(long timestamp);
    }

    @FunctionalInterface
    interface TimestampDiffMethod {
        long diff(long a, long b);
    }

    @FunctionalInterface
    interface TimestampFloorMethod {
        long floor(long timestamp);
    }

    @FunctionalInterface
    interface TimestampFloorWithOriginMethod {
        /**
         * Floors the timestamp to a bucket of {@code stride} units on the grid of {@code origin}.
         * {@link Numbers#LONG_NULL} floors on the calendar grid. Any other value, the epoch included, is an origin: a
         * timestamp below it floors to it, and weeks start on its weekday.
         */
        long floor(long timestamp, int stride, long origin);
    }

    @FunctionalInterface
    interface TimestampFloorWithStrideMethod {
        long floor(long micros, int stride);
    }
}
