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

import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.groupby.MonthTimestampNanosSampler;
import io.questdb.griffin.engine.groupby.SimpleTimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.WeekTimestampNanosSampler;
import io.questdb.griffin.engine.groupby.YearTimestampNanosSampler;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateFunction;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.Clock;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.datetime.nanotime.NanosFormatFactory;
import io.questdb.std.datetime.nanotime.NanosFormatUtils;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import static io.questdb.cairo.PartitionBy.*;
import static io.questdb.cairo.TableUtils.DEFAULT_PARTITION_NAME;
import static io.questdb.std.datetime.DateLocaleFactory.EN_LOCALE;
import static io.questdb.std.datetime.TimeZoneRuleFactory.RESOLUTION_NANOS;
import static io.questdb.std.datetime.nanotime.NanosFormatUtils.*;

public class NanosTimestampDriver implements TimestampDriver {
    public static final TimestampDriver INSTANCE = new NanosTimestampDriver();
    public static final int MAX_NANO_YEAR = 2261;
    private static final DateFormat DEFAULT_FORMAT = new DateFormat() {
        @Override
        public void format(long datetime, @NotNull DateLocale locale, @Nullable CharSequence timeZoneName, @NotNull CharSink<?> sink) {
            sink.putAscii(DEFAULT_PARTITION_NAME);
        }

        @Override
        public int getColumnType() {
            return ColumnType.TIMESTAMP_NANO;
        }

        @Override
        public long parse(@NotNull CharSequence in, @NotNull DateLocale locale) {
            return parse(in, 0, in.length(), locale);
        }

        @Override
        public long parse(@NotNull CharSequence in, int lo, int hi, @NotNull DateLocale locale) {
            return 0;
        }
    };
    private static final long MAX_DESIGNATED_TIMESTAMP_MICROS = CommonUtils.MAX_TIMESTAMP / Nanos.MICRO_NANOS;
    private static final long MAX_NANOS_DATE = Long.MAX_VALUE / Nanos.MILLI_NANOS;
    private static final String MAX_NANO_TIMESTAMP_STR = "2261-12-31 23:59:59.999999999";
    private static final DateFormat PARTITION_DAY_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorDD, NanosFormatUtils.DAY_FORMAT);
    private static final DateFormat PARTITION_HOUR_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorHH, NanosFormatUtils.HOUR_FORMAT);
    private static final DateFormat PARTITION_MINUTE_10_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorMI10, NanosFormatUtils.MINUTE_FORMAT);
    private static final DateFormat PARTITION_MINUTE_15_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorMI15, NanosFormatUtils.MINUTE_FORMAT);
    private static final DateFormat PARTITION_MINUTE_20_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorMI20, NanosFormatUtils.MINUTE_FORMAT);
    private static final DateFormat PARTITION_MINUTE_30_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorMI30, NanosFormatUtils.MINUTE_FORMAT);
    private static final DateFormat PARTITION_MINUTE_5_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorMI5, NanosFormatUtils.MINUTE_FORMAT);
    private static final DateFormat PARTITION_MONTH_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorMM, NanosFormatUtils.MONTH_FORMAT);
    private static final DateFormat PARTITION_WEEK_FORMAT = new IsoWeekPartitionFormat();
    private static final DateFormat PARTITION_YEAR_FORMAT = new IsoDatePartitionFormat(NanosTimestampDriver::partitionFloorYYYY, NanosFormatUtils.YEAR_FORMAT);

    private final ColumnTypeConverter.Var2FixedConverter<CharSequence> converterStr2Timestamp = this::appendToMem;
    private final ColumnTypeConverter.Fixed2VarConverter converterTimestamp2Str = (addr, sink, unused1, unused2) -> append(addr, sink);
    private Clock clock = NanosecondClockImpl.INSTANCE;

    private NanosTimestampDriver() {
    }

    public static long floor(CharSequence value) throws NumericException {
        return INSTANCE.parseFloorLiteral(value);
    }

    public static long fromMicrosForDesignatedTimestamp(long micros) {
        if (Long.compareUnsigned(micros, MAX_DESIGNATED_TIMESTAMP_MICROS) > 0) {
            if (micros == Numbers.LONG_NULL) {
                return Numbers.LONG_NULL;
            }
            throw designatedTimestampOutOfBounds();
        }
        return micros * Nanos.MICRO_NANOS;
    }

    public static long parseDayTime(CharSequence seq, int lim, int pos, long ts, int dayRange, int dayDigits) throws NumericException {
        CommonUtils.checkChar(seq, pos++, lim, '-');
        int day = Numbers.parseInt(seq, pos, pos += dayDigits);
        CommonUtils.checkRange(day, 1, dayRange);
        if (CommonUtils.checkLen3(pos, lim)) {
            CommonUtils.checkChar(seq, pos++, lim, 'T');
            int hour = Numbers.parseInt(seq, pos, pos += 2);
            CommonUtils.checkRange(hour, 0, 23);
            if (CommonUtils.checkLen2(pos, lim)) {
                int min = Numbers.parseInt(seq, pos, pos += 2);
                CommonUtils.checkRange(min, 0, 59);
                if (CommonUtils.checkLen2(pos, lim)) {
                    int sec = Numbers.parseInt(seq, pos, pos += 2);
                    CommonUtils.checkRange(sec, 0, 59);
                    if (pos < lim && seq.charAt(pos) == '-') {
                        pos++;
                        // var len milli, micros and nanos
                        int nanoLim = pos + 9;
                        int nlim = Math.min(lim, nanoLim);
                        int nanos = 0;
                        for (; pos < nlim; pos++) {
                            char c = seq.charAt(pos);
                            if (c < '0' || c > '9') {
                                throw NumericException.instance();
                            }
                            nanos *= 10;
                            nanos += c - '0';
                        }
                        nanos *= CommonUtils.tenPow(nanoLim - pos);

                        ts += (day - 1) * Nanos.DAY_NANOS
                                + hour * Nanos.HOUR_NANOS
                                + min * Nanos.MINUTE_NANOS
                                + sec * Nanos.SECOND_NANOS
                                + nanos;
                    } else {
                        if (pos == lim) {
                            // seconds
                            ts += (day - 1) * Nanos.DAY_NANOS
                                    + hour * Nanos.HOUR_NANOS
                                    + min * Nanos.MINUTE_NANOS
                                    + sec * Nanos.SECOND_NANOS;
                        } else {
                            throw NumericException.instance();
                        }
                    }
                } else {
                    // minute
                    ts += (day - 1) * Nanos.DAY_NANOS
                            + hour * Nanos.HOUR_NANOS
                            + min * Nanos.MINUTE_NANOS;
                }
            } else {
                // year + month + day + hour
                ts += (day - 1) * Nanos.DAY_NANOS
                        + hour * Nanos.HOUR_NANOS;
            }
        } else {
            // year + month + day
            ts += (day - 1) * Nanos.DAY_NANOS;
        }
        return ts;
    }

    @Override
    public long add(long timestamp, char type, int stride) {
        return Nanos.addPeriod(timestamp, type, stride);
    }

    @Override
    public long addDays(long timestamp, int days) {
        return Nanos.addDays(timestamp, days);
    }

    @Override
    public long addMonths(long timestamp, int months) {
        return Nanos.addMonths(timestamp, months);
    }

    @Override
    public long addWeeks(long timestamp, int weeks) {
        return Nanos.addWeeks(timestamp, weeks);
    }

    @Override
    public long addYears(long timestamp, int years) {
        return Nanos.addYears(timestamp, years);
    }

    @Override
    public void append(CharSink<?> sink, long timestamp) {
        NanosFormatUtils.appendDateTimeNSec(sink, timestamp);
    }

    @Override
    public boolean append(long fixedAddr, CharSink<?> sink) {
        long value = Unsafe.getLong(fixedAddr);
        if (value != Numbers.LONG_NULL) {
            NanosFormatUtils.appendDateTimeNSec(sink, value);
            return true;
        }
        return false;
    }

    @Override
    public void appendToPGWireText(CharSink<?> sink, long timestamp) {
        NanosFormatUtils.PG_TIMESTAMP_FORMAT.format(timestamp, EN_LOCALE, null, sink);
    }

    @Override
    public void appendTypeToPlan(PlanSink sink) {
        sink.val("timestamp_ns");
    }

    @Override
    public long approxPartitionDuration(int partitionBy) {
        return switch (partitionBy) {
            case PartitionBy.HOUR -> Nanos.HOUR_NANOS;
            case MINUTE_5, MINUTE_10, MINUTE_15, MINUTE_20, MINUTE_30 ->
                    PartitionBy.getMinutes(partitionBy) * Nanos.MINUTE_NANOS;
            case PartitionBy.DAY -> Nanos.DAY_NANOS;
            case PartitionBy.WEEK -> Nanos.WEEK_NANOS;
            case PartitionBy.MONTH -> Nanos.MONTH_NANOS_APPROX;
            case PartitionBy.YEAR -> Nanos.YEAR_NANOS_NONLEAP;
            default -> throw new UnsupportedOperationException("unexpected partition by: " + partitionBy);
        };
    }

    @Override
    public long ceilFrom(long timestamp, int timestampType) {
        return timestampType == ColumnType.DATE ? fromDate(timestamp) : from(timestamp, timestampType);
    }

    @Override
    public long ceilYYYY(long timestamp) {
        return Nanos.ceilYYYY(timestamp);
    }

    @Override
    public long endOfDay(long start) {
        return start + Nanos.DAY_NANOS - 1;
    }

    @Override
    public Interval fixInterval(Interval interval, int intervalType) {
        if (intervalType == ColumnType.INTERVAL_TIMESTAMP_MICRO) {
            interval.of(CommonUtils.microsToNanos(interval.getLo()), CommonUtils.microsToNanos(interval.getHi()));
        }
        return interval;
    }

    @Override
    public long floorFrom(long timestamp, int timestampType) {
        return timestampType == ColumnType.DATE ? fromDate(timestamp) : from(timestamp, timestampType);
    }

    @Override
    public long floorYYYY(long timestamp) {
        return Nanos.floorYYYY(timestamp);
    }

    @Override
    public long from(long value, ChronoUnit unit) {
        switch (unit) {
            case NANOS:
                return value;
            case MICROS:
                return Math.multiplyExact(value, Nanos.MICRO_NANOS);
            case MILLIS:
                return Math.multiplyExact(value, Nanos.MILLI_NANOS);
            case SECONDS:
                return Math.multiplyExact(value, Nanos.SECOND_NANOS);
            default:
                Duration duration = unit.getDuration();
                long totalSeconds = Math.multiplyExact(duration.getSeconds(), value);
                long totalNanos = Math.multiplyExact(duration.getNano(), value);
                return Math.addExact(
                        Math.multiplyExact(totalSeconds, Nanos.SECOND_NANOS),
                        totalNanos
                );
        }
    }

    @Override
    public long from(Instant instant) {
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), Nanos.SECOND_NANOS), instant.getNano());
    }

    @Override
    public long from(long timestamp, int columnType) {
        if (ColumnType.isTimestampMicro(columnType)) {
            return CommonUtils.microsToNanos(timestamp);
        }
        return timestamp;
    }

    @Override
    public long from(long ts, byte unit) {
        if (ts == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }

        return switch (unit) {
            case CommonUtils.TIMESTAMP_UNIT_NANOS -> ts;
            case CommonUtils.TIMESTAMP_UNIT_MICROS -> Math.multiplyExact(ts, Nanos.MICRO_NANOS);
            case CommonUtils.TIMESTAMP_UNIT_MILLIS -> Math.multiplyExact(ts, Nanos.MILLI_NANOS);
            case CommonUtils.TIMESTAMP_UNIT_SECONDS -> Math.multiplyExact(ts, Nanos.SECOND_NANOS);
            case CommonUtils.TIMESTAMP_UNIT_MINUTES -> Math.multiplyExact(ts, Nanos.MINUTE_NANOS);
            case CommonUtils.TIMESTAMP_UNIT_HOURS -> Math.multiplyExact(ts, Nanos.HOUR_NANOS);
            default -> throw new UnsupportedOperationException();
        };
    }

    @Override
    public long fromDate(long date) {
        if (isNanosDate(date)) {
            return date * Nanos.MILLI_NANOS;
        }
        if (date == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        throw ImplicitCastException.inconvertibleValue(date, ColumnType.DATE, ColumnType.TIMESTAMP_NANO);
    }

    @Override
    public long fromDateChecked(long date) throws NumericException {
        if (isNanosDate(date)) {
            return date * Nanos.MILLI_NANOS;
        }
        if (date == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        throw NumericException.instance();
    }

    @Override
    public long fromDays(int days) {
        return days * Nanos.DAY_NANOS;
    }

    @Override
    public long fromHours(int hours) {
        return hours * Nanos.HOUR_NANOS;
    }

    @Override
    public long fromMicros(long micros) {
        return micros == Numbers.LONG_NULL ? Numbers.LONG_NULL : micros * Nanos.MICRO_NANOS;
    }

    @Override
    public long fromMillis(long millis) {
        return millis * Nanos.MILLI_NANOS;
    }

    @Override
    public long fromMinutes(int minutes) {
        return minutes * Nanos.MINUTE_NANOS;
    }

    @Override
    public long fromNanos(long nanos) {
        return nanos;
    }

    @Override
    public long fromSeconds(long seconds) {
        return seconds * Nanos.SECOND_NANOS;
    }

    @Override
    public long fromStr(CharSequence value, int tupleIndex, int fromType, int toType) {
        try {
            return parseFloorLiteral(value);
        } catch (NumericException e) {
            try {
                final long micros = MicrosTimestampDriver.INSTANCE.parseFloorLiteral(value);
                if (micros < 0 || micros > MAX_DESIGNATED_TIMESTAMP_MICROS) {
                    throw designatedTimestampOutOfBounds();
                }
            } catch (NumericException ignore) {
            }
            throw ImplicitCastException.inconvertibleValue(tupleIndex, value, fromType, toType);
        }
    }

    @Override
    public long fromWeeks(int weeks) {
        return weeks * Nanos.WEEK_NANOS;
    }

    @Override
    public TimestampAddMethod getAddMethod(char c) {
        return switch (c) {
            case 'n' -> Nanos::addNanos;
            case 'u', 'U' -> Nanos::addMicros;
            case 'T' -> Nanos::addMillis;
            case 's' -> Nanos::addSeconds;
            case 'm' -> Nanos::addMinutes;
            case 'H', 'h' -> // compatibility with sample by syntax
                    Nanos::addHours;
            case 'd' -> Nanos::addDays;
            case 'w' -> Nanos::addWeeks;
            case 'M' -> Nanos::addMonths;
            case 'y' -> Nanos::addYears;
            default -> null;
        };
    }

    @Override
    public int getCentury(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getCentury(timestamp);
    }

    @Override
    public ColumnTypeConverter.Var2FixedConverter<CharSequence> getConverterStr2Timestamp() {
        return converterStr2Timestamp;
    }

    @Override
    public ColumnTypeConverter.Fixed2VarConverter getConverterTimestamp2Str() {
        return converterTimestamp2Str;
    }

    @Override
    public int getDayOfMonth(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        int year = Nanos.getYear(timestamp);
        boolean leap = CommonUtils.isLeapYear(year);
        int month = Nanos.getMonthOfYear(timestamp, year, leap);
        return Nanos.getDayOfMonth(timestamp, year, month, leap);
    }

    @Override
    public int getDayOfWeek(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getDayOfWeek(timestamp);
    }

    @Override
    public int getDayOfWeekSundayFirst(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getDayOfWeekSundayFirst(timestamp);
    }

    @Override
    public int getDaysPerMonth(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        int year = Nanos.getYear(timestamp);
        boolean isLeap = CommonUtils.isLeapYear(year);
        int month = Nanos.getMonthOfYear(timestamp, year, isLeap);
        return CommonUtils.getDaysPerMonth(month, isLeap);
    }

    @Override
    public int getDecade(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getDecade(timestamp);
    }

    @Override
    public int getDow(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getDow(timestamp);
    }

    @Override
    public int getDoy(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getDoy(timestamp);
    }

    @Override
    public int getGKKHourInt() {
        return VectorAggregateFunction.GKK_NANO_HOUR_INT;
    }

    @Override
    public int getHourOfDay(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        if (timestamp > -1) {
            return (int) ((timestamp / Nanos.HOUR_NANOS) % CommonUtils.DAY_HOURS);
        } else {
            return CommonUtils.DAY_HOURS - 1 + (int) (((timestamp + 1) / Nanos.HOUR_NANOS) % CommonUtils.DAY_HOURS);
        }
    }

    @Override
    public IntervalConstant getIntervalConstantNull() {
        return IntervalConstant.TIMESTAMP_NANO_NULL;
    }

    @Override
    public int getIsoYear(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getIsoYear(timestamp);
    }

    @Override
    public long getMaxDesignatedTimestamp() {
        // validateBounds() caps a nano designated timestamp at CommonUtils.MAX_TIMESTAMP, but that
        // check was ineffective for positive values until it was fixed, so an existing table can
        // still hold rows above the ceiling. Stay conservative and report the long ceiling: it only
        // declines interval pruning, while a tighter value would prune those legacy rows away.
        return Long.MAX_VALUE;
    }

    @Override
    public long getMaxValidDesignatedTimestamp() {
        return CommonUtils.MAX_TIMESTAMP;
    }

    @Override
    public long getMaxUnitValue(char unit) {
        return switch (unit) {
            case 'n' -> Long.MAX_VALUE;
            case 'u', 'U' -> Long.MAX_VALUE / Nanos.MICRO_NANOS;
            case 'T' -> Long.MAX_VALUE / Nanos.MILLI_NANOS;
            case 's' -> Long.MAX_VALUE / Nanos.SECOND_NANOS;
            // from() narrows these four to int before scaling, so the narrowing caps them
            // whenever it bites before the multiply does
            case 'm' -> Math.min(Integer.MAX_VALUE, Long.MAX_VALUE / Nanos.MINUTE_NANOS);
            case 'H', 'h' -> Math.min(Integer.MAX_VALUE, Long.MAX_VALUE / Nanos.HOUR_NANOS);
            case 'd' -> Math.min(Integer.MAX_VALUE, Long.MAX_VALUE / Nanos.DAY_NANOS);
            case 'w' -> Math.min(Integer.MAX_VALUE, Long.MAX_VALUE / Nanos.WEEK_NANOS);
            default -> 0;
        };
    }

    @Override
    public int getMicrosOfMilli(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getMicrosOfMilli(timestamp);
    }

    @Override
    public int getMicrosOfSecond(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getMicrosOfSecond(timestamp);
    }

    @Override
    public int getMillennium(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getMillennium(timestamp);
    }

    @Override
    public int getMillisOfSecond(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getMillisOfSecond(timestamp);
    }

    @Override
    public int getMinuteOfHour(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        if (timestamp > -1) {
            return (int) ((timestamp / Nanos.MINUTE_NANOS) % CommonUtils.HOUR_MINUTES);
        } else {
            return CommonUtils.HOUR_MINUTES - 1 + (int) (((timestamp + 1) / Nanos.MINUTE_NANOS) % CommonUtils.HOUR_MINUTES);
        }
    }

    @Override
    public int getMonthOfYear(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        int year = Nanos.getYear(timestamp);
        boolean isLeap = CommonUtils.isLeapYear(year);
        return Nanos.getMonthOfYear(timestamp, year, isLeap);
    }

    @Override
    public int getNanosOfMicros(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getNanosOfMicros(timestamp);
    }

    @Override
    public int getNanosOfSecond(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getNanosOfSecond(timestamp);
    }

    @Override
    public PartitionAddMethod getPartitionAddMethod(int partitionBy) {
        return switch (partitionBy) {
            case DAY -> Nanos::addDays;
            case MONTH -> Nanos::addMonths;
            case YEAR -> Nanos::addYears;
            case HOUR -> Nanos::addHours;
            case WEEK -> Nanos::addWeeks;
            case MINUTE_5 -> (timestamp, increment) -> Nanos.addMinutes(timestamp, increment * 5);
            case MINUTE_10 -> (timestamp, increment) -> Nanos.addMinutes(timestamp, increment * 10);
            case MINUTE_15 -> (timestamp, increment) -> Nanos.addMinutes(timestamp, increment * 15);
            case MINUTE_20 -> (timestamp, increment) -> Nanos.addMinutes(timestamp, increment * 20);
            case MINUTE_30 -> (timestamp, increment) -> Nanos.addMinutes(timestamp, increment * 30);
            default -> null;
        };
    }

    @Override
    public TimestampCeilMethod getPartitionCeilMethod(int partitionBy) {
        return switch (partitionBy) {
            case DAY -> NanosTimestampDriver::partitionCeilDD;
            case MONTH -> NanosTimestampDriver::partitionCeilMM;
            case YEAR -> NanosTimestampDriver::partitionCeilYYYY;
            case HOUR -> NanosTimestampDriver::partitionCeilHH;
            case WEEK -> NanosTimestampDriver::partitionCeilWW;
            case MINUTE_5 -> NanosTimestampDriver::partitionCeilMI5;
            case MINUTE_10 -> NanosTimestampDriver::partitionCeilMI10;
            case MINUTE_15 -> NanosTimestampDriver::partitionCeilMI15;
            case MINUTE_20 -> NanosTimestampDriver::partitionCeilMI20;
            case MINUTE_30 -> NanosTimestampDriver::partitionCeilMI30;
            default -> null;
        };
    }

    @Override
    public DateFormat getPartitionDirFormatMethod(int partitionBy) {
        return switch (partitionBy) {
            case DAY -> PARTITION_DAY_FORMAT;
            case MONTH -> PARTITION_MONTH_FORMAT;
            case YEAR -> PARTITION_YEAR_FORMAT;
            case HOUR -> PARTITION_HOUR_FORMAT;
            case WEEK -> PARTITION_WEEK_FORMAT;
            case MINUTE_5 -> PARTITION_MINUTE_5_FORMAT;
            case MINUTE_10 -> PARTITION_MINUTE_10_FORMAT;
            case MINUTE_15 -> PARTITION_MINUTE_15_FORMAT;
            case MINUTE_20 -> PARTITION_MINUTE_20_FORMAT;
            case MINUTE_30 -> PARTITION_MINUTE_30_FORMAT;
            case NONE, NOT_APPLICABLE -> DEFAULT_FORMAT;
            default ->
                    throw new UnsupportedOperationException("partition by " + partitionBy + " does not have date format");
        };
    }

    @Override
    public TimestampFloorMethod getPartitionFloorMethod(int partitionBy) {
        return switch (partitionBy) {
            case DAY -> NanosTimestampDriver::partitionFloorDD;
            case WEEK -> NanosTimestampDriver::partitionFloorWW;
            case MONTH -> NanosTimestampDriver::partitionFloorMM;
            case YEAR -> NanosTimestampDriver::partitionFloorYYYY;
            case HOUR -> NanosTimestampDriver::partitionFloorHH;
            case MINUTE_5 -> NanosTimestampDriver::partitionFloorMI5;
            case MINUTE_10 -> NanosTimestampDriver::partitionFloorMI10;
            case MINUTE_15 -> NanosTimestampDriver::partitionFloorMI15;
            case MINUTE_20 -> NanosTimestampDriver::partitionFloorMI20;
            case MINUTE_30 -> NanosTimestampDriver::partitionFloorMI30;
            default -> null;
        };
    }

    @Override
    public long getPeriodBetween(char unit, long start, long end, int startType, int endType) {
        if (start == Numbers.LONG_NULL || end == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        start = from(start, startType);
        end = from(end, endType);
        return Nanos.getPeriodBetween(unit, start, end);
    }

    @Override
    public int getQuarter(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getQuarter(timestamp);
    }

    @Override
    public int getSecondOfMinute(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        if (timestamp > -1) {
            return (int) ((timestamp / Nanos.SECOND_NANOS) % 60);
        } else {
            return 59 + (int) (((timestamp + 1) / Nanos.SECOND_NANOS) % 60);
        }
    }

    @Override
    public int getTZRuleResolution() {
        return RESOLUTION_NANOS;
    }

    @Override
    public long getTicks() {
        return clock.getTicks();
    }

    @Override
    public TimestampCeilMethod getTimestampCeilMethod(char unit) {
        return switch (unit) {
            case 'd' -> Nanos::ceilDD;
            case 'M' -> Nanos::ceilMM;
            case 'y' -> Nanos::ceilYYYY;
            case 'w' -> Nanos::ceilWW;
            case 'h' -> Nanos::ceilHH;
            case 'm' -> Nanos::ceilMI;
            case 's' -> Nanos::ceilSS;
            case 'T' -> Nanos::ceilMS;
            case 'U' -> Nanos::ceilMC;
            case 'n' -> Nanos::ceilNS;
            default -> null;
        };
    }

    @Override
    public ConstantFunction getTimestampConstantNull() {
        return TimestampConstant.TIMESTAMP_NANO_NULL;
    }

    @Override
    public TimestampDateFormatFactory getTimestampDateFormatFactory() {
        return NanosFormatFactory.INSTANCE;
    }

    @Override
    public TimestampDiffMethod getTimestampDiffMethod(char type) {
        return switch (type) {
            case 'n' -> Nanos::getNanosBetween;
            case 'u' -> Nanos::getMicrosBetween;
            case 'T' -> Nanos::getMillisBetween;
            case 's' -> Nanos::getSecondsBetween;
            case 'm' -> Nanos::getMinutesBetween;
            case 'h' -> Nanos::getHoursBetween;
            case 'd' -> Nanos::getDaysBetween;
            case 'w' -> Nanos::getWeeksBetween;
            case 'M' -> Nanos::getMonthsBetween;
            case 'y' -> Nanos::getYearsBetween;
            default -> null;
        };
    }

    @Override
    public TimestampFloorMethod getTimestampFloorMethod(String unit) {
        return switch (unit) {
            case "century" -> Nanos::floorCentury;
            case "day" -> Nanos::floorDD;
            case "week" -> Nanos::floorDOW;
            case "decade" -> Nanos::floorDecade;
            case "hour" -> Nanos::floorHH;
            case "microsecond" -> Nanos::floorMC;
            case "minute" -> Nanos::floorMI;
            case "month" -> Nanos::floorMM;
            case "millisecond" -> Nanos::floorMS;
            case "nanosecond" -> Nanos::floorNS;
            case "millennium" -> Nanos::floorMillennium;
            case "quarter" -> Nanos::floorQuarter;
            case "second" -> Nanos::floorSS;
            case "year" -> Nanos::floorYYYY;
            default -> null;
        };
    }

    @Override
    public TimestampFloorWithOffsetMethod getTimestampFloorWithOffsetMethod(char unit) {
        return switch (unit) {
            case 'M' -> Nanos::floorMM;
            case 'y' -> Nanos::floorYYYY;
            case 'w' -> Nanos::floorWW;
            case 'd' -> Nanos::floorDD;
            case 'h' -> Nanos::floorHH;
            case 'm' -> Nanos::floorMI;
            case 's' -> Nanos::floorSS;
            case 'T' -> Nanos::floorMS;
            case 'U' -> Nanos::floorMC;
            case 'n' -> Nanos::floorNS;
            default -> null;
        };
    }

    @Override
    public TimestampFloorWithStrideMethod getTimestampFloorWithStrideMethod(String unit) {
        return switch (unit) {
            case "day" -> Nanos::floorDD;
            case "hour" -> Nanos::floorHH;
            case "microsecond" -> Nanos::floorMC;
            case "minute" -> Nanos::floorMI;
            case "month" -> Nanos::floorMM;
            case "millisecond" -> Nanos::floorMS;
            case "nanosecond" -> Nanos::floorNS;
            case "second" -> Nanos::floorSS;
            case "week" -> Nanos::floorWW;
            case "year" -> Nanos::floorYYYY;
            default -> null;
        };
    }

    @Override
    public TimestampSampler getTimestampSampler(long interval, char timeUnit, int position) throws SqlException {
        return switch (timeUnit) {
            case 'n' ->
                // nanos
                    new SimpleTimestampSampler(interval, ColumnType.TIMESTAMP_NANO);
            case 'U' ->
                // micros
                    new SimpleTimestampSampler(TimestampDriver.samplerBucket(interval, Nanos.MICRO_NANOS, position), ColumnType.TIMESTAMP_NANO);
            case 'T' ->
                // millis
                    new SimpleTimestampSampler(TimestampDriver.samplerBucket(interval, Nanos.MILLI_NANOS, position), ColumnType.TIMESTAMP_NANO);
            case 's' ->
                // seconds
                    new SimpleTimestampSampler(TimestampDriver.samplerBucket(interval, Nanos.SECOND_NANOS, position), ColumnType.TIMESTAMP_NANO);
            case 'm' ->
                // minutes
                    new SimpleTimestampSampler(TimestampDriver.samplerBucket(interval, Nanos.MINUTE_NANOS, position), ColumnType.TIMESTAMP_NANO);
            case 'h' ->
                // hours
                    new SimpleTimestampSampler(TimestampDriver.samplerBucket(interval, Nanos.HOUR_NANOS, position), ColumnType.TIMESTAMP_NANO);
            case 'd' ->
                // days
                    new SimpleTimestampSampler(TimestampDriver.samplerBucket(interval, Nanos.DAY_NANOS, position), ColumnType.TIMESTAMP_NANO);
            case 'w' -> {
                // weeks
                TimestampDriver.samplerBucket(interval, Nanos.WEEK_NANOS, position);
                yield new WeekTimestampNanosSampler(TimestampDriver.intSamplerInterval(interval, position));
            }
            case 'M' ->
                // months
                    new MonthTimestampNanosSampler(TimestampDriver.intSamplerInterval(interval, position));
            case 'y' ->
                // years
                    new YearTimestampNanosSampler(TimestampDriver.intSamplerInterval(interval, position));
            default -> throw SqlException.$(position, "unsupported interval qualifier");
        };
    }

    @Override
    public void validateTimestampSampler(long interval, char timeUnit, int position) throws SqlException {
        switch (timeUnit) {
            case 'n' -> {
            }
            case 'U' -> TimestampDriver.samplerBucket(interval, Nanos.MICRO_NANOS, position);
            case 'T' -> TimestampDriver.samplerBucket(interval, Nanos.MILLI_NANOS, position);
            case 's' -> TimestampDriver.samplerBucket(interval, Nanos.SECOND_NANOS, position);
            case 'm' -> TimestampDriver.samplerBucket(interval, Nanos.MINUTE_NANOS, position);
            case 'h' -> TimestampDriver.samplerBucket(interval, Nanos.HOUR_NANOS, position);
            case 'd' -> TimestampDriver.samplerBucket(interval, Nanos.DAY_NANOS, position);
            case 'w' -> {
                TimestampDriver.samplerBucket(interval, Nanos.WEEK_NANOS, position);
                TimestampDriver.intSamplerInterval(interval, position);
            }
            case 'M', 'y' -> TimestampDriver.intSamplerInterval(interval, position);
            default -> throw SqlException.$(position, "unsupported interval qualifier");
        }
    }

    @Override
    public int getTimestampType() {
        return ColumnType.TIMESTAMP_NANO;
    }

    @Override
    public CommonUtils.TimestampUnitConverter getTimestampUnitConverter(int srcTimestampType) {
        if (ColumnType.isTimestampMicro(srcTimestampType)) {
            return NanosTimestampDriver::fromMicrosForDesignatedTimestamp;
        }
        return null;
    }

    @Override
    public TimeZoneRules getTimezoneRules(@NotNull DateLocale locale, @NotNull CharSequence timezone) {
        try {
            return Nanos.getTimezoneRules(locale, timezone);
        } catch (NumericException e) {
            throw CairoException.critical(0).put("invalid timezone: ").put(timezone);
        }
    }

    @Override
    public int getWeek(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getWeek(timestamp);
    }

    @Override
    public int getYear(long timestamp) {
        if (timestamp == Numbers.LONG_NULL) {
            return Numbers.INT_NULL;
        }
        return Nanos.getYear(timestamp);
    }

    @Override
    public boolean inInterval(long value, int intervalType, Interval interval) {
        assert intervalType == ColumnType.INTERVAL_TIMESTAMP_NANO || intervalType == ColumnType.INTERVAL_TIMESTAMP_MICRO;
        long lo = interval.getLo();
        long hi = interval.getHi();
        if (intervalType == ColumnType.INTERVAL_TIMESTAMP_MICRO) {
            lo = CommonUtils.microsToNanos(lo);
            hi = CommonUtils.microsToNanos(hi);
        }
        return value >= lo && value <= hi;
    }

    @Override
    public long monthsBetween(long hi, long lo) {
        return Nanos.getMonthsBetween(hi, lo);
    }

    @Override
    public long parseAnyFormat(CharSequence token, int start, int len) throws NumericException {
        return NanosFormatUtils.tryParse(token, start, len);
    }

    @Override
    public long parseFloor(Utf8Sequence str, int lo, int hi) throws NumericException {
        long ts;
        if (hi - lo < 4) {
            throw NumericException.instance();
        }
        int p = lo;
        int year = Numbers.parseInt(str, p, p += 4);
        boolean l = CommonUtils.isLeapYear(year);
        if (CommonUtils.checkLen3(p, hi)) {
            CommonUtils.checkChar(str, p++, hi, '-');
            // Check for ISO week format: YYYY-Www[-D]
            if (p < hi && str.byteAt(p) == 'W') {
                return parseIsoWeekFloor(str, p, hi, year);
            }
            int month = Numbers.parseInt(str, p, p += 2);
            CommonUtils.checkRange(month, 1, 12);
            if (CommonUtils.checkLen3(p, hi)) {
                CommonUtils.checkChar(str, p++, hi, '-');
                int day = Numbers.parseInt(str, p, p += 2);
                CommonUtils.checkRange(day, 1, CommonUtils.getDaysPerMonth(month, l));
                if (CommonUtils.checkLen3(p, hi)) {
                    CommonUtils.checkSpecialChar(str, p++, hi);
                    int hour = Numbers.parseInt(str, p, p += 2);
                    CommonUtils.checkRange(hour, 0, 23);
                    if (CommonUtils.checkLen3(p, hi)) {
                        CommonUtils.checkChar(str, p++, hi, ':');
                        int min = Numbers.parseInt(str, p, p += 2);
                        CommonUtils.checkRange(min, 0, 59);
                        if (CommonUtils.checkLen3(p, hi)) {
                            CommonUtils.checkChar(str, p++, hi, ':');
                            int sec = Numbers.parseInt(str, p, p += 2);
                            CommonUtils.checkRange(sec, 0, 59);
                            if (p < hi && str.byteAt(p) == '.') {
                                p++;
                                // var len milli, micros and seconds
                                int nanoLim = p + 9;
                                int nlim = Math.min(hi, nanoLim);
                                int nano = 0;
                                for (; p < nlim; p++) {
                                    char c = (char) str.byteAt(p);
                                    if (Numbers.notDigit(c)) {
                                        // Timezone
                                        break;
                                    }
                                    nano *= 10;
                                    nano += c - '0';
                                }
                                nano *= CommonUtils.tenPow(nanoLim - p);
                                // micros
                                ts = Nanos.monthOfYearNanos(month, l)
                                        + (day - 1) * Nanos.DAY_NANOS
                                        + hour * Nanos.HOUR_NANOS
                                        + min * Nanos.MINUTE_NANOS
                                        + sec * Nanos.SECOND_NANOS
                                        + nano
                                        + checkTimezoneTail(str, p, hi);
                            } else {
                                // seconds
                                ts = Nanos.monthOfYearNanos(month, l)
                                        + (day - 1) * Nanos.DAY_NANOS
                                        + hour * Nanos.HOUR_NANOS
                                        + min * Nanos.MINUTE_NANOS
                                        + sec * Nanos.SECOND_NANOS
                                        + checkTimezoneTail(str, p, hi);
                            }
                        } else {
                            // minute
                            ts = Nanos.monthOfYearNanos(month, l)
                                    + (day - 1) * Nanos.DAY_NANOS
                                    + hour * Nanos.HOUR_NANOS
                                    + min * Nanos.MINUTE_NANOS;

                        }
                    } else {
                        // year + month + day + hour
                        ts = Nanos.monthOfYearNanos(month, l)
                                + (day - 1) * Nanos.DAY_NANOS
                                + hour * Nanos.HOUR_NANOS;

                    }
                } else {
                    // year + month + day
                    ts = Nanos.monthOfYearNanos(month, l)
                            + (day - 1) * Nanos.DAY_NANOS;
                }
            } else {
                // year + month
                ts = Nanos.monthOfYearNanos(month, l);
            }
        } else {
            // year
            ts = 0;
        }
        return addYearNanos(year, l, ts);
    }

    @Override
    public long parseFloor(CharSequence str, int lo, int hi) throws NumericException {
        long ts;
        if (hi - lo < 4) {
            throw NumericException.instance();
        }
        int p = lo;
        int year = Numbers.parseInt(str, p, p += 4);
        boolean l = CommonUtils.isLeapYear(year);
        if (CommonUtils.checkLen3(p, hi)) {
            CommonUtils.checkChar(str, p++, hi, '-');
            // Check for ISO week format: YYYY-Www[-D]
            if (p < hi && str.charAt(p) == 'W') {
                return parseIsoWeekFloor(str, p, hi, year);
            }
            int month = Numbers.parseInt(str, p, p += 2);
            CommonUtils.checkRange(month, 1, 12);
            if (CommonUtils.checkLen3(p, hi)) {
                CommonUtils.checkChar(str, p++, hi, '-');
                int day = Numbers.parseInt(str, p, p += 2);
                CommonUtils.checkRange(day, 1, CommonUtils.getDaysPerMonth(month, l));
                if (CommonUtils.checkLen3(p, hi)) {
                    CommonUtils.checkSpecialChar(str, p++, hi);
                    int hour = Numbers.parseInt(str, p, p += 2);
                    CommonUtils.checkRange(hour, 0, 23);
                    if (CommonUtils.checkLen3(p, hi)) {
                        CommonUtils.checkChar(str, p++, hi, ':');
                        int min = Numbers.parseInt(str, p, p += 2);
                        CommonUtils.checkRange(min, 0, 59);
                        if (CommonUtils.checkLen3(p, hi)) {
                            CommonUtils.checkChar(str, p++, hi, ':');
                            int sec = Numbers.parseInt(str, p, p += 2);
                            CommonUtils.checkRange(sec, 0, 59);
                            if (p < hi && str.charAt(p) == '.') {
                                p++;
                                // varlen milli, micros and nanos
                                int nanoLim = p + 9;
                                int nlim = Math.min(hi, nanoLim);
                                int nano = 0;
                                for (; p < nlim; p++) {
                                    char c = str.charAt(p);
                                    if (Numbers.notDigit(c)) {
                                        // Timezone
                                        break;
                                    }
                                    nano *= 10;
                                    nano += c - '0';
                                }
                                nano *= CommonUtils.tenPow(nanoLim - p);

                                // nanos
                                ts = Nanos.monthOfYearNanos(month, l)
                                        + (day - 1) * Nanos.DAY_NANOS
                                        + hour * Nanos.HOUR_NANOS
                                        + min * Nanos.MINUTE_NANOS
                                        + sec * Nanos.SECOND_NANOS
                                        + nano
                                        + checkTimezoneTail(str, p, hi);
                            } else {
                                // seconds
                                ts = Nanos.monthOfYearNanos(month, l)
                                        + (day - 1) * Nanos.DAY_NANOS
                                        + hour * Nanos.HOUR_NANOS
                                        + min * Nanos.MINUTE_NANOS
                                        + sec * Nanos.SECOND_NANOS
                                        + checkTimezoneTail(str, p, hi);
                            }
                        } else {
                            // minute
                            ts = Nanos.monthOfYearNanos(month, l)
                                    + (day - 1) * Nanos.DAY_NANOS
                                    + hour * Nanos.HOUR_NANOS
                                    + min * Nanos.MINUTE_NANOS;

                        }
                    } else {
                        // year + month + day + hour
                        ts = Nanos.monthOfYearNanos(month, l)
                                + (day - 1) * Nanos.DAY_NANOS
                                + hour * Nanos.HOUR_NANOS;

                    }
                } else {
                    // year + month + day
                    ts = Nanos.monthOfYearNanos(month, l)
                            + (day - 1) * Nanos.DAY_NANOS;
                }
            } else {
                // year + month
                ts = Nanos.monthOfYearNanos(month, l);
            }
        } else {
            // year
            ts = 0;
        }
        return addYearNanos(year, l, ts);
    }

    public void parseInterval(CharSequence input, int pos, int lim, short operation, LongList out) throws NumericException {
        if (lim - pos < 4) {
            throw NumericException.instance();
        }
        int p = pos;
        int year = Numbers.parseInt(input, p, p += 4);
        boolean l = CommonUtils.isLeapYear(year);
        if (CommonUtils.checkLen3(p, lim)) {
            CommonUtils.checkChar(input, p++, lim, '-');
            // Check for ISO week format: YYYY-Www[-D]
            if (p < lim && input.charAt(p) == 'W') {
                parseIsoWeekInterval(input, p, lim, year, operation, out);
                return;
            }
            int month = Numbers.parseInt(input, p, p += 2);
            CommonUtils.checkRange(month, 1, 12);
            if (CommonUtils.checkLen3(p, lim)) {
                CommonUtils.checkChar(input, p++, lim, '-');
                int day = Numbers.parseInt(input, p, p += 2);
                CommonUtils.checkRange(day, 1, CommonUtils.getDaysPerMonth(month, l));
                if (CommonUtils.checkLen3(p, lim)) {
                    CommonUtils.checkChar(input, p++, lim, 'T');
                    int hour = Numbers.parseInt(input, p, p += 2);
                    CommonUtils.checkRange(hour, 0, 23);
                    if (CommonUtils.checkLen3(p, lim)) {
                        CommonUtils.checkChar(input, p++, lim, ':');
                        int min = Numbers.parseInt(input, p, p += 2);
                        CommonUtils.checkRange(min, 0, 59);
                        if (CommonUtils.checkLen3(p, lim)) {
                            CommonUtils.checkChar(input, p++, lim, ':');
                            int sec = Numbers.parseInt(input, p, p += 2);
                            CommonUtils.checkRange(sec, 0, 59);
                            if (p < lim && input.charAt(p) == '.') {
                                p++;
                                // varlen milli, micros and nanos
                                int nanoLim = p + 9;
                                if (nanoLim < lim) {
                                    throw NumericException.instance();
                                }

                                int nanos = 0;
                                for (; p < lim; p++) {
                                    char c = input.charAt(p);
                                    if (c < '0' || c > '9') {
                                        throw NumericException.instance();
                                    }
                                    nanos *= 10;
                                    nanos += c - '0';
                                }
                                int remainingDigits = nanoLim - p;
                                nanos *= CommonUtils.tenPow(remainingDigits);
                                long baseTime = Nanos.yearNanos(year, l)
                                        + Nanos.monthOfYearNanos(month, l)
                                        + (day - 1) * Nanos.DAY_NANOS
                                        + hour * Nanos.HOUR_NANOS
                                        + min * Nanos.MINUTE_NANOS
                                        + sec * Nanos.SECOND_NANOS;
                                int rangeNanos = CommonUtils.tenPow(remainingDigits) - 1;
                                IntervalUtils.encodeInterval(baseTime + nanos,
                                        baseTime + nanos + rangeNanos,
                                        operation,
                                        out);
                            } else if (p == lim) {
                                // seconds
                                IntervalUtils.encodeInterval(Nanos.yearNanos(year, l)
                                                + Nanos.monthOfYearNanos(month, l)
                                                + (day - 1) * Nanos.DAY_NANOS
                                                + hour * Nanos.HOUR_NANOS
                                                + min * Nanos.MINUTE_NANOS
                                                + sec * Nanos.SECOND_NANOS,
                                        Nanos.yearNanos(year, l)
                                                + Nanos.monthOfYearNanos(month, l)
                                                + (day - 1) * Nanos.DAY_NANOS
                                                + hour * Nanos.HOUR_NANOS
                                                + min * Nanos.MINUTE_NANOS
                                                + sec * Nanos.SECOND_NANOS
                                                + 999999999,
                                        operation,
                                        out);
                            } else {
                                throw NumericException.instance();
                            }
                        } else {
                            // minute
                            IntervalUtils.encodeInterval(
                                    Nanos.yearNanos(year, l)
                                            + Nanos.monthOfYearNanos(month, l)
                                            + (day - 1) * Nanos.DAY_NANOS
                                            + hour * Nanos.HOUR_NANOS
                                            + min * Nanos.MINUTE_NANOS,
                                    Nanos.yearNanos(year, l)
                                            + Nanos.monthOfYearNanos(month, l)
                                            + (day - 1) * Nanos.DAY_NANOS
                                            + hour * Nanos.HOUR_NANOS
                                            + min * Nanos.MINUTE_NANOS
                                            + 59 * Nanos.SECOND_NANOS
                                            + 999999999,
                                    operation,
                                    out
                            );
                        }
                    } else {
                        // year + month + day + hour
                        IntervalUtils.encodeInterval(
                                Nanos.yearNanos(year, l)
                                        + Nanos.monthOfYearNanos(month, l)
                                        + (day - 1) * Nanos.DAY_NANOS
                                        + hour * Nanos.HOUR_NANOS,
                                Nanos.yearNanos(year, l)
                                        + Nanos.monthOfYearNanos(month, l)
                                        + (day - 1) * Nanos.DAY_NANOS
                                        + hour * Nanos.HOUR_NANOS
                                        + 59 * Nanos.MINUTE_NANOS
                                        + 59 * Nanos.SECOND_NANOS
                                        + 999999999,
                                operation,
                                out
                        );
                    }
                } else {
                    // year + month + day
                    IntervalUtils.encodeInterval(
                            Nanos.yearNanos(year, l)
                                    + Nanos.monthOfYearNanos(month, l)
                                    + (day - 1) * Nanos.DAY_NANOS,
                            Nanos.yearNanos(year, l)
                                    + Nanos.monthOfYearNanos(month, l)
                                    + (day - 1) * Nanos.DAY_NANOS
                                    + 23 * Nanos.HOUR_NANOS
                                    + 59 * Nanos.MINUTE_NANOS
                                    + 59 * Nanos.SECOND_NANOS
                                    + 999999999,
                            operation,
                            out
                    );
                }
            } else {
                // year + month
                IntervalUtils.encodeInterval(
                        Nanos.yearNanos(year, l) + Nanos.monthOfYearNanos(month, l),
                        Nanos.yearNanos(year, l)
                                + Nanos.monthOfYearNanos(month, l)
                                + (CommonUtils.getDaysPerMonth(month, l) - 1) * Nanos.DAY_NANOS
                                + 23 * Nanos.HOUR_NANOS
                                + 59 * Nanos.MINUTE_NANOS
                                + 59 * Nanos.SECOND_NANOS
                                + 999999999,
                        operation,
                        out
                );
            }
        } else {
            // year
            IntervalUtils.encodeInterval(
                    Nanos.yearNanos(year, l) + Nanos.monthOfYearNanos(1, l),
                    Nanos.yearNanos(year, l)
                            + Nanos.monthOfYearNanos(12, l)
                            + (CommonUtils.getDaysPerMonth(12, l) - 1) * Nanos.DAY_NANOS
                            + 23 * Nanos.HOUR_NANOS
                            + 59 * Nanos.MINUTE_NANOS
                            + 59 * Nanos.SECOND_NANOS
                            + 999999999,
                    operation,
                    out
            );
        }
    }

    /**
     * Parses ISO week date format: YYYY-Www[-D][THH:MM:SS...]
     *
     * @param str  input string
     * @param p    position at 'W'
     * @param hi   end of string
     * @param year the year already parsed
     * @return timestamp in nanoseconds for the start of the week/day/time
     */
    private static long parseIsoWeekFloor(CharSequence str, int p, int hi, int year) throws NumericException {
        // Skip 'W'
        p++;
        if (hi - p < 2) {
            throw NumericException.instance();
        }
        int week = Numbers.parseInt(str, p, p + 2);
        p += 2;
        CommonUtils.checkRange(week, 1, CommonUtils.getWeeks(year));

        // Calculate Monday of the week
        boolean leap = CommonUtils.isLeapYear(year);
        long ts = CommonUtils.getIsoYearDayOffset(year) * Nanos.DAY_NANOS
                + (week - 1) * Nanos.WEEK_NANOS;

        // Check for day-of-week (-D)
        if (p < hi && str.charAt(p) == '-') {
            p++;
            if (p >= hi) {
                throw NumericException.instance();
            }
            int dow = Numbers.parseInt(str, p, p + 1);
            p++;
            CommonUtils.checkRange(dow, 1, 7);
            ts += (dow - 1) * Nanos.DAY_NANOS;

            // Check for time part (T... or space)
            if (p < hi && (str.charAt(p) == 'T' || str.charAt(p) == ' ')) {
                p++;
                // Parse time: HH[:MM[:SS[.nnnnnnnnn]]]
                if (hi - p < 2) {
                    throw NumericException.instance();
                }
                int hour = Numbers.parseInt(str, p, p + 2);
                p += 2;
                CommonUtils.checkRange(hour, 0, 23);
                ts += hour * Nanos.HOUR_NANOS;

                if (CommonUtils.checkLen3(p, hi)) {
                    CommonUtils.checkChar(str, p++, hi, ':');
                    int min = Numbers.parseInt(str, p, p + 2);
                    p += 2;
                    CommonUtils.checkRange(min, 0, 59);
                    ts += min * Nanos.MINUTE_NANOS;

                    if (CommonUtils.checkLen3(p, hi)) {
                        CommonUtils.checkChar(str, p++, hi, ':');
                        int sec = Numbers.parseInt(str, p, p + 2);
                        p += 2;
                        CommonUtils.checkRange(sec, 0, 59);
                        ts += sec * Nanos.SECOND_NANOS;

                        if (p < hi && str.charAt(p) == '.') {
                            p++;
                            // varlen milli, micros, and nanos
                            int nanoLim = p + 9;
                            int nlim = Math.min(hi, nanoLim);
                            int nano = 0;
                            for (; p < nlim; p++) {
                                char c = str.charAt(p);
                                if (Numbers.notDigit(c)) {
                                    break;
                                }
                                nano *= 10;
                                nano += c - '0';
                            }
                            nano *= CommonUtils.tenPow(nanoLim - p);
                            ts += nano;
                        }
                    }
                }
            }
        }
        return addYearNanos(year, leap, ts);
    }

    /**
     * Parses ISO week date format for Utf8Sequence: YYYY-Www[-D][THH:MM:SS...]
     */
    private static long parseIsoWeekFloor(Utf8Sequence str, int p, int hi, int year) throws NumericException {
        // Skip 'W'
        p++;
        if (hi - p < 2) {
            throw NumericException.instance();
        }
        int week = Numbers.parseInt(str, p, p + 2);
        p += 2;
        CommonUtils.checkRange(week, 1, CommonUtils.getWeeks(year));

        // Calculate Monday of the week
        boolean leap = CommonUtils.isLeapYear(year);
        long ts = CommonUtils.getIsoYearDayOffset(year) * Nanos.DAY_NANOS
                + (week - 1) * Nanos.WEEK_NANOS;

        // Check for day-of-week (-D)
        if (p < hi && str.byteAt(p) == '-') {
            p++;
            if (p >= hi) {
                throw NumericException.instance();
            }
            int dow = Numbers.parseInt(str, p, p + 1);
            p++;
            CommonUtils.checkRange(dow, 1, 7);
            ts += (dow - 1) * Nanos.DAY_NANOS;

            // Check for time part (T... or space)
            if (p < hi && (str.byteAt(p) == 'T' || str.byteAt(p) == ' ')) {
                p++;
                // Parse time: HH[:MM[:SS[.nnnnnnnnn]]]
                if (hi - p < 2) {
                    throw NumericException.instance();
                }
                int hour = Numbers.parseInt(str, p, p + 2);
                p += 2;
                CommonUtils.checkRange(hour, 0, 23);
                ts += hour * Nanos.HOUR_NANOS;

                if (CommonUtils.checkLen3(p, hi)) {
                    CommonUtils.checkChar(str, p++, hi, ':');
                    int min = Numbers.parseInt(str, p, p + 2);
                    p += 2;
                    CommonUtils.checkRange(min, 0, 59);
                    ts += min * Nanos.MINUTE_NANOS;

                    if (CommonUtils.checkLen3(p, hi)) {
                        CommonUtils.checkChar(str, p++, hi, ':');
                        int sec = Numbers.parseInt(str, p, p + 2);
                        p += 2;
                        CommonUtils.checkRange(sec, 0, 59);
                        ts += sec * Nanos.SECOND_NANOS;

                        if (p < hi && str.byteAt(p) == '.') {
                            p++;
                            // varlen milli, micros, and nanos
                            int nanoLim = p + 9;
                            int nlim = Math.min(hi, nanoLim);
                            int nano = 0;
                            for (; p < nlim; p++) {
                                char c = (char) str.byteAt(p);
                                if (Numbers.notDigit(c)) {
                                    break;
                                }
                                nano *= 10;
                                nano += c - '0';
                            }
                            nano *= CommonUtils.tenPow(nanoLim - p);
                            ts += nano;
                        }
                    }
                }
            }
        }
        return addYearNanos(year, leap, ts);
    }

    /**
     * Parses ISO week interval format: YYYY-Www[-D][THH:MM:SS...]
     * Produces interval from start to end of the specified week/day/time.
     */
    private static void parseIsoWeekInterval(CharSequence input, int p, int lim, int year, short operation, LongList out) throws NumericException {
        // Skip 'W'
        p++;
        if (lim - p < 2) {
            throw NumericException.instance();
        }
        int week = Numbers.parseInt(input, p, p + 2);
        p += 2;
        CommonUtils.checkRange(week, 1, CommonUtils.getWeeks(year));

        // Calculate Monday of the week
        boolean leap = CommonUtils.isLeapYear(year);
        long mondayTs = Nanos.yearNanos(year, leap)
                + CommonUtils.getIsoYearDayOffset(year) * Nanos.DAY_NANOS
                + (week - 1) * Nanos.WEEK_NANOS;

        if (p < lim && input.charAt(p) == '-') {
            p++;
            if (p >= lim) {
                throw NumericException.instance();
            }
            int dow = Numbers.parseInt(input, p, p + 1);
            p++;
            CommonUtils.checkRange(dow, 1, 7);
            long dayStart = mondayTs + (dow - 1) * Nanos.DAY_NANOS;

            if (p < lim && (input.charAt(p) == 'T' || input.charAt(p) == ' ')) {
                p++;
                // Parse time part with interval range
                if (lim - p < 2) {
                    throw NumericException.instance();
                }
                int hour = Numbers.parseInt(input, p, p + 2);
                p += 2;
                CommonUtils.checkRange(hour, 0, 23);

                if (CommonUtils.checkLen3(p, lim)) {
                    CommonUtils.checkChar(input, p++, lim, ':');
                    int min = Numbers.parseInt(input, p, p + 2);
                    p += 2;
                    CommonUtils.checkRange(min, 0, 59);

                    if (CommonUtils.checkLen3(p, lim)) {
                        CommonUtils.checkChar(input, p++, lim, ':');
                        int sec = Numbers.parseInt(input, p, p + 2);
                        p += 2;
                        CommonUtils.checkRange(sec, 0, 59);

                        if (p < lim && input.charAt(p) == '.') {
                            p++;
                            // varlen milli, micros, and nanos
                            int nanoLim = p + 9;
                            if (nanoLim < lim) {
                                throw NumericException.instance();
                            }

                            int nanos = 0;
                            for (; p < lim; p++) {
                                char c = input.charAt(p);
                                if (c < '0' || c > '9') {
                                    throw NumericException.instance();
                                }
                                nanos *= 10;
                                nanos += c - '0';
                            }
                            int remainingDigits = nanoLim - p;
                            nanos *= CommonUtils.tenPow(remainingDigits);

                            long baseTime = dayStart
                                    + hour * Nanos.HOUR_NANOS
                                    + min * Nanos.MINUTE_NANOS
                                    + sec * Nanos.SECOND_NANOS;
                            int rangeNanos = CommonUtils.tenPow(remainingDigits) - 1;
                            IntervalUtils.encodeInterval(baseTime + nanos, baseTime + nanos + rangeNanos, operation, out);
                        } else if (p == lim) {
                            // seconds
                            IntervalUtils.encodeInterval(
                                    dayStart + hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS + sec * Nanos.SECOND_NANOS,
                                    dayStart + hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS + sec * Nanos.SECOND_NANOS + 999999999,
                                    operation, out);
                        } else {
                            throw NumericException.instance();
                        }
                    } else {
                        // minute
                        IntervalUtils.encodeInterval(
                                dayStart + hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS,
                                dayStart + hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS + 59 * Nanos.SECOND_NANOS + 999999999,
                                operation, out);
                    }
                } else {
                    // hour only
                    IntervalUtils.encodeInterval(
                            dayStart + hour * Nanos.HOUR_NANOS,
                            dayStart + hour * Nanos.HOUR_NANOS + 59 * Nanos.MINUTE_NANOS + 59 * Nanos.SECOND_NANOS + 999999999,
                            operation, out);
                }
            } else if (p == lim) {
                // Entire day
                IntervalUtils.encodeInterval(dayStart, dayStart + Nanos.DAY_NANOS - 1, operation, out);
            } else {
                throw NumericException.instance();
            }
        } else if (p == lim) {
            // No day specified - entire week (Mon 00:00:00 to Sun 23:59:59.999999999)
            IntervalUtils.encodeInterval(mondayTs, mondayTs + 7 * Nanos.DAY_NANOS - 1, operation, out);
        } else {
            throw NumericException.instance();
        }
    }

    @Override
    public long parsePartitionDirName(@NotNull CharSequence partitionName, int partitionBy, int lo, int hi) {
        CharSequence fmtStr;
        try {
            DateFormat fmtMethod;
            fmtStr = switch (partitionBy) {
                case DAY -> {
                    fmtMethod = PARTITION_DAY_FORMAT;
                    yield CommonUtils.DAY_PATTERN;
                }
                case MONTH -> {
                    fmtMethod = PARTITION_MONTH_FORMAT;
                    yield CommonUtils.MONTH_PATTERN;
                }
                case YEAR -> {
                    fmtMethod = PARTITION_YEAR_FORMAT;
                    yield CommonUtils.YEAR_PATTERN;
                }
                case HOUR -> {
                    fmtMethod = PARTITION_HOUR_FORMAT;
                    yield CommonUtils.HOUR_PATTERN;
                }
                case WEEK -> {
                    fmtMethod = PARTITION_WEEK_FORMAT;
                    yield CommonUtils.WEEK_PATTERN;
                }
                case MINUTE_5 -> {
                    fmtMethod = PARTITION_MINUTE_5_FORMAT;
                    yield CommonUtils.MINUTE_PATTERN;
                }
                case MINUTE_10 -> {
                    fmtMethod = PARTITION_MINUTE_10_FORMAT;
                    yield CommonUtils.MINUTE_PATTERN;
                }
                case MINUTE_15 -> {
                    fmtMethod = PARTITION_MINUTE_15_FORMAT;
                    yield CommonUtils.MINUTE_PATTERN;
                }
                case MINUTE_20 -> {
                    fmtMethod = PARTITION_MINUTE_20_FORMAT;
                    yield CommonUtils.MINUTE_PATTERN;
                }
                case MINUTE_30 -> {
                    fmtMethod = PARTITION_MINUTE_30_FORMAT;
                    yield CommonUtils.MINUTE_PATTERN;
                }
                case NONE, NOT_APPLICABLE -> {
                    fmtMethod = DEFAULT_FORMAT;
                    yield partitionName;
                }
                default ->
                        throw new UnsupportedOperationException("partition by " + partitionBy + " does not have date format");
            };
            int limit = fmtStr.length();
            if (hi < 0) {
                if (PartitionBy.isMinutePartitioned(partitionBy)) {
                    return parseMinutePartitionName(partitionName, lo, partitionBy, fmtMethod);
                }
                // Automatic partition name trimming.
                hi = lo + Math.min(limit, partitionName.length());
            }
            if (hi - lo < limit) {
                throw TimestampDriver.expectedPartitionDirNameFormatCairoException(partitionName, lo, hi, partitionBy);
            }
            return fmtMethod.parse(partitionName, lo, hi, EN_LOCALE);
        } catch (NumericException e) {
            if (partitionBy == PartitionBy.WEEK) {
                // maybe the user used a timestamp, or a date, string.
                int localLimit = CommonUtils.DAY_PATTERN.length();
                try {
                    // trim to the lowest precision needed and get the timestamp
                    // convert timestamp to first day of the week
                    return Nanos.floorDOW(DAY_FORMAT.parse(partitionName, 0, localLimit, EN_LOCALE));
                } catch (NumericException ignore) {
                    throw TimestampDriver.expectedPartitionDirNameFormatCairoException(partitionName, 0, Math.min(partitionName.length(), localLimit), partitionBy);
                }
            }
            throw TimestampDriver.expectedPartitionDirNameFormatCairoException(partitionName, lo, hi, partitionBy);
        }
    }

    @TestOnly
    public void setTicker(Clock clock) {
        this.clock = clock;
    }

    @Override
    public long startOfDay(long now, int shiftDays) {
        return Nanos.floorDD(Nanos.addDays(now, shiftDays));
    }

    @Override
    public long toDate(long timestamp) {
        return timestamp == Numbers.LONG_NULL ? Numbers.LONG_NULL : timestamp / Nanos.MILLI_NANOS;
    }

    @Override
    public long toHours(long timestamp) {
        return timestamp == Numbers.LONG_NULL ? Numbers.LONG_NULL : timestamp / Nanos.HOUR_NANOS;
    }

    @Override
    public String toMSecString(long timestamp) {
        return Nanos.toString(timestamp);
    }

    @Override
    public long toMicros(long timestamp) {
        return timestamp == Numbers.LONG_NULL ? Numbers.LONG_NULL : timestamp / Nanos.MICRO_NANOS;
    }

    @Override
    public long toNanos(long timestamp) {
        return timestamp;
    }

    @Override
    public long toNanosScale() {
        return 1;
    }

    @Override
    public long toSeconds(long timestamp) {
        return timestamp == Numbers.LONG_NULL ? Numbers.LONG_NULL : timestamp / Nanos.SECOND_NANOS;
    }

    @Override
    public long toTimezone(long utcTimestamp, DateLocale locale, CharSequence timezone) throws NumericException {
        return Nanos.toTimezone(utcTimestamp, locale, timezone);
    }

    @Override
    public String toUSecString(long nanos) {
        return Nanos.toUSecString(nanos);
    }

    @Override
    public long toUTC(long localTimestamp, TimeZoneRules zoneRules) {
        return Nanos.toUTC(localTimestamp, zoneRules);
    }

    @Override
    public long toUTC(long localTimestamp, DateLocale locale, CharSequence timezone) throws NumericException {
        return Nanos.toUTC(localTimestamp, locale, timezone);
    }

    @Override
    public void validateBounds(long timestamp) {
        // A negative timestamp is a huge unsigned value, so this single comparison routes both
        // negatives and out-of-range positives into the slow path.
        if (Long.compareUnsigned(timestamp, CommonUtils.MAX_TIMESTAMP) > 0) {
            validateBounds0(timestamp);
        }
    }

    /**
     * Parses a sub-hour partition name a user wrote: any time within the partition picks it, written
     * as a directory name, 2024-01-01T0917, or as a timestamp, 2024-01-01T09:17[:33.5].
     */
    private long parseMinutePartitionName(CharSequence name, int lo, int partitionBy, DateFormat dirFormat) {
        final int len = name.length();
        final int hourEnd = lo + CommonUtils.HOUR_PATTERN.length();
        final boolean isTimestamp = len > hourEnd && name.charAt(hourEnd) == ':';
        final int hi = isTimestamp ? len : lo + Math.min(CommonUtils.MINUTE_PATTERN.length(), len - lo);
        try {
            final long timestamp;
            if (isTimestamp) {
                timestamp = parseFloor(name, lo, hi);
            } else {
                if (hi - lo < CommonUtils.MINUTE_PATTERN.length()) {
                    throw NumericException.instance();
                }
                timestamp = dirFormat.parse(name, lo, hi, EN_LOCALE);
            }
            return getPartitionFloorMethod(partitionBy).floor(timestamp);
        } catch (NumericException e) {
            throw TimestampDriver.expectedPartitionDirNameFormatCairoException(name, lo, hi, partitionBy);
        }
    }

    private static long addYearNanos(int year, boolean isLeap, long nanos) throws NumericException {
        if (year > 1677 && year < 2262) {
            return Nanos.yearNanos(year, isLeap) + nanos;
        }
        if (year < 1677 || year > 2262) {
            throw NumericException.instance();
        }
        final long yearNanos;
        if (year == 1677) {
            yearNanos = Nanos.yearNanos(1678, false);
            nanos -= 365 * Nanos.DAY_NANOS;
        } else {
            yearNanos = Nanos.yearNanos(year, isLeap);
        }
        if (nanos < 0 && yearNanos <= Long.MIN_VALUE - nanos
                || nanos > 0 && yearNanos > Long.MAX_VALUE - nanos) {
            throw NumericException.instance();
        }
        return yearNanos + nanos;
    }

    private static long checkTimezoneTail(CharSequence seq, int p, int lim) throws NumericException {
        if (lim == p) {
            return 0;
        }

        if (lim - p < 2) {
            CommonUtils.checkChar(seq, p, lim, 'Z');
            return 0;
        }

        if (lim - p > 2) {
            int tzSign = CommonUtils.parseSign(seq.charAt(p++));
            int hour = Numbers.parseInt(seq, p, p += 2);
            CommonUtils.checkRange(hour, 0, 23);

            if (lim - p == 3) {
                // Optional : separator between hours and mins in timezone
                CommonUtils.checkChar(seq, p++, lim, ':');
            }

            if (CommonUtils.checkLenStrict(p, lim)) {
                int min = Numbers.parseInt(seq, p, p + 2);
                CommonUtils.checkRange(min, 0, 59);
                return tzSign * (hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS);
            } else {
                return tzSign * (hour * Nanos.HOUR_NANOS);
            }
        }
        throw NumericException.instance();
    }

    private static long checkTimezoneTail(Utf8Sequence seq, int p, int lim) throws NumericException {
        if (lim == p) {
            return 0;
        }

        if (lim - p < 2) {
            CommonUtils.checkChar(seq, p, lim, 'Z');
            return 0;
        }

        if (lim - p > 2) {
            int tzSign = CommonUtils.parseSign((char) seq.byteAt(p++));
            int hour = Numbers.parseInt(seq, p, p += 2);
            CommonUtils.checkRange(hour, 0, 23);

            if (lim - p == 3) {
                // Optional : separator between hours and mins in timezone
                CommonUtils.checkChar(seq, p++, lim, ':');
            }

            if (CommonUtils.checkLenStrict(p, lim)) {
                int min = Numbers.parseInt(seq, p, p + 2);
                CommonUtils.checkRange(min, 0, 59);
                return tzSign * (hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS);
            } else {
                return tzSign * (hour * Nanos.HOUR_NANOS);
            }
        }
        throw NumericException.instance();
    }

    private static CairoException designatedTimestampOutOfBounds() {
        return CairoException.nonCritical().put("designated timestamp_ns before 1970-01-01 and beyond ").put(MAX_NANO_TIMESTAMP_STR).put(" is not allowed");
    }

    /**
     * Whether a DATE, not NULL, lies within the range of TIMESTAMP_NS.
     */
    private static boolean isNanosDate(long date) {
        return date >= -MAX_NANOS_DATE && date <= MAX_NANOS_DATE;
    }

    private static long partitionCeilDD(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.ceilDD(Math.max(nanos, 0));
    }

    private static long partitionCeilHH(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.ceilHH(Math.max(nanos, 0));
    }

    private static long partitionCeilMI(long nanos, int minutes) {
        // Designated timestamp can't be negative.
        return Nanos.floorMI(Math.max(nanos, 0), minutes) + minutes * Nanos.MINUTE_NANOS;
    }

    private static long partitionCeilMI10(long nanos) {
        return partitionCeilMI(nanos, 10);
    }

    private static long partitionCeilMI15(long nanos) {
        return partitionCeilMI(nanos, 15);
    }

    private static long partitionCeilMI20(long nanos) {
        return partitionCeilMI(nanos, 20);
    }

    private static long partitionCeilMI30(long nanos) {
        return partitionCeilMI(nanos, 30);
    }

    private static long partitionCeilMI5(long nanos) {
        return partitionCeilMI(nanos, 5);
    }

    private static long partitionCeilMM(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.ceilMM(Math.max(nanos, 0));
    }

    private static long partitionCeilWW(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.ceilWW(Math.max(nanos, 0));
    }

    private static long partitionCeilYYYY(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.ceilYYYY(Math.max(nanos, 0));
    }

    private static long partitionFloorDD(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.floorDD(Math.max(nanos, 0));
    }

    private static long partitionFloorHH(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.floorHH(Math.max(nanos, 0));
    }

    private static long partitionFloorMI(long nanos, int minutes) {
        // Designated timestamp can't be negative.
        return Nanos.floorMI(Math.max(nanos, 0), minutes);
    }

    private static long partitionFloorMI10(long nanos) {
        return partitionFloorMI(nanos, 10);
    }

    private static long partitionFloorMI15(long nanos) {
        return partitionFloorMI(nanos, 15);
    }

    private static long partitionFloorMI20(long nanos) {
        return partitionFloorMI(nanos, 20);
    }

    private static long partitionFloorMI30(long nanos) {
        return partitionFloorMI(nanos, 30);
    }

    private static long partitionFloorMI5(long nanos) {
        return partitionFloorMI(nanos, 5);
    }

    private static long partitionFloorMM(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.floorMM(Math.max(nanos, 0));
    }

    private static long partitionFloorWW(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.floorWW(Math.max(nanos, 0));
    }

    private static long partitionFloorYYYY(long nanos) {
        // Designated timestamp can't be negative.
        return Nanos.floorYYYY(Math.max(nanos, 0));
    }

    private static void validateBounds0(long timestamp) {
        if (timestamp == Long.MIN_VALUE) {
            throw CairoException.nonCritical().put("designated timestamp column cannot be NULL");
        }
        if (timestamp < TableWriter.TIMESTAMP_EPOCH || timestamp > CommonUtils.MAX_TIMESTAMP) {
            throw designatedTimestampOutOfBounds();
        }
    }

    public static class IsoDatePartitionFormat implements DateFormat {
        private final DateFormat baseFormat;
        private final TimestampFloorMethod floorMethod;

        public IsoDatePartitionFormat(TimestampFloorMethod floorMethod, DateFormat baseFormat) {
            this.floorMethod = floorMethod;
            this.baseFormat = baseFormat;
        }

        @Override
        public void format(long timestamp, @NotNull DateLocale locale, @Nullable CharSequence timeZoneName, @NotNull CharSink<?> sink) {
            long overspill = timestamp - floorMethod.floor(timestamp);

            if (overspill > 0) {
                DAY_FORMAT.format(timestamp, locale, timeZoneName, sink);
                long time = timestamp - (timestamp / Nanos.DAY_NANOS) * Nanos.DAY_NANOS;

                if (time > 0) {
                    int hour = (int) (time / Nanos.HOUR_NANOS);
                    int minute = (int) ((time % Nanos.HOUR_NANOS) / Nanos.MINUTE_NANOS);
                    int second = (int) ((time % Nanos.MINUTE_NANOS) / Nanos.SECOND_NANOS);
                    int milliNanos = (int) (time % Nanos.SECOND_NANOS);

                    sink.putAscii('T');
                    append0(sink, hour);

                    if (minute > 0 || second > 0 || milliNanos > 0) {
                        append0(sink, minute);
                        append0(sink, second);

                        if (milliNanos > 0) {
                            sink.putAscii('-');
                            append00000000(sink, milliNanos);
                        }
                    }
                }
            } else {
                baseFormat.format(timestamp, locale, timeZoneName, sink);
            }
        }

        @Override
        public int getColumnType() {
            return ColumnType.TIMESTAMP_NANO;
        }

        @Override
        public long parse(@NotNull CharSequence in, @NotNull DateLocale locale) throws NumericException {
            return parse(in, 0, in.length(), locale);
        }

        @Override
        public long parse(@NotNull CharSequence in, int lo, int hi, @NotNull DateLocale locale) throws NumericException {
            long ts;
            if (hi - lo < 4 || hi - lo > 28) {
                throw NumericException.instance();
            }
            int p = lo;
            int year = Numbers.parseInt(in, p, p += 4);
            boolean l = CommonUtils.isLeapYear(year);
            if (CommonUtils.checkLen2(p, hi)) {
                CommonUtils.checkChar(in, p++, hi, '-');
                int month = Numbers.parseInt(in, p, p += 2);
                CommonUtils.checkRange(month, 1, 12);
                if (CommonUtils.checkLen2(p, hi)) {
                    int dayRange = CommonUtils.getDaysPerMonth(month, l);
                    ts = Nanos.yearNanos(year, l) + Nanos.monthOfYearNanos(month, l);
                    ts = parseDayTime(in, hi, p, ts, dayRange, 2);
                } else {
                    // year + month
                    ts = (Nanos.yearNanos(year, l) + Nanos.monthOfYearNanos(month, l));
                }
            } else {
                // year
                ts = (Nanos.yearNanos(year, l) + Nanos.monthOfYearNanos(1, l));
            }
            return ts;
        }
    }

    public static class IsoWeekPartitionFormat implements DateFormat {

        @Override
        public void format(long timestamp, @NotNull DateLocale locale, @Nullable CharSequence timeZoneName, @NotNull CharSink<?> sink) {
            long weekTime = timestamp - NanosTimestampDriver.partitionFloorWW(timestamp);
            WEEK_FORMAT.format(timestamp, locale, timeZoneName, sink);

            if (weekTime > 0) {
                int dayOfWeek = (int) (weekTime / Nanos.DAY_NANOS) + 1;
                int hour = (int) ((weekTime % Nanos.DAY_NANOS) / Nanos.HOUR_NANOS);
                int minute = (int) ((weekTime % Nanos.HOUR_NANOS) / Nanos.MINUTE_NANOS);
                int second = (int) ((weekTime % Nanos.MINUTE_NANOS) / Nanos.SECOND_NANOS);
                int milliNanos = (int) (weekTime % Nanos.SECOND_NANOS);

                sink.putAscii('-');
                sink.put(dayOfWeek);

                if (hour > 0 || minute > 0 || second > 0 || milliNanos > 0) {
                    sink.putAscii('T');
                    append0(sink, hour);

                    if (minute > 0 || second > 0 || milliNanos > 0) {
                        append0(sink, minute);
                        append0(sink, second);

                        if (milliNanos > 0) {
                            sink.putAscii('-');
                            append00000000(sink, milliNanos);
                        }
                    }
                }
            }
        }

        @Override
        public int getColumnType() {
            return ColumnType.TIMESTAMP_NANO;
        }

        @Override
        public long parse(@NotNull CharSequence in, @NotNull DateLocale locale) throws NumericException {
            return parse(in, 0, in.length(), locale);
        }

        @Override
        public long parse(@NotNull CharSequence in, int lo, int hi, @NotNull DateLocale locale) throws NumericException {
            long baseTs = WEEK_FORMAT.parse(in, lo, lo + 8, locale);
            lo += 8;
            if (lo < hi) {
                return parseDayTime(in, hi, lo, baseTs, 7, 1);
            }
            return baseTs;
        }
    }
}
