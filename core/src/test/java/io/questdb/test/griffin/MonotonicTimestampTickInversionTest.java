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

package io.questdb.test.griffin;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TickCalendarService;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.view.ViewCompilerJob;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.date.TimestampAddFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampAddWithTimezoneFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampCeilFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampFloorFromOffsetFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampFloorFromOffsetUtcFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampFloorFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampFloorOffsetFunction;
import io.questdb.griffin.engine.functions.date.ToTimezoneTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.date.ToUTCTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.math.SubTimestampFunctionFactory;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.TimeZoneRulesMillis;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.datetime.nanotime.NanosFormatUtils;
import io.questdb.std.datetime.nanotime.TimeZoneRulesNanos;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cutlass.http.HttpQueryTestBuilder;
import io.questdb.test.cutlass.http.HttpServerConfigurationBuilder;
import io.questdb.test.cutlass.http.TestHttpClient;
import io.questdb.test.griffin.model.TickExprEngineJobTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneOffsetTransitionRule;
import java.time.zone.ZoneRules;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * g(ts) IN a TICK literal with a date variable, where g is a chain of monotonic functions of the
 * designated timestamp, resolves the literal when the scan opens and maps its intervals back onto
 * the timestamp. Where every function of the chain maps any intervals back exactly, the scan
 * selects exactly the rows that the predicate holds for, and the query keeps no row filter, so it
 * keeps the paths that need none: count() from the size of the intervals, vectorized aggregates
 * and a plain LIMIT. timestamp_floor(), date_trunc(), timestamp_ceil(), dateadd() by a fixed unit,
 * the addition of a constant, to_timezone() and to_utc() in any zone, dateadd() by a fixed unit in
 * any zone, timestamp_floor() by a fixed unit to the local time of a named zone, and a cast that
 * widens the timestamp do, also where the clocks change; dateadd() by months, timestamp_floor() by
 * months in a zone, with an offset or to UTC, and a cast that narrows the timestamp do not.
 * <p>
 * Each test compares the rows with those that in() selects row by row for the same predicate on
 * ts2, a copy of the timestamp that is not designated.
 */
public class MonotonicTimestampTickInversionTest extends AbstractCairoTest {
    // the times around a change of the clocks that a test runs at, in minutes after the change
    private static final long[] DST_CLOCK_OFFSETS_MINUTES = {-12 * 60, -90, -30, 30, 90, 12 * 60, 24 * 60};
    private static final String[] DST_LITERALS = {
            "$today",
            "$yesterday",
            "$tomorrow",
            "$now",
            "$now - 1h..$now",
            "$now - 3h..$now + 1h",
            "$today..$now",
            "$todayT00:30;3h",
            "$todayT01:30;15m",
            "$todayT02:30;15m",
            "$todayT[01:15,01:45];10m",
            "$todayT23:30;1h",
            "[$yesterday..$tomorrow]T01:30;1h",
            "$today#Sun",
            "$today@Europe/London",
            "$today + 90m..$today + 150m"
    };
    // a zone and a UTC instant at which its clocks change
    private static final String[][] DST_TRANSITIONS = {
            // 01:00 to 02:00, and 02:00 back to 01:00
            {"Europe/London", "2024-03-31T01:00:00.000000Z"},
            {"Europe/London", "2024-10-27T01:00:00.000000Z"},
            {"America/New_York", "2024-03-10T07:00:00.000000Z"},
            {"America/New_York", "2024-11-03T06:00:00.000000Z"},
            // the southern hemisphere, 03:00 back to 02:00 on 2024-04-07, and 02:00 to 03:00 on 2024-10-06
            {"Australia/Sydney", "2024-04-06T16:00:00.000000Z"},
            {"Australia/Sydney", "2024-10-05T16:00:00.000000Z"},
            // half an hour, 02:00 back to 01:30, and 02:00 to 02:30
            {"Australia/Lord_Howe", "2024-04-06T15:00:00.000000Z"},
            {"Australia/Lord_Howe", "2024-10-05T15:30:00.000000Z"},
            // at midnight, 00:00 back to 23:00 the day before, and 00:00 to 01:00
            {"America/Santiago", "2024-04-07T03:00:00.000000Z"},
            {"America/Santiago", "2024-09-08T04:00:00.000000Z"},
            // two hours, 01:00 to 03:00, and 03:00 back to 01:00
            {"Antarctica/Troll", "2024-03-31T01:00:00.000000Z"},
            {"Antarctica/Troll", "2024-10-27T01:00:00.000000Z"},
            // a whole day, 2011-12-30, skipped as the zone moves across the date line
            {"Pacific/Apia", "2011-12-30T10:00:00.000000Z"}
    };
    // '{ts}' stands for the timestamp
    private static final String[] EXACT_CHAINS = {
            "timestamp_floor('h', {ts})",
            "timestamp_floor('15m', {ts})",
            "timestamp_floor('d', {ts})",
            "timestamp_floor('15m', {ts}, '2024-01-01T00:05:00.000000Z')",
            "date_trunc('hour', {ts})",
            "timestamp_ceil('h', {ts})",
            "dateadd('h', 1, {ts})",
            "dateadd('m', -90, {ts})",
            "dateadd('d', -1, {ts})",
            "{ts} + 3_600_000_000",
            "{ts} - 600_000_000",
            "to_timezone({ts}, '+02:00')",
            "to_utc({ts}, '-05:30')",
            "to_timezone({ts}, 'UTC')",
            "to_timezone({ts}, 'Europe/London')",
            "to_timezone({ts}, 'America/New_York')",
            "to_timezone({ts}, 'Asia/Kolkata')",
            "to_utc({ts}, 'Europe/London')",
            "to_utc({ts}, 'Australia/Lord_Howe')",
            "dateadd('h', 1, {ts}, 'Europe/London')",
            "dateadd('m', -90, {ts}, 'America/New_York')",
            "dateadd('d', 1, {ts}, 'Australia/Lord_Howe')",
            "dateadd('h', 1, {ts}, '+02:00')",
            "timestamp_floor('h', {ts}, null, '00:00', 'Europe/London')",
            "timestamp_floor('45m', {ts}, null, '00:00', 'Australia/Lord_Howe')",
            // a stride that does not divide a quarter of an hour, which re-floors out of every gap
            "timestamp_floor('7m', {ts}, null, '00:00', 'Europe/London')",
            "timestamp_floor('500000U', {ts}, null, '00:00', 'Europe/London')",
            "timestamp_floor('d', {ts}, null, '00:00', 'America/New_York')",
            "timestamp_floor('h', to_timezone({ts}, 'Europe/Berlin'))",
            "to_timezone(dateadd('h', 1, {ts}), 'America/New_York')",
            "dateadd('m', 30, timestamp_floor('h', {ts}))",
            "to_timezone(timestamp_floor('15m', {ts}), 'Australia/Lord_Howe')"
    };
    private static final String[] EXACT_CHAINS_MICRO = {"{ts}::timestamp", "{ts}::timestamp_ns", "cast({ts} AS timestamp_ns)", "to_timezone({ts}, 'Europe/Paris')::timestamp_ns"};
    private static final String[] EXACT_CHAINS_NANO = {"{ts}::timestamp_ns", "cast({ts} AS timestamp_ns)"};
    private static final String[] INEXACT_CHAINS = {
            "dateadd('M', 1, {ts})",
            "dateadd('y', -1, {ts})",
            "dateadd('M', 1, {ts}, 'Europe/London')",
            "dateadd('y', -1, {ts}, 'Europe/London')",
            // a stride whose shift overflows
            "dateadd('w', 2_000_000_000, {ts}, 'Europe/London')",
            "timestamp_floor('h', {ts}, null, '00:15', 'Europe/London')",
            "timestamp_floor_utc('h', {ts}, null, '00:00', 'Europe/London')",
            // maps no interval back at all, as its buckets vary in width
            "timestamp_floor('M', {ts}, null, '00:00', 'Europe/London')"
    };
    // at 2024-01-02T10:00Z, a Tuesday
    private static final String[] LITERALS = {
            "$today",
            "$yesterday",
            "$tomorrow",
            "$now",
            "$today..$now",
            "$now - 90m..$now",
            "$yesterday..$tomorrow",
            "$todayT09:30;1h",
            // ends before it starts, so it selects nothing
            "$todayT09:30;0h",
            "$todayT[09:00,14:30];30m",
            "[$yesterday, $tomorrow]",
            "[$yesterday..$tomorrow]T10:00;20m",
            "$today#Tue",
            "$today#Mon",
            "$today@Europe/London",
            "$today@+05:30",
            "$todayT10:00@America/New_York;2h",
            "[$today - 2d..$today]#workday"
    };

    @Test
    public void testCalendarDateAddInversionAgreesWithEvaluation() throws Exception {
        // Exhaustively verify that calendar dateadd('M'|'y', stride, ts [, tz]) inversion never drops
        // any matching input across bare columns and composed expressions (whose input spans the full
        // signed 64-bit domain), both precisions, no-TZ and fixed/named timezones, boundary strides,
        // and open/near-limit/ordinary [lo, hi] bounds.
        assertMemoryLeak(() -> {
            final TimestampRecord record = new TimestampRecord();
            final Interval io = new Interval();
            final LongList inputs = new LongList();
            final String[] zones = {
                    null,
                    "UTC",
                    "+14:00",
                    "-14:00",
                    "Pacific/Kiritimati",
                    "Asia/Tokyo",
                    "Asia/Manila",
                    "America/New_York",
                    "America/Los_Angeles",
                    "Europe/London"
            };
            final int[][] modes = {
                    // {timestampType, isComposed (0 = bare column, 1 = dateadd('M', 0, ts) identity)}
                    {ColumnType.TIMESTAMP_MICRO, 0},
                    {ColumnType.TIMESTAMP_MICRO, 1},
                    {ColumnType.TIMESTAMP_NANO, 0},
                    {ColumnType.TIMESTAMP_NANO, 1},
            };
            for (int[] mode : modes) {
                final int timestampType = mode[0];
                final boolean isComposed = mode[1] == 1;
                final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                final boolean isNano = ColumnType.isTimestampNano(timestampType);
                final long minInput = isComposed ? Long.MIN_VALUE + 1 : 0L;
                final long maxInput = isComposed ? Long.MAX_VALUE : driver.getMaxDesignatedTimestamp();
                final long hour = driver.fromHours(1);
                final long day = driver.fromDays(1);
                final long y2024 = isNano
                        ? parseMicros("2024-06-12T12:00:00.000000Z") * 1_000L
                        : parseMicros("2024-06-12T12:00:00.000000Z");
                final long y2023 = isNano
                        ? parseMicros("2023-06-30T12:00:00.000000Z") * 1_000L
                        : parseMicros("2023-06-30T12:00:00.000000Z");
                final long[] bounds = {
                        Numbers.LONG_NULL,
                        Long.MIN_VALUE + 1,
                        Long.MIN_VALUE + 12 * hour,
                        Long.MIN_VALUE + 36 * hour,
                        Long.MIN_VALUE + 365 * day,
                        Long.MIN_VALUE + 369 * day,
                        -day,
                        0L,
                        y2024,
                        y2024 + 2 * day,
                        Long.MAX_VALUE - 365 * day,
                        Long.MAX_VALUE - 36 * hour,
                        Long.MAX_VALUE - 12 * hour,
                        Long.MAX_VALUE - 1,
                        Long.MAX_VALUE
                };
                for (char unit : new char[]{'y', 'M'}) {
                    final int[] strides;
                    if (unit == 'y') {
                        strides = isNano
                                ? new int[]{-Integer.MAX_VALUE, -300, -293, -292, -10, -1, 0, 1, 10, 292, 293, 347, 585, Integer.MAX_VALUE}
                                : new int[]{-Integer.MAX_VALUE, -292_333, -292_278, -292_277, -10, -1, 0, 1, 10, 292_277, 292_278, 584_555, Integer.MAX_VALUE};
                    } else {
                        strides = isNano
                                ? new int[]{-Integer.MAX_VALUE, -3_508, -3_507, -12, -1, 0, 1, 12, 2_674, 3_507, 3_508, 4_164, Integer.MAX_VALUE}
                                : new int[]{-Integer.MAX_VALUE, -3_507_325, -3_507_324, -12, -1, 0, 1, 12, 3_507_324, 3_507_325, 7_014_660, Integer.MAX_VALUE};
                    }
                    for (int stride : strides) {
                        for (String zone : zones) {
                            final Function inputArg;
                            if (isComposed) {
                                final ObjList<Function> innerArgs = new ObjList<>();
                                innerArgs.add(CharConstant.newInstance('M'));
                                innerArgs.add(IntConstant.newInstance(0));
                                innerArgs.add(TimestampColumn.newInstance(0, timestampType));
                                inputArg = new TimestampAddFunctionFactory().newInstance(0, innerArgs, positions(3), configuration, sqlExecutionContext);
                            } else {
                                inputArg = TimestampColumn.newInstance(0, timestampType);
                            }
                            final Function fn;
                            if (zone == null) {
                                final ObjList<Function> args = new ObjList<>();
                                args.add(CharConstant.newInstance(unit));
                                args.add(IntConstant.newInstance(stride));
                                args.add(inputArg);
                                fn = new TimestampAddFunctionFactory().newInstance(0, args, positions(3), configuration, sqlExecutionContext);
                            } else {
                                final ObjList<Function> args = new ObjList<>();
                                args.add(CharConstant.newInstance(unit));
                                args.add(IntConstant.newInstance(stride));
                                args.add(inputArg);
                                args.add(new StrConstant(zone));
                                fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, args, positions(4), configuration, sqlExecutionContext);
                            }
                            try (Function ignored = fn) {
                                final MonotonicTimestampFunction monotonic = (MonotonicTimestampFunction) fn;
                                for (long lo : bounds) {
                                    for (long hi : bounds) {
                                        if (hi < lo || hi == Numbers.LONG_NULL) {
                                            continue;
                                        }
                                        io.of(lo, hi);
                                        final int grade = monotonic.invertTimestampInterval(io);
                                        Assert.assertNotEquals(
                                                "calendar dateadd must never grade EXACT",
                                                MonotonicTimestampFunction.EXACT,
                                                grade
                                        );
                                        if (grade == MonotonicTimestampFunction.NONE) {
                                            continue;
                                        }
                                        final long selectedLo = io.getLo();
                                        final long selectedHi = io.getHi();
                                        inputs.clear();
                                        for (long v : new long[]{
                                                minInput,
                                                minInput + hour,
                                                minInput + 12 * hour,
                                                minInput + day,
                                                0L,
                                                y2023,
                                                y2024,
                                                maxInput - 366 * day,
                                                maxInput - 2 * day,
                                                maxInput - 12 * hour,
                                                maxInput - hour,
                                                maxInput - 1,
                                                maxInput,
                                                selectedLo,
                                                selectedHi
                                        }) {
                                            if (v >= minInput && v <= maxInput) {
                                                inputs.add(v);
                                                if (v > minInput) {
                                                    inputs.add(v - 1);
                                                }
                                                if (v < maxInput) {
                                                    inputs.add(v + 1);
                                                }
                                            }
                                        }
                                        for (int i = 0, n = inputs.size(); i < n; i++) {
                                            final long x = inputs.getQuick(i);
                                            final long out = fn.getTimestamp(record.of(x));
                                            final boolean isMatch = out != Numbers.LONG_NULL
                                                    && (lo == Numbers.LONG_NULL || out >= lo)
                                                    && out <= hi;
                                            final boolean isSelected = (selectedLo == Numbers.LONG_NULL || x >= selectedLo)
                                                    && x <= selectedHi;
                                            if (isMatch && !isSelected) {
                                                Assert.fail("dateadd('" + unit + "', " + stride + ", ts"
                                                        + (zone != null ? ", '" + zone + "'" : "")
                                                        + ") on " + ColumnType.nameOf(timestampType)
                                                        + (isComposed ? " (composed)" : " (bare)")
                                                        + " inverted [" + lo + ", " + hi + "] to [" + selectedLo + ", " + selectedHi
                                                        + "], dropping input " + x + " -> " + out);
                                            }
                                        }
                                    }
                                }
                                // Pin positive pruning for bounded small strides on ordinary modern ranges
                                // so a trivial always-NONE implementation cannot pass the soundness sweep.
                                if (stride == 1 || stride == -1 || stride == 0) {
                                    io.of(y2024, y2024 + 2 * day);
                                    Assert.assertEquals(
                                            "bounded calendar dateadd must still prune modern intervals",
                                            MonotonicTimestampFunction.SUPERSET,
                                            monotonic.invertTimestampInterval(io)
                                    );
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testComputeProbeBoundsBoundaryOverflows() throws Exception {
        // Verify CompiledTickExpression.computeProbeBounds() bounds probe-only parse-on-evaluation
        // expressions accurately (honoring offsets, durations, repeating strides, timezone margin,
        // and day alignment), returns false when ir == null or on every overflow boundary (date
        // variable, full-day range, time slot, duration, repeat, numeric/named timezone, and
        // day-filter lookahead), and computes valid envelopes across range shapes.
        final long baseNow = parseMicros("2026-04-10T12:00:00.000000Z") * 1000L;
        final long nearMaxDay = parseMicros("2262-04-11T12:00:00.000000Z") * 1000L;
        final long nearMaxMinus1 = parseMicros("2262-04-10T12:00:00.000000Z") * 1000L;
        final long nearMaxMinus4 = parseMicros("2262-04-07T12:00:00.000000Z") * 1000L;
        final long nearMinDay = parseMicros("1677-09-22T12:00:00.000000Z") * 1000L;
        final Interval out = new Interval();

        final LongList xnys2026 = new LongList();
        xnys2026.add(
                parseMicros("2026-04-13T13:30:00.000000Z"),
                parseMicros("2026-04-13T19:59:59.999999Z")
        );
        final TickCalendarService calendar = exchange -> Chars.equalsIgnoreCase("XNYS", exchange) ? xnys2026 : null;
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> calendar;
            }
        };
        try {
            // Probe-only parse-on-evaluation expressions bound offsets, durations, repeats, and day alignment
            final long dayNanos = NanosTimestampDriver.INSTANCE.fromDays(1);
            final long hourNanos = NanosTimestampDriver.INSTANCE.fromHours(1);
            final long baseDayStart = NanosTimestampDriver.INSTANCE.startOfDay(baseNow, 0);
            final long baseDayEnd = NanosTimestampDriver.INSTANCE.endOfDay(baseDayStart);
            assertComputeProbeBounds("$today#Sat;1h;1d;2", baseNow, out, true);
            Assert.assertEquals(baseDayStart - dayNanos, out.getLo());
            Assert.assertEquals(baseDayEnd + hourNanos + dayNanos + dayNanos + 6 * dayNanos, out.getHi());
            assertComputeProbeBounds("$today#Sat;1h;1d;2", parseMicros("1677-09-22T00:00:00.000000Z") * 1000L, out, false);
            assertComputeProbeBounds("$today#Sat;1h;1d;2", nearMaxMinus4, out, false);
            assertComputeProbeBounds("$today#Sat;1h;1d;1", baseNow, out, true);
            Assert.assertEquals(baseDayStart - dayNanos, out.getLo());
            Assert.assertEquals(baseDayEnd + hourNanos + dayNanos + 6 * dayNanos, out.getHi());
            assertComputeProbeBounds("$now;1h;1d;2", baseNow, out, true);
            assertComputeProbeBounds("$today;1h;-1d;2", baseNow, out, true);
            Assert.assertEquals(baseDayStart - dayNanos - dayNanos, out.getLo());
            assertComputeProbeBounds("[$today - 200y , $today ]#Mon;1h;1d;2", baseNow, out, true);
            Assert.assertTrue(out.getLo() <= parseMicros("1826-04-10T00:00:00.000000Z") * 1_000L);
            assertComputeProbeBounds("[$today..$tomorrow];1h;1d;2", baseNow, out, true);
            Assert.assertEquals(baseDayStart - dayNanos, out.getLo());
            Assert.assertEquals(baseDayEnd + hourNanos + 3 * dayNanos, out.getHi());
            assertComputeProbeBounds("$today + 237y#Thu;24h;1d;2", parseMicros("2025-04-09T12:00:00.000000Z") * 1_000L, out, false);
            assertComputeProbeBounds("$today#Sat;120d;1d;2", baseNow, out, true);
            Assert.assertTrue(out.getHi() >= parseMicros("2026-08-08T23:59:59.000000Z") * 1_000L);
            assertComputeProbeBounds("$todayT[09..10]:00#Mon", parseMicros("2026-04-07T09:00:00.000000Z") * 1_000L, out, true);
            Assert.assertTrue(out.getHi() >= parseMicros("2026-04-13T23:59:59.000000Z") * 1_000L);
            assertComputeProbeBounds("$todayT15:00:00Z@+02:00#Sat;1h", baseNow, out, true);
            assertComputeProbeBounds("$today@Europe/London;1h;1d;2", baseNow, out, true);
            assertComputeProbeBounds("$today@Etc/GMT+5", baseNow, out, true);
            assertComputeProbeBounds("$today;-400y;1d;2", baseNow, out, false);
            assertComputeProbeBounds("$today;24h;1d;2", parseMicros("2262-04-10T12:00:00.000000Z") * 1_000L, out, false);
            assertComputeProbeBounds("$today#Sat;1h;120y;3", baseNow, out, false);
            assertComputeProbeBounds("$today#Sat;1h;-200y;3", baseNow, out, false);
            // Expressions without IR (mixed static+dynamic COMPILE_NONE, per-element filter/zone/duration,
            // nested brackets, malformed or overflowing repeats, unknown units) fail closed and return false
            assertComputeProbeBounds("[2020-01, $today - 200y]#Mon;1h", baseNow, out, false);
            assertComputeProbeBounds("[2020-01, $today + 237y]#Thu;24h", parseMicros("2025-04-09T12:00:00.000000Z") * 1_000L, out, false);
            assertComputeProbeBounds("[2020-01, $today]#Sat;120d", baseNow, out, false);
            assertComputeProbeBounds("[2020-01-01, $today#workday]", baseNow, out, false);
            assertComputeProbeBounds(MicrosTimestampDriver.INSTANCE, "[2020-01-01, $today#workday]", baseNow / 1_000L, out, false);
            assertComputeProbeBounds("[$today#workday]", baseNow, out, false);
            assertComputeProbeBounds("[$today@+02:00]", baseNow, out, false);
            assertComputeProbeBounds("[$today;1h];1h;1d;2", baseNow, out, false);
            assertComputeProbeBounds("[[$today]];1h;1d;2", baseNow, out, false);
            assertComputeProbeBounds("[2020-01-01..$today];1h;1d;2", baseNow, out, false);
            assertComputeProbeBounds("[$today, ]T15:00:00Z", baseNow, out, false);
            assertComputeProbeBounds("[$today - 1H];1h", baseNow, out, false);
            assertComputeProbeBounds("$today - 1H;1h;1d;2", baseNow, out, false);
            assertComputeProbeBounds("[$today, $today - 1H];1h;1d;2", baseNow, out, false);
            assertComputeProbeBounds("$todayT15:00:00Z;1x", baseNow, out, false);
            assertComputeProbeBounds("$today;1x;1d;2", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;1x;2", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;1d;0", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;1d", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;1d;2;3", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;;2", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;d;2", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;100000000d;100", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;-100000000d;100", baseNow, out, false);
            assertComputeProbeBounds("$today;1h;1d;abc", baseNow, out, false);
            assertComputeProbeBounds("$today;bad;1d;2", baseNow, out, false);

            // Probe-only metadata agrees with IR-less expressions for JIT bounds and element counts
            assertCompiledTickMetadata(configuration, "$today", false, 1, 1, 1, 1);
            assertCompiledTickMetadata(configuration, "$today#XNYS", false, 1, -1, -1, 4);
            assertCompiledTickMetadata(configuration, "$todayT[09:00@UTC, 14:00@America/New_York]", false, 1, 2, 2, 2);
            assertCompiledTickMetadata(configuration, "$today#Sat;1h;1d;2", true, 0, -1, -1, 4);
            assertCompiledTickMetadata(configuration, "[$today#workday]", true, 0, -1, -1, 4);
            final CairoConfiguration lowCapConfig = new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FactoryProvider getFactoryProvider() {
                    return factoryProvider;
                }

                @Override
                public int getSqlIntervalIncrementalMergeThreshold() {
                    return 1;
                }

                @Override
                public int getSqlIntervalMaxIntervalsAfterMerge() {
                    return 2;
                }
            };
            assertCompiledTickMetadata(
                    lowCapConfig,
                    "[$today, 2026-04-13T09:00, 2026-04-13T10:00, 2026-04-13T11:00]#XNYS;3h",
                    true,
                    2,
                    -1,
                    -1,
                    4
            );

            // Single-var & duration overflows
            assertComputeProbeBounds("$today + 300y", baseNow, out, false);
            assertComputeProbeBounds("$today", nearMaxDay, out, false);
            assertComputeProbeBounds("$today;300y", baseNow, out, false);
            assertComputeProbeBounds("$now;300y", baseNow, out, false);
            assertComputeProbeBounds("$todayT09:00;300y", baseNow, out, false);
            assertComputeProbeBounds("$todayT[23:00@-14:00];1h", nearMaxMinus1, out, false);

            // Range endpoint overflows (point..point, day..day, point..day, day..point)
            assertComputeProbeBounds("$now - 400y..$now", baseNow, out, false);
            assertComputeProbeBounds("$now..$now + 300y", baseNow, out, false);
            assertComputeProbeBounds("[$now - 1h..$now]#XNYS;300y", baseNow, out, false);
            assertComputeProbeBounds("$today..$today + 1d", nearMaxDay, out, false);
            assertComputeProbeBounds("$today..$today - 1d", nearMaxDay, out, false);
            assertComputeProbeBounds("$today - 1d..$today", nearMaxDay, out, false);
            assertComputeProbeBounds("$today..$now + 2d", baseNow, out, true);
            assertComputeProbeBounds("$now..$today", baseNow, out, true);
            assertComputeProbeBounds("$today;-120d", baseNow, out, true);
            assertComputeProbeBounds("[2020-01-01T09:30;0h, $today]", baseNow, out, true);
            assertComputeProbeBounds("[2020-01-01]@+14:00", baseNow, out, true);

            // Timezone, time-slot & lookahead overflows near timestamp limits
            final long nearMinPoint = parseMicros("1677-09-21T12:00:00.000000Z") * 1000L;
            final long hours14Nanos = NanosTimestampDriver.INSTANCE.fromHours(14);
            assertComputeProbeBounds("$now@+14:00", nearMinPoint, out, false);
            assertComputeProbeBounds("$now@+14:00", Long.MIN_VALUE + hours14Nanos, out, false);
            assertComputeProbeBounds("$now@+14:00", Long.MIN_VALUE + hours14Nanos + 1L, out, true);
            Assert.assertEquals(Long.MIN_VALUE + 1L, out.getLo());
            Assert.assertEquals(Long.MIN_VALUE + 1L, out.getHi());
            assertComputeProbeBounds("$now@-14:00", nearMaxDay, out, false);
            assertComputeProbeBounds("$now - 24h..$now@-14:00", nearMaxDay, out, false);
            assertComputeProbeBounds("$today@Europe/London", nearMinDay, out, false);
            assertComputeProbeBounds("$today@Europe/London", nearMaxMinus1, out, false);
            assertComputeProbeBounds("$today#Sat", nearMaxMinus4, out, false);
            // Microsecond min full-day starts ~4h after Long.MIN_VALUE, so a +14:00 time slot underflows
            final long dayMicros = MicrosTimestampDriver.INSTANCE.fromDays(1);
            final long minMicrosDay = Long.MIN_VALUE - (Long.MIN_VALUE % dayMicros);
            assertComputeProbeBounds(
                    MicrosTimestampDriver.INSTANCE,
                    "$todayT[00:00@+14:00]",
                    minMicrosDay + MicrosTimestampDriver.INSTANCE.fromHours(12),
                    out,
                    false
            );

            // Duration probe upper bound matches inclusive emitDayInterval() (durEnd - 1), avoiding
            // the open-upper Long.MAX_VALUE sentinel when dayStart + duration == Long.MAX_VALUE.
            final long jan1_2025Micros = parseMicros("2025-01-01T12:00:00.000000Z");
            assertComputeProbeBounds(
                    MicrosTimestampDriver.INSTANCE,
                    "$today;106731902d4h0m54s775T807u",
                    jan1_2025Micros,
                    out,
                    true
            );
            Assert.assertEquals(parseMicros("2025-01-01T00:00:00.000000Z"), out.getLo());
            Assert.assertEquals(Long.MAX_VALUE - 1L, out.getHi());

            assertComputeProbeBounds(
                    NanosTimestampDriver.INSTANCE,
                    "$today;86662d23h47m16s854T775u807n",
                    jan1_2025Micros * 1000L,
                    out,
                    true
            );
            Assert.assertEquals(parseMicros("2025-01-01T00:00:00.000000Z") * 1000L, out.getLo());
            Assert.assertEquals(Long.MAX_VALUE - 1L, out.getHi());

            // Exchange-calendar duration extends spanHi directly (inclusive durEnd + 6d lookahead).
            final long april10End = NanosTimestampDriver.INSTANCE.endOfDay(
                    NanosTimestampDriver.INSTANCE.startOfDay(baseNow, 0)
            );
            assertComputeProbeBounds("$today#XNYS;1h", baseNow, out, true);
            Assert.assertEquals(
                    april10End + NanosTimestampDriver.INSTANCE.fromHours(1) + 6 * dayNanos,
                    out.getHi()
            );
        } finally {
            factoryProvider = DefaultFactoryProvider.INSTANCE;
        }
    }

    @Test
    public void testDateAddTzOpenEndPositiveAndNegativeShiftGuards() throws Exception {
        // Direct unit coverage for TimestampAddWithTimezoneFunctionFactory.invertTimestampIntervals()
        // when open-ended intervals meet positive shifts (including tzPosShift + shift saturation)
        // or extreme negative shifts.
        assertMemoryLeak(() -> {
            final Interval scratch = new Interval();
            final long loMicros = parseMicros("2025-01-01T00:00:00.000000Z");
            final long loNanos = loMicros * 1000L;

            // Direct TIMESTAMP_NS: any positive shift wraps inputs near Long.MAX_VALUE, even in
            // UTC or negative fixed zones whose zone-only tail shift is 0.
            for (String tz : new String[]{"UTC", "-05:00", "Etc/GMT+5", "+02:00"}) {
                for (Object[] spec : new Object[][]{{'h', 1}, {'d', 90_000}}) {
                    final ObjList<Function> args = new ObjList<>();
                    args.add(new CharConstant((Character) spec[0]));
                    args.add(new IntConstant((Integer) spec[1]));
                    args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
                    args.add(new StrConstant(tz));
                    try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, args, positions(4), configuration, sqlExecutionContext)) {
                        assertInverted((MonotonicTimestampFunction) fn, scratch, MonotonicTimestampFunction.NONE, loNanos, Long.MAX_VALUE);
                    }
                }
            }

            // Direct TIMESTAMP (micros): a shift exceeding Long.MAX_VALUE - maxDesignatedTimestamp
            // declines [lo, MAX], including when tzPosShift + shift saturates past Long.MAX_VALUE.
            for (Object[] spec : new Object[][]{
                    {'d', 106_750_000, "UTC"},
                    {'d', 106_750_000, "+02:00"},
                    {'d', 106_750_000, "America/New_York"},
                    // 106_751_991d leaves 4h0m54s775T807u below Long.MAX_VALUE, so +05:00 saturates tzPosShift + shift.
                    {'d', 106_751_991, "+05:00"}
            }) {
                final ObjList<Function> args = new ObjList<>();
                args.add(new CharConstant((Character) spec[0]));
                args.add(new IntConstant((Integer) spec[1]));
                args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
                args.add(new StrConstant((String) spec[2]));
                try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, args, positions(4), configuration, sqlExecutionContext)) {
                    assertInverted((MonotonicTimestampFunction) fn, scratch, MonotonicTimestampFunction.NONE, loMicros, Long.MAX_VALUE);
                }
            }

            // Nested TIMESTAMP (micros): inner monotonic argument sets maxTimestamp = Long.MAX_VALUE,
            // so even a +1h shift declines [lo, MAX].
            final ObjList<Function> innerAddArgs = new ObjList<>();
            innerAddArgs.add(new CharConstant('h'));
            innerAddArgs.add(new IntConstant(1));
            innerAddArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            final Function innerAdd = new TimestampAddFunctionFactory().newInstance(0, innerAddArgs, positions(3), configuration, sqlExecutionContext);
            final ObjList<Function> nestedArgs = new ObjList<>();
            nestedArgs.add(new CharConstant('h'));
            nestedArgs.add(new IntConstant(1));
            nestedArgs.add(innerAdd);
            nestedArgs.add(new StrConstant("Europe/London"));
            try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, nestedArgs, positions(4), configuration, sqlExecutionContext)) {
                assertInverted((MonotonicTimestampFunction) fn, scratch, MonotonicTimestampFunction.NONE, loMicros, Long.MAX_VALUE);
            }

            // Negative shift with open lower bound: extreme negative shift within 2*margin of
            // Long.MIN_VALUE declines, while an ordinary -1d shift on a direct column stays EXACT.
            final ObjList<Function> extremeNegArgs = new ObjList<>();
            extremeNegArgs.add(new CharConstant('h'));
            extremeNegArgs.add(new IntConstant(-2_562_047));
            extremeNegArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
            extremeNegArgs.add(new StrConstant("-05:00"));
            try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, extremeNegArgs, positions(4), configuration, sqlExecutionContext)) {
                assertInverted(
                        (MonotonicTimestampFunction) fn,
                        scratch,
                        MonotonicTimestampFunction.NONE,
                        Long.MIN_VALUE,
                        Long.MIN_VALUE + NanosTimestampDriver.INSTANCE.fromDays(100)
                );
            }

            final ObjList<Function> normalNegArgs = new ObjList<>();
            normalNegArgs.add(new CharConstant('d'));
            normalNegArgs.add(new IntConstant(-1));
            normalNegArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            normalNegArgs.add(new StrConstant("UTC"));
            try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, normalNegArgs, positions(4), configuration, sqlExecutionContext)) {
                assertInverted(
                        (MonotonicTimestampFunction) fn,
                        scratch,
                        MonotonicTimestampFunction.EXACT,
                        Long.MIN_VALUE,
                        0L,
                        Long.MIN_VALUE,
                        MicrosTimestampDriver.INSTANCE.fromDays(1)
                );
            }

            // Nested negative shift where inner floor reaches Long.MIN_VALUE + 1 declines [MIN, 0].
            final ObjList<Function> innerTzArgs = new ObjList<>();
            innerTzArgs.add(new CharConstant('d'));
            innerTzArgs.add(new IntConstant(-1));
            innerTzArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            innerTzArgs.add(new StrConstant("UTC"));
            final Function innerTz = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, innerTzArgs, positions(4), configuration, sqlExecutionContext);
            final ObjList<Function> nestedNegArgs = new ObjList<>();
            nestedNegArgs.add(new CharConstant('h'));
            nestedNegArgs.add(new IntConstant(-1));
            nestedNegArgs.add(innerTz);
            nestedNegArgs.add(new StrConstant("UTC"));
            try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, nestedNegArgs, positions(4), configuration, sqlExecutionContext)) {
                assertInverted((MonotonicTimestampFunction) fn, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, 0L);
            }
        });
    }

    @Test
    public void testDstHeldFactoryFollowsClockChange() throws Exception {
        // A factory compiled on Saturday 2024-10-26 selects, on each run, the rows of the day of that
        // run in London: the 24 hours from 23:00Z the day before on the Saturday, the 25 hours from
        // 23:00Z on Sunday 2024-10-27, when the clocks go back from 02:00 BST to 01:00 GMT, and the
        // 24 hours from 00:00Z on Monday. The table holds a row every ten minutes.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2024-10-25T00:00:00.000000Z", 720, 600_000_000L);
            setCurrentMicros(parseMicros("2024-10-26T12:00:00.000000Z"));
            try (RecordCursorFactory factory = select("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, 'Europe/London') IN '$today'")) {
                final String[][] runs = {
                        {"2024-10-26T12:00:00.000000Z", "count\tmin\tmax\n144\t2024-10-25T23:00:00.000000Z\t2024-10-26T22:50:00.000000Z\n"},
                        {"2024-10-27T12:00:00.000000Z", "count\tmin\tmax\n150\t2024-10-26T23:00:00.000000Z\t2024-10-27T23:50:00.000000Z\n"},
                        {"2024-10-28T12:00:00.000000Z", "count\tmin\tmax\n144\t2024-10-28T00:00:00.000000Z\t2024-10-28T23:50:00.000000Z\n"},
                        {"2024-10-27T12:00:00.000000Z", "count\tmin\tmax\n150\t2024-10-26T23:00:00.000000Z\t2024-10-27T23:50:00.000000Z\n"}
                };
                for (String[] run : runs) {
                    setCurrentMicros(parseMicros(run[0]));
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns(run[1]);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstIntervalsDroppedBesideSplit() throws Exception {
        // In 2024, London clocks skip from 01:00 to 02:00 on 2024-03-31, and repeat 01:00 to 02:00
        // on 2024-10-27, 210 days later. The quarter of an hour at 01:30 of the first day selects
        // nothing, and that of the second day both of its occurrences. A row every five minutes on
        // the days around them.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2024-03-30T00:00:00.000000Z", 864, 300_000_000L);
            final String ts = "('2024-10-26T00:00:00.000000Z'::timestamp + (x - 1) * 300_000_000)";
            execute("INSERT INTO t SELECT " + ts + ", " + ts + ", x FROM long_sequence(864)");
            setCurrentMicros(parseMicros("2024-03-31T12:00:00.000000Z"));
            try {
                assertDstIntervals(
                        "[$today, $today + 210d]T01:30;15m",
                        "[(\"2024-10-27T00:30:00.000000Z\",\"2024-10-27T00:44:59.999999Z\"),(\"2024-10-27T01:30:00.000000Z\",\"2024-10-27T01:44:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-10-27T00:30:00.000000Z\t2024-10-27T01:40:00.000000Z\n"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstIntervalsOfFallBack() throws Exception {
        // On Sunday 2024-10-27, London clocks go back from 02:00 BST to 01:00 GMT at 01:00Z, so the
        // local times from 01:00 to 02:00 come twice, first at UTC+01, from 00:00Z, then at UTC+00,
        // from 01:00Z. The local day lasts 25 hours, from 23:00Z the day before. A local interval in
        // the repeated hour selects both of its occurrences, and one that holds the whole hour
        // selects the time between them too. A row every five minutes.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2024-10-26T00:00:00.000000Z", 864, 300_000_000L);
            setCurrentMicros(parseMicros("2024-10-27T12:00:00.000000Z"));
            try {
                assertDstIntervals(
                        "$today",
                        "[(\"2024-10-26T23:00:00.000000Z\",\"2024-10-27T23:59:59.999999Z\")]",
                        "count\tmin\tmax\n300\t2024-10-26T23:00:00.000000Z\t2024-10-27T23:55:00.000000Z\n"
                );
                assertDstIntervals(
                        "$todayT01:30;15m",
                        "[(\"2024-10-27T00:30:00.000000Z\",\"2024-10-27T00:44:59.999999Z\"),(\"2024-10-27T01:30:00.000000Z\",\"2024-10-27T01:44:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-10-27T00:30:00.000000Z\t2024-10-27T01:40:00.000000Z\n"
                );
                assertDstIntervals(
                        "$todayT00:30;3h",
                        "[(\"2024-10-26T23:30:00.000000Z\",\"2024-10-27T03:29:59.999999Z\")]",
                        "count\tmin\tmax\n48\t2024-10-26T23:30:00.000000Z\t2024-10-27T03:25:00.000000Z\n"
                );
                // from the second 01:50 to 02:10, and the first 01:50 to the change
                assertDstIntervals(
                        "$todayT01:50;20m",
                        "[(\"2024-10-27T00:50:00.000000Z\",\"2024-10-27T00:59:59.999999Z\"),(\"2024-10-27T01:50:00.000000Z\",\"2024-10-27T02:09:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-10-27T00:50:00.000000Z\t2024-10-27T02:05:00.000000Z\n"
                );
                // up to 01:00, which occurs at 00:00Z in BST and again right at 01:00Z in GMT
                assertDstIntervals(
                        "$today..$today + 1h",
                        "[(\"2024-10-26T23:00:00.000000Z\",\"2024-10-27T00:00:00.000000Z\"),(\"2024-10-27T01:00:00.000000Z\",\"2024-10-27T01:00:00.000000Z\")]",
                        "count\tmin\tmax\n14\t2024-10-26T23:00:00.000000Z\t2024-10-27T01:00:00.000000Z\n"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstIntervalsOfSkippedDay() throws Exception {
        // Samoa moved across the date line at 10:00Z on 2011-12-30, from UTC-10 to UTC+14, so its
        // clocks went from the end of 2011-12-29 to the start of 2011-12-31 and no instant has a
        // local time on 2011-12-30. A row every ten minutes.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2011-12-28T00:00:00.000000Z", 576, 600_000_000L);
            setCurrentMicros(parseMicros("2011-12-30T12:00:00.000000Z"));
            try {
                assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, 'Pacific/Apia') IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: null", "intervals: []")
                        .returns("count\tmin\tmax\n0\t\t\n");
                assertDstIntervals(
                        "Pacific/Apia",
                        "$yesterday",
                        "[(\"2011-12-29T10:00:00.000000Z\",\"2011-12-30T09:59:59.999999Z\")]",
                        "count\tmin\tmax\n144\t2011-12-29T10:00:00.000000Z\t2011-12-30T09:50:00.000000Z\n"
                );
                assertDstIntervals(
                        "Pacific/Apia",
                        "$tomorrow",
                        "[(\"2011-12-30T10:00:00.000000Z\",\"2011-12-31T09:59:59.999999Z\")]",
                        "count\tmin\tmax\n144\t2011-12-30T10:00:00.000000Z\t2011-12-31T09:50:00.000000Z\n"
                );
                assertDstIntervals(
                        "Pacific/Apia",
                        "$yesterday..$tomorrow",
                        "[(\"2011-12-29T10:00:00.000000Z\",\"2011-12-31T09:59:59.999999Z\")]",
                        "count\tmin\tmax\n288\t2011-12-29T10:00:00.000000Z\t2011-12-31T09:50:00.000000Z\n"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstIntervalsOfSpringForward() throws Exception {
        // On Sunday 2024-03-31, London clocks go forward from 01:00 GMT to 02:00 BST at 01:00Z, so no
        // instant has a local time from 01:00 to 02:00. The local day lasts 23 hours. A local
        // interval that starts in the gap starts at the change, one that ends in it ends right
        // before the change, and one in it selects nothing. A row every five minutes.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2024-03-30T00:00:00.000000Z", 864, 300_000_000L);
            setCurrentMicros(parseMicros("2024-03-31T12:00:00.000000Z"));
            try {
                assertDstIntervals(
                        "$today",
                        "[(\"2024-03-31T00:00:00.000000Z\",\"2024-03-31T22:59:59.999999Z\")]",
                        "count\tmin\tmax\n276\t2024-03-31T00:00:00.000000Z\t2024-03-31T22:55:00.000000Z\n"
                );
                assertDstIntervals(
                        "$todayT00:30;1h",
                        "[(\"2024-03-31T00:30:00.000000Z\",\"2024-03-31T00:59:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-03-31T00:30:00.000000Z\t2024-03-31T00:55:00.000000Z\n"
                );
                assertDstIntervals(
                        "$todayT01:30;1h",
                        "[(\"2024-03-31T01:00:00.000000Z\",\"2024-03-31T01:29:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-03-31T01:00:00.000000Z\t2024-03-31T01:25:00.000000Z\n"
                );
                assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE to_timezone(ts, 'Europe/London') IN '$todayT01:30;15m'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: null", "intervals: []")
                        .returns("count\tmin\tmax\n0\t\t\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstIntervalsOfYearBetweenFallBacks() throws Exception {
        // From 01:30 on 2023-10-29 to 01:30 on 2024-10-27, London local time, both ends come twice, as
        // the clocks go back from 02:00 to 01:00 on both days, at 01:00Z. The interval holds the first
        // 01:30 of its start, but not the local times before 01:30 that follow it, and the second
        // 01:30 of its end, but not the local times after 01:30 that precede it. 364 days are
        // 524,160 minutes. A row every ten minutes on the days around both changes.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2023-10-28T00:00:00.000000Z", 432, 600_000_000L);
            final String ts = "('2024-10-26T00:00:00.000000Z'::timestamp + (x - 1) * 600_000_000)";
            execute("INSERT INTO t SELECT " + ts + ", " + ts + ", x FROM long_sequence(432)");
            setCurrentMicros(parseMicros("2023-10-29T12:00:00.000000Z"));
            try {
                // 00:30 to 00:50 on the first day, from its 01:30 on to 00:30 on the last, and 01:00 to
                // 01:30 then
                assertDstIntervals(
                        "$today + 90m..$today + 524250m",
                        "[(\"2023-10-29T00:30:00.000000Z\",\"2023-10-29T00:59:59.999999Z\"),(\"2023-10-29T01:30:00.000000Z\",\"2024-10-27T00:30:00.000000Z\"),(\"2024-10-27T01:00:00.000000Z\",\"2024-10-27T01:30:00.000000Z\")]",
                        "count\tmin\tmax\n434\t2023-10-29T00:30:00.000000Z\t2024-10-27T01:30:00.000000Z\n"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstIntervalsOfZoneFunctionsAtFallBack() throws Exception {
        // On Sunday 2024-10-27, London clocks go back from 02:00 BST to 01:00 GMT at 01:00Z. to_utc()
        // takes a local time of the repeated hour for its first occurrence, so no local time maps to
        // the instants from 01:00Z to 02:00Z: those from 00:30Z to 01:30Z come only from the local
        // times from 01:30 to 02:00, and a dateadd() in the zone, which converts back the way to_utc()
        // does, returns none of the instants from 01:30Z to 01:45Z. The floor by hours to the local
        // time returns 01:00 for both occurrences of the repeated hour. A row every five minutes.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2024-10-26T00:00:00.000000Z", 864, 300_000_000L);
            setCurrentMicros(parseMicros("2024-10-27T12:00:00.000000Z"));
            try {
                assertChainIntervals(
                        "to_utc({ts}, 'Europe/London')",
                        "$todayT00:30;1h",
                        "[(\"2024-10-27T01:30:00.000000Z\",\"2024-10-27T01:59:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-10-27T01:30:00.000000Z\t2024-10-27T01:55:00.000000Z\n"
                );
                assertChainIntervals(
                        "dateadd('h', 1, {ts}, 'Europe/London')",
                        "$todayT01:30;15m",
                        "[]",
                        "count\tmin\tmax\n0\t\t\n"
                );
                assertChainIntervals(
                        "timestamp_floor('h', {ts}, null, '00:00', 'Europe/London')",
                        "$todayT01:00",
                        "[(\"2024-10-27T00:00:00.000000Z\",\"2024-10-27T01:59:59.999999Z\")]",
                        "count\tmin\tmax\n24\t2024-10-27T00:00:00.000000Z\t2024-10-27T01:55:00.000000Z\n"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstIntervalsOfZoneFunctionsAtSpringForward() throws Exception {
        // On Sunday 2024-03-31, London clocks skip from 01:00 GMT to 02:00 BST at 01:00Z. to_utc()
        // takes a skipped local time with the offset from before, so the instants from 01:30Z to
        // 01:45Z come from the local times 01:30 to 01:45, and from 02:30 to 02:45 too. dateadd() by
        // an hour in the zone returns them for the local times 00:30 to 00:45 only, as 01:30 to 01:45
        // has no instant. The buckets of 45 minutes since the epoch start at 00:45, 01:30 and 02:15
        // local time: 01:30 starts inside the gap and ends after it, so the floor to the local time
        // floors the local times 02:00 to 02:15, 01:00Z to 01:15Z, to the bucket of the start of the
        // gap, 00:45, and none to 01:30. A row every five minutes.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2024-03-30T00:00:00.000000Z", 864, 300_000_000L);
            setCurrentMicros(parseMicros("2024-03-31T12:00:00.000000Z"));
            try {
                assertChainIntervals(
                        "to_utc({ts}, 'Europe/London')",
                        "$todayT01:30;15m",
                        "[(\"2024-03-31T01:30:00.000000Z\",\"2024-03-31T01:44:59.999999Z\"),(\"2024-03-31T02:30:00.000000Z\",\"2024-03-31T02:44:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-03-31T01:30:00.000000Z\t2024-03-31T02:40:00.000000Z\n"
                );
                assertChainIntervals(
                        "dateadd('h', 1, {ts}, 'Europe/London')",
                        "$todayT01:30;15m",
                        "[(\"2024-03-31T00:30:00.000000Z\",\"2024-03-31T00:44:59.999999Z\")]",
                        "count\tmin\tmax\n3\t2024-03-31T00:30:00.000000Z\t2024-03-31T00:40:00.000000Z\n"
                );
                final String floor = "timestamp_floor('45m', {ts}, null, '00:00', 'Europe/London')";
                // the bucket at 00:45 holds 00:45 to 01:00 and, from the bucket inside the gap, 02:00 to 02:15
                assertChainIntervals(
                        floor,
                        "$todayT00:45",
                        null,
                        "count\tmin\tmax\n6\t2024-03-31T00:45:00.000000Z\t2024-03-31T01:10:00.000000Z\n"
                );
                // the bucket inside the gap holds no local time
                assertChainIntervals(floor, "$todayT01:30", "[]", "count\tmin\tmax\n0\t\t\n");
                assertChainIntervals(
                        floor,
                        "$todayT02:15",
                        "[(\"2024-03-31T01:15:00.000000Z\",\"2024-03-31T01:59:59.999999Z\")]",
                        "count\tmin\tmax\n9\t2024-03-31T01:15:00.000000Z\t2024-03-31T01:55:00.000000Z\n"
                );
                // both buckets
                assertChainIntervals(
                        floor,
                        "$todayT00:30;90m",
                        "[(\"2024-03-31T00:45:00.000000Z\",\"2024-03-31T01:14:59.999999Z\")]",
                        "count\tmin\tmax\n6\t2024-03-31T00:45:00.000000Z\t2024-03-31T01:10:00.000000Z\n"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDstNamedZonesMatchRowFilter() throws Exception {
        assertDstNamedZonesMatchRowFilter("TIMESTAMP", DST_TRANSITIONS);
    }

    @Test
    public void testDstNamedZonesMatchRowFilterNano() throws Exception {
        assertDstNamedZonesMatchRowFilter(
                "TIMESTAMP_NS",
                new String[][]{
                        {"Europe/London", "2024-10-27T01:00:00.000000Z"},
                        {"Australia/Lord_Howe", "2024-10-05T15:30:00.000000Z"},
                        {"America/Santiago", "2024-04-07T03:00:00.000000Z"},
                        {"Pacific/Apia", "2011-12-30T10:00:00.000000Z"}
                }
        );
    }

    @Test
    public void testEmptyCompileTimeTickKeepsRowFilterOnOverflow() throws Exception {
        // When compile-time TICK validation produces no intervals (e.g. #Sat on Friday, #workday
        // or #XNYS on a weekend, reversed range, or a DST spring-forward gap in the TICK timezone),
        // or drops the overflowing element from a mixed list, isTickInversionExact() must still
        // probe the expression's unfiltered bounds so overflowing shifts keep the residual filter
        // instead of throwing (or leniently returning 0 rows) on cached-plan reuse, while benign
        // chains keep their filter-free fast path.
        final long tuesday = parseMicros("2026-04-07T12:00:00.000000Z");
        final long friday = parseMicros("2026-04-10T12:00:00.000000Z");
        final long friday10 = parseMicros("2026-04-10T10:00:00.000000Z");
        final long friday16 = parseMicros("2026-04-10T16:00:00.000000Z");
        final long saturday = parseMicros("2026-04-11T12:00:00.000000Z");
        final long sunday = parseMicros("2026-04-12T12:00:00.000000Z");
        final long monday = parseMicros("2026-04-13T12:00:00.000000Z");
        final long dstSpringSun = parseMicros("2026-03-08T12:00:00.000000Z");
        final long dstSpringMon = parseMicros("2026-03-09T12:00:00.000000Z");

        final LongList xnys2026 = new LongList();
        xnys2026.add(
                parseMicros("2026-04-13T13:30:00.000000Z"),
                parseMicros("2026-04-13T19:59:59.999999Z")
        );
        final TickCalendarService calendar = exchange -> Chars.equalsIgnoreCase("XNYS", exchange) ? xnys2026 : null;
        factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> calendar;
            }
        };
        try {
            assertMemoryLeak(() -> {
                try {
                    setCurrentMicros(friday);
                    execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                    execute("""
                            INSERT INTO t VALUES
                                ('2026-04-10T12:00:00.000000000Z', '2026-04-10T12:00:00.000000000Z', 1),
                                ('2026-04-13T15:00:00.000000000Z', '2026-04-13T15:00:00.000000000Z', 2),
                                ('2261-12-25T12:00:00.000000000Z', '2261-12-25T12:00:00.000000000Z', 3)
                            """);

                    // Empty compile-time TICK with overflowing shift / stride keeps the residual filter
                    assertHeldFactoryAcrossClocks("dateadd('d', -87000, {ts}) IN '$today#Sat'", true, friday, new long[]{friday, saturday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86200, {ts}) IN '$today#workday'", true, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86200, {ts}) IN '$today#XNYS'", true, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86200, {ts}) IN '$today#Sat'", true, tuesday, new long[]{tuesday, saturday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -85000, {ts}) IN '$today+10y#Fri'", true, friday, new long[]{friday, saturday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86080, {ts}) IN '$today#Sat;120d'", true, friday, new long[]{friday, saturday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86080, {ts}) IN '$today#XNYS;120d'", true, sunday, new long[]{sunday, monday});
                    // Reversed same-day range ($today + 15h..$now): empty at 10:00 compile time, valid at 16:00
                    setCurrentMicros(friday10);
                    try (RecordCursorFactory factory = select("SELECT count() FROM t WHERE dateadd('d', -87000, ts) IN '$today + 15h..$now'")) {
                        setCurrentMicros(friday16);
                        planSink.of(factory, sqlExecutionContext);
                        Assert.assertTrue("expected residual row filter\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                        assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n0\n");
                    }
                    assertHeldFactoryAcrossClocks("dateadd('d', -87000, {ts}) IN '$todayT02:30@America/New_York;10m'", true, dstSpringSun, new long[]{dstSpringSun, dstSpringMon});
                    assertHeldFactoryAcrossClocks("dateadd('d', -87000, {ts}) IN '$todayT[02:30@America/New_York]@+02:00#Sat;10m'", true, friday, new long[]{friday, saturday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -87000, {ts}) IN '$todayT15:00:00Z#Sat;1h'", true, friday, new long[]{friday, saturday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -87000, {ts}) IN '$today#Sat;1h;1d;2'", true, friday, new long[]{friday, saturday});
                    // timestamp_floor('60000d', ts) overflows next bucket when floored bucket >= 60,000d (year 2134+)
                    assertHeldFactoryAcrossClocks("timestamp_floor('60000d', {ts}) IN '$today+115y#Sat'", true, friday, new long[]{friday, saturday});
                    // Probe-only and IR lookahead overflows near timestamp limits keep residual filter
                    assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}) IN '$today#Sat'", true, parseMicros("2262-04-07T12:00:00.000000Z"), new long[]{parseMicros("2262-04-07T12:00:00.000000Z")});
                    assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}) IN '$today#Sat;1h;1d;2'", true, parseMicros("2262-04-07T12:00:00.000000Z"), new long[]{parseMicros("2262-04-07T12:00:00.000000Z")});
                    assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}) IN '$today#Sat;1h;-1d;2'", true, parseMicros("1677-09-23T00:00:00.000000Z"), new long[]{parseMicros("1677-09-23T00:00:00.000000Z")});
                    assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}) IN '$today#Sat;1h;-2d;2'", true, parseMicros("1677-09-23T00:00:00.000000Z"), new long[]{parseMicros("1677-09-23T00:00:00.000000Z")});
                    assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}) IN '$today+1y#Sat;1h;1d;2'", false, parseMicros("1677-09-22T00:00:00.000000Z"), new long[]{parseMicros("1677-09-22T00:00:00.000000Z")});

                    // Partially-filtered non-empty lists (static or earlier element survives while overflowing dynamic element is dropped)
                    assertHeldFactoryAcrossClocks("dateadd('d', -86200, {ts}) IN '[2020-01-01, $today#workday]'", true, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86200, {ts}) IN '[$today - 5d, $today]#workday'", true, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86198, {ts}) IN '[2020-01-04, $today]T15:00:00Z#Sat;1h'", true, friday, new long[]{friday, saturday});
                    assertHeldFactoryAcrossClocks("dateadd('d', 127400, {ts}) IN '[2030-01-05, $today]T15:00:00Z#Sat;1h'", true, friday, new long[]{friday, saturday});

                    // Real matching row on 2261-12-25 is preserved under both normal and lenient background execution
                    setCurrentMicros(friday);
                    final String matchingSql = "SELECT count() FROM t WHERE dateadd('d', -86080, ts) IN '$today#Sat;120d'";
                    try (
                            RecordCursorFactory factory = select(matchingSql);
                            SqlExecutionContextImpl engineJob = TickExprEngineJobTest.newEngineJobContext()
                    ) {
                        setCurrentMicros(saturday);
                        assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n1\n");
                        engineJob.setNowAndFixClock(saturday * 1000L, ColumnType.TIMESTAMP_NANO);
                        assertFactory(factory).withContext(engineJob).noRandomAccess().expectSize().returns("count\n1\n");
                    }

                    // Benign chains compiled on empty TICK days still drop the residual filter
                    assertHeldFactoryAcrossClocks("timestamp_floor('h', {ts}) IN '$today#workday'", false, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -1, {ts}) IN '$today#workday'", false, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("to_timezone({ts}, 'Europe/London') IN '$today#XNYS'", false, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}) IN '$todayT02:30@America/New_York;10m'", false, dstSpringSun, new long[]{dstSpringSun, dstSpringMon});

                    // Microsecond table: overflowing ~292,221y shift and widening cast ts::timestamp_ns
                    execute("DROP TABLE t");
                    execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                    execute("INSERT INTO t VALUES ('2026-04-13T12:00:00.000000Z', '2026-04-13T12:00:00.000000Z', 1)");
                    assertHeldFactoryAcrossClocks("dateadd('d', -106750000, {ts}) IN '$today#workday'", true, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -86200, {ts}::timestamp_ns) IN '$today#workday'", true, sunday, new long[]{sunday, monday});
                    assertHeldFactoryAcrossClocks("dateadd('d', -1, {ts}::timestamp_ns) IN '$today#workday'", false, sunday, new long[]{sunday, monday});
                } finally {
                    setCurrentMicros(-1);
                }
            });
        } finally {
            factoryProvider = DefaultFactoryProvider.INSTANCE;
        }
    }

    @Test
    public void testEngineJobOverflowSelectsNothing() throws Exception {
        // SQL that the engine runs on its own has no caller to report the overflow of
        // testOverflowAtRunFailsQuery to, so the intervals act as a value that does not parse: the
        // query selects nothing
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP_NS", "2024-01-01T00:00:00.000000Z", 432, 600_000_000L);
            setCurrentMicros(parseMicros("1970-01-02T00:00:00.000000Z"));
            try (SqlExecutionContextImpl engineJob = TickExprEngineJobTest.newEngineJobContext()) {
                engineJob.setNowAndFixClock(parseMicros("1970-01-02T00:00:00.000000Z") * 1000, ColumnType.TIMESTAMP_NANO);
                try (RecordCursorFactory factory = select("SELECT count() FROM t WHERE dateadd('w', -15_000, ts) IN '$today'", engineJob)) {
                    engineJob.setNowAndFixClock(parseMicros("2024-01-02T00:00:00.000000Z") * 1000, ColumnType.TIMESTAMP_NANO);
                    assertFactory(factory).withContext(engineJob).noRandomAccess().expectSize().returns("count\n0\n");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testExactChainsAcrossTableKinds() throws Exception {
        // the scan selects the same rows from a WAL table, from a table without partitions, and from
        // Parquet partitions
        final String[][] kinds = {
                {"PARTITION BY DAY WAL", null},
                {"PARTITION BY NONE", null},
                {"PARTITION BY DAY", "ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'"}
        };
        assertMemoryLeak(() -> {
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                for (String[] kind : kinds) {
                    createTable("TIMESTAMP", "2023-12-31T00:00:00.000000Z", 720, 600_000_000L, kind[0]);
                    drainWalQueue();
                    if (kind[1] != null) {
                        execute(kind[1]);
                    }
                    for (String chain : new String[]{"timestamp_floor('h', {ts})", "to_timezone({ts}, 'Europe/London')", "dateadd('m', -90, {ts})", "{ts}::timestamp_ns"}) {
                        for (String literal : new String[]{"$today", "$now - 90m..$now", "[$yesterday..$tomorrow]T10:00;20m"}) {
                            final String predicate = chain + " IN '" + literal + "'";
                            assertNoRowFilter(predicate);
                            assertSameRowsAsRowFilter(predicate);
                        }
                        Assert.assertEquals(kind[0], 144, rowCount(chain + " IN '$today'"));
                    }
                    execute("DROP TABLE t");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testExactChainsKeepFastPaths() throws Exception {
        // count() counts the rows of the intervals, sum() runs vectorized and LIMIT reads the first
        // rows of the scan, as none of them needs a row filter. A row every ten minutes from
        // 2023-12-31, v counts the rows from one.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2023-12-31T00:00:00.000000Z", 720, 600_000_000L);
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                assertQuery("SELECT count() FROM t WHERE timestamp_floor('h', ts) IN '$yesterday'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlan("""
                                Count
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T23:59:59.999999Z")]
                                """)
                        .returns("count\n144\n");
                // the rows of 2024-01-02 are the 289th to the 432nd
                assertQuery("SELECT sum(v) FROM t WHERE to_timezone(ts, 'Europe/London') IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("vectorized: true", "intervals: [(\"2024-01-02T00:00:00.000000Z\",\"2024-01-02T23:59:59.999999Z\")]")
                        .withPlanNotContaining("filter: to_timezone")
                        .returns("sum\n51912\n");
                // 23:00 the day before comes an hour before the day
                assertQuery("SELECT * FROM t WHERE dateadd('h', 1, ts) IN '$today' LIMIT 3")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlan("""
                                Limit value: 3 skip-rows-max: 0 take-rows-max: 3
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-01-01T23:00:00.000000Z","2024-01-02T22:59:59.999999Z")]
                                """)
                        .returns("""
                                ts\tts2\tv
                                2024-01-01T23:00:00.000000Z\t2024-01-01T23:00:00.000000Z\t283
                                2024-01-01T23:10:00.000000Z\t2024-01-01T23:10:00.000000Z\t284
                                2024-01-01T23:20:00.000000Z\t2024-01-01T23:20:00.000000Z\t285
                                """);
                // the last rows, scanned backwards
                assertQuery("SELECT * FROM t WHERE dateadd('h', 1, ts) IN '$today' LIMIT -2")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlanNotContaining("ilter")
                        .returns("""
                                ts\tts2\tv
                                2024-01-02T22:40:00.000000Z\t2024-01-02T22:40:00.000000Z\t425
                                2024-01-02T22:50:00.000000Z\t2024-01-02T22:50:00.000000Z\t426
                                """);
                // a table without rows
                execute("CREATE TABLE e (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                assertQuery("SELECT count() FROM e WHERE timestamp_floor('h', ts) IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanNotContaining("ilter")
                        .returns("count\n0\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testExactChainsMatchRowFilter() throws Exception {
        assertExactChainsMatchRowFilter("TIMESTAMP", EXACT_CHAINS_MICRO);
    }

    @Test
    public void testExactChainsMatchRowFilterNano() throws Exception {
        assertExactChainsMatchRowFilter("TIMESTAMP_NS", EXACT_CHAINS_NANO);
    }

    @Test
    public void testExactInversionInEveryContext() throws Exception {
        // the predicate selects the same rows wherever a query holds it, as the same predicate on
        // the copy of the timestamp does
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT timestamp_sequence('2024-01-01T00:00:00.000000Z', 600_000_000L) ts,
                               timestamp_sequence('2024-01-01T00:00:00.000000Z', 600_000_000L) ts2,
                               (CASE WHEN x % 3 = 0 THEN 'a' WHEN x % 3 = 1 THEN 'b' ELSE 'c' END)::SYMBOL s,
                               x v
                        FROM long_sequence(432)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE ti (ts TIMESTAMP, ts2 TIMESTAMP, s SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ti SELECT ts, ts2, s, v FROM t");
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                final String[] contexts = {
                        "WITH c AS (SELECT * FROM t WHERE ?) SELECT count(), sum(v) FROM c",
                        "SELECT * FROM (SELECT * FROM t WHERE ?) WHERE v % 2 = 0",
                        "SELECT count() FROM (SELECT * FROM t WHERE ?) a JOIN t b ON a.s = b.s",
                        "SELECT count() FROM t a JOIN (SELECT * FROM t WHERE ?) b ON a.s = b.s",
                        "SELECT count() FROM (SELECT * FROM t WHERE ?) a LEFT JOIN t b ON a.v = b.v",
                        "SELECT a.ts, b.ts FROM (SELECT * FROM t WHERE ?) a ASOF JOIN t b",
                        "SELECT a.ts, b.ts FROM t a ASOF JOIN (SELECT * FROM t WHERE ?) b",
                        "SELECT ts FROM t WHERE ? UNION ALL SELECT ts FROM t WHERE v < 3",
                        "SELECT ts FROM t WHERE ? UNION SELECT ts FROM t WHERE v < 3",
                        "SELECT ts FROM t WHERE ? EXCEPT SELECT ts FROM t WHERE v % 2 = 0",
                        "SELECT ts FROM t WHERE ? INTERSECT SELECT ts FROM t WHERE v % 2 = 0",
                        "SELECT ts, count() FROM t WHERE ? SAMPLE BY 1h",
                        "SELECT s, count(), sum(v) FROM t WHERE ? GROUP BY s ORDER BY s",
                        "SELECT s, ts FROM (SELECT * FROM t WHERE ? LATEST ON ts PARTITION BY s) ORDER BY s",
                        "SELECT ts, v, row_number() OVER (ORDER BY ts) FROM t WHERE ?",
                        "SELECT * FROM t WHERE ? ORDER BY ts DESC LIMIT 4",
                        "SELECT * FROM t WHERE ? LIMIT -3",
                        "SELECT * FROM t WHERE ? LIMIT 2, 5",
                        "SELECT * FROM t WHERE s = 'a' AND ?",
                        "SELECT * FROM ti WHERE s = 'a' AND ?",
                        "SELECT * FROM ti WHERE s IN ('a', 'c') AND ? AND v > 200",
                        "SELECT * FROM t WHERE ? AND v > $1",
                        "SELECT * FROM t WHERE ? AND ts2 IN '$today'"
                };
                final String[] predicates = {
                        "timestamp_floor('h', {ts}) IN '$todayT09:00;2h'",
                        "to_timezone({ts}, 'Europe/London') IN '$today'",
                        "dateadd('m', 30, {ts}) IN '[$yesterday, $today]T[09:00,23:00];1h'"
                };
                bindVariableService.clear();
                bindVariableService.setLong(0, 300);
                for (String context : contexts) {
                    for (String predicate : predicates) {
                        assertSqlCursors(
                                context.replace("?", predicate.replace("{ts}", "ts2")),
                                context.replace("?", predicate.replace("{ts}", "ts"))
                        );
                    }
                }
                // the scan of the symbol, and of its index, reads the intervals with no filter of the
                // predicate
                for (String predicate : predicates) {
                    for (String table : new String[]{"t", "ti"}) {
                        final String sql = "SELECT * FROM " + table + " WHERE s = 'a' AND " + predicate.replace("{ts}", "ts");
                        final CharSequence plan = getPlanSink(sql).getSink();
                        Assert.assertTrue(sql + '\n' + plan, Chars.contains(plan, "intervals: [("));
                        Assert.assertFalse(sql + '\n' + plan, Chars.contains(plan, predicate.substring(0, predicate.indexOf('('))));
                    }
                }
            } finally {
                bindVariableService.clear();
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testFloorNamedTzWideSpanAndLargeStrideDstGap() throws Exception {
        // timestamp_floor() with a fixed-aligned stride wider than the 48h DST margin (5850m = 97.5h)
        // hits a London spring-forward gap on 2060-03-28 (gap [01:00, 02:00), gapBucket=2060-03-24T00:00,
        // bucket=2060-03-28T01:30). The transition is ~97h from lo/hi (outside [lo +- 48h] and
        // [hi +- 48h]), but within 30m of pieceLo / pieceHi, verifying the O(1) endpoint windows
        // center on pieceLo and pieceHi rather than lo and hi.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
            // Dense 15-minute rows across 2060-03-22..2060-04-03 around the 97.5h gap-straddling
            // buckets, plus rows spanning 2050..2070 so both 10-year queries touch interior DST years.
            final String dense = "('2060-03-22T00:00:00.000000Z'::timestamp + (x - 1) * 900_000_000)";
            final String early = "('2050-06-15T12:00:00.000000Z'::timestamp + (x - 1) * 86_400_000_000 * 180)";
            final String late = "('2060-06-15T12:00:00.000000Z'::timestamp + (x - 1) * 86_400_000_000 * 180)";
            execute("INSERT INTO t SELECT " + early + ", " + early + ", x FROM long_sequence(18)");
            execute("INSERT INTO t SELECT " + dense + ", " + dense + ", 100 + x FROM long_sequence(1_248)");
            execute("INSERT INTO t SELECT " + late + ", " + late + ", 2_000 + x FROM long_sequence(20)");
            try {
                final String floor5850 = "timestamp_floor('5850m', {ts}, null, '00:00', 'Europe/London')";
                // Case A (isBucketIn && !isGapBucketIn): lo = 2060-03-24T00:00:01 (just after gapBucket),
                // hi = +10y -> pieceLo = 2060-03-28T01:30 (inside gap); bucket re-floors to gapBucket (< lo),
                // so [gapHi, bucketHi) must be excluded.
                setCurrentMicros(parseMicros("2060-03-24T00:00:01.000000Z"));
                final String predA = floor5850 + " IN '$now;10y'";
                assertNoRowFilter(predA);
                assertSameRowsAsRowFilter(predA);
                Assert.assertTrue(rowCount(predA) > 0);

                // Case B (!isBucketIn && isGapBucketIn): lo = -10y, hi = 2060-03-24T00:00:00 (gapBucket),
                // -> pieceHi = 2060-03-28T01:29:59.999999 (inside gap); [gapHi, bucketHi) re-floors into
                // gapBucket (<= hi) and must be included.
                setCurrentMicros(parseMicros("2060-03-24T00:00:00.000000Z"));
                final String predB = floor5850 + " IN '$now - 10y..$now'";
                assertNoRowFilter(predB);
                assertSameRowsAsRowFilter(predB);
                Assert.assertTrue(rowCount(predB) > 0);

                // Also verify a 45m gap-straddling stride over a wide 20y span and a 100,000y future span.
                final String floor45 = "timestamp_floor('45m', {ts}, null, '00:00', 'Europe/London')";
                setCurrentMicros(parseMicros("2060-03-28T00:45:00.000000Z"));
                for (String literal : new String[]{"$now - 10y..$now", "$now;10y", "$today;100000y"}) {
                    final String predicate = floor45 + " IN '" + literal + "'";
                    assertNoRowFilter(predicate);
                    assertSameRowsAsRowFilter(predicate);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testFloorNamedTzIntervalsCachesDstSpan() throws Exception {
        final TimestampDriver micros = MicrosTimestampDriver.INSTANCE;
        final TimestampDriver nanos = NanosTimestampDriver.INSTANCE;
        final TimeZoneRules london = micros.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
        final TimeZoneRules newYork = micros.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "America/New_York");
        final TimeZoneRules newYorkNanos = nanos.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "America/New_York");
        final TimeZoneRules lordHowe = micros.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Australia/Lord_Howe");
        final TimeZoneRules utc = micros.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "UTC");
        final long minTs = 0L;
        final long maxTs = micros.getMaxDesignatedTimestamp();
        final long maxNanosTs = nanos.getMaxDesignatedTimestamp();
        final long hourUs = micros.fromHours(1);
        final long dayUs = micros.fromDays(1);
        final long dayNs = nanos.fromDays(1);
        final Interval scratch = new Interval();

        // 1. Consecutive narrow intervals inside one transition-free season share a single getNextDST()
        //    lookup and make zero getOffset() calls.
        final CountingTimeZoneRules countedLondon = new CountingTimeZoneRules(london);
        final LongList intervals = new LongList();
        for (int day = 1; day <= 30; day++) {
            final long lo = parseMicros(String.format("2024-01-%02dT09:00:00.000000Z", day));
            intervals.add(lo, lo + hourUs - 1);
        }
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, micros, countedLondon, 'h', 1, minTs, maxTs
                )
        );
        Assert.assertEquals(60, intervals.size());
        for (int day = 1; day <= 30; day++) {
            final long expectedLo = parseMicros(String.format("2024-01-%02dT09:00:00.000000Z", day));
            Assert.assertEquals(expectedLo, intervals.getQuick((day - 1) * 2));
            Assert.assertEquals(expectedLo + hourUs - 1, intervals.getQuick((day - 1) * 2 + 1));
        }
        Assert.assertEquals("narrow transition-free season should call getNextDST once", 1, countedLondon.nextDstCalls);
        Assert.assertEquals("transition-free season should skip getOffset completely", 0, countedLondon.offsetCalls);

        // 2. Wide 5-day (#workday, > 2 * margin = 96h) intervals over a full year reuse the cache
        //    across both endpoint windows and match independent single-interval inversion bit-for-bit.
        final CountingTimeZoneRules countedNy = new CountingTimeZoneRules(newYork);
        final LongList workdayInput = new LongList();
        final long start2024 = parseMicros("2024-01-01T00:00:00.000000Z");
        for (int w = 0; w < 52; w++) {
            final long lo = start2024 + w * 7 * dayUs;
            workdayInput.add(lo, lo + 5 * dayUs - 1);
        }
        intervals.clear();
        intervals.add(workdayInput);
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, micros, countedNy, 'h', 1, minTs, maxTs
                )
        );
        assertMatchesSingleIntervalFloorOracle(intervals, workdayInput, micros, newYork, 'h', 1, minTs, maxTs);
        Assert.assertTrue("expected cached 5d lookups, got nextDst=" + countedNy.nextDstCalls, countedNy.nextDstCalls <= 12);
        Assert.assertTrue("expected cached 5d offset lookups, got offset=" + countedNy.offsetCalls, countedNy.offsetCalls <= 10);

        // 3. Biweekly 10-day (> 4 * margin) intervals with gap-straddling 45m stride also cache both
        //    endpoint windows and match the single-interval oracle.
        countedLondon.reset();
        final LongList biweeklyInput = new LongList();
        for (int i = 0; i < 26; i++) {
            final long lo = start2024 + i * 14 * dayUs;
            biweeklyInput.add(lo, lo + 10 * dayUs - 1);
        }
        intervals.clear();
        intervals.add(biweeklyInput);
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, micros, countedLondon, 'm', 45, minTs, maxTs
                )
        );
        assertMatchesSingleIntervalFloorOracle(intervals, biweeklyInput, micros, london, 'm', 45, minTs, maxTs);
        Assert.assertTrue("expected cached 10d lookups, got nextDst=" + countedLondon.nextDstCalls, countedLondon.nextDstCalls <= 10);
        Assert.assertTrue("expected cached 10d offset lookups, got offset=" + countedLondon.offsetCalls, countedLondon.offsetCalls <= 8);

        // 4. Dense intervals straddling spring-forward and fall-back transitions (including 45m in London,
        //    15m inside a 1h gap where bucketHi == gapHi, and 17m in Australia/Lord_Howe 30m DST):
        //    covers all four (isBucketIn, isGapBucketIn) combinations, bucket > gapLo && bucketHi <= gapHi,
        //    bucket == gapLo, post-transition cache update, and subsequent intervals with walkLo < transition.
        for (Object[] spec : new Object[][]{
                {london, 'm', 45, parseMicros("2024-03-29T00:00:00.000000Z")},
                {london, 'm', 15, parseMicros("2024-03-29T00:00:00.000000Z")},
                {london, 'h', 1, parseMicros("2024-03-29T00:00:00.000000Z")},
                {london, 'm', 45, parseMicros("2024-10-25T00:00:00.000000Z")},
                {lordHowe, 'm', 17, parseMicros("2024-10-04T00:00:00.000000Z")}
        }) {
            final TimeZoneRules rules = (TimeZoneRules) spec[0];
            final char unit = (char) spec[1];
            final int stride = (int) spec[2];
            final long base = (long) spec[3];
            final LongList denseInput = new LongList();
            for (int i = 0; i < 160; i++) {
                final long lo = base + i * micros.fromMinutes(45);
                final long width = (i % 5 == 0) ? micros.fromMinutes(90) : micros.fromMinutes(30);
                denseInput.add(lo, lo + width);
            }
            // Also append an interval aligned so walkLo == transition exactly, followed by later intervals.
            final long transition = rules.getNextDST(base);
            final long alignedLo = transition + micros.fromHours(48);
            denseInput.add(alignedLo, alignedLo + hourUs - 1);
            denseInput.add(alignedLo + 4 * dayUs, alignedLo + 4 * dayUs + hourUs - 1);
            IntervalUtils.sortAndUnionInPlace(denseInput, 0);

            intervals.clear();
            intervals.add(denseInput);
            Assert.assertEquals(
                    MonotonicTimestampFunction.EXACT,
                    TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                            intervals, 0, scratch, micros, rules, unit, stride, minTs, maxTs
                    )
            );
            assertMatchesSingleIntervalFloorOracle(intervals, denseInput, micros, rules, unit, stride, minTs, maxTs);
        }

        // Explicit exact assertions for both spring-forward gap branches on 2024-03-31 Europe/London (45m stride,
        // gap [01:00, 02:00), gapBucket=00:45, bucket=01:30, bucketHi=02:15):
        // - !isBucketIn && isGapBucketIn: [00:45, 01:15] includes gapBucket (00:45) and excludes bucket (01:30),
        //   pulling local [02:00, 02:15) = [01:00Z, 01:15Z) into the preimage -> [00:45Z, 01:14:59.999999Z].
        // - isBucketIn && !isGapBucketIn: [01:30, 02:15] includes bucket (01:30) and excludes gapBucket (00:45),
        //   removing local [02:00, 02:15) -> [01:15Z, 01:59:59.999999Z].
        // - Follow with a post-transition interval to verify cachedFrom/cachedNextDst updated on walk exit.
        countedLondon.reset();
        intervals.clear();
        intervals.add(parseMicros("2024-03-20T00:00:00.000000Z"), parseMicros("2024-03-31T00:45:00.000000Z"));
        intervals.add(parseMicros("2024-03-31T01:30:00.000000Z"), parseMicros("2024-03-31T02:15:00.000000Z"));
        intervals.add(parseMicros("2024-04-10T09:00:00.000000Z"), parseMicros("2024-04-10T09:44:59.999999Z"));
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, micros, countedLondon, 'm', 45, minTs, maxTs
                )
        );
        assertIntervals(
                intervals,
                parseMicros("2024-03-20T00:00:00.000000Z"), parseMicros("2024-03-31T00:59:59.999999Z"),
                parseMicros("2024-03-31T01:00:00.000000Z"), parseMicros("2024-03-31T01:14:59.999999Z"),
                parseMicros("2024-03-31T01:15:00.000000Z"), parseMicros("2024-03-31T01:59:59.999999Z"),
                parseMicros("2024-04-10T08:00:00.000000Z"), parseMicros("2024-04-10T08:44:59.999999Z")
        );
        // 2024-04-10 hits the post-transition span cached when 2024-03-31 exited its walk.
        Assert.assertEquals(5, countedLondon.nextDstCalls);

        // 5. Open-lo, open-hi, empty-after-floor, prefix preservation (startIndex = 2), and fixed-offset rules.
        countedLondon.reset();
        intervals.clear();
        intervals.add(1L, 2L);
        intervals.add(parseMicros("2024-01-10T00:00:00.000000Z"), parseMicros("2024-01-10T00:59:59.999999Z"));
        intervals.add(parseMicros("2024-01-11T00:10:00.000000Z"), parseMicros("2024-01-11T00:20:00.000000Z")); // empty after 1h floor
        intervals.add(Long.MIN_VALUE, parseMicros("2024-01-12T00:00:00.000000Z"));
        intervals.add(parseMicros("2024-01-13T00:00:00.000000Z"), Long.MAX_VALUE);
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 2, scratch, micros, countedLondon, 'h', 1, minTs, maxTs
                )
        );
        assertIntervals(
                intervals,
                1L, 2L,
                Long.MIN_VALUE, parseMicros("2024-01-12T00:59:59.999999Z"),
                parseMicros("2024-01-13T00:00:00.000000Z"), Long.MAX_VALUE
        );
        Assert.assertEquals("all intervals in Jan 2024 share one cached span", 1, countedLondon.nextDstCalls);
        Assert.assertEquals(0, countedLondon.offsetCalls);

        final CountingTimeZoneRules countedUtc = new CountingTimeZoneRules(utc);
        intervals.clear();
        for (int i = 0; i < 30; i++) {
            final long lo = start2024 + i * dayUs;
            intervals.add(lo, lo + hourUs - 1);
        }
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, micros, countedUtc, 'h', 1, minTs, maxTs
                )
        );
        Assert.assertEquals(60, intervals.size());
        Assert.assertEquals(start2024, intervals.getQuick(0));
        Assert.assertEquals(start2024 + 29 * dayUs + hourUs - 1, intervals.getQuick(59));
        Assert.assertEquals(1, countedUtc.nextDstCalls);
        // Only localIntervalsToUtc() calls getOffset(0) once on the fixed-offset fast path.
        Assert.assertEquals(1, countedUtc.offsetCalls);

        // 6. Reverse-sorted intervals miss cleanly when walkLo < cachedFrom and still match the oracle.
        final LongList reversedInput = new LongList();
        for (int i = 19; i >= 0; i--) {
            final long lo = start2024 + i * 14 * dayUs;
            reversedInput.add(lo, lo + hourUs - 1);
        }
        intervals.clear();
        intervals.add(reversedInput);
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, micros, newYork, 'h', 1, minTs, maxTs
                )
        );
        assertMatchesSingleIntervalFloorOracle(intervals, reversedInput, micros, newYork, 'h', 1, minTs, maxTs);

        // 7. TIMESTAMP_NS wide 5-day intervals cache across both endpoint windows too.
        final CountingTimeZoneRules countedNyNanos = new CountingTimeZoneRules(newYorkNanos);
        final LongList nanoWorkdays = new LongList();
        final long start2024Ns = nanos.parseFloorLiteral("2024-01-01T00:00:00.000000000Z");
        for (int w = 0; w < 52; w++) {
            final long lo = start2024Ns + w * 7 * dayNs;
            nanoWorkdays.add(lo, lo + 5 * dayNs - 1);
        }
        intervals.clear();
        intervals.add(nanoWorkdays);
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, nanos, countedNyNanos, 'h', 1, minTs, maxNanosTs
                )
        );
        assertMatchesSingleIntervalFloorOracle(intervals, nanoWorkdays, nanos, newYorkNanos, 'h', 1, minTs, maxNanosTs);
        Assert.assertTrue("expected cached nano lookups, got nextDst=" + countedNyNanos.nextDstCalls, countedNyNanos.nextDstCalls <= 12);
        Assert.assertTrue("expected cached nano offset lookups, got offset=" + countedNyNanos.offsetCalls, countedNyNanos.offsetCalls <= 10);

        // 8. Multiple transitions within a single walk window (exercises transition <= walkHi loop continuation).
        final long t1 = parseMicros("2024-06-10T01:00:00.000000Z");
        final long t2 = parseMicros("2024-06-11T01:00:00.000000Z");
        final TimeZoneRules doubleTransitionRules = new CountingTimeZoneRules(utc) {
            @Override
            public long getDstGapOffset(long localEpoch) {
                return localEpoch >= t1 && localEpoch < t1 + hourUs ? localEpoch - t1 : 0L;
            }

            @Override
            public long getLocalOffset(long localEpoch) {
                return localEpoch >= t1 + hourUs && localEpoch < t2 + hourUs ? hourUs : 0L;
            }

            @Override
            public long getLocalOffset(long localEpoch, int year) {
                return getLocalOffset(localEpoch);
            }

            @Override
            public boolean getLocalTransitionFreeRange(long localEpoch, long[] out) {
                return false;
            }

            @Override
            public long getNextDST(long utcEpoch) {
                if (utcEpoch < t1) {
                    return t1;
                }
                if (utcEpoch < t2) {
                    return t2;
                }
                return Long.MAX_VALUE;
            }

            @Override
            public long getOffset(long utcEpoch) {
                if (utcEpoch < t1) {
                    return 0L;
                }
                if (utcEpoch < t2) {
                    return hourUs;
                }
                return 0L;
            }

            @Override
            public boolean hasFixedOffset() {
                return false;
            }
        };
        intervals.clear();
        intervals.add(parseMicros("2024-06-10T01:30:00.000000Z"), parseMicros("2024-06-10T03:00:00.000000Z"));
        intervals.add(parseMicros("2024-06-15T00:00:00.000000Z"), parseMicros("2024-06-15T01:00:00.000000Z"));
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 0, scratch, micros, doubleTransitionRules, 'm', 45, minTs, maxTs
                )
        );
        // On 2024-06-10 with 45m stride, gap [01:00, 02:00) causes bucket 01:30..02:15 to re-floor
        // [02:00, 02:15) to 00:45 (< lo), so the preimage of [01:30, 03:00] starts at local 02:15 = 01:15Z.
        assertIntervals(
                intervals,
                parseMicros("2024-06-10T01:15:00.000000Z"), parseMicros("2024-06-10T02:44:59.999999Z"),
                parseMicros("2024-06-15T00:00:00.000000Z"), parseMicros("2024-06-15T01:29:59.999999Z")
        );

        // 9. Fail-closed guards when getNextDST() fails to advance (both on the initial window check
        //    and mid-walk after a spring-forward gap piece has already been appended): must return NONE
        //    and restore intervals untouched including any prefix before startIndex.
        final TimeZoneRulesMillis nonAdvancing = new TimeZoneRulesMillis(ZoneId.of("Europe/London").getRules());
        final long base = parseMicros("2024-01-15T12:00:00.000000Z");
        for (long hi : new long[]{base + hourUs, base + 5 * dayUs}) {
            intervals.clear();
            intervals.add(1L, 2L);
            intervals.add(base, hi);
            Assert.assertEquals(
                    MonotonicTimestampFunction.NONE,
                    TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                            intervals, 2, scratch, micros, nonAdvancing, 'h', 1, minTs, maxTs
                    )
            );
            assertIntervals(intervals, 1L, 2L, base, hi);
        }

        final long springTransition = london.getNextDST(parseMicros("2024-03-01T00:00:00.000000Z"));
        final TimeZoneRules failMidWalk = new CountingTimeZoneRules(london) {
            @Override
            public long getNextDST(long utcEpoch) {
                return utcEpoch >= springTransition ? utcEpoch : super.getNextDST(utcEpoch);
            }
        };
        final long springLo = parseMicros("2024-03-31T01:30:00.000000Z");
        final long springHi = parseMicros("2024-03-31T03:00:00.000000Z");
        intervals.clear();
        intervals.add(1L, 2L);
        intervals.add(springLo, springHi);
        Assert.assertEquals(
                MonotonicTimestampFunction.NONE,
                TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                        intervals, 2, scratch, micros, failMidWalk, 'm', 45, minTs, maxTs
                )
        );
        assertIntervals(intervals, 1L, 2L, springLo, springHi);
    }

    @Test
    public void testFloorNamedTzMultiIntervalTickSqlParity() throws Exception {
        // End-to-end SQL parity for multi-interval date-variable TICK predicates (narrow daily
        // periodic repeats and wide 5-day #workday spans across DST transitions) under both
        // TIMESTAMP and TIMESTAMP_NS, verifying filter-free interval scans match the row filter.
        for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (ts " + type + ", ts2 " + type + ", v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                // Insert rows every 6 hours across 2023-01-01..2025-01-01 (covering 4 DST transitions)
                // plus dense 15-minute rows around London 2024 spring-forward and fall-back.
                final long step6h = 6L * 3_600_000_000L;
                final String baseExpr = "('2023-01-01T00:00:00.000000Z'::timestamp + (x - 1) * " + step6h + ")::" + type;
                final String springExpr = "('2024-03-30T00:00:00.000000Z'::timestamp + (x - 1) * 900_000_000)::" + type;
                final String fallExpr = "('2024-10-26T00:00:00.000000Z'::timestamp + (x - 1) * 900_000_000)::" + type;
                execute("INSERT INTO t SELECT " + baseExpr + ", " + baseExpr + ", x FROM long_sequence(2_920)");
                execute("INSERT INTO t SELECT " + springExpr + ", " + springExpr + ", 10_000 + x FROM long_sequence(288)");
                execute("INSERT INTO t SELECT " + fallExpr + ", " + fallExpr + ", 20_000 + x FROM long_sequence(288)");

                setCurrentMicros(parseMicros("2024-12-15T12:00:00.000000Z"));
                try {
                    for (String predicate : new String[]{
                            "timestamp_floor('1h', {ts}, null, '00:00', 'America/New_York') IN '$today - 400d;1h;1d;400'",
                            "timestamp_floor('45m', {ts}, null, '00:00', 'Europe/London') IN '$today - 400d;2h;1d;400'",
                            "timestamp_floor('1h', {ts}, null, '00:00', 'America/New_York') IN '[$today - 100w..$today]#workday'",
                            "timestamp_floor('45m', {ts}, null, '00:00', 'Europe/London') IN '[$today - 100w..$today]#workday'"
                    }) {
                        assertNoRowFilter(predicate);
                        assertSameRowsAsRowFilter(predicate);
                        Assert.assertTrue(predicate, rowCount(predicate) > 0);
                    }
                } finally {
                    setCurrentMicros(-1);
                    execute("DROP TABLE t");
                }
            });
        }
    }

    @Test
    public void testInexactChainsKeepRowFilter() throws Exception {
        // a chain that maps intervals back to wider ones, or not at all, keeps the predicate as a
        // row filter that selects the rows
        assertMemoryLeak(() -> {
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    createTable(type, "2023-12-31T00:00:00.000000Z", 720, 600_000_000L);
                    for (String chain : INEXACT_CHAINS) {
                        for (String literal : new String[]{"$today", "$now - 90m..$now", "[$yesterday, $tomorrow]"}) {
                            assertRowFilterKept(chain + " IN '" + literal + "'");
                        }
                    }
                    if ("TIMESTAMP_NS".equals(type)) {
                        // a cast to microseconds loses the nanoseconds that the filter compares
                        assertRowFilterKept("{ts}::timestamp IN '$today'");
                    }
                    execute("DROP TABLE t");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testInvalidLiteralFailsAsBefore() throws Exception {
        // a literal that does not check out as the query compiles fails the query at the literal,
        // with the error of in(), also where the chain maps intervals back exactly
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2024-01-01T00:00:00.000000Z", 432, 600_000_000L);
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                final String[][] cases = {
                        {"$today;1x", "Invalid duration unit", "0"},
                        {"$now - 1H", "Invalid time unit: H", "8"},
                        {"[$today..$today + 2000d]T09:00", "produces too many intervals (max 1024)", "0"},
                        {"$now - 1h..$now;1h#Tue", "Expected number before unit '#'", "0"}
                };
                for (String[] c : cases) {
                    final int offset = Integer.parseInt(c[2]);
                    for (String chain : new String[]{"timestamp_floor('h', ts)", "to_timezone(ts, 'Europe/London')", "ts::timestamp_ns"}) {
                        final String sql = "SELECT * FROM t WHERE " + chain + " IN '" + c[0] + "'";
                        assertExceptionNoLeakCheck(sql, sql.indexOf("'" + c[0]) + offset, c[1]);
                    }
                }
                // the table keeps answering
                assertQuery("SELECT count() FROM t WHERE timestamp_floor('h', ts) IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n144\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNamedZoneAtMaxYearAnd2261BoundaryNanos() throws Exception {
        // getNextDST() must return Long.MAX_VALUE rather than wrapping to 1677/1678 near the
        // TIMESTAMP_NS ceiling, so to_timezone(), to_utc(), dateadd() and timestamp_floor() invert
        // exact intervals without emitting inverted bounds or looping forever (including in 2261).
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP_NS", "2024-06-01T00:00:00.000000Z", 24, 3_600_000_000L);
            try {
                setCurrentMicros(parseMicros("2026-04-06T12:00:00.000000Z"));
                assertQuery("SELECT count() FROM t WHERE to_timezone(ts, 'Europe/London') IN '$today + 236y'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("intervals: [(\"2262-04-05T23:00:00.000000000Z\",\"2262-04-06T22:59:59.999999999Z\")]")
                        .returns("count\n0\n");

                setCurrentMicros(parseMicros("2262-04-06T12:00:00.000000Z"));
                assertQuery("SELECT count() FROM t WHERE to_utc(ts, 'Europe/London') IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("intervals: [(\"2262-04-06T01:00:00.000000000Z\",\"2262-04-07T00:59:59.999999999Z\")]")
                        .returns("count\n0\n");

                setCurrentMicros(parseMicros("2261-12-01T12:00:00.000000Z"));
                assertQuery("SELECT count() FROM t WHERE to_utc(ts, 'Africa/Cairo') IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("intervals: [(\"2261-12-01T02:00:00.000000000Z\",\"2261-12-02T01:59:59.999999999Z\")]")
                        .returns("count\n0\n");
                assertQuery("SELECT count() FROM t WHERE dateadd('h', 1, ts, 'Africa/Cairo') IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("intervals: [(\"2261-11-30T23:00:00.000000000Z\",\"2261-12-01T22:59:59.999999999Z\")]")
                        .returns("count\n0\n");
                assertQuery("SELECT count() FROM t WHERE timestamp_floor('h', ts, null, '00:00', 'Africa/Cairo') IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("intervals: [(\"2261-11-30T22:00:00.000000000Z\",\"2261-12-01T21:59:59.999999999Z\")]")
                        .returns("count\n0\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testHttpSelectCacheOverflowingShiftAcrossEmptyCompileDay() throws Exception {
        // HTTP /exec caches RecordCursorFactory instances across requests by default and only
        // recompiles on TableReferenceOutOfDateException, so an empty compile-time TICK on an
        // overflowing shift must retain its residual filter instead of failing the next day's
        // SelectCache hit with CairoException.
        final long friday = parseMicros("2026-04-10T12:00:00.000000Z");
        final long saturday = parseMicros("2026-04-11T12:00:00.000000Z");
        final long sunday = parseMicros("2026-04-12T12:00:00.000000Z");
        final long monday = parseMicros("2026-04-13T12:00:00.000000Z");
        final AtomicLong clockMicros = new AtomicLong(friday);
        final MicrosecondClock testMicrosClock = clockMicros::get;
        final NanosecondClock testNanosClock = () -> clockMicros.get() * 1000L;

        final CairoConfiguration httpCairoConfig = new DefaultTestCairoConfiguration(root) {
            @Override
            public @NotNull MicrosecondClock getMicrosecondClock() {
                return testMicrosClock;
            }

            @Override
            public NanosecondClock getNanosecondClock() {
                return testNanosClock;
            }
        };

        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                .withMicrosecondClock(testMicrosClock)
                .withNanosClock(testNanosClock)
                .withTelemetry(false)
                .run(httpCairoConfig, (engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, v INT) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    engine.execute(
                            "INSERT INTO t_ns VALUES " +
                                    "('2026-04-10T12:00:00.000000000Z', 1), " +
                                    "('2026-04-13T12:00:00.000000000Z', 2), " +
                                    "('2261-12-25T12:00:00.000000000Z', 3)",
                            sqlExecutionContext
                    );

                    try (TestHttpClient client = new TestHttpClient()) {
                        final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();

                        params.put("query", "SELECT count() FROM t_ns WHERE dateadd('d', -87000, ts) IN '$today#Sat'");
                        clockMicros.set(friday);
                        client.assertGetContains("/exec", "\"dataset\":[[0]]", params);
                        clockMicros.set(saturday);
                        client.assertGetContains("/exec", "\"dataset\":[[0]]", params);

                        params.put("query", "SELECT count() FROM t_ns WHERE dateadd('d', -86200, ts) IN '$today#workday'");
                        clockMicros.set(sunday);
                        client.assertGetContains("/exec", "\"dataset\":[[0]]", params);
                        clockMicros.set(monday);
                        client.assertGetContains("/exec", "\"dataset\":[[0]]", params);

                        // Parse-on-evaluation (ir == null) TICK with duration compiled on a filtered-out day
                        // must keep its residual filter so Saturday's SelectCache hit returns the matching row.
                        params.put("query", "SELECT count() FROM t_ns WHERE dateadd('d', -86080, ts) IN '[2020-01, $today]#Sat;120d'");
                        clockMicros.set(friday);
                        client.assertGetContains("/exec", "\"dataset\":[[0]]", params);
                        clockMicros.set(saturday);
                        client.assertGetContains("/exec", "\"dataset\":[[1]]", params);

                        // Outer timestamp_floor('y', ...) compiled before a year boundary must probe the next
                        // bucket so SelectCache reuse on Jan 1 returns the 2261 row instead of overflowing.
                        params.put("query", "SELECT v FROM t_ns WHERE timestamp_floor('y', ts - 7_444_742_400_000_000_000L) IN '[$today-2d, $today]'");
                        clockMicros.set(parseMicros("2025-12-31T23:59:59.000000Z"));
                        client.assertGetContains("/exec", "\"dataset\":[]", params);
                        clockMicros.set(parseMicros("2026-01-01T00:00:00.000000Z"));
                        client.assertGetContains("/exec", "\"dataset\":[[3]]", params);
                    }
                });
    }

    @Test
    public void testMidChainEmptiedCompileProbeKeepsRowFilterOnOverflow() throws Exception {
        // When an outer exact monotonic function empties a non-empty compile-time TICK interval
        // (DST spring-forward gap in to_timezone(), sub-bucket interval in timestamp_floor(),
        // sub-microsecond interval in ::timestamp_ns, or hi < origin in an offset floor), compile-time
        // probing must still carry the span into inner layers instead of skipping them as EXACT.
        final long friday = parseMicros("2026-04-10T12:00:00.000000Z");
        final long friday1015 = parseMicros("2026-04-10T10:15:00.000000Z");
        final long friday1055 = parseMicros("2026-04-10T10:55:00.000000Z");
        final long saturday = parseMicros("2026-04-11T12:00:00.000000Z");
        final long sunday1234 = parseMicros("2026-04-12T12:34:56.000000Z");
        final long monday = parseMicros("2026-04-13T12:00:00.000000Z");
        final long dstSpringSun = parseMicros("2026-03-08T12:00:00.000000Z");
        final long dstSpringMon = parseMicros("2026-03-09T12:00:00.000000Z");

        assertMemoryLeak(() -> {
            try {
                setCurrentMicros(friday);
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES ('2026-03-09T12:00:00.000000000Z', '2026-03-09T12:00:00.000000000Z', 1), ('2026-04-13T12:00:00.000000000Z', '2026-04-13T12:00:00.000000000Z', 2)");

                assertHeldFactoryAcrossClocks("to_timezone(dateadd('d', -87000, {ts}), 'America/New_York') IN '$todayT02:30;10m'", true, dstSpringSun, new long[]{dstSpringSun, dstSpringMon});
                assertHeldFactoryAcrossClocks("timestamp_floor('h', dateadd('d', -87000, {ts})) IN '$now;10m'", true, friday1015, new long[]{friday1015, friday1055});
                assertHeldFactoryAcrossClocks("timestamp_floor('h', dateadd('d', -87000, {ts})) IN '$today#workday'", true, sunday1234, new long[]{sunday1234, monday});
                assertHeldFactoryAcrossClocks("timestamp_floor('d', dateadd('d', -87000, {ts}), '2026-06-01T00:00:00.000000Z') IN '$today#Sat'", true, friday, new long[]{friday, saturday});

                // Benign multi-layer chains still drop the residual filter
                assertHeldFactoryAcrossClocks("to_timezone(dateadd('h', 1, {ts}), 'America/New_York') IN '$todayT02:30;10m'", false, dstSpringSun, new long[]{dstSpringSun, dstSpringMon});
                assertHeldFactoryAcrossClocks("timestamp_floor('h', dateadd('h', 1, {ts})) IN '$today#workday'", false, sunday1234, new long[]{sunday1234, monday});
                assertHeldFactoryAcrossClocks("timestamp_floor('h', dateadd('h', 1, {ts})) IN '$now;10m'", false, friday1015, new long[]{friday1015, friday1055});

                // Sub-microsecond TICK interval emptied by widening ::timestamp_ns before inner overflowing shift
                execute("DROP TABLE t");
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                assertHeldFactoryAcrossClocks("dateadd('d', -106750000, {ts})::timestamp_ns IN '$todayT00:00:00.000000100;100n'", true, friday, new long[]{friday, saturday});
                execute("INSERT INTO t VALUES ('2026-04-10T12:00:00.000000Z', '2026-04-10T12:00:00.000000Z', 1)");
                assertHeldFactoryAcrossClocks("dateadd('d', -1, {ts})::timestamp_ns IN '$todayT00:00:00.000000100;100n'", false, friday, new long[]{friday, saturday});
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testBucketAndDstBoundaryProbeWideningKeepsRowFilterOnOverflow() throws Exception {
        // Compile-time probing widens across immediate bucket boundaries, origins, and DST
        // transitions so cached factories retain a residual filter whenever crossing the next
        // boundary overflows an outer or inner layer, while benign shifts stay filter-free.
        final long dec31 = parseMicros("2025-12-31T23:59:59.000000Z");
        final long jan01 = parseMicros("2026-01-01T00:00:00.000000Z");
        final long jan03 = parseMicros("2026-01-03T12:00:00.000000Z");
        final long jul15 = parseMicros("2025-07-15T12:00:00.000000Z");
        final long londonSfBefore = parseMicros("2024-03-31T00:59:59.000000Z");
        final long londonSfGap = parseMicros("2024-03-31T01:30:00.000000Z");
        final long londonSfAfter = parseMicros("2024-03-31T01:00:00.000000Z");
        final long londonSf0200 = parseMicros("2024-03-31T02:00:00.000000Z");
        final long londonFbBefore = parseMicros("2024-10-27T00:59:59.000000Z");
        final long londonFbAfter = parseMicros("2024-10-27T01:00:00.000000Z");
        final long londonFbNoon = parseMicros("2024-10-27T12:00:00.000000Z");
        final long londonFbMon = parseMicros("2024-10-28T12:00:00.000000Z");
        final long apiaSkip = parseMicros("2011-12-30T12:00:00.000000Z");
        final long apiaAfter = parseMicros("2011-12-31T12:00:00.000000Z");

        assertMemoryLeak(() -> {
            try {
                setCurrentMicros(dec31);
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute(
                        """
                                INSERT INTO t VALUES
                                ('2011-12-31T12:00:00.000000000Z', '2011-12-31T12:00:00.000000000Z', 1),
                                ('2024-03-31T02:00:00.000000000Z', '2024-03-31T02:00:00.000000000Z', 2),
                                ('2024-10-28T01:35:00.000000000Z', '2024-10-28T01:35:00.000000000Z', 3),
                                ('2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z', 4),
                                ('2261-12-01T00:00:00.000000000Z', '2261-12-01T00:00:00.000000000Z', 5)
                                """
                );

                // Year and day single-unit floors: empty probe, non-empty probe, dateadd, and bare leaf
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts} - 7_444_742_400_000_000_000L) IN '[$today-2d, $today]'", true, dec31, new long[]{dec31, jan01, jan03});
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts} - 7_444_742_400_000_000_000L) IN '$today'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts} - 7_444_742_400_000_000_000L) IN '[$today-365d..$today]'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('y', dateadd('d', -86_166, {ts})) IN '[$today-2d, $today]'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('d', {ts} - 7_456_103_236_854_775_807L) IN '$now'", true, dec31, new long[]{dec31, jan01});
                // 2025-12-31 + 85832d = 2260-12-31 (next bucket 2261 fits), while 2026-12-31 + 85832d = 2261-12-31 (next bucket 2262 overflows)
                final long dec31_2026 = parseMicros("2026-12-31T23:59:59.000000Z");
                final long jan01_2027 = parseMicros("2027-01-01T00:00:00.000000Z");
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts}) IN '[$today+85830d, $today+85832d]'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts}) IN '[$today+85830d, $today+85832d]'", true, dec31_2026, new long[]{dec31_2026, jan01_2027});
                // Single-unit floor underflow near 1677 (calendar clamp to LONG_NULL and fixed-unit wrap) and overflow near 2262
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts}) IN '$today'", true, parseMicros("1677-09-22T00:00:00.000000Z"), new long[]{parseMicros("1677-09-22T00:00:00.000000Z")});
                assertHeldFactoryAcrossClocks("timestamp_floor('d', {ts}) IN '$now'", true, parseMicros("1677-09-21T12:00:00.000000Z"), new long[]{parseMicros("1677-09-21T12:00:00.000000Z")});
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts}) IN '$today'", true, parseMicros("2262-01-01T00:00:00.000000Z"), new long[]{parseMicros("2262-01-01T00:00:00.000000Z")});

                // Stride floor: 2d boundary overflow, 1n identity stride, power-of-2 floor landing on LONG_NULL, wrap near 1677, and near-limit guards
                final long twoDayShift = Long.MAX_VALUE - (parseMicros("2026-01-02T00:00:00.000000Z") * 1_000L);
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts} - " + twoDayShift + "L) IN '$now'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('1n', {ts}) IN '$today'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts}) IN '$today'", true, parseMicros("1677-09-22T00:00:00.000000Z"), new long[]{parseMicros("1677-09-22T00:00:00.000000Z")});
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts}) IN '$now'", true, parseMicros("1677-09-21T12:00:00.000000Z"), new long[]{parseMicros("1677-09-21T12:00:00.000000Z")});
                assertHeldFactoryAcrossClocks("timestamp_floor('1073741824n', {ts}) IN '$now'", true, parseMicros("1677-09-21T00:12:44.000000Z"), new long[]{parseMicros("1677-09-21T00:12:44.000000Z")});
                assertHeldFactoryAcrossClocks("timestamp_floor('1n', timestamp_floor('1073741824n', {ts}), '1677-09-21T00:12:44.000000Z') IN '$now'", true, parseMicros("1677-09-21T00:12:44.000000Z"), new long[]{parseMicros("1677-09-21T00:12:44.000000Z")});
                assertHeldFactoryAcrossClocks("timestamp_floor('1n', timestamp_floor('2d', {ts}), '1677-09-21T12:00:00.000000Z') IN '$now'", true, parseMicros("1677-09-21T12:00:00.000000Z"), new long[]{parseMicros("1677-09-21T12:00:00.000000Z")});
                assertHeldFactoryAcrossClocks("timestamp_floor('1h', timestamp_floor('2d', {ts}), '2026-01-01T00:00:00.000000Z') IN '$today'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts}) IN '$now'", true, parseMicros("2262-04-11T00:00:00.000000Z"), new long[]{parseMicros("2262-04-11T00:00:00.000000Z")});
                // Huge bare stride stays filter-free far from boundary, but retains filter within 366d
                assertHeldFactoryAcrossClocks("timestamp_floor('100000d', {ts}) IN '$today'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('100000d', {ts}) IN '$today'", true, parseMicros("2243-06-01T00:00:00.000000Z"), new long[]{parseMicros("2243-06-01T00:00:00.000000Z")});

                // Offset floor: 10d and 1n before/at origin, zero origin, bare far origin, open-lower propagation
                final long originShift = Long.MAX_VALUE - (parseMicros("2026-01-05T00:00:00.000000Z") * 1_000L);
                final long oneNsOriginShift = Long.MAX_VALUE - (parseMicros("2025-12-31T23:59:59.500000Z") * 1_000L);
                assertHeldFactoryAcrossClocks("timestamp_floor('10d', {ts} - " + originShift + "L, '2026-01-01T00:00:00.000000Z') IN '$now'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('1n', {ts} - " + oneNsOriginShift + "L, '2026-01-01T00:00:00.000000Z') IN '$now'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('1n', {ts}, '2026-01-01T00:00:00.000000Z') IN '$now'", false, jan01, new long[]{jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts}, null) IN '$today'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('1d', {ts}, '2100-01-01T00:00:00.000000Z') IN '$today'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('1d', timestamp_floor('1h', {ts}, '2026-01-01T00:00:00.000000Z')) IN '$today'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('1h', timestamp_floor('1d', {ts}, '2026-01-01T00:00:00.000000Z'), '2026-01-01T00:00:00.000000Z') IN '$today'", false, dec31, new long[]{dec31, jan01});

                // Fixed-TZ and named-TZ offset floors (AllConstFunc, AllConstTzFunc, AllConstDstGapAwareFunc)
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts} - " + twoDayShift + "L, null, '00:00', '+02:00') IN '$now'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('1n', {ts}, null, '00:00', '+02:00') IN '$now'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts}, '2026-01-01T00:00:00.000000Z', '00:00', '-02:00') IN '$now'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts}, '2026-01-01T00:00:00.000000Z', '00:00', '-02:00') IN '$now'", false, jan03, new long[]{jan03});
                assertHeldFactoryAcrossClocks("timestamp_floor('1h', timestamp_floor('2d', {ts}, null, '00:00', '-02:00'), '2026-01-01T00:00:00.000000Z') IN '$now'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_floor('2d', {ts} - " + twoDayShift + "L, null, '00:00', 'Europe/London') IN '$now'", true, dec31, new long[]{dec31, jan01});
                final long londonGapShift = Long.MAX_VALUE - (parseMicros("2024-03-31T01:45:00.000000Z") * 1_000L);
                assertHeldFactoryAcrossClocks("timestamp_floor('15m', {ts} - " + londonGapShift + "L, null, '00:00', 'Europe/London') IN '$todayT01:30'", true, londonSfGap, new long[]{londonSfGap, londonSf0200});
                assertHeldFactoryAcrossClocks("timestamp_floor('15m', {ts}, null, '00:00', 'Europe/London') IN '$todayT01:30'", false, londonSfGap, new long[]{londonSfGap, londonSf0200});
                assertHeldFactoryAcrossClocks("timestamp_floor('1d', {ts} - 7_456_103_236_854_775_807L, null, '00:00', 'Europe/London') IN '$now'", true, dec31, new long[]{dec31, jan01});

                // timestamp_ceil: downward -1d jump in lo across midnight and top-bucket overflow
                final long ceilShift = (parseMicros("2025-12-31T12:00:00.000000Z") * 1_000L) - (Long.MIN_VALUE + 1L);
                assertHeldFactoryAcrossClocks("timestamp_ceil('d', {ts} + " + ceilShift + "L) IN '$now'", true, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("timestamp_ceil('d', {ts}) IN '$now'", true, parseMicros("2262-04-11T23:00:00.000000Z"), new long[]{parseMicros("2262-04-11T23:00:00.000000Z")});

                // to_timezone, to_utc, dateadd(..., tz): non-empty +1h DST jumps, gaps, fixed named zone, and 24h date-line skip
                final long sfJumpShift = Long.MAX_VALUE - (parseMicros("2024-03-31T01:30:00.000000Z") * 1_000L);
                final long fbJumpShift = Long.MAX_VALUE - (parseMicros("2024-10-27T00:30:00.000000Z") * 1_000L);
                final long fbGapShift = Long.MAX_VALUE - (parseMicros("2024-10-27T02:00:00.000000Z") * 1_000L);
                assertHeldFactoryAcrossClocks("to_utc({ts} - " + sfJumpShift + "L, 'Europe/London') IN '$now'", true, londonSfBefore, new long[]{londonSfBefore, londonSfAfter});
                assertHeldFactoryAcrossClocks("to_utc({ts} - " + fbGapShift + "L, 'Europe/London') IN '$todayT01:30;15m'", true, londonFbNoon, new long[]{londonFbNoon, londonFbMon});
                assertHeldFactoryAcrossClocks("to_timezone({ts} - " + fbJumpShift + "L, 'Europe/London') IN '$now'", true, londonFbBefore, new long[]{londonFbBefore, londonFbAfter});
                assertHeldFactoryAcrossClocks("to_timezone({ts} - " + londonGapShift + "L, 'Europe/London') IN '$now'", true, londonSfGap, new long[]{londonSfGap, londonSf0200});

                // Fixed-offset named zones (hasFixedOffset() == true -> dstLookahead == 0)
                assertHeldFactoryAcrossClocks("to_timezone({ts}, 'Etc/UTC') IN '$now'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("to_utc({ts}, 'Etc/UTC') IN '$now'", false, dec31, new long[]{dec31, jan01});
                assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}, 'Etc/UTC') IN '$now'", false, dec31, new long[]{dec31, jan01});

                // Pacific/Apia 24h date-line skip (2011-12-30): empties even after +2h DST lookahead
                assertHeldFactoryAcrossClocks("to_timezone({ts}, 'Pacific/Apia') IN '$now'", false, apiaSkip, new long[]{apiaSkip, apiaAfter});
                assertHeldFactoryAcrossClocks("to_timezone({ts} - " + (Long.MAX_VALUE - (parseMicros("2011-12-31T00:00:00.000000Z") * 1_000L)) + "L, 'Pacific/Apia') IN '$now'", true, apiaSkip, new long[]{apiaSkip, apiaAfter});
                assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}, 'Pacific/Apia') IN '$now'", false, apiaSkip, new long[]{apiaSkip, apiaAfter});
                assertHeldFactoryAcrossClocks("dateadd('d', 122_000, {ts}, 'Pacific/Apia') IN '$now'", true, apiaSkip, new long[]{apiaSkip, apiaAfter});
                assertHeldFactoryAcrossClocks("dateadd('d', -92_000, {ts}, 'Pacific/Apia') IN '$now'", true, apiaSkip, new long[]{apiaSkip, apiaAfter});
                // Pacific/Apia 1892-07-04 24h backward repeat: dateadd returns empty after +2h lookahead and retains row filter
                final long apia1892 = parseMicros("1892-07-04T12:00:00.000000Z");
                assertHeldFactoryAcrossClocks("dateadd('h', 1, {ts}, 'Pacific/Apia') IN '$now'", true, apia1892, new long[]{apia1892});
                // dstLookahead near Long.MAX_VALUE and narrowing ::timestamp overflow near Long.MAX_VALUE/1000 return false cleanly
                assertHeldFactoryAcrossClocks("to_timezone({ts}, 'Europe/London') IN '$now'", true, parseMicros("2262-04-11T23:00:00.000000Z"), new long[]{parseMicros("2262-04-11T23:00:00.000000Z")});
                assertHeldFactoryAcrossClocks("{ts}::timestamp IN '$now'", true, parseMicros("2262-04-11T23:47:16.854775Z"), new long[]{parseMicros("2262-04-11T23:47:16.854775Z")});

                // Default microsecond TIMESTAMP table (empty and populated) compiled mid-year and reused on Jan 1 and Jan 3
                execute("DROP TABLE t");
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts} - 9_221_593_407_217_921_032L) IN '[$today-2d, $today]'", true, jul15, new long[]{jul15, jan01, jan03});
                execute("INSERT INTO t VALUES ('2026-01-01T00:00:00.000000Z', '2026-01-01T00:00:00.000000Z', 1)");
                assertHeldFactoryAcrossClocks("timestamp_floor('y', {ts} - 9_221_593_407_217_921_032L) IN '[$today-2d, $today]'", true, jul15, new long[]{jul15, jan01, jan03});
                assertHeldFactoryAcrossClocks("timestamp_floor('1d', {ts}, '2026-01-01T00:00:00.000000Z')::timestamp_ns IN '$todayT00:00:00.000000100;100n'", false, dec31, new long[]{dec31, jan01});
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNamedZoneNearRangeEndKeepsRowFilter() throws Exception {
        // The conversions of a zone, and the walk over its changes of the clocks, would overflow
        // near the ends of the range of a nanosecond timestamp, from 1677-09-21T00:12Z to
        // 2262-04-11T23:47Z, so the functions of a zone map no interval back there and the row
        // filter selects the rows. A dateadd() also declines where its add could cross an end of the
        // range, and the floor where the bucket after the interval would come near it.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP_NS", "2024-01-01T00:00:00.000000Z", 432, 600_000_000L);
            try {
                final String[][] cases = {
                        {"2262-04-11T00:00:00.000000Z", "to_timezone(ts, 'Europe/London')", "to_timezone(ts)"},
                        {"1677-09-21T12:00:00.000000Z", "to_timezone(ts, 'Europe/London')", "to_timezone(ts)"},
                        {"2262-04-10T00:00:00.000000Z", "to_utc(ts, 'Europe/London')", "to_utc(ts)"},
                        {"1677-09-22T12:00:00.000000Z", "to_utc(ts, 'Europe/London')", "to_utc(ts)"},
                        {"2262-04-10T00:00:00.000000Z", "dateadd('h', 1, ts, 'Europe/London')", "dateadd('h',1,ts,'Europe/London')"},
                        // ten days from the ends, which the add of ten days could cross
                        {"1677-09-30T00:00:00.000000Z", "dateadd('d', 10, ts, 'Europe/London')", "dateadd('d',10,ts,'Europe/London')"},
                        {"2262-04-02T00:00:00.000000Z", "dateadd('d', -10, ts, 'Europe/London')", "dateadd('d',-10,ts,'Europe/London')"},
                        {"1677-09-21T06:00:00.000000Z", "timestamp_floor('h', ts, null, '00:00', 'Europe/London')", "timestamp_floor('1h',ts,null,'00:00','Europe/London')"},
                        // the bucket after that of 20:00 ends within four hours of the end, the one after
                        // that of 22:00 past it, and the bucket after 23:30 itself past it
                        {"2262-04-11T20:00:00.000000Z", "timestamp_floor('h', ts, null, '00:00', 'Europe/London')", "timestamp_floor('1h',ts,null,'00:00','Europe/London')"},
                        {"2262-04-11T22:00:00.000000Z", "timestamp_floor('h', ts, null, '00:00', 'Europe/London')", "timestamp_floor('1h',ts,null,'00:00','Europe/London')"},
                        {"2262-04-11T23:30:00.000000Z", "timestamp_floor('h', ts, null, '00:00', 'Europe/London')", "timestamp_floor('1h',ts,null,'00:00','Europe/London')"}
                };
                for (String[] c : cases) {
                    setCurrentMicros(parseMicros(c[0]));
                    assertQuery("SELECT count() FROM t WHERE " + c[1] + " IN '$now'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("filter: " + c[2] + " in [")
                            .returns("count\n0\n");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNamedZoneOpenEndAndBoundaryPointGuards() throws Exception {
        // Open-ended intervals whose single finite end lies near the opposite long limit (or whose
        // trailing bucket crosses Long.MAX_VALUE) and degenerate boundary points [MIN, MIN] and
        // [MAX, MAX] must decline exact inversion and keep the residual row filter rather than
        // wrapping local-to-UTC offsets across the long boundary and returning non-matching rows.
        assertMemoryLeak(() -> {
            try {
                // 1. TIMESTAMP_NS table with ordinary 1970-2025 rows plus a storable 2236 row.
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("""
                        INSERT INTO t VALUES
                            ('1970-01-01T00:00:00.000000000Z', '1970-01-01T00:00:00.000000000Z', 1),
                            ('2024-06-15T12:00:00.000000000Z', '2024-06-15T12:00:00.000000000Z', 2),
                            ('2025-06-15T12:00:00.000000000Z', '2025-06-15T12:00:00.000000000Z', 3),
                            ('2236-06-01T12:00:00.000000000Z', '2236-06-01T12:00:00.000000000Z', 4)""");

                // Nested 1677 origin floor widens lo to MIN while hi stays near Long.MIN_VALUE.
                final String nestedOriginPred =
                        "timestamp_floor('1h', timestamp_floor('1h', {ts}, null, '00:00', 'Australia/Sydney'), '1677-09-21T07:00:00.000000Z') IN '$now-3060981h;3h'";
                setCurrentMicros(parseMicros("2026-12-02T02:30:00.000000Z"));
                assertRowFilterKept(nestedOriginPred);
                Assert.assertEquals(0, rowCount(nestedOriginPred));

                // A cached factory compiled before the origin window keeps the residual filter on
                // TIMESTAMP_NS and evaluates 0 rows across both clocks.
                assertHeldFactoryAcrossClocks(
                        nestedOriginPred,
                        true,
                        parseMicros("2026-12-02T00:30:00.000000Z"),
                        new long[]{
                                parseMicros("2026-12-02T00:30:00.000000Z"),
                                parseMicros("2026-12-02T02:30:00.000000Z")
                        }
                );

                // Open upper end near Long.MAX_VALUE and degenerate [MAX, MAX] across all named-zone inverters.
                setCurrentMicros(parseMicros("2026-12-02T12:30:00.000000Z"));
                final String[] nanoPredicates = {
                        "timestamp_floor('1h', {ts}, null, '00:00', 'America/New_York') - 85636854775808 IN '$today+85961dT23:00;1h'",
                        "timestamp_floor('1n', {ts}, null, '00:00', 'America/New_York') - 85636854775808 IN '$today+85961dT23:59:59.999999999;1n'",
                        "to_timezone({ts}, 'America/New_York') - 85636854775808 IN '$today+85961dT23:59:59.999999999;1n'",
                        "to_utc({ts}, 'Australia/Sydney') - 85636854775808 IN '$today+85961dT23:59:59.999999999;1n'",
                        "dateadd('h', 1, {ts}, 'Australia/Sydney') - 85636854775808 IN '$today+85961dT23:59:59.999999999;1n'"
                };
                for (String predicate : nanoPredicates) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(0, rowCount(predicate));
                }

                // Open upper end with large strides whose bucketHi overflows Long.MAX_VALUE (2236)
                // or lands within America/New_York's offset of Long.MAX_VALUE (2116).
                final TimeZoneRules nyRules = NanosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "America/New_York");
                final long shiftToMax = 85_636_854_775_808L;
                for (String yearStart : new String[]{"2236-01-01T00:00:00.000000Z", "2116-01-01T00:00:00.000000Z"}) {
                    final long spring = nyRules.getNextDST(parseMicros(yearStart) * 1_000L);
                    final long gapLo = spring + nyRules.getOffset(spring - 1);
                    final long strideMin = (gapLo + 30L * 60_000_000_000L) / 60_000_000_000L;
                    final long startDay = (strideMin * 60_000_000_000L - shiftToMax) / 86_400_000_000_000L;
                    final String predicate = "timestamp_floor('" + strideMin + "m', {ts}, null, '00:00', 'America/New_York') - "
                            + shiftToMax + " IN '$today+" + (startDay - 20_789L) + "d;" + (106_751L - startDay) + "d'";
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(0, rowCount(predicate));
                }
                execute("DROP TABLE t");

                // 2. Default TIMESTAMP (micros) table with ordinary 1970-2025 rows.
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("""
                        INSERT INTO t VALUES
                            ('1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z', 1),
                            ('2024-06-15T12:00:00.000000Z', '2024-06-15T12:00:00.000000Z', 2),
                            ('2025-06-15T12:00:00.000000Z', '2025-06-15T12:00:00.000000Z', 3)""");
                final String[] microPredicates = {
                        // Single-function default-TIMESTAMP trigger hitting Long.MIN_VALUE + 1 on 2026-12-02.
                        "timestamp_floor('1h', {ts}, null, '00:00', 'Australia/Sydney') IN '$today-106772780d;-4h-54s-775T-807u'",
                        // Outer +1 shifts Long.MIN_VALUE + 1 to exact Long.MIN_VALUE (open lower bound) on 2026-12-02.
                        "timestamp_floor('1h', {ts}, null, '00:00', 'Australia/Sydney') + 1 IN '$today-106772780d;-4h-54s-775T-807u'",
                        // Degenerate [MIN, MIN] and [MAX, MAX] boundary points across named-zone functions.
                        "timestamp_floor('1U', {ts}, null, '00:00', 'Australia/Sydney') + 14454775807 IN '$today-106772780dT00:00:00;-1u'",
                        "to_timezone({ts}, 'Australia/Sydney') + 14454775807 IN '$today-106772780dT00:00:00;-1u'",
                        "to_timezone({ts}, 'America/New_York') - 14454775808 IN '$today+106731201dT23:59:59.999999;1u'",
                        "to_utc({ts}, 'Australia/Sydney') - 14454775808 IN '$today+106731201dT23:59:59.999999;1u'",
                        "dateadd('h', 1, {ts}, 'Australia/Sydney') - 14454775808 IN '$today+106731201dT23:59:59.999999;1u'"
                };
                for (String predicate : microPredicates) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(0, rowCount(predicate));
                }

                // A cached factory compiled 5 days later (inside safe bounds -> EXACT) must fail
                // closed instead of returning non-matching rows if re-executed on 2026-12-02.
                final String easiestSql =
                        "SELECT ts, v FROM t WHERE timestamp_floor('1h', ts, null, '00:00', 'Australia/Sydney') + 1 IN '$today-106772780d;-4h-54s-775T-807u'";
                setCurrentMicros(parseMicros("2026-12-07T12:30:00.000000Z"));
                try (RecordCursorFactory factory = select(easiestSql)) {
                    Assert.assertFalse(Chars.contains(getPlanSink(easiestSql).getSink(), "ilter"));
                    setCurrentMicros(parseMicros("2026-12-02T12:30:00.000000Z"));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                        Assert.fail("expected out-of-range cached execution to fail closed");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "TICK interval is out of range of the timestamp function");
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNamedZoneOpenEndAndBoundaryPointIntervals() throws Exception {
        // Direct unit coverage for slot-aware limit guards in hasEndNearLongLimits(),
        // isIntervalEndNearLongLimits(), invertFloorNamedTzIntervals(), and sibling inverters.
        assertMemoryLeak(() -> {
            final long margin = MicrosTimestampDriver.INSTANCE.fromHours(48);
            final long guardMargin = 2 * margin;
            final long minSafe = Long.MIN_VALUE + guardMargin;
            final long maxSafe = Long.MAX_VALUE - guardMargin;
            final long hour = MicrosTimestampDriver.INSTANCE.fromHours(1);

            // Slot-aware sentinel checks: [MIN, MAX] is open at both ends, whereas [MIN, MIN] and
            // [MAX, MAX] hold a finite endpoint right on the opposite limit.
            Assert.assertFalse(MonotonicTimestampFunction.isIntervalEndNearLongLimits(Long.MIN_VALUE, Long.MAX_VALUE, minSafe, maxSafe));
            Assert.assertTrue(MonotonicTimestampFunction.isIntervalEndNearLongLimits(Long.MIN_VALUE, Long.MIN_VALUE, minSafe, maxSafe));
            Assert.assertTrue(MonotonicTimestampFunction.isIntervalEndNearLongLimits(Long.MAX_VALUE, Long.MAX_VALUE, minSafe, maxSafe));
            Assert.assertTrue(MonotonicTimestampFunction.isIntervalEndNearLongLimits(Long.MIN_VALUE, minSafe - 1, minSafe, maxSafe));
            Assert.assertFalse(MonotonicTimestampFunction.isIntervalEndNearLongLimits(Long.MIN_VALUE, minSafe, minSafe, maxSafe));
            Assert.assertTrue(MonotonicTimestampFunction.isIntervalEndNearLongLimits(Long.MIN_VALUE, maxSafe + 1, minSafe, maxSafe));
            Assert.assertTrue(MonotonicTimestampFunction.isIntervalEndNearLongLimits(maxSafe + 1, Long.MAX_VALUE, minSafe, maxSafe));
            Assert.assertFalse(MonotonicTimestampFunction.isIntervalEndNearLongLimits(maxSafe, Long.MAX_VALUE, minSafe, maxSafe));
            Assert.assertTrue(MonotonicTimestampFunction.isIntervalEndNearLongLimits(minSafe - 1, Long.MAX_VALUE, minSafe, maxSafe));

            final LongList limitCheck = new LongList();
            limitCheck.add(0L, hour);
            limitCheck.add(Long.MIN_VALUE, Long.MAX_VALUE);
            Assert.assertFalse(MonotonicTimestampFunction.hasEndNearLongLimits(limitCheck, 0, guardMargin));
            limitCheck.add(Long.MAX_VALUE, Long.MAX_VALUE);
            Assert.assertTrue(MonotonicTimestampFunction.hasEndNearLongLimits(limitCheck, 0, guardMargin));
            limitCheck.setPos(4);
            limitCheck.add(Long.MIN_VALUE, Long.MIN_VALUE);
            Assert.assertTrue(MonotonicTimestampFunction.hasEndNearLongLimits(limitCheck, 0, guardMargin));

            final Interval scratch = new Interval();

            // 1. timestamp_floor('1h', ..., 'Australia/Sydney') & '1U' boundary checks
            final ObjList<Function> sydneyFloorArgs = new ObjList<>();
            sydneyFloorArgs.add(new StrConstant("1h"));
            sydneyFloorArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            sydneyFloorArgs.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            sydneyFloorArgs.add(new StrConstant("00:00"));
            sydneyFloorArgs.add(new StrConstant("Australia/Sydney"));
            try (Function fn = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, sydneyFloorArgs, positions(5), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                assertInverted(floor, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, Long.MIN_VALUE + 4 * hour);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, minSafe - hour);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE - 4 * hour, Long.MAX_VALUE);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, maxSafe, Long.MAX_VALUE);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE, Long.MAX_VALUE);

                // Safe open-ended intervals right inside the margin remain EXACT.
                final long safeLo = parseMicros("2024-01-15T00:00:00.000000Z");
                final long safeHi = parseMicros("2024-01-15T00:59:59.999999Z");
                final long sydneyOff = MicrosTimestampDriver.INSTANCE.fromHours(11);
                assertInverted(floor, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, safeLo, Long.MIN_VALUE, safeHi - sydneyOff);
                assertInverted(floor, scratch, MonotonicTimestampFunction.EXACT, safeLo, Long.MAX_VALUE, safeLo - sydneyOff, Long.MAX_VALUE);

                // Multi-interval rollback: interval 0 succeeds, interval 1 declines in floorPreimageShifted,
                // isIntervalEndNearLongLimits, or afterBucket; intervals must be restored to original size.
                final long[][] failingSecondIntervals = {
                        // floorPreimageShifted fails: hi near Long.MAX_VALUE overflows c = add(floor(hi), 1h)
                        {Long.MAX_VALUE - 1, Long.MAX_VALUE - 1},
                        // isIntervalEndNearLongLimits fails: open lo with hi near Long.MIN_VALUE
                        {Long.MIN_VALUE, Long.MIN_VALUE + hour},
                        // afterBucket fails: pieceLo <= maxSafe, pieceLo + 1h > maxSafe with open hi
                        {maxSafe - hour / 2, Long.MAX_VALUE}
                };
                for (long[] bad : failingSecondIntervals) {
                    final LongList multi = new LongList();
                    multi.add(safeLo, safeHi);
                    multi.add(bad[0], bad[1]);
                    Assert.assertEquals(MonotonicTimestampFunction.NONE, floor.invertTimestampIntervals(multi, 0, scratch));
                    assertIntervals(multi, safeLo, safeHi, bad[0], bad[1]);
                }
            }

            // 1U floor reaches exact [MIN, MIN] and [MAX, MAX] after floorPreimageShifted.
            final ObjList<Function> microFloorArgs = new ObjList<>();
            microFloorArgs.add(new StrConstant("1U"));
            microFloorArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            microFloorArgs.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            microFloorArgs.add(new StrConstant("00:00"));
            microFloorArgs.add(new StrConstant("Australia/Sydney"));
            try (Function fn = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, microFloorArgs, positions(5), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, Long.MIN_VALUE);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE, Long.MAX_VALUE);
            }

            // Large-stride floor: afterBucket overflows Long.MAX_VALUE on both open-upper and finite intervals.
            final ObjList<Function> wideFloorArgs = new ObjList<>();
            wideFloorArgs.add(new StrConstant("100000000d"));
            wideFloorArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            wideFloorArgs.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            wideFloorArgs.add(new StrConstant("00:00"));
            wideFloorArgs.add(new StrConstant("America/New_York"));
            try (Function fn = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, wideFloorArgs, positions(5), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                // pieceLo = 100_000_000d (well below maxSafe), but afterBucket = 200_000_000d overflows Long.MAX_VALUE.
                final long oneBucket = MicrosTimestampDriver.INSTANCE.fromDays(100_000_000);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, oneBucket, Long.MAX_VALUE);
                assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, 0L, 0L);
            }

            // Open-ended interval anchored at a spring-forward DST gap where a 40m bucket starts
            // strictly inside the gap (02:40..03:20 across 02:00->03:00 in America/New_York): local
            // [03:00, 03:20) re-floors to 02:00 (< 02:40), so the preimage begins at 03:20 EDT = 07:20Z.
            final ObjList<Function> gapFloorArgs = new ObjList<>();
            gapFloorArgs.add(new StrConstant("40m"));
            gapFloorArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            gapFloorArgs.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            gapFloorArgs.add(new StrConstant("00:00"));
            gapFloorArgs.add(new StrConstant("America/New_York"));
            try (Function fn = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, gapFloorArgs, positions(5), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                assertInverted(
                        floor,
                        scratch,
                        MonotonicTimestampFunction.EXACT,
                        parseMicros("2024-03-10T02:40:00.000000Z"),
                        Long.MAX_VALUE,
                        parseMicros("2024-03-10T07:20:00.000000Z"),
                        Long.MAX_VALUE
                );
            }

            // 2. Sibling named-zone inverters reject [MIN, MIN] and [MAX, MAX] while keeping [MIN, MAX] exact.
            final ObjList<Function> tzArgs = new ObjList<>();
            tzArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            tzArgs.add(new StrConstant("Australia/Sydney"));
            try (Function fn = new ToTimezoneTimestampFunctionFactory().newInstance(0, tzArgs, positions(2), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction toTz = (MonotonicTimestampFunction) fn;
                assertInverted(toTz, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
                assertInverted(toTz, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, Long.MIN_VALUE);
                assertInverted(toTz, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE, Long.MAX_VALUE);
            }

            final ObjList<Function> utcArgs = new ObjList<>();
            utcArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            utcArgs.add(new StrConstant("Australia/Sydney"));
            try (Function fn = new ToUTCTimestampFunctionFactory().newInstance(0, utcArgs, positions(2), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction toUtc = (MonotonicTimestampFunction) fn;
                assertInverted(toUtc, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
                assertInverted(toUtc, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, Long.MIN_VALUE);
                assertInverted(toUtc, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE, Long.MAX_VALUE);
            }

            final ObjList<Function> addArgs = new ObjList<>();
            addArgs.add(new CharConstant('h'));
            addArgs.add(new IntConstant(1));
            addArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            addArgs.add(new StrConstant("Australia/Sydney"));
            try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, addArgs, positions(4), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction dateAdd = (MonotonicTimestampFunction) fn;
                assertInverted(dateAdd, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, Long.MIN_VALUE);
                assertInverted(dateAdd, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE, Long.MAX_VALUE);
            }
        });
    }

    @Test
    public void testNamedZonePastLastRepresentableDstTransition() throws Exception {
        // Wide spans, cast chains, microsecond boundary years, persisted views across the last
        // representable DST transition, and non-advancing TimeZoneRules must all terminate cleanly
        // without looping, OOMing, or hanging ViewCompilerJob.compileAllViews().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2026-12-01T12:00:00.000000000Z', '2026-12-01T12:00:00.000000000Z', 1),
                        ('2261-12-31T12:00:00.000000000Z', '2261-12-31T12:00:00.000000000Z', 2)
                    """);
            execute("CREATE TABLE t_us (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_us VALUES ('2026-12-01T12:00:00.000000Z', '2026-12-01T12:00:00.000000Z', 1)");
            try {
                // 1. Storable MAX_NANO_YEAR = 2261 in Africa/Cairo (last representable DST is 2261-10-31)
                setCurrentMicros(parseMicros("2026-12-01T12:00:00.000000Z"));
                final String[] cairoPredicates = {
                        "to_utc({ts}, 'Africa/Cairo') IN '[$today, 2261-12-31]'",
                        "to_utc({ts}, 'Africa/Cairo') IN '$today;85_861d'",
                        "to_utc({ts}, 'Africa/Cairo') IN '$today + 235y'",
                        "dateadd('h', 1, {ts}, 'Africa/Cairo') IN '[$today, 2261-12-31]'",
                        "timestamp_floor('h', {ts}, null, '00:00', 'Africa/Cairo') IN '[$today, 2261-12-31]'",
                        "timestamp_floor('45m', {ts}, null, '00:00', 'Africa/Cairo') IN '[$today, 2261-12-31]'"
                };
                for (String predicate : cairoPredicates) {
                    assertNoRowFilter(predicate);
                    assertSameRowsAsRowFilter(predicate);
                }
                Assert.assertEquals(2L, rowCount("to_utc({ts}, 'Africa/Cairo') IN '[$today, 2261-12-31]'"));

                // 2. Factory compiled in 2026 and executed after clock advances to 2262-04-06
                final String runtimeSql = "SELECT count() FROM t WHERE to_utc(ts, 'Europe/London') IN '$now'";
                try (RecordCursorFactory factory = select(runtimeSql)) {
                    setCurrentMicros(parseMicros("2262-04-06T00:00:00.000000Z"));
                    assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n0\n");
                }

                // 3. Ordinary TIMESTAMP (micros) table via ts::timestamp_ns spanning to 2262-04-06
                //    and native micros at 294246-12 ($today + 292220y)
                setCurrentMicros(parseMicros("2026-12-01T12:00:00.000000Z"));
                for (String expr : new String[]{
                        "to_utc({ts}::timestamp_ns, 'Europe/London') IN '$today;85_958d'",
                        "dateadd('h', 1, {ts}::timestamp_ns, 'Africa/Cairo') IN '$today + 235y'",
                        "timestamp_floor('h', {ts}::timestamp_ns, null, '00:00', 'Africa/Cairo') IN '$today + 235y'",
                        "to_utc({ts}, 'Europe/London') IN '$today + 292_220y'",
                        "dateadd('h', 1, {ts}, 'Europe/London') IN '$today + 292_220y'",
                        "timestamp_floor('h', {ts}, null, '00:00', 'Europe/London') IN '$today + 292_220y'"
                }) {
                    assertSqlCursors(
                            "SELECT * FROM t_us WHERE " + expr.replace("{ts}", "ts2"),
                            "SELECT * FROM t_us WHERE " + expr.replace("{ts}", "ts")
                    );
                }
                Assert.assertEquals(1L, countRows("SELECT count() FROM t_us WHERE to_utc(ts::timestamp_ns, 'Europe/London') IN '$today;85_958d'"));

                // 4. Persisted CREATE VIEW created just before 2262-03-28T01:00Z and recompiled
                //    by ViewCompilerJob.compileAllViews() after the clock crosses it
                setCurrentMicros(parseMicros("2262-03-28T00:58:55.000000Z"));
                execute("CREATE VIEW v_b1 AS (SELECT * FROM t_us WHERE to_utc(ts::timestamp_ns, 'Europe/London') IN '$now + 1m')");
                setCurrentMicros(parseMicros("2262-03-28T01:00:05.000000Z"));
                final ObjList<TableToken> tempSink = new ObjList<>();
                ViewCompilerJob.compileAllViews(engine, sqlExecutionContext, tempSink);
                assertQuery("SELECT count() FROM v_b1")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("count\n0\n");
            } finally {
                setCurrentMicros(-1);
            }
        });

        // 5. Fail-closed guards when getNextDST() does not advance past instant:
        //    utcIntervalsToLocal must return false and leave intervals untouched across narrow,
        //    wide lower-window, and wide upper-window walks.
        final long margin = MicrosTimestampDriver.INSTANCE.fromHours(48);
        final TimeZoneRulesMillis nonAdvancing = new TimeZoneRulesMillis(ZoneId.of("Europe/London").getRules());
        final long base = parseMicros("2024-01-15T12:00:00.000000Z");
        for (long hi : new long[]{base + 1_000L, base + 4 * margin + 1}) {
            final LongList intervals = new LongList();
            intervals.add(1L, 2L);
            intervals.add(base, hi);
            Assert.assertFalse(IntervalUtils.utcIntervalsToLocal(nonAdvancing, intervals, 2, margin));
            assertIntervals(intervals, 1L, 2L, base, hi);
        }

        // Wide interval whose lower endpoint advances normally while the upper endpoint fails to advance.
        final TimeZoneRules london = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
        final long wideHi = base + 5 * margin;
        final TimeZoneRules failingUpper = new CountingTimeZoneRules(london) {
            @Override
            public long getNextDST(long utcEpoch) {
                return utcEpoch >= wideHi - margin ? utcEpoch : super.getNextDST(utcEpoch);
            }
        };
        final LongList upperFailIntervals = new LongList();
        upperFailIntervals.add(1L, 2L);
        upperFailIntervals.add(base, wideHi);
        Assert.assertFalse(IntervalUtils.utcIntervalsToLocal(failingUpper, upperFailIntervals, 2, margin));
        assertIntervals(upperFailIntervals, 1L, 2L, base, wideHi);
    }

    @Test
    public void testNestedConstantShiftOpenLowerPreservesUnderflowAndCeilWrap() throws Exception {
        // When a non-zero-origin floor widens a multi-interval TICK predicate to [LONG_NULL, hi],
        // a nested negative constant shift must keep lo open and grade SUPERSET when reachable
        // inputs can hit LONG_NULL or wrap, so inner ::TIMESTAMP_NS underflow errors and
        // timestamp_ceil wraparound rows still run through the residual filter, while safe nested
        // chains keep their filter-free fast path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_underflow (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_underflow VALUES ('1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE t_ceil (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_ceil VALUES ('2262-04-11T23:47:00.000000Z', '2262-04-11T23:47:00.000000Z')");
            execute("CREATE TABLE t_safe (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_safe VALUES
                    ('2026-12-01T23:30:00.000000Z', '2026-12-01T23:30:00.000000Z'),
                    ('2026-12-02T12:00:00.000000Z', '2026-12-02T12:00:00.000000Z'),
                    ('2026-12-05T12:00:00.000000Z', '2026-12-05T12:00:00.000000Z')
                    """);
            final long beforeOrigin = parseMicros("2026-12-01T12:00:00.000000Z");
            final long onOrigin = parseMicros("2026-12-02T12:00:00.000000Z");
            try {
                final String[] underflowWrappers = {
                        "dateadd('h', -1, (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS)",
                        "to_timezone((ts - 10_000_000_000_000_000L)::TIMESTAMP_NS, '-05:00')",
                        "to_utc((ts - 10_000_000_000_000_000L)::TIMESTAMP_NS, '+05:00')",
                        "(ts - 10_000_000_000_000_000L)::TIMESTAMP_NS - 3_600_000_000_000L",
                        "(ts - 10_000_000_000_000_000L)::TIMESTAMP_NS + (-3_600_000_000_000L)",
                        "dateadd('h', -1, (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS, 'UTC')",
                        "dateadd('h', -1, timestamp_floor('1m', (ts - 10_000_000_000_000_000L)::TIMESTAMP_NS))"
                };
                for (String wrapper : underflowWrappers) {
                    final String sql = "SELECT count() FROM t_underflow WHERE timestamp_floor('1d', "
                            + wrapper
                            + ", '2026-12-02T00:00:00.000000000Z') IN '[$today, $today+2d]'";
                    setCurrentMicros(onOrigin);
                    try (RecordCursorFactory factory = select(sql)) {
                        planSink.of(factory, sqlExecutionContext);
                        Assert.assertTrue("expected residual row filter for " + wrapper + "\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                            Assert.fail("expected ImplicitCastException for " + wrapper);
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                        }
                    }

                    // Cached factory compiled before the floor origin must retain the filter across the origin.
                    setCurrentMicros(beforeOrigin);
                    try (RecordCursorFactory factory = select(sql)) {
                        planSink.of(factory, sqlExecutionContext);
                        Assert.assertTrue("expected residual row filter before origin for " + wrapper + "\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                        setCurrentMicros(onOrigin);
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                            Assert.fail("expected ImplicitCastException on cached factory for " + wrapper);
                        } catch (ImplicitCastException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                        }
                    }
                }

                // timestamp_ceil wraparound behind a negative constant shift and non-zero-origin floor
                final String[] ceilPredicates = {
                        "timestamp_floor('1d', dateadd('s', -30, timestamp_ceil('m', {ts}::TIMESTAMP_NS)), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today+2d]'",
                        "timestamp_floor('1d', dateadd('s', -30, timestamp_ceil('m', {ts}::TIMESTAMP_NS), 'UTC'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today+2d]'"
                };
                for (String template : ceilPredicates) {
                    final String sql = "SELECT count() FROM t_ceil WHERE " + template.replace("{ts}", "ts");
                    final String controlSql = "SELECT count() FROM t_ceil WHERE " + template.replace("{ts}", "ts2");
                    setCurrentMicros(onOrigin);
                    assertQuery(controlSql).noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
                    assertQuery(sql)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanContaining("ilter")
                            .returns("count\n1\n");

                    setCurrentMicros(beforeOrigin);
                    try (RecordCursorFactory factory = select(sql)) {
                        planSink.of(factory, sqlExecutionContext);
                        Assert.assertTrue("expected residual row filter before origin\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                        setCurrentMicros(onOrigin);
                        assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n1\n");
                    }
                }

                // Safe nested chains whose inner floor is 0 (no underflow possible) stay filter-free EXACT.
                setCurrentMicros(onOrigin);
                final String[][] safeExactCases = {
                        {
                                "timestamp_floor('1d', dateadd('h', -1, {ts}::TIMESTAMP_NS), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today+2d]'",
                                "count\n2\n"
                        },
                        {
                                "timestamp_floor('1d', dateadd('h', -1, dateadd('h', -1, {ts})), '2026-12-02T00:00:00.000000Z') IN '[$today, $today+2d]'",
                                "count\n2\n"
                        },
                        {
                                "timestamp_floor('1d', dateadd('h', -1, {ts}::TIMESTAMP_NS, 'UTC'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today+2d]'",
                                "count\n2\n"
                        },
                        {
                                "timestamp_ceil('m', {ts}::TIMESTAMP_NS) IN '$today'",
                                "count\n1\n"
                        },
                        {
                                "dateadd('h', 1, {ts}::TIMESTAMP_NS) IN '$today'",
                                "count\n2\n"
                        },
                        {
                                "to_timezone({ts}::TIMESTAMP_NS, '+01:00') IN '$today'",
                                "count\n2\n"
                        },
                        {
                                "to_utc({ts}::TIMESTAMP_NS, '-01:00') IN '$today'",
                                "count\n2\n"
                        },
                        {
                                "({ts}::TIMESTAMP_NS + 3_600_000_000_000L) IN '$today'",
                                "count\n2\n"
                        },
                        {
                                "({ts}::TIMESTAMP_NS - (-3_600_000_000_000L)) IN '$today'",
                                "count\n2\n"
                        }
                };
                for (String[] c : safeExactCases) {
                    assertQuery("SELECT count() FROM t_safe WHERE " + c[0].replace("{ts}", "ts2"))
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(c[1]);
                    assertQuery("SELECT count() FROM t_safe WHERE " + c[0].replace("{ts}", "ts"))
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .withPlanNotContaining("ilter")
                            .returns(c[1]);
                }

                // Calendar timestamp_ceil has no fixed size and keeps its residual filter on TICK predicates.
                assertQuery("SELECT count() FROM t_safe WHERE timestamp_ceil('M', ts) IN '[$today, 2027-01-01]'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("ilter")
                        .returns("count\n3\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNoIrTickKeepsRowFilterAcrossClocks() throws Exception {
        // Parse-on-evaluation TICK expressions whose future offsets, durations, repeats, or
        // day-aligned slots overflow under a monotonic chain must keep their residual row filter
        // while retaining interval pruning, so cached factories reused on a later matching day
        // never throw or drop rows under lenient background execution.
        final long thu2026 = parseMicros("2026-04-09T12:00:00.000000Z");
        final long fri2026 = parseMicros("2026-04-10T12:00:00.000000Z");
        final long sat2026 = parseMicros("2026-04-11T12:00:00.000000Z");
        final long tue2026At09 = parseMicros("2026-04-07T09:00:00.000000Z");
        final long mon2026 = parseMicros("2026-04-13T12:00:00.000000Z");
        final long wed2025 = parseMicros("2025-04-09T12:00:00.000000Z");
        final long thu2025 = parseMicros("2025-04-10T12:00:00.000000Z");

        assertMemoryLeak(() -> {
            try {
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            ('2020-01-02T12:00:00.000000000Z', '2020-01-02T12:00:00.000000000Z', 11),
                            ('2026-04-13T08:00:30.000000000Z', '2026-04-13T08:00:30.000000000Z', 40),
                            ('2137-01-13T00:04:33.709551616Z', '2137-01-13T00:04:33.709551616Z', 20),
                            ('2261-12-25T12:00:00.000000000Z', '2261-12-25T12:00:00.000000000Z', 30)
                        """);

                // 1. Offset ignored by a [now - 1d, now + 6d] guess: 2026-04-09 - 200y is Sun
                // (filtered out by #Mon); 1 day later 1826-04-10 is Mon and overflows MIN + 100000d.
                assertHeldNoIrFactoryAcrossClocks(
                        "t",
                        "dateadd('d', 100000, {ts}) IN '[2020-01, $today - 200y]#Mon;1h'",
                        thu2026,
                        "v\n",
                        fri2026,
                        "v\n20\n"
                );

                // 2. Named timezone + offset + duration: 2025-04-09 + 237y is Wed (filtered out by
                // #Thu); 1 day later 2262-04-10T00:00;24h crosses MAX_NS - 24h while row v=11 matches.
                assertHeldNoIrFactoryAcrossClocks(
                        "t",
                        "to_timezone({ts}, 'America/New_York') IN '[2020-01, $today + 237y]#Thu;24h'",
                        wed2025,
                        "v\n11\n",
                        thu2025,
                        "v\n11\n"
                );

                // 3. Zero-offset + duration: compiled on Friday (filtered out by #Sat); 1 day later
                // Saturday + 120d exceeds MAX_NS - 86080d while row v=30 matches.
                assertHeldNoIrFactoryAcrossClocks(
                        "t",
                        "dateadd('d', -86080, {ts}) IN '[2020-01, $today]#Sat;120d'",
                        fri2026,
                        "v\n",
                        sat2026,
                        "v\n30\n"
                );

                // 4. Zero-offset, zero-duration, day-alignment ignored: compiled Tuesday 09:00Z
                // (now + 6d = Mon 09:00Z < MAX_NS - 2068694h = Mon 09:47:16Z); reused 6 days later
                // on Monday, T[09..10]:00 reaches 10:00:59.999999999Z and overflows.
                assertHeldNoIrFactoryAcrossClocks(
                        "t",
                        "dateadd('h', -2068694, {ts}) IN '$todayT[09..10]:00#Mon'",
                        tue2026At09,
                        "v\n",
                        mon2026,
                        "v\n"
                );

                execute("CREATE TABLE t_micro (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t_micro VALUES ('2262-04-11T23:00:00.000000Z', '2262-04-11T23:00:00.000000Z', 50)");
                assertHeldNoIrFactoryAcrossClocks(
                        "t_micro",
                        "dateadd('h', -2068694, {ts}::timestamp_ns) IN '$todayT[09..10]:00#Mon'",
                        tue2026At09,
                        "v\n",
                        mon2026,
                        "v\n50\n"
                );

                // 5. Benign probe-only query drops the residual filter and keeps the fast path.
                setCurrentMicros(mon2026);
                assertQuery("SELECT v FROM t WHERE dateadd('h', 1, ts) IN '$todayT[09..10]:00'")
                        .noLeakCheck()
                        .withPlanNotContaining("ilter")
                        .withPlanContaining("intervals: [(\"2026-04-13T08:00:00.000000000Z\",\"2026-04-13T08:00:59.999999999Z\"),(\"2026-04-13T09:00:00.000000000Z\",\"2026-04-13T09:00:59.999999999Z\")]")
                        .returns("v\n40\n");
                assertSameRowsAsRowFilter("dateadd('h', 1, {ts}) IN '$todayT[09..10]:00'");

                // 6. Repeating century-scale stride keeps the residual filter across a filtered-out day.
                assertHeldNoIrFactoryAcrossClocks(
                        "t",
                        "dateadd('d', -20000, {ts}) IN '$today#Sat;1h;100y;3'",
                        fri2026,
                        "v\n",
                        sat2026,
                        "v\n"
                );

                // 7. Truly IR-less expression (per-element #workday) declines computeProbeBounds()
                // before validate() so compile validates it once, keeps the residual filter, and
                // retains interval pruning.
                setCurrentMicros(mon2026);
                final String noIrSql = "SELECT v FROM t WHERE dateadd('h', 1, ts) IN '[2020-01-01, $today#workday]'";
                final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
                try (RecordCursorFactory factory = select(noIrSql)) {
                    Assert.assertEquals(1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
                    planSink.of(factory, sqlExecutionContext);
                    final CharSequence plan = planSink.getSink();
                    Assert.assertTrue("expected residual row filter\n" + plan, Chars.contains(plan, "ilter"));
                    Assert.assertTrue("expected interval pruning\n" + plan, Chars.contains(plan, "Interval forward scan on: t"));
                    assertFactory(factory).withContext(sqlExecutionContext).returns("v\n40\n");
                }
                assertSameRowsAsRowFilter("dateadd('h', 1, {ts}) IN '[2020-01-01, $today#workday]'");

                // 8. Malformed ir == null literal under a monotonic chain still fails at compile time.
                final String invalidSql = "SELECT * FROM t WHERE dateadd('h', 1, ts) IN '[2020-01, $today]#Mon;1x'";
                assertExceptionNoLeakCheck(invalidSql, invalidSql.indexOf("'["), "Invalid duration unit");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNonZeroOriginFloorCachedSelectAcrossOrigin() throws Exception {
        // A non-zero-origin floor widens any interval straddling its origin to [LONG_NULL, hi].
        // When compiled before the origin (where hi < origin drops to empty), chains whose inner
        // functions cannot invert [LONG_NULL, finiteHi] exactly must still keep their residual row
        // filter so a cached factory does not fail once the clock reaches the origin, while chains
        // whose inner functions invert [LONG_NULL, finiteHi] cleanly keep their filter-free fast
        // path.
        assertMemoryLeak(() -> {
            final String origin = "'2024-01-02T00:00:00.000000Z'";
            final long compileTime = parseMicros("2024-01-01T12:00:00.000000Z");
            final long[] runTimes = {
                    compileTime,
                    parseMicros("2024-01-02T12:00:00.000000Z"),
                    parseMicros("2024-01-03T12:00:00.000000Z")
            };
            try {
                createTable("TIMESTAMP", "2023-12-31T00:00:00.000000Z", 720, 600_000_000L);
                final String[] microFilteredChains = {
                        "timestamp_floor('1h', timestamp_ceil('h', timestamp_floor('1m', {ts})), " + origin + ")",
                        "timestamp_floor('1h', dateadd('h', 1, {ts}, 'UTC'), " + origin + ")",
                        "timestamp_floor('1h', dateadd('h', 1, {ts}, 'America/New_York'), " + origin + ")",
                        "timestamp_floor('1h', to_timezone(to_timezone({ts}, '+01:00'), '+01:00'), " + origin + ")",
                        "timestamp_floor('1h', dateadd('h', 1, timestamp_floor('1m', {ts})), " + origin + ")",
                        "timestamp_floor('1h', timestamp_ceil('h', {ts}), " + origin + ", '00:00', '+02:00')",
                        "timestamp_floor('1h', to_timezone(to_timezone({ts}, 'Europe/London'), '-02:00'), " + origin + ")",
                        "timestamp_floor('1h', dateadd('h', -2, to_timezone({ts}, '+03:00')), " + origin + ")"
                };
                for (String chain : microFilteredChains) {
                    assertHeldFactoryAcrossClocks(chain + " IN '$today'", true, compileTime, runTimes);
                }
                // Compile 1s before origin and re-execute 1s after origin on a multi-interval TICK list.
                final long[] acrossOriginTimes = {
                        parseMicros("2024-01-01T23:59:59.000000Z"),
                        parseMicros("2024-01-02T00:00:01.000000Z"),
                        parseMicros("2024-01-02T00:10:00.000000Z")
                };
                assertHeldFactoryAcrossClocks(
                        "timestamp_floor('1h', timestamp_ceil('h', {ts}), " + origin + ") IN '[$now - 5m..$now, 2024-01-04]'",
                        false,
                        acrossOriginTimes[0],
                        acrossOriginTimes
                );
                assertHeldFactoryAcrossClocks(
                        "timestamp_floor('1h', timestamp_ceil('h', timestamp_floor('1m', {ts})), " + origin + ") IN '[$now - 5m..$now, 2024-01-04]'",
                        true,
                        acrossOriginTimes[0],
                        acrossOriginTimes
                );
                final String[] microExactChains = {
                        "timestamp_floor('1h', {ts}, " + origin + ")",
                        "timestamp_floor('1h', {ts}::timestamp_ns, " + origin + ")",
                        "timestamp_floor('1h', timestamp_ceil('h', {ts}), " + origin + ")",
                        "timestamp_floor('1h', timestamp_floor('1m', timestamp_ceil('h', {ts})), " + origin + ")",
                        "cast(timestamp_floor('1h', timestamp_ceil('h', {ts}), " + origin + ") AS timestamp_ns)",
                        "timestamp_floor('1h', timestamp_floor('15m', {ts}), " + origin + ")",
                        "timestamp_floor('1h', to_timezone({ts}, '+02:00'), " + origin + ")",
                        "timestamp_floor('1h', to_timezone({ts}, 'Europe/London'), " + origin + ")",
                        "timestamp_floor('1h', dateadd('h', -1, {ts}, 'UTC'), " + origin + ")"
                };
                for (String chain : microExactChains) {
                    assertHeldFactoryAcrossClocks(chain + " IN '$today'", false, compileTime, runTimes);
                }
                execute("DROP TABLE t");

                createTable("TIMESTAMP_NS", "2023-12-31T00:00:00.000000Z", 720, 600_000_000L);
                final String[] nanoFilteredChains = {
                        "timestamp_floor('1h', timestamp_ceil('h', {ts}), " + origin + ")",
                        "timestamp_floor('1h', to_timezone({ts}, '+02:00'), " + origin + ")",
                        "timestamp_floor('1h', dateadd('h', 2, {ts}), " + origin + ")",
                        "timestamp_floor('1h', to_timezone({ts}, '+02:00'), " + origin + ", '00:00', '+02:00')"
                };
                for (String chain : nanoFilteredChains) {
                    assertHeldFactoryAcrossClocks(chain + " IN '$today'", true, compileTime, runTimes);
                }
                final String[] nanoExactChains = {
                        "timestamp_floor('1h', {ts}, " + origin + ")",
                        "timestamp_floor('1h', to_timezone({ts}, '-02:00'), " + origin + ")"
                };
                for (String chain : nanoExactChains) {
                    assertHeldFactoryAcrossClocks(chain + " IN '$today'", false, compileTime, runTimes);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testNonZeroOriginFloorWalUpdateReplayedAfterWindowExits() throws Exception {
        // A WAL UPDATE whose TICK window straddles a non-zero floor origin at commit time must not
        // lose rows when ApplyWal2TableJob compiles and replays it after the wall clock has exited
        // that window.
        assertMemoryLeak(() -> {
            final String origin = "'2024-01-02T00:00:00.000000Z'";
            try {
                final String[][] cases = {
                        {
                                "2024-01-02T00:30:00.000000Z",
                                "2024-01-02T03:00:00.000000Z",
                                "timestamp_floor('1h', timestamp_ceil('h', ts), " + origin + ") IN '[$now - 1h..$now, 2024-01-04]'"
                        },
                        {
                                "2024-01-02T12:00:00.000000Z",
                                "2024-01-03T12:00:00.000000Z",
                                "timestamp_floor('1h', timestamp_ceil('h', ts), " + origin + ", '00:00', '+02:00') IN '$today'"
                        },
                        {
                                "2024-01-02T12:00:00.000000Z",
                                "2024-01-03T12:00:00.000000Z",
                                "timestamp_floor('1h', to_timezone(to_timezone(ts, 'Europe/London'), '-02:00'), " + origin + ") IN '$today'"
                        }
                };
                for (int i = 0; i < cases.length; i++) {
                    final String[] c = cases[i];
                    final String walTable = "t_wal_" + i;
                    final String noWalTable = "t_nowal_" + i;
                    setCurrentMicros(parseMicros(c[0]));
                    execute("CREATE TABLE " + walTable + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    execute("CREATE TABLE " + noWalTable + " (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    final String values = "VALUES ('2024-01-01T10:00:00.000000Z', 1), ('2024-01-04T10:00:00.000000Z', 1)";
                    execute("INSERT INTO " + walTable + " " + values);
                    execute("INSERT INTO " + noWalTable + " " + values);
                    drainWalQueue();

                    execute("UPDATE " + walTable + " SET v = 99 WHERE " + c[2]);
                    execute("UPDATE " + noWalTable + " SET v = 99 WHERE " + c[2]);

                    // Advance the wall clock past the origin-straddling window before WAL apply runs.
                    setCurrentMicros(parseMicros(c[1]));
                    drainWalQueue();

                    Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName(walTable)));
                    assertSqlCursors("SELECT ts, v FROM " + noWalTable + " ORDER BY ts", "SELECT ts, v FROM " + walTable + " ORDER BY ts");
                    assertQuery("SELECT count() FROM " + walTable + " WHERE v = 99")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns(i == 0 ? "count\n2\n" : "count\n1\n");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testOpenStartAndEndOfZoneConversion() throws Exception {
        // An outer floor from an origin inside the day of the literal opens the start of the
        // intervals that it maps back, as every timestamp before the origin floors to it, and the
        // functions of a zone keep that start open
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP", "2023-12-31T00:00:00.000000Z", 720, 600_000_000L);
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                for (String chain : new String[]{
                        "to_utc({ts}, 'Europe/London')",
                        "dateadd('m', -90, {ts}, 'America/New_York')",
                        "timestamp_floor('h', {ts}, null, '00:00', 'Europe/London')",
                        "to_timezone({ts}, 'Australia/Lord_Howe')"
                }) {
                    final String predicate = "timestamp_floor('15m', " + chain + ", '2024-01-02T12:00:00.000000Z') IN '$today'";
                    assertNoRowFilter(predicate);
                    assertSameRowsAsRowFilter(predicate);
                    Assert.assertTrue(chain, rowCount(predicate) > 0);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
        // The conversion of an open interval keeps the open ends, splits a finite end where the
        // clocks spring forward, and coalesces adjacent runs where the clocks fall back: to_utc()
        // maps to 2024-03-31T01:30Z from local 01:30 and before, as the skipped local times map
        // with the offset from before, and from 02:00 to 02:30; from 2024-10-27T00:30Z on it maps
        // from local 01:30 on (01:30..02:00 first occurrences joined with 02:00 on)
        final TimeZoneRules london = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
        final long margin = MicrosTimestampDriver.INSTANCE.fromHours(48);
        final LongList intervals = new LongList();
        intervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
        IntervalUtils.utcIntervalsToLocal(london, intervals, 0, margin);
        assertIntervals(intervals, Long.MIN_VALUE, Long.MAX_VALUE);
        intervals.clear();
        intervals.add(Long.MIN_VALUE, parseMicros("2024-03-31T01:30:00.000000Z"));
        IntervalUtils.utcIntervalsToLocal(london, intervals, 0, margin);
        assertIntervals(
                intervals,
                Long.MIN_VALUE, parseMicros("2024-03-31T01:30:00.000000Z"),
                parseMicros("2024-03-31T02:00:00.000000Z"), parseMicros("2024-03-31T02:30:00.000000Z")
        );
        intervals.clear();
        intervals.add(parseMicros("2024-10-27T00:30:00.000000Z"), Long.MAX_VALUE);
        IntervalUtils.utcIntervalsToLocal(london, intervals, 0, margin);
        assertIntervals(
                intervals,
                parseMicros("2024-10-27T01:30:00.000000Z"), Long.MAX_VALUE
        );
        // the intervals before the start index stay, and those of two intervals that interleave
        // around the spring forward come out in order
        intervals.clear();
        intervals.add(1L, 2L);
        intervals.add(parseMicros("2024-03-31T01:10:00.000000Z"), parseMicros("2024-03-31T01:19:59.999999Z"));
        intervals.add(parseMicros("2024-03-31T01:30:00.000000Z"), parseMicros("2024-03-31T01:39:59.999999Z"));
        IntervalUtils.utcIntervalsToLocal(london, intervals, 2, margin);
        assertIntervals(
                intervals,
                1L, 2L,
                parseMicros("2024-03-31T01:10:00.000000Z"), parseMicros("2024-03-31T01:19:59.999999Z"),
                parseMicros("2024-03-31T01:30:00.000000Z"), parseMicros("2024-03-31T01:39:59.999999Z"),
                parseMicros("2024-03-31T02:10:00.000000Z"), parseMicros("2024-03-31T02:19:59.999999Z"),
                parseMicros("2024-03-31T02:30:00.000000Z"), parseMicros("2024-03-31T02:39:59.999999Z")
        );
    }

    @Test
    public void testOpenAndEmptyIntervalsOfZoneFunctions() throws Exception {
        // The functions of a zone keep an open end of the intervals that they map back, and map no
        // interval back from none. No TICK literal makes an open end, as its intervals are finite.
        assertMemoryLeak(() -> {
            final Interval scratch = new Interval();
            // dateadd() by an hour in London: from 2024-03-31T00:30Z the local time plus an hour lies in
            // the gap from 01:00 to 02:00, which converts back with the offset from before, so the
            // timestamps from 00:30Z on return 01:30Z and later
            final ObjList<Function> addArgs = new ObjList<>();
            addArgs.add(new CharConstant('h'));
            addArgs.add(new IntConstant(1));
            addArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            addArgs.add(new StrConstant("Europe/London"));
            try (Function function = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, addArgs, positions(4), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction dateAdd = (MonotonicTimestampFunction) function;
                Assert.assertTrue(dateAdd.isExactForFiniteIntervals(scratch));
                final LongList intervals = new LongList();
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, dateAdd.invertTimestampIntervals(intervals, 0, scratch));
                Assert.assertEquals(0, intervals.size());
                assertInverted(
                        dateAdd,
                        scratch,
                        MonotonicTimestampFunction.EXACT,
                        parseMicros("2024-03-31T01:30:00.000000Z"),
                        Long.MAX_VALUE,
                        parseMicros("2024-03-31T00:30:00.000000Z"),
                        parseMicros("2024-03-31T00:59:59.999999Z"),
                        parseMicros("2024-03-31T01:00:00.000000Z"),
                        Long.MAX_VALUE
                );
            }
            // the floor by hours to London time, and by months, whose buckets vary in width
            for (String unit : new String[]{"h", "M"}) {
                final ObjList<Function> floorArgs = new ObjList<>();
                floorArgs.add(new StrConstant(unit));
                floorArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
                floorArgs.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
                floorArgs.add(new StrConstant("00:00"));
                floorArgs.add(new StrConstant("Europe/London"));
                try (Function function = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, floorArgs, positions(5), configuration, sqlExecutionContext)) {
                    final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) function;
                    if (unit.equals("M")) {
                        Assert.assertFalse(floor.isExactForFiniteIntervals(scratch));
                        assertInverted(floor, scratch, MonotonicTimestampFunction.NONE, parseMicros("2024-03-01T00:00:00.000000Z"), parseMicros("2024-03-31T23:59:59.999999Z"));
                        continue;
                    }
                    Assert.assertTrue(floor.isExactForFiniteIntervals(scratch));
                    assertInverted(floor, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
                    // the local hours from 00:00 on 2024-03-31, which starts in GMT
                    assertInverted(
                            floor,
                            scratch,
                            MonotonicTimestampFunction.EXACT,
                            parseMicros("2024-03-31T00:00:00.000000Z"),
                            Long.MAX_VALUE,
                            parseMicros("2024-03-31T00:00:00.000000Z"),
                            Long.MAX_VALUE
                    );
                    // up to 02:00 on 2024-10-27, the second 01:00 hour of which ends at 02:00Z
                    assertInverted(
                            floor,
                            scratch,
                            MonotonicTimestampFunction.EXACT,
                            Long.MIN_VALUE,
                            parseMicros("2024-10-27T01:00:00.000000Z"),
                            Long.MIN_VALUE,
                            parseMicros("2024-10-27T01:59:59.999999Z")
                    );
                }
            }
        });
    }

    @Test
    public void testOpenLowerWraparoundKeepsRowFilter() throws Exception {
        // When an outer non-zero-origin floor (or effectiveOffset != 0) widens a finite interval
        // to [LONG_NULL, hi], a positive effective zone offset wraps inputs near Long.MAX_VALUE to
        // negative values that clamp to the origin and satisfy the predicate. Direct TIMESTAMP
        // columns stay capped at 9999-12-31 and keep their filter-free fast path, while
        // TIMESTAMP_NS and nested monotonic chains must decline and retain the residual row filter.
        assertMemoryLeak(() -> {
            final long anchor = parseMicros("2026-12-02T12:00:00.000000Z");
            final long beforeOrigin = parseMicros("2026-12-01T12:00:00.000000Z");
            final long pastOrigin = parseMicros("2026-12-10T12:00:00.000000Z");
            try {
                // 1. Nested dateadd('d', 103819094, ts) over valid TIMESTAMP row 9999-12-31T23:59:59Z
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO t VALUES ('9999-12-31T23:59:59.000000Z', '9999-12-31T23:59:59.000000Z', 1)");
                setCurrentMicros(anchor);
                final String[] nestedMicroPredicates = {
                        "timestamp_floor('1d', to_timezone(dateadd('d', 103819094, {ts}), 'Australia/Sydney'), '2026-12-02T00:00:00Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', to_utc(dateadd('d', 103819094, {ts}), 'America/Los_Angeles'), '2026-12-02T00:00:00Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', dateadd('s', -1, dateadd('d', 103819094, {ts}), 'Pacific/Kiritimati'), '2026-12-02T00:00:00Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', dateadd('s', 0, dateadd('d', 103819094, {ts}), 'Pacific/Kiritimati'), '2026-12-02T00:00:00Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('1h', dateadd('d', 103819094, {ts}), null, '00:00', 'Australia/Sydney'), '2026-12-02T00:00:00Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('7m', dateadd('d', 103819094, {ts}), null, '00:00', 'Australia/Sydney'), '2026-12-02T00:00:00Z') IN '[$today, $today + 2d]'"
                };
                for (String predicate : nestedMicroPredicates) {
                    assertRowFilterKept(predicate);
                    assertSameRowsAsRowFilter(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
                // Direct TIMESTAMP (no inner shift or cast) cannot wrap and stays filter-free.
                for (String predicate : new String[]{
                        "timestamp_floor('1d', to_timezone({ts}, 'Australia/Sydney'), '2026-12-02T00:00:00Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', {ts}, '2026-12-02T00:00:00Z', '00:00', '+10:00') IN '[$today, $today + 2d]'"
                }) {
                    assertNoRowFilter(predicate);
                    assertSameRowsAsRowFilter(predicate);
                    Assert.assertEquals(predicate, 0L, rowCount(predicate));
                }
                execute("DROP TABLE t");

                // 2. Valid TIMESTAMP row 2262-04-11T20:00:00.000000Z widened via ts::TIMESTAMP_NS
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO t VALUES ('2262-04-11T20:00:00.000000Z', '2262-04-11T20:00:00.000000Z', 1)");
                final String[] nanoCastMatchingPredicates = {
                        "timestamp_floor('1d', to_timezone({ts}::TIMESTAMP_NS, 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', to_utc({ts}::TIMESTAMP_NS, 'America/Los_Angeles'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', dateadd('s', -1, {ts}::TIMESTAMP_NS, 'Pacific/Kiritimati'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('1h', {ts}::TIMESTAMP_NS, null, '00:00', 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('7m', {ts}::TIMESTAMP_NS, null, '00:00', 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('1h', {ts}::TIMESTAMP_NS, null, '00:00', '+10:00'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', {ts}::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', {ts}::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', 'Australia/Sydney') IN '[$today, $today + 2d]'",
                        "timestamp_floor_utc('1d', {ts}::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') IN '[$today - 1d, $today + 2d]'",
                        "timestamp_floor('1d', dateadd('h', -1, to_timezone({ts}::TIMESTAMP_NS, 'Australia/Sydney')), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'"
                };
                for (String predicate : nanoCastMatchingPredicates) {
                    setCurrentMicros(anchor);
                    assertRowFilterKept(predicate);
                    assertSameRowsAsRowFilter(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
                // Negative fixed offset on AllConstFunc cannot wrap past Long.MAX_VALUE: stays
                // filter-free for return-local floor, and keeps SUPERSET filter for return-utc.
                assertNoRowFilter("timestamp_floor('1d', {ts}::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '-02:00') IN '[$today, $today + 2d]'");
                assertSameRowsAsRowFilter("timestamp_floor('1d', {ts}::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '-02:00') IN '[$today, $today + 2d]'");
                assertRowFilterKept("timestamp_floor_utc('1d', {ts}::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '-02:00') IN '[$today, $today + 2d]'");
                assertSameRowsAsRowFilter("timestamp_floor_utc('1d', {ts}::TIMESTAMP_NS, '2026-12-02T00:00:00.000000000Z', '00:00', '-02:00') IN '[$today, $today + 2d]'");

                // Cached factory compiled before origin must keep its filter and return the
                // wrapped row once the clock crosses the origin, without throwing.
                final long[] clockSteps = {beforeOrigin, anchor, pastOrigin};
                for (String predicate : nanoCastMatchingPredicates) {
                    assertHeldFactoryAcrossClocks(predicate, true, beforeOrigin, clockSteps);
                }
                execute("DROP TABLE t");

                // 3. Legacy pre-PR-#7550 TIMESTAMP_NS row at Long.MAX_VALUE (2262-04-11T23:47:16.854775807Z)
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY NONE");
                execute("INSERT INTO t VALUES ('2261-12-31T00:00:00.000000000Z', '2261-12-31T00:00:00.000000000Z', 1)");
                final TableToken token = engine.verifyTableName("t");
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                final String tableDir = configuration.getDbRoot() + "/" + token.getDirName();
                writeLongLE(tableDir + "/default/ts.d", Long.MAX_VALUE);
                writeLongLE(tableDir + "/default/ts2.d", Long.MAX_VALUE);
                try (TxWriter txWriter = new TxWriter(configuration.getFilesFacade(), configuration);
                     Path path = new Path()) {
                    path.of(tableDir).concat(TableUtils.TXN_FILE_NAME).$();
                    txWriter.ofRW(path.$(), ColumnType.TIMESTAMP_NANO, PartitionBy.NONE);
                    txWriter.finishPartitionSizeUpdate(Long.MAX_VALUE, Long.MAX_VALUE);
                    txWriter.commit(new ObjList<>());
                }
                setCurrentMicros(anchor);
                final String[] legacyNanoPredicates = {
                        "timestamp_floor('1d', to_timezone({ts}, 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', to_utc({ts}, 'America/Los_Angeles'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', dateadd('s', -1, {ts}, 'Pacific/Kiritimati'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('1h', {ts}, null, '00:00', 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('7m', {ts}, null, '00:00', 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'",
                        "timestamp_floor('1d', timestamp_floor('1h', {ts}, null, '00:00', '+10:00'), '2026-12-02T00:00:00.000000000Z') IN '[$today, $today + 2d]'"
                };
                for (String predicate : legacyNanoPredicates) {
                    assertRowFilterKept(predicate);
                    assertSameRowsAsRowFilter(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
            } finally {
                setCurrentMicros(-1);
            }

            // 4. Direct unit checks: empty intervals stay EXACT, while open-lower with finite
            //    upper declines on TIMESTAMP_NS for all four named-timezone overrides.
            final Interval scratch = new Interval();
            final long nanoHi = parseMicros("2026-12-04T00:00:00.000000Z") * 1_000L;
            final ObjList<Function> tzArgs = new ObjList<>();
            tzArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
            tzArgs.add(new StrConstant("Australia/Sydney"));
            try (Function f = new ToTimezoneTimestampFunctionFactory().newInstance(0, tzArgs, positions(2), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction fn = (MonotonicTimestampFunction) f;
                final LongList empty = new LongList();
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, fn.invertTimestampIntervals(empty, 0, scratch));
                Assert.assertEquals(0, empty.size());
                assertInverted(fn, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, nanoHi);
                assertInverted(fn, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
            }
            final ObjList<Function> utcArgs = new ObjList<>();
            utcArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
            utcArgs.add(new StrConstant("America/Los_Angeles"));
            try (Function f = new ToUTCTimestampFunctionFactory().newInstance(0, utcArgs, positions(2), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction fn = (MonotonicTimestampFunction) f;
                final LongList empty = new LongList();
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, fn.invertTimestampIntervals(empty, 0, scratch));
                Assert.assertEquals(0, empty.size());
                assertInverted(fn, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, nanoHi);
                assertInverted(fn, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
            }
            final ObjList<Function> addArgs = new ObjList<>();
            addArgs.add(new CharConstant('s'));
            addArgs.add(new IntConstant(-1));
            addArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
            addArgs.add(new StrConstant("Pacific/Kiritimati"));
            try (Function f = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, addArgs, positions(4), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction fn = (MonotonicTimestampFunction) f;
                assertInverted(fn, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, nanoHi);
            }
            for (String strideUnit : new String[]{"1h", "7m"}) {
                final ObjList<Function> floorArgs = new ObjList<>();
                floorArgs.add(new StrConstant(strideUnit));
                floorArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
                floorArgs.add(TimestampConstant.TIMESTAMP_NANO_NULL);
                floorArgs.add(new StrConstant("00:00"));
                floorArgs.add(new StrConstant("Australia/Sydney"));
                try (Function f = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, floorArgs, positions(5), configuration, sqlExecutionContext)) {
                    final MonotonicTimestampFunction fn = (MonotonicTimestampFunction) f;
                    final LongList empty = new LongList();
                    Assert.assertEquals(MonotonicTimestampFunction.EXACT, fn.invertTimestampIntervals(empty, 0, scratch));
                    Assert.assertEquals(0, empty.size());
                    assertInverted(fn, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, nanoHi);
                    assertInverted(fn, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
                }
            }
        });
    }

    @Test
    public void testNanoNonWrappingZonesKeepFilterFreeTickAndLegacyOpenUpper() throws Exception {
        assertMemoryLeak(() -> {
            final long anchor = parseMicros("2026-12-02T12:00:00.000000Z");
            final long beforeOrigin = parseMicros("2026-12-01T12:00:00.000000Z");
            final long pastOrigin = parseMicros("2026-12-10T12:00:00.000000Z");
            try {
                // 1. Direct TIMESTAMP_NS table: zones whose tail forward shift near Long.MAX_VALUE
                //    is <= 0 keep their filter-free fast path across non-zero-origin floors.
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            ('2026-12-01T12:00:00.000000000Z', '2026-12-01T12:00:00.000000000Z', 1),
                            ('2026-12-02T12:00:00.000000000Z', '2026-12-02T12:00:00.000000000Z', 2),
                            ('2026-12-05T12:00:00.000000000Z', '2026-12-05T12:00:00.000000000Z', 3)""");
                setCurrentMicros(anchor);
                final String[] nonWrappingPredicates = {
                        "timestamp_floor('1d', to_timezone({ts}, 'America/New_York'), '2026-12-02T00:00:00.000000000Z') IN '$today'",
                        "timestamp_floor('1d', to_timezone({ts}, 'Etc/UTC'), '2026-12-02T00:00:00.000000000Z') IN '$today'",
                        "timestamp_floor('1d', to_utc({ts}, 'Europe/London'), '2026-12-02T00:00:00.000000000Z') IN '$today'",
                        "timestamp_floor('1d', to_utc({ts}, 'Australia/Sydney'), '2026-12-02T00:00:00.000000000Z') IN '$today'",
                        "timestamp_floor('1d', timestamp_floor('1h', {ts}, null, '00:00', 'America/New_York'), '2026-12-02T00:00:00.000000000Z') IN '$today'",
                        "timestamp_floor('1d', dateadd('s', -1, {ts}, 'Etc/GMT+5'), '2026-12-02T00:00:00.000000000Z') IN '$today'"
                };
                for (String predicate : nonWrappingPredicates) {
                    assertNoRowFilter(predicate);
                    assertSameRowsAsRowFilter(predicate);
                    Assert.assertEquals(predicate, 2L, rowCount(predicate));
                }
                // dateadd('s', -1, ts, 'America/New_York') can still shift +1h across DST fall-back,
                // so it stays guarded and retains its residual filter on TIMESTAMP_NS.
                final String dstFallBackAdd = "timestamp_floor('1d', dateadd('s', -1, {ts}, 'America/New_York'), '2026-12-02T00:00:00.000000000Z') IN '$today'";
                assertRowFilterKept(dstFallBackAdd);
                assertSameRowsAsRowFilter(dstFallBackAdd);
                execute("DROP TABLE t");

                // 2. Legacy pre-PR-#7550 TIMESTAMP_NS rows at Long.MAX_VALUE - 10h30m and Long.MAX_VALUE:
                //    open-upper >= must use the actual offset at Long.MAX_VALUE (Apr 2262: London BST +1h,
                //    Sydney AEST +10h) rather than ref's season.
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY NONE");
                execute("""
                        INSERT INTO t VALUES
                            ('2261-12-30T00:00:00.000000000Z', '2261-12-30T00:00:00.000000000Z', 1),
                            ('2261-12-31T00:00:00.000000000Z', '2261-12-31T00:00:00.000000000Z', 2)""");
                final long nearMax = Long.MAX_VALUE - 10L * 3_600_000_000_000L - 30L * 60_000_000_000L;
                final TableToken token = engine.verifyTableName("t");
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                final String tableDir = configuration.getDbRoot() + "/" + token.getDirName();
                writeLongLE(tableDir + "/default/ts.d", nearMax, Long.MAX_VALUE);
                writeLongLE(tableDir + "/default/ts2.d", nearMax, Long.MAX_VALUE);
                try (TxWriter txWriter = new TxWriter(configuration.getFilesFacade(), configuration);
                     Path path = new Path()) {
                    path.of(tableDir).concat(TableUtils.TXN_FILE_NAME).$();
                    txWriter.ofRW(path.$(), ColumnType.TIMESTAMP_NANO, PartitionBy.NONE);
                    txWriter.finishPartitionSizeUpdate(nearMax, Long.MAX_VALUE);
                    txWriter.commit(new ObjList<>());
                }
                setCurrentMicros(anchor);

                // London Jan (0h) vs Apr 2262 BST (+1h): Long.MAX_VALUE wraps negative and is excluded,
                // while nearMax stays valid and the query remains filter-free.
                assertNoRowFilter("to_timezone({ts}, 'Europe/London') >= '2022-01-15T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("to_timezone({ts}, 'Europe/London') >= '2022-01-15T00:00:00.000000000Z'");
                Assert.assertEquals(1L, rowCount("to_timezone({ts}, 'Europe/London') >= '2022-01-15T00:00:00.000000000Z'"));

                // Sydney Dec (+11h) vs Apr 2262 AEST (+10h): nearMax (Long.MAX_VALUE - 10h30m) does NOT
                // wrap and must be returned (filter-free); Long.MAX_VALUE wraps negative and is excluded.
                assertNoRowFilter("to_timezone({ts}, 'Australia/Sydney') >= '2026-12-02T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("to_timezone({ts}, 'Australia/Sydney') >= '2026-12-02T00:00:00.000000000Z'");
                Assert.assertEquals(1L, rowCount("to_timezone({ts}, 'Australia/Sydney') >= '2026-12-02T00:00:00.000000000Z'"));

                // Fixed-offset floor +10:00: Long.MAX_VALUE wraps negative; without origin only nearMax
                // matches (filter-free); with origin 2026-12-02, >= origin matches both (clamped to origin),
                // while >= 2026-12-05 matches only nearMax.
                assertNoRowFilter("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'");
                Assert.assertEquals(1L, rowCount("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'"));

                assertNoRowFilter("timestamp_floor('1d', {ts}, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("timestamp_floor('1d', {ts}, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'");
                Assert.assertEquals(2L, rowCount("timestamp_floor('1d', {ts}, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'"));

                assertNoRowFilter("timestamp_floor('1d', {ts}, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') >= '2026-12-05T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("timestamp_floor('1d', {ts}, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') >= '2026-12-05T00:00:00.000000000Z'");
                Assert.assertEquals(1L, rowCount("timestamp_floor('1d', {ts}, '2026-12-02T00:00:00.000000000Z', '00:00', '+10:00') >= '2026-12-05T00:00:00.000000000Z'"));

                // Named-TZ dateadd('s', -1, ts, 'Pacific/Kiritimati') >= ... wraps both nearMax and
                // Long.MAX_VALUE (+14h > 10h30m); keeps residual filter and returns 0 rows.
                assertRowFilterKept("dateadd('s', -1, {ts}, 'Pacific/Kiritimati') >= '2026-12-02T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("dateadd('s', -1, {ts}, 'Pacific/Kiritimati') >= '2026-12-02T00:00:00.000000000Z'");
                Assert.assertEquals(0L, rowCount("dateadd('s', -1, {ts}, 'Pacific/Kiritimati') >= '2026-12-02T00:00:00.000000000Z'"));
                execute("DROP TABLE t");

                // 3. Cached factory compiled before origin for AllConstFunc with negative tzOffset
                //    over a nested negative dateadd, plus named-TZ TICK inversions over a nested
                //    negative dateadd near Long.MIN_VALUE, must retain their residual filters.
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO t VALUES ('1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z', 1)");
                final long[] clockSteps = {beforeOrigin, anchor, pastOrigin};
                for (String predicate : new String[]{
                        "timestamp_floor('1d', dateadd('d', -106751991, {ts}), '2026-12-02T00:00:00Z', '00:00', '-08:00') IN '$today'",
                        "timestamp_floor('1d', to_utc(dateadd('d', -106751991, {ts}), 'Australia/Sydney'), '2026-12-02T00:00:00Z') IN '$today'",
                        "timestamp_floor('1d', timestamp_floor('1h', dateadd('d', -106751991, {ts}), null, '00:00', 'America/New_York'), '2026-12-02T00:00:00Z') IN '$today'",
                        "timestamp_floor('1d', dateadd('h', 1, dateadd('d', -106751991, {ts}), 'Australia/Sydney'), '2026-12-02T00:00:00Z') IN '$today'"
                }) {
                    assertHeldFactoryAcrossClocks(predicate, true, beforeOrigin, clockSteps);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testDateAddWithTimezoneNegativeShiftOpenLowerUnderflow() throws Exception {
        assertMemoryLeak(() -> {
            final long now2025 = parseMicros("2025-01-01T00:00:00.000000Z");
            try {
                // 1. TIMESTAMP (micros): America/Phoenix LMT (-7:28:18) vs tail (-7:00) wraps
                //    00:00:00Z and 00:10:00Z to year 294247, while 05:00:00Z stays negative and
                //    floors to 1967-01-01. Open-lower TICK inversion must keep the row filter.
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            ('1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z', 1),
                            ('1970-01-01T00:10:00.000000Z', '1970-01-01T00:10:00.000000Z', 2),
                            ('1970-01-01T05:00:00.000000Z', '1970-01-01T05:00:00.000000Z', 3),
                            ('2025-01-01T12:00:00.000000Z', '2025-01-01T12:00:00.000000Z', 4)""");
                setCurrentMicros(now2025);

                final String phoenixMicros = "timestamp_floor('1d', dateadd('s', -85636500, dateadd('d', -106751000, {ts}), 'America/Phoenix'), '1967-01-01') IN '$today - 58y'";
                assertRowFilterKept(phoenixMicros);
                Assert.assertEquals(2L, rowCount(phoenixMicros));
                assertQuery("SELECT v FROM t WHERE " + phoenixMicros.replace("{ts}", "ts"))
                        .noLeakCheck()
                        .returns("""
                                v
                                3
                                4
                                """);

                // Direct TIMESTAMP micros column with shift <= Long.MIN_VALUE + 48h must also
                // decline open-lower TICK inversion (and upper-overflow finite TICK).
                final String apiaDirect = "timestamp_floor('1d', dateadd('d', -106751991, {ts}, 'Pacific/Apia'), '1967-01-01') IN '$today - 58y'";
                assertRowFilterKept(apiaDirect);
                final String honoluluDirectFiniteOverflow = "dateadd('d', -106751991, {ts}, 'Pacific/Honolulu') IN '$today'";
                assertRowFilterKept(honoluluDirectFiniteOverflow);

                // Benign nested negative shift far above Long.MIN_VALUE stays filter-free.
                final String benignNested = "timestamp_floor('1d', dateadd('h', -1, dateadd('d', -7, {ts}), 'America/Phoenix'), '2024-12-25T00:00:00.000000Z') IN '$today - 7d'";
                assertNoRowFilter(benignNested);
                assertSameRowsAsRowFilter(benignNested);
                Assert.assertEquals(4L, rowCount(benignNested));
                execute("DROP TABLE t");

                // 2. TIMESTAMP_NS: Pacific/Honolulu, Atlantic/Reykjavik (UTC+0 today, west-of-UTC
                //    LMT), and America/Bogota (1992 historical DST) wrap epoch-0 rows to year 2262.
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            ('1970-01-01T00:00:00.000000000Z', '1970-01-01T00:00:00.000000000Z', 1),
                            ('1970-01-01T00:20:00.000000000Z', '1970-01-01T00:20:00.000000000Z', 2),
                            ('1970-01-01T01:00:00.000000000Z', '1970-01-01T01:00:00.000000000Z', 3)""");
                setCurrentMicros(now2025);

                final String honoluluMulti = "timestamp_floor('1d', dateadd('s', -517300, dateadd('d', -106746, {ts}), 'Pacific/Honolulu'), '1969-01-01') IN '[$today - 57y, $today - 56y]'";
                assertRowFilterKept(honoluluMulti);
                assertQuery("SELECT v FROM t WHERE " + honoluluMulti.replace("{ts}", "ts"))
                        .noLeakCheck()
                        .returns("v\n3\n");

                final String honoluluSingle = "timestamp_floor('1d', dateadd('s', -517300, dateadd('d', -106746, {ts}), 'Pacific/Honolulu'), '1969-01-01') IN '$today - 56y'";
                assertRowFilterKept(honoluluSingle);
                assertQuery("SELECT v FROM t WHERE " + honoluluSingle.replace("{ts}", "ts"))
                        .noLeakCheck()
                        .returns("v\n3\n");

                final String reykjavikMulti = "timestamp_floor('1d', dateadd('s', -517300, dateadd('d', -106746, {ts}), 'Atlantic/Reykjavik'), '1969-01-01') IN '[$today - 57y, $today - 56y]'";
                assertRowFilterKept(reykjavikMulti);
                assertQuery("SELECT v FROM t WHERE " + reykjavikMulti.replace("{ts}", "ts"))
                        .noLeakCheck()
                        .returns("""
                                v
                                2
                                3
                                """);

                final String bogotaMulti = "timestamp_floor('1d', dateadd('s', -712627200, dateadd('d', -98504, {ts}), 'America/Bogota'), '1969-01-01') IN '[$today - 57y, $today - 56y]'";
                assertRowFilterKept(bogotaMulti);
                assertQuery("SELECT v FROM t WHERE " + bogotaMulti.replace("{ts}", "ts"))
                        .noLeakCheck()
                        .returns("""
                                v
                                2
                                3
                                """);

                // Finite TICK without an open lower bound stays filter-free even when isLowerNearMin is true.
                final String honoluluFinite = "dateadd('s', -517300, dateadd('d', -106746, {ts}), 'Pacific/Honolulu') IN '[$today - 57y, $today - 56y]'";
                assertNoRowFilter(honoluluFinite);
                assertSameRowsAsRowFilter(honoluluFinite);
                Assert.assertEquals(0L, rowCount(honoluluFinite));

                // Post-epoch-0 origin and $now TICK within the LMT wrap window also keeps the filter.
                setCurrentMicros(parseMicros("2025-01-01T00:01:00.000000Z"));
                final String postEpochOrigin = "timestamp_floor('1m', dateadd('s', -517300, dateadd('d', -106746, {ts}), 'Pacific/Honolulu'), '1970-01-01T00:01:00.000000000Z') IN '[$now - 20089d, $now - 28928159m];1m'";
                assertRowFilterKept(postEpochOrigin);
                assertQuery("SELECT v FROM t WHERE " + postEpochOrigin.replace("{ts}", "ts"))
                        .noLeakCheck()
                        .returns("v\n3\n");

                // 3. Direct invertTimestampIntervals() boundary assertions:
                //    - direct TIMESTAMP micros extreme negative shift declines open-lower [MIN, hi]
                //    - TIMESTAMP_NS positive shifts decline open-upper [lo, MAX], including
                //      saturating shift + zoneMaxPos near Long.MAX_VALUE
                final Interval scratch = new Interval();
                final long micro1967 = parseMicros("1967-01-01T00:00:00.000000Z");
                final ObjList<Function> apiaArgs = new ObjList<>();
                apiaArgs.add(new CharConstant('d'));
                apiaArgs.add(new IntConstant(-106_751_991));
                apiaArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
                apiaArgs.add(new StrConstant("Pacific/Apia"));
                try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, apiaArgs, positions(4), configuration, sqlExecutionContext)) {
                    assertInverted((MonotonicTimestampFunction) fn, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, micro1967);
                }

                final long nano2025 = now2025 * 1_000L;
                final ObjList<Function> utcPosArgs = new ObjList<>();
                utcPosArgs.add(new CharConstant('h'));
                utcPosArgs.add(new IntConstant(1));
                utcPosArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
                utcPosArgs.add(new StrConstant("UTC"));
                try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, utcPosArgs, positions(4), configuration, sqlExecutionContext)) {
                    assertInverted((MonotonicTimestampFunction) fn, scratch, MonotonicTimestampFunction.NONE, nano2025, Long.MAX_VALUE);
                }

                final ObjList<Function> nyMaxPosArgs = new ObjList<>();
                nyMaxPosArgs.add(new CharConstant('m'));
                nyMaxPosArgs.add(new IntConstant(153_722_867));
                nyMaxPosArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
                nyMaxPosArgs.add(new StrConstant("America/New_York"));
                try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, nyMaxPosArgs, positions(4), configuration, sqlExecutionContext)) {
                    assertInverted((MonotonicTimestampFunction) fn, scratch, MonotonicTimestampFunction.NONE, nano2025, Long.MAX_VALUE);
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testOverflowAtCompileKeepsRowFilter() throws Exception {
        // dateadd() by -15,000 weeks, about 287 years, maps 2024 back past the start of the range of
        // a nanosecond timestamp, so the query keeps the row filter, which selects the rows
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP_NS", "2024-01-01T00:00:00.000000Z", 432, 600_000_000L);
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                assertQuery("SELECT count() FROM t WHERE dateadd('w', -15_000, ts) IN '$today'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("filter: dateadd('w',-15000,ts) in [")
                        .returns("count\n0\n");
                // a shift that stays in range maps back exactly: 1,000 weeks are 7,000 days, so the
                // predicate selects the 144 rows of today
                assertQuery("SELECT count() FROM t WHERE dateadd('w', -1_000, ts) IN '$today - 7000d'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanNotContaining("ilter")
                        .returns("count\n144\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testOverflowAtRunFailsQuery() throws Exception {
        // A factory compiled on 1970-01-02 maps that day back by 15,000 weeks within the range of a
        // nanosecond timestamp, so it keeps no row filter. When it runs on 2024-01-02, that day maps
        // back past the start of the range, which the scan cannot narrow to, and without a row
        // filter to select the rows, the query fails at the literal.
        assertMemoryLeak(() -> {
            createTable("TIMESTAMP_NS", "2024-01-01T00:00:00.000000Z", 432, 600_000_000L);
            setCurrentMicros(parseMicros("1970-01-02T00:00:00.000000Z"));
            final String sql = "SELECT count() FROM t WHERE dateadd('w', -15_000, ts) IN '$today'";
            try (RecordCursorFactory factory = select(sql)) {
                Assert.assertFalse(Chars.contains(getPlanSink(sql).getSink(), "ilter"));
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n0\n");
                setCurrentMicros(parseMicros("2024-01-02T00:00:00.000000Z"));
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    cursor.hasNext();
                    Assert.fail("expected the query to fail");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "TICK interval is out of range of the timestamp function");
                    Assert.assertEquals(sql.indexOf("'$"), e.getPosition());
                }
                // the factory keeps working on a day that maps back within range
                setCurrentMicros(parseMicros("1970-01-03T00:00:00.000000Z"));
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n0\n");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testShiftSentinelBoundariesAndWrappedCastUnderflow() throws Exception {
        // Finite bounds shifted onto Long.MIN_VALUE (Numbers.LONG_NULL) or Long.MAX_VALUE must
        // decline rather than impersonating open sentinels for inner functions, and an open lower
        // bound on a widening cast wrapping an inner monotonic expression must keep the filter.
        final Interval io = new Interval();
        final long posShift = 7_200_000_000L;
        final long negShift = -7_200_000_000L;

        // invertConstantShift: null shift and exact sentinel hits decline; one step inside stays EXACT
        io.of(0L, 1_000L);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertConstantShift(io, Numbers.LONG_NULL, 0L, Long.MAX_VALUE));

        io.of(Long.MIN_VALUE + posShift, Long.MIN_VALUE + posShift + 1_000L);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertConstantShift(io, posShift, 0L, Long.MAX_VALUE));
        io.of(Long.MIN_VALUE + posShift + 1L, Long.MIN_VALUE + posShift + 1_000L);
        Assert.assertEquals(MonotonicTimestampFunction.EXACT, MonotonicTimestampFunction.invertConstantShift(io, posShift, 0L, Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE + 1L, io.getLo());
        Assert.assertEquals(Long.MIN_VALUE + 1_000L, io.getHi());

        io.of(Numbers.LONG_NULL, Long.MIN_VALUE + posShift);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertConstantShift(io, posShift, 0L, 0L));
        io.of(Numbers.LONG_NULL, Long.MIN_VALUE + posShift + 1L);
        Assert.assertEquals(MonotonicTimestampFunction.EXACT, MonotonicTimestampFunction.invertConstantShift(io, posShift, 0L, 0L));
        Assert.assertEquals(Numbers.LONG_NULL, io.getLo());
        Assert.assertEquals(Long.MIN_VALUE + 1L, io.getHi());

        io.of(Long.MAX_VALUE + negShift, Long.MAX_VALUE);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertConstantShift(io, negShift, 0L, Long.MAX_VALUE));
        io.of(Long.MAX_VALUE + negShift - 1L, Long.MAX_VALUE);
        Assert.assertEquals(MonotonicTimestampFunction.EXACT, MonotonicTimestampFunction.invertConstantShift(io, negShift, 0L, Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE - 1L, io.getLo());
        Assert.assertEquals(Long.MAX_VALUE, io.getHi());

        io.of(0L, Long.MAX_VALUE + negShift);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertConstantShift(io, negShift, 0L, Long.MAX_VALUE));
        io.of(0L, Long.MAX_VALUE + negShift - 1L);
        Assert.assertEquals(MonotonicTimestampFunction.EXACT, MonotonicTimestampFunction.invertConstantShift(io, negShift, 0L, Long.MAX_VALUE));
        Assert.assertEquals(-negShift, io.getLo());
        Assert.assertEquals(Long.MAX_VALUE - 1L, io.getHi());

        // Negative shift on nested chain (minTimestamp = Long.MIN_VALUE + 1): underflow into
        // open-upper or near-MAX interval declines; shift = -1 only maps MIN+1 to LONG_NULL
        // without wrapping positive; open-lower excludes the exact LONG_NULL hit (+1).
        Assert.assertFalse(MonotonicTimestampFunction.shiftWrapsIntoRange(0L, 0L, Long.MAX_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        Assert.assertFalse(MonotonicTimestampFunction.shiftWrapsIntoRange(-1L, 0L, Long.MAX_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        Assert.assertTrue(MonotonicTimestampFunction.shiftWrapsIntoRange(-2L, 0L, Long.MAX_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        Assert.assertFalse(MonotonicTimestampFunction.shiftWrapsIntoRange(-2L, Numbers.LONG_NULL, Long.MAX_VALUE, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        Assert.assertFalse(MonotonicTimestampFunction.shiftWrapsIntoRange(-2L, 0L, Long.MAX_VALUE - 2L, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        Assert.assertTrue(MonotonicTimestampFunction.shiftWrapsIntoRange(-2L, 0L, Long.MAX_VALUE - 1L, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        Assert.assertFalse(MonotonicTimestampFunction.shiftWrapsIntoRange(negShift, 0L, Long.MAX_VALUE, 0L, Long.MAX_VALUE));
        io.of(0L, Long.MAX_VALUE);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertConstantShift(io, negShift, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        io.of(Numbers.LONG_NULL, 0L);
        Assert.assertEquals(MonotonicTimestampFunction.EXACT, MonotonicTimestampFunction.invertConstantShift(io, negShift, Long.MIN_VALUE + 1, Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE - negShift + 1L, io.getLo());
        Assert.assertEquals(-negShift, io.getHi());

        // 6-arg invertConstantShift(..., keepOpenLower, keepOpenUpper): keeps the flagged open end
        // untouched and grades SUPERSET instead of truncating it to a finite cutoff.
        io.of(Numbers.LONG_NULL, 0L);
        Assert.assertEquals(MonotonicTimestampFunction.SUPERSET, MonotonicTimestampFunction.invertConstantShift(io, negShift, Long.MIN_VALUE + 1, Long.MAX_VALUE, true, false));
        Assert.assertEquals(Numbers.LONG_NULL, io.getLo());
        Assert.assertEquals(-negShift, io.getHi());

        io.of(Numbers.LONG_NULL, 0L);
        Assert.assertEquals(MonotonicTimestampFunction.EXACT, MonotonicTimestampFunction.invertConstantShift(io, negShift, 0L, Long.MAX_VALUE, false, false));
        Assert.assertEquals(Long.MIN_VALUE - negShift + 1L, io.getLo());
        Assert.assertEquals(-negShift, io.getHi());

        io.of(0L, Long.MAX_VALUE);
        Assert.assertEquals(MonotonicTimestampFunction.SUPERSET, MonotonicTimestampFunction.invertConstantShift(io, posShift, 0L, Long.MAX_VALUE, false, true));
        Assert.assertEquals(-posShift, io.getLo());
        Assert.assertEquals(Long.MAX_VALUE, io.getHi());

        io.of(0L, Long.MAX_VALUE);
        Assert.assertEquals(MonotonicTimestampFunction.EXACT, MonotonicTimestampFunction.invertConstantShift(io, posShift, 0L, Long.MAX_VALUE, false, false));
        Assert.assertEquals(-posShift, io.getLo());
        Assert.assertEquals(Long.MAX_VALUE - posShift, io.getHi());

        // shiftedFloor boundary checks: null shift, wrapping positive shift, non-wrapping positive
        // shift, saturating negative shift, and exact negative shift.
        Assert.assertEquals(Long.MIN_VALUE + 1L, MonotonicTimestampFunction.shiftedFloor(0L, Numbers.LONG_NULL, Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE + 1L, MonotonicTimestampFunction.shiftedFloor(0L, 1L, Long.MAX_VALUE));
        Assert.assertEquals(-1_000L, MonotonicTimestampFunction.shiftedFloor(-1_000L, 1_000L, 0L));
        Assert.assertEquals(Long.MIN_VALUE + 1L, MonotonicTimestampFunction.shiftedFloor(Long.MIN_VALUE + 500L, -500L, 0L));
        Assert.assertEquals(Long.MIN_VALUE + 1L, MonotonicTimestampFunction.shiftedFloor(Long.MIN_VALUE + 501L, -500L, 0L));

        // calendarShiftWrapsIntoRange: positive open-lower wraps, negative open-upper with negative
        // floor wraps, full open and finite ranges do not.
        Assert.assertFalse(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(1, Numbers.LONG_NULL, Long.MAX_VALUE, 0L));
        Assert.assertTrue(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(1, Numbers.LONG_NULL, 0L, 0L));
        Assert.assertFalse(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(1, 0L, Long.MAX_VALUE, 0L));
        Assert.assertFalse(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(-1, Numbers.LONG_NULL, Long.MAX_VALUE, Long.MIN_VALUE + 1L));
        Assert.assertFalse(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(-1, 0L, 1_000L, Long.MIN_VALUE + 1L));
        Assert.assertTrue(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(-1, 0L, Long.MAX_VALUE, Long.MIN_VALUE + 1L));
        Assert.assertFalse(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(-1, 0L, Long.MAX_VALUE, 0L));
        Assert.assertFalse(MonotonicTimestampFunction.calendarShiftWrapsIntoRange(0, Numbers.LONG_NULL, 0L, Long.MIN_VALUE + 1L));

        // invertZoneOffsetShift: exact margin boundary declines; one step inside stays SUPERSET
        final TimeZoneRules london = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
        final long margin = MicrosTimestampDriver.INSTANCE.fromHours(24);
        final long maxMicros = MicrosTimestampDriver.INSTANCE.getMaxDesignatedTimestamp();
        io.of(Long.MIN_VALUE + margin, 0L);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertZoneOffsetShift(io, london, MicrosTimestampDriver.INSTANCE, -1, 0L, maxMicros, false));
        io.of(Long.MIN_VALUE + margin + 1L, 0L);
        Assert.assertEquals(MonotonicTimestampFunction.SUPERSET, MonotonicTimestampFunction.invertZoneOffsetShift(io, london, MicrosTimestampDriver.INSTANCE, -1, 0L, maxMicros, false));
        Assert.assertEquals(Long.MIN_VALUE + 1L, io.getLo());

        io.of(0L, Long.MAX_VALUE - margin);
        Assert.assertEquals(MonotonicTimestampFunction.NONE, MonotonicTimestampFunction.invertZoneOffsetShift(io, london, MicrosTimestampDriver.INSTANCE, -1, 0L, maxMicros, false));
        io.of(0L, Long.MAX_VALUE - margin - 1L);
        Assert.assertEquals(MonotonicTimestampFunction.SUPERSET, MonotonicTimestampFunction.invertZoneOffsetShift(io, london, MicrosTimestampDriver.INSTANCE, -1, 0L, maxMicros, false));
        Assert.assertEquals(Long.MAX_VALUE - 1L, io.getHi());

        // invertZoneOffsetShift with a synthetic transition within 48h of Long.MAX_VALUE falls back
        // to SUPERSET instead of extrapolating ref's offset across the upper boundary.
        final TimeZoneRulesNanos boundaryTransitionRules =
                new TimeZoneRulesNanos(
                        ZoneRules.of(
                                ZoneOffset.UTC,
                                ZoneOffset.UTC,
                                List.of(),
                                List.of(
                                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 4, 11, 23, 0), ZoneOffset.UTC, ZoneOffset.ofHours(1)),
                                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 10, 12, 0, 0), ZoneOffset.ofHours(1), ZoneOffset.UTC)
                                ),
                                List.of(
                                        ZoneOffsetTransitionRule.of(Month.APRIL, 11, null, LocalTime.of(23, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, ZoneOffset.UTC, ZoneOffset.UTC, ZoneOffset.ofHours(1)),
                                        ZoneOffsetTransitionRule.of(Month.OCTOBER, 11, null, LocalTime.of(23, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, ZoneOffset.UTC, ZoneOffset.ofHours(1), ZoneOffset.UTC)
                                )
                        )
                );
        final long nanoLo = parseMicros("2026-07-15T00:00:00.000000Z") * 1_000L;
        io.of(nanoLo, Long.MAX_VALUE);
        Assert.assertEquals(
                MonotonicTimestampFunction.SUPERSET,
                MonotonicTimestampFunction.invertZoneOffsetShift(io, boundaryTransitionRules, NanosTimestampDriver.INSTANCE, -1, 0L, Long.MAX_VALUE, false)
        );
        Assert.assertEquals(Long.MAX_VALUE, io.getHi());

        // Direct TIMESTAMP_NS open-upper [lo, MAX] on a zone whose tail offset is 0 at Long.MAX_VALUE
        // (while maxTailOffset > 0 in summer) leaves hi = Long.MAX_VALUE and stays EXACT.
        final TimeZoneRulesNanos zeroAtMaxRules =
                new TimeZoneRulesNanos(
                        ZoneRules.of(
                                ZoneOffset.UTC,
                                ZoneOffset.UTC,
                                List.of(),
                                List.of(
                                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 1, 15, 1, 0), ZoneOffset.UTC, ZoneOffset.ofHours(1)),
                                        ZoneOffsetTransition.of(LocalDateTime.of(2020, 2, 15, 2, 0), ZoneOffset.ofHours(1), ZoneOffset.UTC)
                                ),
                                List.of(
                                        ZoneOffsetTransitionRule.of(Month.JANUARY, 15, null, LocalTime.of(1, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, ZoneOffset.UTC, ZoneOffset.UTC, ZoneOffset.ofHours(1)),
                                        ZoneOffsetTransitionRule.of(Month.FEBRUARY, 15, null, LocalTime.of(1, 0), false, ZoneOffsetTransitionRule.TimeDefinition.UTC, ZoneOffset.UTC, ZoneOffset.ofHours(1), ZoneOffset.UTC)
                                )
                        )
                );
        io.of(nanoLo, Long.MAX_VALUE);
        Assert.assertEquals(
                MonotonicTimestampFunction.EXACT,
                MonotonicTimestampFunction.invertZoneOffsetShift(io, zeroAtMaxRules, NanosTimestampDriver.INSTANCE, -1, 0L, Long.MAX_VALUE, false)
        );
        Assert.assertEquals(Long.MAX_VALUE, io.getHi());

        // Direct TIMESTAMP_NS open-upper [lo, MAX] on multi-interval zone inverters declines when
        // positive tail shift can wrap (Sydney), declines on nested negative underflow, and stays
        // EXACT when tail shift <= 0 on a direct column (New York).
        final LongList openUpper = new LongList();
        openUpper.add(nanoLo, Long.MAX_VALUE);
        Assert.assertTrue(MonotonicTimestampFunction.shiftWrapsIntoIntervals(3_600_000_000_000L, 0L, openUpper, 0, 0L, Long.MAX_VALUE));
        Assert.assertFalse(MonotonicTimestampFunction.shiftWrapsIntoIntervals(-14_400_000_000_000L, 0L, openUpper, 0, 0L, Long.MAX_VALUE));
        Assert.assertTrue(MonotonicTimestampFunction.shiftWrapsIntoIntervals(0L, -3_600_000_000_000L, openUpper, 0, Long.MIN_VALUE + 1L, Long.MAX_VALUE));

        assertMemoryLeak(() -> {
            // floorPreimageShifted (fixed-offset timestamp_floor): exact sentinel hits decline exactness
            final ObjList<Function> plusArgs = new ObjList<>();
            plusArgs.add(new StrConstant("1U"));
            plusArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            plusArgs.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            plusArgs.add(new StrConstant("00:00"));
            plusArgs.add(new StrConstant("+02:00"));
            try (Function fn = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, plusArgs, positions(5), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                io.of(Long.MIN_VALUE + posShift, Long.MIN_VALUE + posShift + 1_000L);
                Assert.assertNotEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                io.of(Long.MIN_VALUE + posShift + 1L, Long.MIN_VALUE + posShift + 1_000L);
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                Assert.assertEquals(Long.MIN_VALUE + 1L, io.getLo());

                io.of(Numbers.LONG_NULL, Long.MIN_VALUE + posShift);
                Assert.assertNotEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                io.of(Numbers.LONG_NULL, Long.MIN_VALUE + posShift + 1L);
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                Assert.assertEquals(Long.MIN_VALUE + 1L, io.getHi());
            }

            final ObjList<Function> minusArgs = new ObjList<>();
            minusArgs.add(new StrConstant("1U"));
            minusArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            minusArgs.add(TimestampConstant.TIMESTAMP_MICRO_NULL);
            minusArgs.add(new StrConstant("00:00"));
            minusArgs.add(new StrConstant("-02:00"));
            try (Function fn = new TimestampFloorFromOffsetFunctionFactory().newInstance(0, minusArgs, positions(5), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                io.of(Long.MAX_VALUE + negShift, Long.MAX_VALUE);
                Assert.assertNotEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                io.of(Long.MAX_VALUE + negShift - 1L, Long.MAX_VALUE);
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                Assert.assertEquals(Long.MAX_VALUE - 1L, io.getLo());

                io.of(0L, Long.MAX_VALUE + negShift);
                Assert.assertNotEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                io.of(0L, Long.MAX_VALUE + negShift - 1L);
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                Assert.assertEquals(Long.MAX_VALUE - 1L, io.getHi());
            }

            // TimestampCeilFunction: double-open probe leaves [LONG_NULL, MAX_VALUE] untouched,
            // open-upper intervals covering the wrapped top bucket decline with NONE, and
            // isExactForFiniteIntervals reports true for fixed-size units and false for calendar units.
            final ObjList<Function> ceilFixedArgs = new ObjList<>();
            ceilFixedArgs.add(CharConstant.newInstance('m'));
            ceilFixedArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
            try (Function fn = new TimestampCeilFunctionFactory().newInstance(0, ceilFixedArgs, positions(2), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction ceil = (MonotonicTimestampFunction) fn;
                Assert.assertTrue(ceil.isExactForFiniteIntervals(io));
                io.of(Numbers.LONG_NULL, Long.MAX_VALUE);
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, ceil.invertTimestampInterval(io));
                Assert.assertEquals(Numbers.LONG_NULL, io.getLo());
                Assert.assertEquals(Long.MAX_VALUE, io.getHi());
                // wrapped = ((Long.MAX_VALUE / 60e9) * 60e9) + 60e9 = -9_223_371_993_709_551_616L
                io.of(-9_223_372_019_999_999_999L, Long.MAX_VALUE);
                Assert.assertEquals(MonotonicTimestampFunction.NONE, ceil.invertTimestampInterval(io));
            }
            final ObjList<Function> ceilMonthArgs = new ObjList<>();
            ceilMonthArgs.add(CharConstant.newInstance('M'));
            ceilMonthArgs.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            try (Function fn = new TimestampCeilFunctionFactory().newInstance(0, ceilMonthArgs, positions(2), configuration, sqlExecutionContext)) {
                Assert.assertFalse(((MonotonicTimestampFunction) fn).isExactForFiniteIntervals(io));
            }

            // End-to-end TICK inversion: shift hitting Long.MIN_VALUE and non-zero-origin floor
            // widening onto a wrapped widening cast must keep the filter and preserve ImplicitCastException.
            execute("CREATE TABLE t_us (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_us VALUES ('2026-06-06T12:00:00.000000Z')");
            execute("CREATE TABLE t_us_1970 (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_us_1970 VALUES ('1970-01-01T00:00:00.000000Z')");
            try {
                setCurrentMicros(parseMicros("2026-06-06T12:00:00.000000Z"));
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t_us WHERE ((ts - 12_000_000_000_000_000L)::timestamp_ns + 9_222_335_236_854_775_808L) IN '$today - 20622d'",
                        -1,
                        "inconvertible value"
                );
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t_us WHERE ((ts - 12_000_000_000_000_000L)::timestamp_ns + 9_222_335_236_854_775_808L) IN '[$today - 20622d, 2026-06-06]'",
                        -1,
                        "inconvertible value"
                );
                assertExceptionNoLeakCheck(
                        "SELECT count() FROM t_us_1970 WHERE ((ts - 10_000_000_000_000_000L)::timestamp_ns + 9_222_335_236_854_775_808L) IN '[$today - 20622d, 2026-06-06]'",
                        -1,
                        "inconvertible value"
                );
                final String floorCastSql = "SELECT count() FROM t_us WHERE timestamp_floor('1h', (ts - 12_000_000_000_000_000L)::timestamp_ns, '2026-06-06T00:00:00.000000000Z') IN '[$today, 2026-06-01]'";
                assertExceptionNoLeakCheck(floorCastSql, -1, "inconvertible value");

                // Cached factory compiled before the floor origin must also retain the filter across the origin.
                setCurrentMicros(parseMicros("2026-06-05T12:00:00.000000Z"));
                try (RecordCursorFactory factory = select(floorCastSql)) {
                    planSink.of(factory, sqlExecutionContext);
                    Assert.assertTrue("expected residual row filter\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                    setCurrentMicros(parseMicros("2026-06-06T12:00:00.000000Z"));
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.hasNext();
                        Assert.fail("expected ImplicitCastException");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickInversionExactUsesExecutionContextFixedClock() throws Exception {
        // When a background job fixes the execution clock (as ApplyWal2TableJob does to the commit
        // timestamp), compile-time exactness probing must evaluate the TICK expression at that
        // fixed clock rather than the live wall clock. Here the wall clock is 1970-01-02 (where
        // -15,000 weeks stays in TIMESTAMP_NS range), while the fixed clock is 2024-01-02 (where
        // $today overflows past Long.MAX_VALUE on inversion); keeping the row filter preserves the
        // row matching the 1970-01-02 element instead of leniently returning 0 rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            // 1970-01-02T12:00:00Z + 15,000 weeks = 2257-06-26T12:00:00Z, so dateadd('w', -15_000, ts) is 1970-01-02T12:00:00Z
            execute("INSERT INTO t VALUES ('2257-06-26T12:00:00.000000000Z', 1)");
            setCurrentMicros(parseMicros("1970-01-02T12:00:00.000000Z"));
            try (SqlExecutionContextImpl engineJob = TickExprEngineJobTest.newEngineJobContext()) {
                engineJob.setNowAndFixClock(parseMicros("2024-01-02T12:00:00.000000Z") * 1000L, ColumnType.TIMESTAMP_NANO);
                final String sql = "SELECT count() FROM t WHERE dateadd('w', -15_000, ts) IN '[$today, 1970-01-02]'";
                try (RecordCursorFactory factory = select(sql, engineJob)) {
                    planSink.of(factory, engineJob);
                    Assert.assertTrue("expected residual row filter\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                    assertFactory(factory).withContext(engineJob).noRandomAccess().expectSize().returns("count\n1\n");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickLowerLimitAndEmptyStaticProbeBounds() throws Exception {
        // Empty static intervals (sLo > sHi, such as ';0s' on Long.MIN_VALUE + 1 or Long.MAX_VALUE)
        // must not pollute computeProbeBounds(), and a non-empty lower envelope at Long.MIN_VALUE
        // (Numbers.LONG_NULL) must fail closed in isTickInversionExact() instead of asserting under
        // -ea or masquerading as an open-lower sentinel under -da.
        assertMemoryLeak(() -> {
            final long nowMicros = parseMicros("2024-06-15T12:00:00.000000Z");
            final long nowNanos = nowMicros * 1_000L;
            final long todayStartNanos = NanosTimestampDriver.INSTANCE.startOfDay(nowNanos, 0);
            final long todayEndNanos = NanosTimestampDriver.INSTANCE.endOfDay(todayStartNanos);

            // 1. computeProbeBounds() ignores empty static intervals (sLo > sHi) so neither
            //    Long.MIN_VALUE + 1;0s nor Long.MAX_VALUE;0s distorts the probe envelope.
            final Interval out = new Interval();
            assertComputeProbeBounds("[$today, 1677-09-21T00:12:43.145224193;0s]", nowNanos, out, true);
            Assert.assertEquals(todayStartNanos, out.getLo());
            Assert.assertEquals(todayEndNanos, out.getHi());

            assertComputeProbeBounds("[$today, 2262-04-11T23:47:16.854775807;0s]", nowNanos, out, true);
            Assert.assertEquals(todayStartNanos, out.getLo());
            Assert.assertEquals(todayEndNanos, out.getHi());

            assertComputeProbeBounds(
                    "[$today, 1677-09-21T00:12:43.145224193;0s, 1677-09-21T00:12:43.145224193;10s]",
                    nowNanos,
                    out,
                    true
            );
            Assert.assertEquals(Long.MIN_VALUE + 1L, out.getLo());
            Assert.assertEquals(todayEndNanos, out.getHi());

            setCurrentMicros(nowMicros);
            try {
                execute("CREATE TABLE t_ns (v INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t_ns VALUES
                            (1, '2024-06-10T12:00:00.000000000Z', '2024-06-10T12:00:00.000000000Z'),
                            (1, '2024-06-15T12:00:00.000000000Z', '2024-06-15T12:00:00.000000000Z')""");
                execute("CREATE TABLE t_us (v INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t_us VALUES
                            (1, '2024-06-10T12:00:00.000000Z', '2024-06-10T12:00:00.000000Z'),
                            (1, '2024-06-15T12:00:00.000000Z', '2024-06-15T12:00:00.000000Z')""");
                execute("CREATE TABLE wal_ns (v INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO wal_ns VALUES
                            (1, '2024-06-10T12:00:00.000000000Z'),
                            (1, '2024-06-15T12:00:00.000000000Z')""");
                execute("CREATE TABLE wal_us (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("""
                        INSERT INTO wal_us VALUES
                            (1, '2024-06-10T12:00:00.000000Z'),
                            (1, '2024-06-15T12:00:00.000000Z')""");
                drainWalQueue();

                try (SqlExecutionContextImpl fixedCtx = new SqlExecutionContextImpl(engine, 1)) {
                    fixedCtx.with(securityContext, bindVariableService, null);
                    fixedCtx.setNowAndFixClock(nowMicros, ColumnType.TIMESTAMP_MICRO);

                    // 2. Empty static intervals at MIN+1 and MAX keep the filter-free fast path.
                    final Object[][] filterFreeCases = {
                            {"t_ns", "to_timezone({ts}, 'America/New_York') IN '[$today, 1677-09-21T00:12:43.145224193;0s]'", 1L},
                            {"t_ns", "to_timezone({ts}, 'America/New_York') IN '[$today, 1677-09-21T00:12:43.145224193];0s'", 0L},
                            {"t_ns", "to_timezone({ts}, 'America/New_York') IN '[$today, 2262-04-11T23:47:16.854775807;0s]'", 1L},
                            {"t_us", "{ts}::TIMESTAMP_NS IN '[$today, 1677-09-21T00:12:43.145224193;0s]'", 1L},
                            {"t_us", "{ts}::TIMESTAMP_NS IN '[$today, 1677-09-21T00:12:43.145224193];0s'", 0L}
                    };
                    for (Object[] c : filterFreeCases) {
                        final String table = (String) c[0];
                        final String predicate = (String) c[1];
                        final String expected = "count\n" + c[2] + "\n";
                        final String sql = "SELECT count() FROM " + table + " WHERE " + predicate.replace("{ts}", "ts");
                        try (RecordCursorFactory factory = select(sql, fixedCtx)) {
                            planSink.of(factory, fixedCtx);
                            Assert.assertFalse("expected no row filter [sql=" + sql + "]\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                            assertFactory(factory).withContext(fixedCtx).noRandomAccess().expectSize().returns(expected);
                        }
                        final String controlSql = "SELECT count() FROM " + table + " WHERE " + predicate.replace("{ts}", "ts2");
                        try (RecordCursorFactory controlFactory = select(controlSql, fixedCtx)) {
                            assertFactory(controlFactory).withContext(fixedCtx).noRandomAccess().expectSize().returns(expected);
                        }
                    }

                    // 3. Compound ';0s' + near-MIN non-empty interval keeps the residual filter.
                    assertRowFilterAndRowsWithContext(
                            "t_ns",
                            "to_timezone({ts}, 'America/New_York') IN '[$today, 1677-09-21T00:12:43.145224193;0s, 1677-09-21T00:12:43.145224193;10s]'",
                            fixedCtx,
                            1L
                    );

                    // 4. Non-empty lower bounds clamped/stepped to Long.MIN_VALUE keep the residual
                    //    filter instead of asserting (-ea) or failing scan open (-da).
                    final String[] nsMinLowerPredicates = {
                            "to_timezone({ts}, 'America/New_York') IN '[$today, 1970-09-21;1d;-293y;2]'",
                            "to_timezone({ts}, 'America/New_York') IN '[$today, 1970-01-01;1d;-300y;2]'",
                            "to_timezone({ts}, 'America/New_York') IN '[$today, 1970-01-01;1d;-3600M;2]'",
                            "to_timezone({ts}, 'America/New_York') IN '[$today, 1677-09-21T00:12:44.145224192;1s;-1s;2]'",
                            "dateadd('h', 1, {ts}) IN '[$today, 1970-01-01;1d;-300y;2]'",
                            "to_utc({ts}, 'America/New_York') IN '[$today, 1970-01-01;1d;-300y;2]'"
                    };
                    for (String predicate : nsMinLowerPredicates) {
                        assertRowFilterAndRowsWithContext("t_ns", predicate, fixedCtx, 1L);
                    }

                    assertRowFilterAndRowsWithContext(
                            "t_us",
                            "to_timezone({ts}, 'America/New_York') IN '[$today, 1970-01-01;1d;-400000y;2]'",
                            fixedCtx,
                            1L
                    );
                    assertRowFilterAndRowsWithContext(
                            "t_us",
                            "{ts}::TIMESTAMP_NS IN '[$today, 1970-01-01;1d;-300y;2]'",
                            fixedCtx,
                            1L
                    );
                }

                // 5. WAL UPDATE applies matching rows instead of silently updating 0 rows under
                //    lenient background evaluation.
                execute("UPDATE wal_ns SET v = 2 WHERE to_timezone(ts, 'America/New_York') IN '[$today, 1677-09-21T00:12:43.145224193;0s, 1677-09-21T00:12:43.145224193;10s]'");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wal_ns")));
                assertQuery("SELECT v FROM wal_ns ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v
                                1
                                2
                                """);

                execute("UPDATE wal_ns SET v = 3 WHERE to_timezone(ts, 'America/New_York') IN '[$today, 1970-01-01;1d;-300y;2]'");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wal_ns")));
                assertQuery("SELECT v FROM wal_ns ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v
                                1
                                3
                                """);

                execute("UPDATE wal_us SET v = 3 WHERE to_timezone(ts, 'America/New_York') IN '[$today, 1970-01-01;1d;-400000y;2]'");
                drainWalQueue();
                Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("wal_us")));
                assertQuery("SELECT v FROM wal_us ORDER BY ts")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                v
                                1
                                3
                                """);
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTickUpperLimitMaxValueKeepsFilterAndAvoidsError() throws Exception {
        // When a TICK expression's upper bound reaches Long.MAX_VALUE (directly, via a negative
        // numeric offset clamp, or via a duration ending at Long.MAX_VALUE - 1), compile-time
        // exactness probing must neither drop the residual filter over wrapping positive dateadd()
        // shifts nor misclassify Long.MAX_VALUE as an open bound and fail with CairoException at
        // runtime.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_ns (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_ns VALUES ('2025-01-01T00:00:00.000000000Z', '2025-01-01T00:00:00.000000000Z')");
            execute("CREATE TABLE t_ns_2261 (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_ns_2261 VALUES ('2261-12-31T00:00:00.000000000Z', '2261-12-31T00:00:00.000000000Z')");
            execute("CREATE TABLE t_us (ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_us VALUES ('2025-01-01T00:00:00.000000Z', '2025-01-01T00:00:00.000000Z')");

            try (SqlExecutionContextImpl fixedCtx = new SqlExecutionContextImpl(engine, 1)) {
                fixedCtx.with(securityContext, bindVariableService, null);

                // 1. Exact-clock $now..$now+86662d reaches Long.MAX_VALUE on TIMESTAMP_NS: wrapped
                //    rows must not leak as false positives.
                final long exactNsClock = NanosTimestampDriver.INSTANCE.parseFloorLiteral("2025-01-01T23:47:16.854775807Z");
                fixedCtx.setNowAndFixClock(exactNsClock, ColumnType.TIMESTAMP_NANO);
                for (String tz : new String[]{"UTC", "-05:00", "Etc/GMT+5", "America/New_York"}) {
                    final String predicate = "dateadd('d', 90_000, {ts}, '" + tz + "') IN '$now..$now+86662d'";
                    assertRowFilterAndRowsWithContext("t_ns", predicate, fixedCtx, 0L);
                }
                assertRowFilterAndRowsWithContext(
                        "t_ns_2261",
                        "dateadd('d', 102, {ts}, 'UTC') IN '$now..$now+86662d'",
                        fixedCtx,
                        0L
                );

                // 2. Exact-clock $now..$now+106731902d reaches Long.MAX_VALUE on TIMESTAMP (micros).
                final long exactUsClock = parseMicros("2025-01-01T04:00:54.775807Z");
                fixedCtx.setNowAndFixClock(exactUsClock, ColumnType.TIMESTAMP_MICRO);
                for (String tz : new String[]{"UTC", "+02:00", "America/New_York"}) {
                    final String predicate = "dateadd('d', 106_750_000, {ts}, '" + tz + "') IN '$now..$now+106731902d'";
                    assertRowFilterAndRowsWithContext("t_us", predicate, fixedCtx, 0L);
                }

                // 3. Normal 2026 clock with a static element clamped to Long.MAX_VALUE via @-05:00:
                //    neither wrapped rows nor spurious runtime CairoException may occur.
                fixedCtx.setNowAndFixClock(parseMicros("2026-12-03T12:00:00.000000Z"), ColumnType.TIMESTAMP_MICRO);
                assertRowFilterAndRowsWithContext(
                        "t_ns",
                        "dateadd('d', 90_000, {ts}, 'UTC') IN '[$today,2262-04-01T00:00:00]@-05:00;10d20h'",
                        fixedCtx,
                        0L
                );
                assertRowFilterAndRowsWithContext(
                        "t_ns_2261",
                        "dateadd('d', 102, {ts}, 'UTC') IN '[$today,2262-04-01T00:00:00]@-05:00;10d20h'",
                        fixedCtx,
                        0L
                );
                for (String expr : new String[]{
                        "dateadd('h', 1, {ts}, 'UTC')",
                        "dateadd('h', 0, {ts}, 'UTC')",
                        "to_timezone({ts}, 'UTC')",
                        "to_timezone({ts}, 'America/New_York')",
                        "to_utc({ts}, 'UTC')",
                        "timestamp_floor('h', {ts}, null, '00:00', 'America/New_York')"
                }) {
                    assertRowFilterAndRowsWithContext(
                            "t_ns",
                            expr + " IN '[$today,2262-04-11T18]@-05:00'",
                            fixedCtx,
                            0L
                    );
                }

                // 4. Duration whose exclusive end equals Long.MAX_VALUE (inclusive hi = Long.MAX_VALUE - 1):
                //    timezone functions keep the residual filter and return the exact rows without
                //    throwing CairoException, while plain dateadd() stays filter-free.
                fixedCtx.setNowAndFixClock(parseMicros("2025-01-01T12:00:00.000000Z"), ColumnType.TIMESTAMP_MICRO);
                assertRowFilterAndRowsWithContext(
                        "t_ns",
                        "dateadd('h', 1, {ts}, 'UTC') IN '$today;86662d23h47m16s854T775u807n'",
                        fixedCtx,
                        1L
                );
                final Object[][] microMaxDurationCases = {
                        {"dateadd('h', 1, {ts}, 'America/New_York')", 1L},
                        {"dateadd('h', 1, {ts}, 'UTC')", 1L},
                        {"dateadd('h', 1, {ts}, '+02:00')", 1L},
                        {"dateadd('h', 1, {ts}, 'Asia/Tokyo')", 1L},
                        {"dateadd('h', 0, {ts}, 'America/New_York')", 1L},
                        {"to_timezone({ts}, 'America/New_York')", 0L},
                        {"to_timezone({ts}, 'UTC')", 1L},
                        {"to_utc({ts}, 'America/New_York')", 1L},
                        {"to_utc({ts}, 'UTC')", 1L},
                        {"timestamp_floor('h', {ts}, null, '00:00', 'America/New_York')", 0L}
                };
                for (Object[] c : microMaxDurationCases) {
                    assertRowFilterAndRowsWithContext(
                            "t_us",
                            c[0] + " IN '$today;106731902d4h0m54s775T807u'",
                            fixedCtx,
                            (Long) c[1]
                    );
                }

                // Plain dateadd() without timezone keeps its filter-free fast path at Long.MAX_VALUE - 1.
                final String plainSql = "SELECT count() FROM t_us WHERE dateadd('h', 1, ts) IN '$today;106731902d4h0m54s775T807u'";
                try (RecordCursorFactory factory = select(plainSql, fixedCtx)) {
                    planSink.of(factory, fixedCtx);
                    Assert.assertFalse("expected no row filter\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
                    assertFactory(factory).withContext(fixedCtx).noRandomAccess().expectSize().returns("count\n1\n");
                }
            }
        });
    }

    @Test
    public void testTimestampCeilInversionAgreesWithEvaluation() throws Exception {
        // timestamp_ceil rounds its top partial bucket [topBucket, Long.MAX_VALUE] past Long.MAX_VALUE,
        // which wraps to topBucket + size near Long.MIN_VALUE. A bare TIMESTAMP (micros) designated
        // column is capped at 9999-12-31, well below topBucket, so it never wraps; bare TIMESTAMP_NS
        // (legacy rows reach Long.MAX_VALUE) and composed expressions (e.g. dateadd + ceil) can wrap.
        // For every unit and both precisions, this inverts every bound pair around the open ends, the
        // first bucket boundary above Long.MIN_VALUE, the wrapped value, zero and topBucket, then
        // evaluates timestamp_ceil at inputs next to every bound and bucket edge:
        //   - wrapping shapes (bare TIMESTAMP_NS and composed TIMESTAMP_MICRO) check the full signed
        //     64-bit domain [Long.MIN_VALUE + 1, Long.MAX_VALUE], including negative shifted inputs;
        //   - non-wrapping bare TIMESTAMP_MICRO checks the storable domain [0, Micros.YEAR_10000 - 1].
        assertMemoryLeak(() -> {
            final TimestampRecord record = new TimestampRecord();
            final Interval io = new Interval();
            final LongList inputs = new LongList();
            final int[][] modes = {
                    // {timestampType, isComposed (0 = bare column, 1 = dateadd('h', 0, ts))}
                    {ColumnType.TIMESTAMP_MICRO, 0},
                    {ColumnType.TIMESTAMP_MICRO, 1},
                    {ColumnType.TIMESTAMP_NANO, 0},
            };
            for (int[] mode : modes) {
                final int timestampType = mode[0];
                final boolean isComposed = mode[1] == 1;
                final boolean isWrapping = isComposed || ColumnType.isTimestampNano(timestampType);
                final long minInput = isWrapping ? Long.MIN_VALUE + 1 : 0L;
                final long maxInput = isWrapping ? Long.MAX_VALUE : Micros.YEAR_10000 - 1;
                for (char unit : new char[]{'n', 'U', 'T', 's', 'm', 'h', 'd'}) {
                    final Function inputArg;
                    if (isComposed) {
                        final ObjList<Function> addArgs = new ObjList<>();
                        addArgs.add(CharConstant.newInstance('h'));
                        addArgs.add(IntConstant.newInstance(0));
                        addArgs.add(TimestampColumn.newInstance(0, timestampType));
                        inputArg = new TimestampAddFunctionFactory().newInstance(0, addArgs, positions(3), configuration, sqlExecutionContext);
                    } else {
                        inputArg = TimestampColumn.newInstance(0, timestampType);
                    }
                    final ObjList<Function> args = new ObjList<>();
                    args.add(CharConstant.newInstance(unit));
                    args.add(inputArg);
                    try (Function fn = new TimestampCeilFunctionFactory().newInstance(0, args, positions(2), configuration, sqlExecutionContext)) {
                        final MonotonicTimestampFunction ceil = (MonotonicTimestampFunction) fn;
                        final long size = fn.getTimestamp(record.of(0));
                        if (size == 0) {
                            // a ceil to the precision of the type rounds nothing, and declines to invert
                            io.of(Numbers.LONG_NULL, Long.MAX_VALUE);
                            Assert.assertEquals(MonotonicTimestampFunction.NONE, ceil.invertTimestampInterval(io));
                            continue;
                        }
                        final long topBucket = (Long.MAX_VALUE / size) * size;
                        final long wrapped = topBucket + size;
                        // no size is a power of two, so Long.MIN_VALUE is never a bucket boundary
                        final long firstBoundary = Long.MIN_VALUE + size - Math.floorMod(Long.MIN_VALUE, size);
                        final long[] bounds = {
                                Numbers.LONG_NULL,
                                Long.MIN_VALUE + 1, firstBoundary - 1, firstBoundary, firstBoundary + 1,
                                wrapped - 1, wrapped, wrapped + 1,
                                -size - 1, -size, -1, 0, 1, size - 1, size, size + 1,
                                Micros.YEAR_10000 - 1, Micros.YEAR_10000,
                                topBucket - size - 1, topBucket - size, topBucket - 1, topBucket, topBucket + 1,
                                Long.MAX_VALUE - 1, Long.MAX_VALUE
                        };
                        for (long lo : bounds) {
                            for (long hi : bounds) {
                                if (hi < lo || hi == Numbers.LONG_NULL) {
                                    continue;
                                }
                                io.of(lo, hi);
                                final int grade = ceil.invertTimestampInterval(io);
                                if (grade == MonotonicTimestampFunction.NONE) {
                                    continue;
                                }
                                final long selectedLo = io.getLo();
                                final long selectedHi = io.getHi();
                                inputs.clear();
                                for (long v : new long[]{minInput, firstBoundary, 0L, Micros.YEAR_10000 - 1, topBucket, maxInput, lo, hi, selectedLo, selectedHi}) {
                                    addInputsAround(inputs, v, size, minInput, maxInput);
                                }
                                for (int i = 0, n = inputs.size(); i < n; i++) {
                                    final long x = inputs.getQuick(i);
                                    final long c = fn.getTimestamp(record.of(x));
                                    final boolean isMatch = c != Numbers.LONG_NULL && (lo == Numbers.LONG_NULL || c >= lo) && c <= hi;
                                    final boolean isSelected = (selectedLo == Numbers.LONG_NULL || x >= selectedLo) && x <= selectedHi;
                                    if (grade == MonotonicTimestampFunction.EXACT ? isMatch != isSelected : isMatch && !isSelected) {
                                        Assert.fail("timestamp_ceil('" + unit + "') on " + ColumnType.nameOf(timestampType)
                                                + (isComposed ? " (composed)" : " (bare)")
                                                + " inverted [" + lo + ", " + hi + "] to [" + selectedLo + ", " + selectedHi
                                                + "] with grade " + grade + ", but input " + x + " rounds to " + c
                                                + (isMatch ? ", inside [lo, hi]" : ", outside [lo, hi]"));
                                    }
                                }
                            }
                        }
                        // The checks above accept any decline, so pin the answers interval pruning relies on:
                        // the runtime-bound probe keeps both ends open, and ordinary bounds invert exactly.
                        assertInverted(ceil, io, MonotonicTimestampFunction.EXACT, Numbers.LONG_NULL, Long.MAX_VALUE, Numbers.LONG_NULL, Long.MAX_VALUE);
                        if (isWrapping) {
                            assertInverted(ceil, io, MonotonicTimestampFunction.NONE, Numbers.LONG_NULL, size);
                            assertInverted(ceil, io, MonotonicTimestampFunction.EXACT, 1, Long.MAX_VALUE, 0, topBucket - 1);
                        } else {
                            assertInverted(ceil, io, MonotonicTimestampFunction.EXACT, Numbers.LONG_NULL, size, Numbers.LONG_NULL, size - 1);
                            assertInverted(ceil, io, MonotonicTimestampFunction.EXACT, 1, Long.MAX_VALUE, 0, Long.MAX_VALUE);
                        }
                        assertInverted(ceil, io, MonotonicTimestampFunction.EXACT, 1, size, 0, size - 1);
                    }
                }
            }
        });
    }

    @Test
    public void testCalendarAddOutOfRangeAndCalendarDoubleOpenProbe() throws Exception {
        final TimestampDriver.TimestampAddMethod nanoAddYears = NanosTimestampDriver.INSTANCE.getAddMethod('y');
        final TimestampDriver.TimestampAddMethod nanoAddMonths = NanosTimestampDriver.INSTANCE.getAddMethod('M');
        final long y2020 = NanosTimestampDriver.INSTANCE.parseFloorLiteral("2020-01-01T00:00:00.000000000Z");

        // units == 0
        Assert.assertFalse(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, y2020, 0));
        Assert.assertTrue(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, Numbers.LONG_NULL, 0));

        // units == 1 (non-wrapping vs single wrap)
        Assert.assertFalse(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, nanoAddYears.add(y2020, 1), 1));
        final long y2261 = NanosTimestampDriver.INSTANCE.parseFloorLiteral("2261-12-31T23:59:59.999999999Z");
        Assert.assertTrue(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2261, nanoAddYears.add(y2261, 1), 1));

        // units > 1 (non-wrapping, single wrap, and multi-wrap landing above base)
        Assert.assertFalse(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, nanoAddYears.add(y2020, 5), 5));
        Assert.assertTrue(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, nanoAddYears.add(y2020, 300), 300));
        final long multiWrapYears = nanoAddYears.add(y2020, 585);
        Assert.assertTrue("expected +585y in nanos to wrap above base", multiWrapYears > y2020);
        Assert.assertTrue(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, multiWrapYears, 585));
        final long multiWrapMonths = nanoAddMonths.add(y2020, 7_020);
        Assert.assertTrue("expected +7020M in nanos to wrap above base", multiWrapMonths > y2020);
        Assert.assertTrue(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddMonths, y2020, multiWrapMonths, 7_020));

        // units < 0 (valid, clamped LONG_NULL, and defense-in-depth upward wrap)
        Assert.assertFalse(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, nanoAddYears.add(y2020, -10), -10));
        Assert.assertTrue(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, nanoAddYears.add(y2020, -400), -400));
        Assert.assertTrue(MonotonicTimestampFunction.calendarAddOutOfRange(nanoAddYears, y2020, y2020 + 1, -1));

        // Double-open probe [LONG_NULL, Long.MAX_VALUE] stays SUPERSET for negative calendar TZ
        // shifts even when isLowerNearMin holds, keeping runtime-bound deferral alive.
        assertMemoryLeak(() -> {
            final ObjList<Function> args = new ObjList<>();
            args.add(CharConstant.newInstance('y'));
            args.add(IntConstant.newInstance(-350));
            args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP_NANO));
            args.add(StrConstant.newInstance("Asia/Tokyo"));
            try (Function fn = new TimestampAddWithTimezoneFunctionFactory().newInstance(0, args, positions(4), configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction m = (MonotonicTimestampFunction) fn;
                final Interval io = new Interval();
                assertInverted(m, io, MonotonicTimestampFunction.SUPERSET, Numbers.LONG_NULL, Long.MAX_VALUE, Numbers.LONG_NULL, Long.MAX_VALUE);
            }
        });
    }

    @Test
    public void testTimestampFloorInversionAgreesWithEvaluation() throws Exception {
        // Zero-origin fixed-width timestamp_floor underflows inputs below bottomBucket to a positive
        // wrapped value (or LONG_NULL when W divides 2^63), while calendar 'M'/'y' clamp underflow
        // to LONG_NULL. For every unshifted and fixed-offset shape, invert every bound pair around
        // the open ends, firstValidBucket, wrapped, zero, topBucket and Long.MAX_VALUE, and assert
        // agreement with runtime evaluation on inputs around every bound and boundary.
        assertMemoryLeak(() -> {
            final TimestampRecord record = new TimestampRecord();
            final Interval io = new Interval();
            final LongList inputs = new LongList();
            final int[] types = {ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO};

            for (int timestampType : types) {
                final boolean isNano = ColumnType.isTimestampNano(timestampType);
                final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                final long day = driver.fromDays(1);
                final String bigStride = isNano ? "96356d" : "106741595d";
                final String pow2Stride = isNano ? "8n" : "8U";
                final String negRem1Stride = isNano ? "7n" : "7U";

                // 1. Unshifted 2-arg TimestampFloorFunction (stride 1, fixed + calendar 'M'/'y')
                //    and TimestampFloorWithStrideFunction (stride > 1), bare and composed negative shift.
                final String[] unshiftedUnits = {"n", "U", "T", "s", "m", "h", "d", "M", "y", pow2Stride, negRem1Stride, "5d", bigStride};
                for (boolean isComposed : new boolean[]{false, true}) {
                    final long minInput = isComposed ? Long.MIN_VALUE + 1 : 0L;
                    final long maxInput = isComposed || isNano ? Long.MAX_VALUE : Micros.YEAR_10000 - 1;
                    for (String unitStr : unshiftedUnits) {
                        final Function inputArg = buildFloorTestInput(timestampType, isComposed);
                        final ObjList<Function> args = new ObjList<>();
                        args.add(StrConstant.newInstance(unitStr));
                        args.add(inputArg);
                        try (Function fn = new TimestampFloorFunctionFactory().newInstance(0, args, positions(2), configuration, sqlExecutionContext)) {
                            final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                            Assert.assertEquals(unitStr, isComposed ? Long.MIN_VALUE + 1 : 0L, floor.minOutputTimestamp());
                            Assert.assertEquals(unitStr, !(unitStr.equals(bigStride) && isComposed), floor.isExactForFiniteIntervals(io));
                            assertFloorInversionMatchesEval(fn, floor, record, io, inputs, unitStr, timestampType, isComposed, 0L, day, minInput, maxInput);
                        }
                    }
                    // Non-invertible units decline inversion and report conservative minOutputTimestamp().
                    for (String nonInvertible : isNano ? new String[]{"w", "2M", "106752d"} : new String[]{"w", "2M", "5n", "1000n", "1500n", "2000n"}) {
                        final Function inputArg = buildFloorTestInput(timestampType, isComposed);
                        final ObjList<Function> args = new ObjList<>();
                        args.add(StrConstant.newInstance(nonInvertible));
                        args.add(inputArg);
                        try (Function fn = new TimestampFloorFunctionFactory().newInstance(0, args, positions(2), configuration, sqlExecutionContext)) {
                            final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                            Assert.assertEquals(nonInvertible, Long.MIN_VALUE + 1, floor.minOutputTimestamp());
                            Assert.assertFalse(nonInvertible, floor.isExactForFiniteIntervals(io));
                            io.of(0L, day);
                            Assert.assertEquals(nonInvertible, MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));
                        }
                    }
                }

                // 2. 3-arg TimestampFloorOffsetFunction (offset == 0, positive, negative, and calendar).
                for (boolean isComposed : new boolean[]{false, true}) {
                    final long minInput = isComposed ? Long.MIN_VALUE + 1 : 0L;
                    final long maxInput = isComposed || isNano ? Long.MAX_VALUE : Micros.YEAR_10000 - 1;
                    for (String unitStr : new String[]{"1U", pow2Stride, "5d", bigStride}) {
                        final char unitChar = unitStr.charAt(unitStr.length() - 1);
                        final int stride = Numbers.parseInt(unitStr, 0, unitStr.length() - 1);
                        final Function inputArg = buildFloorTestInput(timestampType, isComposed);
                        try (Function fn = new TimestampFloorOffsetFunction("timestamp_floor", inputArg, unitChar, stride, 0L, timestampType)) {
                            final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                            Assert.assertEquals("offset0:" + unitStr, isComposed ? Long.MIN_VALUE + 1 : 0L, floor.minOutputTimestamp());
                            Assert.assertEquals("offset0:" + unitStr, !(unitStr.equals(bigStride) && isComposed), floor.isExactForFiniteIntervals(io));
                            assertFloorInversionMatchesEval(fn, floor, record, io, inputs, "offset0:" + unitStr, timestampType, isComposed, 0L, day, minInput, maxInput);
                        }
                    }
                    try (Function fn = new TimestampFloorOffsetFunction("timestamp_floor", buildFloorTestInput(timestampType, isComposed), 'd', 5, day, timestampType)) {
                        final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                        Assert.assertEquals(0L, floor.minOutputTimestamp());
                        Assert.assertTrue(floor.isExactForFiniteIntervals(io));
                    }
                    try (Function fn = new TimestampFloorOffsetFunction("timestamp_floor", buildFloorTestInput(timestampType, isComposed), 'd', 5, -day, timestampType)) {
                        final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                        Assert.assertEquals(Long.MIN_VALUE + 1, floor.minOutputTimestamp());
                        Assert.assertTrue(floor.isExactForFiniteIntervals(io));
                        assertFloorInversionMatchesEval(fn, floor, record, io, inputs, "negOrigin5d", timestampType, isComposed, 0L, day, minInput, maxInput);
                    }
                    // Overflowing stride (150_000d wraps stride * DAY_NANOS negative and b0 + interval positive
                    // for negative offset; 213_504d wraps past 2^64 back to positive) and LONG_NULL effective
                    // offset must decline inversion rather than returning bogus bucket widths.
                    if (isNano) {
                        for (int overflowStride : new int[]{150_000, 213_504}) {
                            try (Function fn = new TimestampFloorOffsetFunction("timestamp_floor", buildFloorTestInput(timestampType, isComposed), 'd', overflowStride, -5_000_000_000_000_000_000L, timestampType)) {
                                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                                Assert.assertFalse("stride=" + overflowStride, floor.isExactForFiniteIntervals(io));
                                io.of(0L, day);
                                Assert.assertEquals("stride=" + overflowStride, MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));
                            }
                            for (boolean isReturnUtc : new boolean[]{false, true}) {
                                final FunctionFactory factory = isReturnUtc
                                        ? new TimestampFloorFromOffsetUtcFunctionFactory()
                                        : new TimestampFloorFromOffsetFunctionFactory();
                                final ObjList<Function> args = new ObjList<>();
                                args.add(StrConstant.newInstance(overflowStride + "d"));
                                args.add(buildFloorTestInput(timestampType, isComposed));
                                args.add(TimestampConstant.newInstance(-5_000_000_000_000_000_000L, timestampType));
                                args.add(StrConstant.newInstance("00:00"));
                                args.add(StrConstant.newInstance("-01:00"));
                                try (Function fn = factory.newInstance(0, args, positions(5), configuration, sqlExecutionContext)) {
                                    final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                                    Assert.assertFalse("allConst stride=" + overflowStride, floor.isExactForFiniteIntervals(io));
                                    io.of(0L, day);
                                    Assert.assertEquals("allConst stride=" + overflowStride, MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));
                                }
                            }
                        }
                        for (String tz : new String[]{"UTC", "-01:00", "+01:00", "Europe/Berlin"}) {
                            for (boolean isReturnUtc : new boolean[]{false, true}) {
                                final FunctionFactory factory = isReturnUtc
                                        ? new TimestampFloorFromOffsetUtcFunctionFactory()
                                        : new TimestampFloorFromOffsetFunctionFactory();
                                final ObjList<Function> args = new ObjList<>();
                                args.add(StrConstant.newInstance("1h"));
                                args.add(buildFloorTestInput(timestampType, isComposed));
                                args.add(TimestampConstant.newInstance(Long.MIN_VALUE + Nanos.HOUR_NANOS, timestampType));
                                args.add(StrConstant.newInstance("-01:00"));
                                args.add(StrConstant.newInstance(tz));
                                try (Function fn = factory.newInstance(0, args, positions(5), configuration, sqlExecutionContext)) {
                                    final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                                    Assert.assertFalse("longMin offset tz=" + tz, floor.isExactForFiniteIntervals(io));
                                    io.of(0L, day);
                                    Assert.assertEquals("longMin offset tz=" + tz, MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));
                                }
                            }
                        }
                    }
                    try (Function fn = new TimestampFloorOffsetFunction("timestamp_floor", buildFloorTestInput(timestampType, isComposed), 'M', 1, day, timestampType)) {
                        final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                        Assert.assertEquals(Long.MIN_VALUE + 1, floor.minOutputTimestamp());
                        Assert.assertFalse(floor.isExactForFiniteIntervals(io));
                        io.of(0L, day);
                        Assert.assertEquals(MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));
                    }
                    if (!isNano) {
                        for (int nsStride : new int[]{1000, 1500, 2000}) {
                            try (Function fn = new TimestampFloorOffsetFunction("timestamp_floor", buildFloorTestInput(timestampType, isComposed), 'n', nsStride, 0L, timestampType)) {
                                final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                                Assert.assertEquals(Long.MIN_VALUE + 1, floor.minOutputTimestamp());
                                Assert.assertFalse(floor.isExactForFiniteIntervals(io));
                                io.of(0L, day);
                                Assert.assertEquals(MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));
                            }
                        }
                    }
                }

                // 3. 5-arg AllConstFunc (fixed offsets +02:00, +10:00, -08:00; returnUtc false/true;
                //    zero and non-zero origin; width == 1 and width > 1).
                final String[] tzOffsets = {"+02:00", "+10:00", "-08:00"};
                final long[] tzShiftValues = {driver.fromHours(2), driver.fromHours(10), -driver.fromHours(8)};
                final String unitOne = isNano ? "1n" : "1U";
                for (boolean isReturnUtc : new boolean[]{false, true}) {
                    final FunctionFactory factory = isReturnUtc
                            ? new TimestampFloorFromOffsetUtcFunctionFactory()
                            : new TimestampFloorFromOffsetFunctionFactory();
                    for (boolean isComposed : new boolean[]{false, true}) {
                        final long minInput = isComposed ? Long.MIN_VALUE + 1 : 0L;
                        final long maxInput = isComposed || isNano ? Long.MAX_VALUE : Micros.YEAR_10000 - 1;
                        for (int t = 0; t < tzOffsets.length; t++) {
                            for (String unitStr : new String[]{unitOne, pow2Stride, negRem1Stride, "1h", "5d", bigStride}) {
                                final Function inputArg = buildFloorTestInput(timestampType, isComposed);
                                final ObjList<Function> args = new ObjList<>();
                                args.add(StrConstant.newInstance(unitStr));
                                args.add(inputArg);
                                args.add(isNano ? TimestampConstant.TIMESTAMP_NANO_NULL : TimestampConstant.TIMESTAMP_MICRO_NULL);
                                args.add(StrConstant.newInstance("00:00"));
                                args.add(StrConstant.newInstance(tzOffsets[t]));
                                try (Function fn = factory.newInstance(0, args, positions(5), configuration, sqlExecutionContext)) {
                                    final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                                    final boolean expectedExact = !isReturnUtc
                                            && !(unitStr.equals(bigStride) && (isComposed || (isNano && tzShiftValues[t] > 0)));
                                    Assert.assertEquals(unitStr + "@" + tzOffsets[t], expectedExact, floor.isExactForFiniteIntervals(io));
                                    assertFloorInversionMatchesEval(
                                            fn,
                                            floor,
                                            record,
                                            io,
                                            inputs,
                                            (isReturnUtc ? "utc:" : "local:") + unitStr + "@" + tzOffsets[t],
                                            timestampType,
                                            isComposed,
                                            tzShiftValues[t],
                                            day,
                                            minInput,
                                            maxInput
                                    );
                                }
                            }
                        }
                    }
                    // Non-zero origin with fixed offset exercises offset != 0 paths in floorPreimageShifted and invertFloorSuperset.
                    final ObjList<Function> originArgs = new ObjList<>();
                    originArgs.add(StrConstant.newInstance("1h"));
                    originArgs.add(buildFloorTestInput(timestampType, false));
                    originArgs.add(TimestampConstant.newInstance(day, timestampType));
                    originArgs.add(StrConstant.newInstance("00:00"));
                    originArgs.add(StrConstant.newInstance("+02:00"));
                    try (Function fn = factory.newInstance(0, originArgs, positions(5), configuration, sqlExecutionContext)) {
                        final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                        io.of(4 * day, 5 * day);
                        Assert.assertEquals(isReturnUtc ? MonotonicTimestampFunction.SUPERSET : MonotonicTimestampFunction.EXACT, floor.invertTimestampInterval(io));
                    }
                }

                // 4. 5-arg named-TZ AllConstTzFunc (1n/1U, pow2, 5d, bigStride, calendar 1M) and
                //    AllConstDstGapAwareFunc (7m, since 15 % 7 != 0), testing both single-interval
                //    and multi-interval inversion (including open ends and extreme bounds).
                final LongList intervalBuf = new LongList();
                for (boolean isReturnUtc : new boolean[]{false, true}) {
                    final FunctionFactory factory = isReturnUtc
                            ? new TimestampFloorFromOffsetUtcFunctionFactory()
                            : new TimestampFloorFromOffsetFunctionFactory();
                    for (boolean isComposed : new boolean[]{false, true}) {
                        final long minInput = isComposed ? Long.MIN_VALUE + 1 : 0L;
                        final long maxInput = isComposed || isNano ? Long.MAX_VALUE : Micros.YEAR_10000 - 1;
                        for (String unitStr : new String[]{unitOne, pow2Stride, "7m", "5d", bigStride, "1M"}) {
                            for (long origin : new long[]{Numbers.LONG_NULL, day}) {
                                if (origin != Numbers.LONG_NULL && (!unitStr.equals("5d") && !unitStr.equals("7m"))) {
                                    continue;
                                }
                                final ObjList<Function> args = new ObjList<>();
                                args.add(StrConstant.newInstance(unitStr));
                                args.add(buildFloorTestInput(timestampType, isComposed));
                                args.add(TimestampConstant.newInstance(origin, timestampType));
                                args.add(StrConstant.newInstance("00:00"));
                                args.add(StrConstant.newInstance("Europe/London"));
                                try (Function fn = factory.newInstance(0, args, positions(5), configuration, sqlExecutionContext)) {
                                    final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                                    final boolean isNamedTzExact = !isReturnUtc && origin == Numbers.LONG_NULL && !unitStr.equals("1M");
                                    final boolean expectedExactFinite = isNamedTzExact && !(unitStr.equals(bigStride) && (isComposed || isNano));
                                    Assert.assertEquals(unitStr, expectedExactFinite, floor.isExactForFiniteIntervals(io));
                                    if (!unitStr.equals("1M")) {
                                        assertFloorInversionMatchesEval(
                                                fn,
                                                floor,
                                                record,
                                                io,
                                                inputs,
                                                (isReturnUtc ? "tz-utc:" : "tz-local:") + unitStr + "@" + origin,
                                                timestampType,
                                                isComposed,
                                                driver.fromHours(1),
                                                day,
                                                minInput,
                                                maxInput
                                        );
                                    } else {
                                        io.of(day, 2 * day);
                                        Assert.assertEquals(MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));
                                    }
                                    // Multi-interval inversion checks: double-open, open-lower, finite mid-winter
                                    // (single DST segment -> EXACT), and extreme Long.MAX_VALUE - 1 (declines).
                                    if (isNamedTzExact) {
                                        intervalBuf.clear();
                                        intervalBuf.add(Numbers.LONG_NULL, Long.MAX_VALUE);
                                        Assert.assertEquals(MonotonicTimestampFunction.EXACT, floor.invertTimestampIntervals(intervalBuf, 0, io));
                                        assertIntervals(intervalBuf, Numbers.LONG_NULL, Long.MAX_VALUE);

                                        intervalBuf.clear();
                                        intervalBuf.add(Numbers.LONG_NULL, day);
                                        final int openLoGrade = floor.invertTimestampIntervals(intervalBuf, 0, io);
                                        if (openLoGrade != MonotonicTimestampFunction.NONE) {
                                            final long expectedLo = fn.getTimestamp(record.of(minInput));
                                            if (expectedLo != Numbers.LONG_NULL && expectedLo <= day) {
                                                Assert.assertTrue(intervalBuf.size() >= 2 && intervalBuf.getQuick(0) <= minInput);
                                            }
                                        }

                                        final long midWinter = driver.fromDays(10); // 1970-01-11, well clear of DST
                                        final long midWinterEnd = driver.fromDays(12);
                                        intervalBuf.clear();
                                        intervalBuf.add(midWinter, midWinterEnd);
                                        final int midGrade = floor.invertTimestampIntervals(intervalBuf, 0, io);
                                        if (midGrade != MonotonicTimestampFunction.NONE) {
                                            final long sample = fn.getTimestamp(record.of(midWinter + driver.fromHours(12)));
                                            if (sample != Numbers.LONG_NULL && sample >= midWinter && sample <= midWinterEnd) {
                                                Assert.assertTrue(intervalBuf.size() >= 2);
                                            }
                                        }

                                        // Exceeding add(floor(hi), stride) makes floorPreimageShifted return false.
                                        if (!unitStr.equals(unitOne)) {
                                            intervalBuf.clear();
                                            intervalBuf.add(Long.MAX_VALUE - 1, Long.MAX_VALUE - 1);
                                            Assert.assertEquals(MonotonicTimestampFunction.NONE, floor.invertTimestampIntervals(intervalBuf, 0, io));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                // 5. TimestampCeilFunction.minOutputTimestamp(): 0L for direct non-wrapping micros,
                //    Long.MIN_VALUE + 1 for wrapping nanos and calendar units.
                for (char ceilUnit : new char[]{'h', 'M'}) {
                    final ObjList<Function> ceilArgs = new ObjList<>();
                    ceilArgs.add(CharConstant.newInstance(ceilUnit));
                    ceilArgs.add(buildFloorTestInput(timestampType, false));
                    try (Function fn = new TimestampCeilFunctionFactory().newInstance(0, ceilArgs, positions(2), configuration, sqlExecutionContext)) {
                        final long expectedMin = !isNano && ceilUnit == 'h' ? 0L : Long.MIN_VALUE + 1;
                        Assert.assertEquals(expectedMin, ((MonotonicTimestampFunction) fn).minOutputTimestamp());
                    }
                }

                // 6. SubTimestampFunctionFactory.Func.minOutputTimestamp() stays conservative on non-constant RHS.
                try (SubTimestampFunctionFactory.Func subNonConst = new SubTimestampFunctionFactory.Func(
                        TimestampColumn.newInstance(0, timestampType),
                        LongColumn.newInstance(1),
                        timestampType
                )) {
                    Assert.assertEquals(Long.MIN_VALUE + 1, subNonConst.minOutputTimestamp());
                }
            }
        });
    }

    @Test
    public void testTimestampFloorNegativeOffsetSignedDifferenceOverflow() throws Exception {
        assertMemoryLeak(() -> {
            final long clock20261206 = parseMicros("2026-12-06T12:00:00.000000Z");
            try {
                setCurrentMicros(clock20261206);

                // 1. 3-arg and 5-arg TIMESTAMP_NS across X = Long.MAX_VALUE + '1734-01-01T00:00:00Z'
                //    (2026-04-11T23:47:16.854775807Z). All rows in [2026-04-10, 2026-04-19T23:59:59.999999999Z]
                //    belong to the 2026-04-10T00:00:00Z 10d bucket (106,750 days after 1734-01-01).
                execute("CREATE TABLE t (id INT, val INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            (1,  0, '2026-04-03T12:00:00.000000000Z', '2026-04-03T12:00:00.000000000Z'),
                            (2,  0, '2026-04-10T00:00:00.000000000Z', '2026-04-10T00:00:00.000000000Z'),
                            (3,  0, '2026-04-10T01:00:00.000000000Z', '2026-04-10T01:00:00.000000000Z'),
                            (4,  0, '2026-04-11T22:47:16.854775807Z', '2026-04-11T22:47:16.854775807Z'),
                            (5,  0, '2026-04-11T22:47:16.854775808Z', '2026-04-11T22:47:16.854775808Z'),
                            (6,  0, '2026-04-11T23:47:16.854775807Z', '2026-04-11T23:47:16.854775807Z'),
                            (7,  0, '2026-04-11T23:47:16.854775808Z', '2026-04-11T23:47:16.854775808Z'),
                            (8,  0, '2026-04-12T00:47:16.854775807Z', '2026-04-12T00:47:16.854775807Z'),
                            (9,  0, '2026-04-12T00:47:16.854775808Z', '2026-04-12T00:47:16.854775808Z'),
                            (10, 0, '2026-04-13T23:34:33.709551615Z', '2026-04-13T23:34:33.709551615Z'),
                            (11, 0, '2026-04-13T23:34:33.709551616Z', '2026-04-13T23:34:33.709551616Z'),
                            (12, 0, '2026-04-19T23:59:59.999999999Z', '2026-04-19T23:59:59.999999999Z'),
                            (13, 0, '2026-04-20T00:00:00.000000000Z', '2026-04-20T00:00:00.000000000Z'),
                            (14, 0, '2026-12-06T00:00:00.000000000Z', '2026-12-06T00:00:00.000000000Z')
                        """);

                for (String predicate : new String[]{
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-03, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-10, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '2026-04-03'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '2026-04-10'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) = '2026-04-10T00:00:00.000000000Z'::TIMESTAMP_NS",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) >= '2026-04-10T00:00:00.000000000Z'::TIMESTAMP_NS",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', '-01:00') IN '[2026-04-03, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', '-01:00') IN '[2026-04-10, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', 'Etc/GMT+1') IN '[2026-04-03, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', 'Etc/GMT+1') IN '[2026-04-10, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', 'UTC') IN '[2026-04-03, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', 'UTC') IN '[2026-04-10, $today]'",
                        "timestamp_floor_utc('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', 'UTC') IN '[2026-04-10, $today]'"
                }) {
                    assertNoRowFilter(predicate);
                    assertSameRowsAsRowFilter(predicate);
                }
                for (String predicate : new String[]{
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', '+01:00') IN '[2026-04-03, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', '+01:00') IN '[2026-04-10, $today]'",
                        "timestamp_floor_utc('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', '-01:00') IN '[2026-04-10, $today]'",
                        "timestamp_floor('10d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS, '00:00', 'Europe/Berlin') IN '[2026-04-10, $today]'"
                }) {
                    assertRowFilterKept(predicate);
                }

                // Exact row assertions against the mathematically expected 10d bucket from 1734-01-01:
                // 2026-04-03 matches no row (2026-04-03T12:00 floors to 2026-03-31; 2026-04-12 floors to 2026-04-10);
                // 2026-12-06 is 106,990 days after 1734-01-01 (a 10d boundary), so id 14 matches $today.
                assertQuery("SELECT id FROM t WHERE timestamp_floor('10d', ts, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-03, $today]' ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                14
                                """);
                // 2026-04-10 bucket holds ids 2..12 (11 rows, spanning X without breaking), plus id 14 on $today.
                assertQuery("SELECT id FROM t WHERE timestamp_floor('10d', ts, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-10, $today]' ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                2
                                3
                                4
                                5
                                6
                                7
                                8
                                9
                                10
                                11
                                12
                                14
                                """);

                // UPDATE must affect only the exact matching rows (ids 2..12 get 999, id 14 gets 777, ids 1 and 13 stay 0).
                execute("UPDATE t SET val = 999 WHERE timestamp_floor('10d', ts, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-10, $today]'");
                execute("UPDATE t SET val = 777 WHERE timestamp_floor('10d', ts, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-03, $today]'");
                assertQuery("SELECT id, val FROM t WHERE val != 0 ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id\tval
                                2\t999
                                3\t999
                                4\t999
                                5\t999
                                6\t999
                                7\t999
                                8\t999
                                9\t999
                                10\t999
                                11\t999
                                12\t999
                                14\t777
                                """);

                // Overflowing stride (150_000d / 213_504d) and effectiveOffset == LONG_NULL keep the row filter
                // and match the unpruned ts2 scan.
                for (String predicate : new String[]{
                        "timestamp_floor('150000d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-10, $today]'",
                        "timestamp_floor('213504d', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-10, $today]'",
                        "timestamp_floor('1h', {ts}, '1677-09-21T01:12:43.145224192Z'::TIMESTAMP_NS, '-01:00', 'UTC') IN '[2026-04-10, $today]'",
                        "timestamp_floor('1h', {ts}, '1677-09-21T01:12:43.145224192Z'::TIMESTAMP_NS, '-01:00', '-01:00') IN '[2026-04-10, $today]'",
                        "timestamp_floor('1h', {ts}, '1677-09-21T01:12:43.145224192Z'::TIMESTAMP_NS, '-01:00', 'Europe/Berlin') IN '[2026-04-10, $today]'"
                }) {
                    assertRowFilterKept(predicate);
                }

                // 2. Purely relative multi-interval trigger (R11) on 2026-12-06 with 1d stride from 1734-08-28:
                //    all 2026-12-06 rows floor to 2026-12-06T00:00:00Z (none to 23:34:33.709551616Z).
                execute("DROP TABLE t");
                execute("CREATE TABLE t (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            (1, '2026-12-05T23:30:00.000000000Z', '2026-12-05T23:30:00.000000000Z'),
                            (2, '2026-12-06T00:00:00.000000000Z', '2026-12-06T00:00:00.000000000Z'),
                            (3, '2026-12-06T23:47:16.854775807Z', '2026-12-06T23:47:16.854775807Z'),
                            (4, '2026-12-06T23:47:16.854775808Z', '2026-12-06T23:47:16.854775808Z'),
                            (5, '2026-12-06T23:55:00.000000000Z', '2026-12-06T23:55:00.000000000Z'),
                            (6, '2026-12-07T00:00:00.000000000Z', '2026-12-07T00:00:00.000000000Z')
                        """);
                assertNoRowFilter("timestamp_floor('1d', {ts}, '1734-08-28T00:00:00Z'::TIMESTAMP_NS) IN '[$yesterday, $today]T23:00;1h'");
                assertSameRowsAsRowFilter("timestamp_floor('1d', {ts}, '1734-08-28T00:00:00Z'::TIMESTAMP_NS) IN '[$yesterday, $today]T23:00;1h'");
                assertQuery("SELECT id FROM t WHERE timestamp_floor('1d', ts, '1734-08-28T00:00:00Z'::TIMESTAMP_NS) IN '[$yesterday, $today]T23:00;1h' ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                """);
                assertNoRowFilter("timestamp_floor('1d', {ts}, '1734-08-28T00:00:00Z'::TIMESTAMP_NS) IN '[$yesterday, $today]T00:00;1h'");
                assertSameRowsAsRowFilter("timestamp_floor('1d', {ts}, '1734-08-28T00:00:00Z'::TIMESTAMP_NS) IN '[$yesterday, $today]T00:00;1h'");
                assertQuery("SELECT id FROM t WHERE timestamp_floor('1d', ts, '1734-08-28T00:00:00Z'::TIMESTAMP_NS) IN '[$yesterday, $today]T00:00;1h' ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                1
                                2
                                3
                                4
                                5
                                """);

                // 3. All 7 fixed-aligned units (d/h/m/s/T/U/n) spanning X = 2026-04-11T23:47:16.854775807Z.
                final long origin1734 = NanosFormatUtils.parseNSecUTC("1734-01-01T00:00:00.000000000Z");
                final long x = Long.MAX_VALUE + origin1734;
                final String[] unitSpecs = {"10d", "10h", "10m", "10s", "10T", "10U", "10n", "3n", "2n"};
                final long[] unitWidths = {
                        10L * Nanos.DAY_NANOS,
                        10L * Nanos.HOUR_NANOS,
                        10L * Nanos.MINUTE_NANOS,
                        10L * Nanos.SECOND_NANOS,
                        10L * Nanos.MILLI_NANOS,
                        10L * Nanos.MICRO_NANOS,
                        10L,
                        3L,
                        2L
                };
                final StringSink tsSink = new StringSink();
                for (int u = 0; u < unitSpecs.length; u++) {
                    final String spec = unitSpecs[u];
                    final long w = unitWidths[u];
                    final char unit = spec.charAt(spec.length() - 1);
                    final int stride = Numbers.parseInt(spec, 0, spec.length() - 1);
                    final long bK = NanosTimestampDriver.INSTANCE.getTimestampFloorWithOffsetMethod(unit).floor(x, stride, origin1734);
                    execute("DROP TABLE t");
                    execute("CREATE TABLE t (id INT, ts TIMESTAMP_NS, ts2 TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
                    final boolean xPlus1InBucket = x + 1 < bK + w;
                    final long[] pts = xPlus1InBucket
                            ? new long[]{bK, x, x + 1, bK + w - 1, bK + w}
                            : new long[]{bK, x, x + 1, bK + w + 1};
                    for (int j = 0; j < pts.length; j++) {
                        tsSink.clear();
                        NanosFormatUtils.appendDateTimeNSec(tsSink, pts[j]);
                        execute("INSERT INTO t VALUES (" + (j + 1) + ", '" + tsSink + "', '" + tsSink + "')");
                    }
                    tsSink.clear();
                    NanosFormatUtils.appendDateTimeNSec(tsSink, bK);
                    final String bkNoZ = tsSink.toString().substring(0, tsSink.length() - 1);
                    final String pred = "timestamp_floor('" + spec + "', {ts}, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[" + bkNoZ + ", $today]'";
                    assertNoRowFilter(pred);
                    assertSameRowsAsRowFilter(pred);
                    final int expectedCount = xPlus1InBucket ? 4 : 2;
                    assertQuery("SELECT count() FROM t WHERE " + pred.replace("{ts}", "ts"))
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("count\n" + expectedCount + "\n");
                }

                // 4. Widening cast ts::TIMESTAMP_NS on a TIMESTAMP (micros) table, plus direct TIMESTAMP (micros)
                //    with an extreme negative cast origin whose crossover lands on 2026-04-11T23:47:16.854775Z.
                execute("DROP TABLE t");
                execute("CREATE TABLE t (id INT, ts TIMESTAMP, ts2 TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                            (1, '2026-04-03T12:00:00.000000Z', '2026-04-03T12:00:00.000000Z'),
                            (2, '2026-04-10T00:00:00.000000Z', '2026-04-10T00:00:00.000000Z'),
                            (3, '2026-04-11T23:47:16.854775Z', '2026-04-11T23:47:16.854775Z'),
                            (4, '2026-04-11T23:47:16.854776Z', '2026-04-11T23:47:16.854776Z'),
                            (5, '2026-04-15T00:00:00.000000Z', '2026-04-15T00:00:00.000000Z'),
                            (6, '2026-04-20T00:00:00.000000Z', '2026-04-20T00:00:00.000000Z')
                        """);
                for (String predicate : new String[]{
                        "timestamp_floor('10d', {ts}::TIMESTAMP_NS, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-03, $today]'",
                        "timestamp_floor('10d', {ts}::TIMESTAMP_NS, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-10, $today]'",
                        "timestamp_floor('10d', {ts}, (-9221596085617921032L)::TIMESTAMP) IN '[2026-04-03, $today]'",
                        "timestamp_floor('10d', {ts}, (-9221596085617921032L)::TIMESTAMP) IN '[2026-04-10, $today]'"
                }) {
                    assertNoRowFilter(predicate);
                    assertSameRowsAsRowFilter(predicate);
                }
                assertRowFilterKept("timestamp_floor('1500n', {ts}, null, '00:00', '-01:00') IN '[2026-04-10, $today]'");
                assertQuery("SELECT id FROM t WHERE timestamp_floor('10d', ts::TIMESTAMP_NS, '1734-01-01T00:00:00Z'::TIMESTAMP_NS) IN '[2026-04-10, $today]' ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                2
                                3
                                4
                                5
                                """);
                assertQuery("SELECT id FROM t WHERE timestamp_floor('10d', ts, (-9221596085617921032L)::TIMESTAMP) IN '[2026-04-10, $today]' ORDER BY id")
                        .noLeakCheck()
                        .returns("""
                                id
                                3
                                4
                                5
                                6
                                """);
            } finally {
                setCurrentMicros(0);
            }
        });
    }

    @Test
    public void testTimestampFloorUnderflowMultiIntervalTickAndLegacyOpenUpper() throws Exception {
        assertMemoryLeak(() -> {
            final long clock20261204 = parseMicros("2026-12-04T12:00:00.000000Z");
            final long clock20261201 = parseMicros("2026-12-01T12:00:00.000000Z");
            try {
                setCurrentMicros(clock20261204);

                // 1. Primary D5 trigger on TIMESTAMP_NS (2026-01-01 + 90000d wraps below bottomBucket
                //    of 96356d, underflow-flooring to 2026-12-04T23:34:33.709551616Z), covering
                //    2-arg, 3-arg zero-origin, 5-arg named TZ, DST gap re-flooring, and floor_utc.
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO t VALUES ('2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z', 1)");
                for (String predicate : new String[]{
                        "timestamp_floor('96356d', dateadd('d', 90000, {ts})) IN '[$today, $today + 2d]'",
                        "timestamp_floor('96356d', dateadd('d', 90000, {ts}), null) IN '[$today, $today + 2d]'",
                        "timestamp_floor('96356d', dateadd('d', 90000, {ts}), null, '00:00', 'Europe/London') IN '[$today, $today + 2d]'",
                        "timestamp_floor_utc('96356d', dateadd('d', 90000, {ts}), null, '00:00', '+02:00') IN '[$today, $today + 2d]'",
                        // 2315555h stride underflows to 2026-03-29T01:34:33.709551616Z, which lands inside
                        // Europe/London's spring-forward DST gap (01:00..02:00) and re-floors to 1970-01-01.
                        "timestamp_floor('2315555h', dateadd('d', 90000, {ts}), null, '00:00', 'Europe/London') IN '[1970-01-01, $today]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }

                // Cached factories compiled on 2026-12-01 (when wrapped 2026-12-04 lies outside the
                // compile-time probe) retain the residual filter across all five zero-origin floor
                // implementations so reusing them on 2026-12-04 returns the matching row under both
                // normal and lenient engine-job contexts rather than throwing or dropping rows.
                for (String cachedPred : new String[]{
                        "timestamp_floor('96356d', dateadd('d', 90000, {ts})) IN '[$today, $today + 2d]'",
                        "timestamp_floor('96356d', dateadd('d', 90000, {ts}), null) IN '[$today, $today + 2d]'",
                        "timestamp_floor('96356d', dateadd('d', 90000, {ts}), null, '00:00', '+01:00') IN '[$today, $today + 2d]'",
                        "timestamp_floor('96356d', dateadd('d', 90000, {ts}), null, '00:00', 'Europe/London') IN '[$today, $today + 2d]'",
                        // 138752641m = 96356d + 1m (not divisible by 15) selects AllConstDstGapAwareFunc
                        // and underflows to 2026-12-04T23:32:33.709551616Z.
                        "timestamp_floor('138752641m', dateadd('d', 90000, {ts}), null, '00:00', 'Europe/London') IN '[$today, $today + 2d]'"
                }) {
                    assertHeldNoIrFactoryAcrossClocks("t", cachedPred, clock20261201, "v\n", clock20261204, "v\n1\n");
                }
                setCurrentMicros(clock20261204);
                // Non-underflowing bare column, negative-offset bare column, and small-stride wrapped
                // outputs outside wall-clock range stay filter-free.
                assertNoRowFilter("timestamp_floor('96356d', {ts}) IN '[$today, $today + 2d]'");
                assertNoRowFilter("timestamp_floor('96356d', {ts}, null, '00:00', '-02:00') IN '[$today, $today + 2d]'");
                assertNoRowFilter("timestamp_floor('1h', {ts}, null, '00:00', '+02:00') IN '[$today, $today + 2d]'");
                execute("DROP TABLE t");

                // 2. Easiest trigger: TIMESTAMP (micros) holding 2262-04-11T23:00:00Z widened to
                //    TIMESTAMP_NS, where AllConstFunc.shiftInputFloor() is 0 and +02:00 / Europe/London
                //    overflows Long.MAX_VALUE into [Long.MIN_VALUE, bottomBucket - 1].
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("""
                        INSERT INTO t VALUES
                            ('2025-01-01T00:00:00.000000Z', '2025-01-01T00:00:00.000000Z', 0),
                            ('2262-04-11T21:47:20.000000Z', '2262-04-11T21:47:20.000000Z', 1),
                            ('2262-04-11T23:00:00.000000Z', '2262-04-11T23:00:00.000000Z', 2)""");
                for (String predicate : new String[]{
                        "timestamp_floor('5d', {ts}::TIMESTAMP_NS, null, '00:00', '+02:00') IN '[2262-04-08, $today]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 2L, rowCount(predicate));
                }
                for (String predicate : new String[]{
                        "timestamp_floor('5d', {ts}::TIMESTAMP_NS, null, '00:00', 'Europe/London') IN '[2262-04-08, $today]'",
                        "timestamp_floor('m', dateadd('h', 2, {ts}::TIMESTAMP_NS)) IN '[2262-04-11T23:46, $today]'",
                        "date_trunc('minute', dateadd('h', 2, {ts}::TIMESTAMP_NS)) IN '[2262-04-11T23:46, $today]'",
                        "timestamp_floor('1m', {ts}::TIMESTAMP_NS, null, '00:00', '+02:00') IN '[2262-04-11T23:46, $today]'",
                        // Outer non-zero-origin floor widens lo to LONG_NULL into a wrapping named-TZ floor.
                        "timestamp_floor('1d', timestamp_floor('5d', {ts}::TIMESTAMP_NS, null, '00:00', 'Europe/London'), '2026-12-04') IN '[$today, $today + 2d]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
                // AllConstDstGapAwareFunc ('7m', 15 % 7 != 0): 22:50 + 1h BST wraps into [Long.MIN_VALUE,
                // Long.MIN_VALUE + 4m16.854s), underflow-flooring to 2262-04-11T23:44:33.709551616Z.
                execute("INSERT INTO t VALUES ('2262-04-11T22:50:00.000000Z', '2262-04-11T22:50:00.000000Z', 3)");
                final String dstGap7m = "timestamp_floor('7m', {ts}::TIMESTAMP_NS, null, '00:00', 'Europe/London') IN '[2262-04-11T23:44, $today]'";
                assertRowFilterKept(dstGap7m);
                Assert.assertEquals(dstGap7m, 1L, rowCount(dstGap7m));
                // Width == 1 ('1n') and power-of-2 ('8n', wrapped == LONG_NULL) named-TZ multi-interval TICK on TIMESTAMP_NS.
                assertNoRowFilter("timestamp_floor('1n', {ts}::TIMESTAMP_NS, null, '00:00', 'Europe/London') IN '[2025-01-01, $today]'");
                assertSameRowsAsRowFilter("timestamp_floor('1n', {ts}::TIMESTAMP_NS, null, '00:00', 'Europe/London') IN '[2025-01-01, $today]'");
                assertNoRowFilter("timestamp_floor('8n', {ts}::TIMESTAMP_NS, null, '00:00', 'Europe/London') IN '[2025-01-01, $today]'");
                assertSameRowsAsRowFilter("timestamp_floor('8n', {ts}::TIMESTAMP_NS, null, '00:00', 'Europe/London') IN '[2025-01-01, $today]'");
                execute("DROP TABLE t");

                // 3. 5d stride at 2261-12-31 on TIMESTAMP_NS (storable within MAX_TIMESTAMP).
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO t VALUES ('2261-12-31T00:00:00.000000000Z', '2261-12-31T00:00:00.000000000Z', 1)");
                for (String predicate : new String[]{
                        "timestamp_floor('5d', dateadd('d', 102, {ts})) IN '[2262-04-08, $today]'",
                        "timestamp_floor('5d', dateadd('d', 102, {ts}), null) IN '[2262-04-08, $today]'",
                        "timestamp_floor_utc('5d', dateadd('d', 102, {ts}), null, '00:00', '+02:00') IN '[2262-04-08, $today]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
                execute("DROP TABLE t");

                // 4. TIMESTAMP (micros) 1970-01-01 with negative dateadd reaching below bottomBucket.
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO t VALUES ('1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z', 1)");
                for (String predicate : new String[]{
                        "timestamp_floor('106741595d', dateadd('d', -106750000, {ts})) IN '[$today + 1d, $today + 3d]'",
                        "timestamp_floor('106741595d', dateadd('d', -106750000, {ts}), null, '00:00', 'Europe/London') IN '[$today + 1d, $today + 3d]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                    assertHeldNoIrFactoryAcrossClocks("t", predicate, clock20261201, "v\n", clock20261204, "v\n1\n");
                }
                setCurrentMicros(clock20261204);
                // Outer non-zero-origin floor widens lo to LONG_NULL into America/New_York (maxTailOffset <= 0),
                // where invertFloorNamedTzIntervals declines open-lower underflow directly.
                final String nyOpenLowerTick = "timestamp_floor('1d', timestamp_floor('106741595d', dateadd('d', -106750000, {ts}), null, '00:00', 'America/New_York'), '1969-12-31') IN '[1969-12-31, $today]'";
                assertRowFilterKept(nyOpenLowerTick);
                Assert.assertEquals(nyOpenLowerTick, 0L, rowCount(nyOpenLowerTick));
                execute("DROP TABLE t");

                // 5. Legacy TIMESTAMP_NS rows across the exact +/-1ns boundary of the adjacent wrapped
                //    tail for direct-column fixed-offset open-upper >= predicates:
                //    - +10:00 with 1h (shift > R = 47m16.854775808s): [Long.MAX_VALUE - 10h + 1, Long.MAX_VALUE - 10h + R]
                //      matches (underflows to 2262-04-11T23:34:33.709551616Z), while Long.MAX_VALUE - 10h + R + 1
                //      floors to 1677-09-21T01:00:00Z and does not match; stays filter-free.
                //    - +02:00 with 5d (shift <= R = 1d 23h 47m 16.854775808s): every row above Long.MAX_VALUE - 2h
                //      underflows to 2262-04-08T23:34:33.709551616Z >= 2262-04-08, so hi stays Long.MAX_VALUE
                //      and stays filter-free.
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY NONE");
                execute("""
                        INSERT INTO t VALUES
                            ('2261-12-26T00:00:00.000000000Z', '2261-12-26T00:00:00.000000000Z', 1),
                            ('2261-12-27T00:00:00.000000000Z', '2261-12-27T00:00:00.000000000Z', 2),
                            ('2261-12-28T00:00:00.000000000Z', '2261-12-28T00:00:00.000000000Z', 3),
                            ('2261-12-29T00:00:00.000000000Z', '2261-12-29T00:00:00.000000000Z', 4),
                            ('2261-12-30T00:00:00.000000000Z', '2261-12-30T00:00:00.000000000Z', 5),
                            ('2261-12-31T00:00:00.000000000Z', '2261-12-31T00:00:00.000000000Z', 6)""");
                final long hourNs = 3_600_000_000_000L;
                final long r1h = -(Long.MIN_VALUE % hourNs);
                final long shift10h = 10L * hourNs;
                final long rowBeforeWrap = Long.MAX_VALUE - shift10h;
                final long rowHitMin = Long.MAX_VALUE - shift10h + 1;
                final long rowLastWrapped = Long.MAX_VALUE - shift10h + r1h;
                final long rowFirstNegative = Long.MAX_VALUE - shift10h + r1h + 1;
                final long rowShift2hWrapped = Long.MAX_VALUE - hourNs;
                final long[] legacyRows = {rowBeforeWrap, rowHitMin, rowLastWrapped, rowFirstNegative, rowShift2hWrapped, Long.MAX_VALUE};
                final TableToken token = engine.verifyTableName("t");
                engine.releaseAllWriters();
                engine.releaseAllReaders();
                final String tableDir = configuration.getDbRoot() + "/" + token.getDirName();
                writeLongLE(tableDir + "/default/ts.d", legacyRows);
                writeLongLE(tableDir + "/default/ts2.d", legacyRows);
                try (TxWriter txWriter = new TxWriter(configuration.getFilesFacade(), configuration);
                     Path path = new Path()) {
                    path.of(tableDir).concat(TableUtils.TXN_FILE_NAME).$();
                    txWriter.ofRW(path.$(), ColumnType.TIMESTAMP_NANO, PartitionBy.NONE);
                    txWriter.finishPartitionSizeUpdate(legacyRows[0], legacyRows[legacyRows.length - 1]);
                    txWriter.commit(new ObjList<>());
                }
                assertNoRowFilter("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'");
                Assert.assertEquals(3L, rowCount("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2026-12-02T00:00:00.000000000Z'"));

                assertNoRowFilter("timestamp_floor('5d', {ts}, null, '00:00', '+02:00') >= '2262-04-08T00:00:00.000000000Z'");
                assertSameRowsAsRowFilter("timestamp_floor('5d', {ts}, null, '00:00', '+02:00') >= '2262-04-08T00:00:00.000000000Z'");
                Assert.assertEquals(6L, rowCount("timestamp_floor('5d', {ts}, null, '00:00', '+02:00') >= '2262-04-08T00:00:00.000000000Z'"));

                // Non-contiguous bound strictly above topBucket (2262-04-11T23:00) but <= wrapped (23:34:33)
                // declines to residual filter and still matches the wrapped rows.
                assertRowFilterKept("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2262-04-11T23:30:00.000000000Z'");
                Assert.assertEquals(2L, rowCount("timestamp_floor('1h', {ts}, null, '00:00', '+10:00') >= '2262-04-11T23:30:00.000000000Z'"));
                execute("DROP TABLE t");
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTimestampFloorUtcReverseShiftWraparound() throws Exception {
        assertMemoryLeak(() -> {
            final long clock20261207 = parseMicros("2026-12-07T12:00:00.000000Z");
            try {
                setCurrentMicros(clock20261207);

                // 1. TIMESTAMP (micros): effectiveOffset - tzOff overflow across AllConstFunc,
                //    AllConstDstGapAwareFunc, and day-aligned AllConstTzFunc.
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES ('2025-01-01T00:00:00.000000Z', '2025-01-01T00:00:00.000000Z', 1)");
                for (String predicate : new String[]{
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') IN '[$today - 106772785d, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') IN '$today - 106772785d'",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') <= -9223372018854775809L::TIMESTAMP",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') = -9223372018854775809L::TIMESTAMP",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') <= dateadd('y', -5, now())",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', 'America/New_York') IN '[$today - 106772785d, $today - 5y]'",
                        "timestamp_floor_utc('1d', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', 'America/New_York') IN '[$today - 106772785d, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372022400000000L::TIMESTAMP, '00:00', 'America/Anchorage') IN '[$today - 106772785d, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372022400000000L::TIMESTAMP, '00:00', 'America/New_York') IN '[$today - 106772785d];-4h'",
                        "timestamp_floor_utc('1h', {ts}, 9223372022400000000L::TIMESTAMP, '00:00', 'America/New_York') IN '$today - 106772785d@+04:00'",
                        // Nested symmetric underflow on micros (2025-01-01 + 9221636347254775809L == Long.MIN_VALUE + 1):
                        // k = 0 first bucket (fixed and day-level named zone), k >= 1 bucket, from+offset wrap, and pow2 LONG_NULL bucket.
                        "timestamp_floor_utc('1d', {ts} + 9221636347254775809L, -9223372036854775807L::TIMESTAMP, '00:00', '+05:00') IN '[$today + 106731196d, $today - 5y]'",
                        "timestamp_floor_utc('1d', {ts} + 9221636347254775809L, -9223372036854775807L::TIMESTAMP, '00:00', 'Asia/Tokyo') IN '[$today + 106731196d, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts} + 9221636347254775809L, -9223372036854775807L::TIMESTAMP, '00:00', '+05:30') >= '2026-01-01T00:00:00.000000Z'",
                        "timestamp_floor_utc('1d', {ts} + 9221636347254775809L, 9223372036854775807L::TIMESTAMP, '+01:00', '+06:00') IN '[$today + 106731196d, $today - 5y]'",
                        "timestamp_floor_utc('1073741824U', {ts} + 9221636347254775809L, null, '00:00', '+00:01') >= '2026-01-01T00:00:00.000000Z'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }

                // Double-pass deterministic assertion on primary D4 query and plan-retention controls.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1h', ts, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') IN '[$today - 106772785d, $today - 5y]'")
                        .noLeakCheck()
                        .returns("v\n1\n");
                // Bounds disjoint from the wrapped window keep Interval forward scan pruning.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1h', ts, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') IN '[$today - 5y, $today]'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanContaining("filter:")
                        .returns("v\n");
                // Negative effectiveOffset cannot overflow Long.MAX_VALUE on -tzOff.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1h', ts, -9223372036854775807L::TIMESTAMP, '00:00', '-05:00') <= '2025-01-02T00:00:00.000000Z'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanContaining("filter:")
                        .returns("v\n1\n");
                // Direct positive fixed offset cannot underflow Long.MIN_VALUE even when effectiveOffset == MIN + 1.
                // 2025-01-01T00:00:00Z + 5h floors to 2025-01-01T04:59:05.224193Z on the MIN+1 hourly grid, returning 2024-12-31T23:59:05.224193Z.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1h', ts, -9223372036854775807L::TIMESTAMP, '00:00', '+05:00') >= '2024-12-31T23:00:00.000000Z'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanContaining("filter:")
                        .returns("v\n1\n");
                // Open-upper bound whose lower bound widens to LONG_NULL covers the full domain safely.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1h', ts, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') >= -9223372018854775809L::TIMESTAMP")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("v\n1\n");
                // Sub-day named TZ with standardOffset == 0 (Europe/London) skips both reverse-shift guards.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1h', ts, null, '00:00', 'Europe/London') <= '2025-01-02T00:00:00.000000Z'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanContaining("filter:")
                        .returns("v\n1\n");
                // Nested positive effectiveOffset clamps minFloorResult above 0 and keeps pruning.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1d', ts + 9221636347254775809L, '2025-01-01T00:00:00.000000Z'::TIMESTAMP, '00:00', '+05:00') IN '[$today + 106731196d, $today - 5y]'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("v\n");
                // returnUtc == false (timestamp_floor) does not apply a reverse shift (fixed and named TZ).
                assertQuery("SELECT v FROM t WHERE timestamp_floor('1h', ts, 9223372036854775807L::TIMESTAMP, '00:00', '-05:00') IN '[$today - 106772785d, $today - 5y]'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("v\n");
                assertQuery("SELECT v FROM t WHERE timestamp_floor('1h', ts, 9223372036854775807L::TIMESTAMP, '00:00', 'America/New_York') IN '[$today - 106772785d, $today - 5y]'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .returns("v\n");
                // Day-unit named TZ with non-wrapped direct query keeps Interval forward scan.
                // 2025-01-01T00:00:00Z is 2024-12-31T19:00 EST -> floors to 2024-12-31T05:00:00Z.
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1d', ts, null, '00:00', 'America/New_York') >= '2024-12-31T00:00:00.000000Z'")
                        .noLeakCheck()
                        .withPlanContaining("Interval forward scan on: t")
                        .withPlanContaining("filter:")
                        .returns("v\n1\n");
                execute("DROP TABLE t");

                // 2. Historic positive-tail day zone: Pacific/Kiritimati has tail offset +14:00,
                //    1990 offset -10:00, and historic LMT -10:29:20.
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES ('1990-01-01T00:00:00.000000Z', '1990-01-01T00:00:00.000000Z', 1)");
                for (String predicate : new String[]{
                        "timestamp_floor_utc('1d', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', 'Pacific/Kiritimati') IN '$today - 106772785d'",
                        "timestamp_floor_utc('1d', {ts}, 9223372036854775807L::TIMESTAMP, '00:00', 'Pacific/Kiritimati') IN '[$today - 106772785d, $today - 40y]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
                execute("DROP TABLE t");

                // 3. Direct (non-nested) huge-stride day-unit underflow: Pacific/Apia has 1970 offset
                //    -11:00 and pre-1892 LMT +12:33:04, so 1970-01-01 floors below Long.MIN_VALUE + 12:33:04
                //    and wraps to 294247-01-09 for both zero and MIN + 1 origins.
                execute("CREATE TABLE t (ts TIMESTAMP, ts2 TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES ('1970-01-01T00:00:00.000000Z', '1970-01-01T00:00:00.000000Z', 1)");
                for (String predicate : new String[]{
                        "timestamp_floor_utc('106751991d', {ts}, null, '00:00', 'Pacific/Apia') IN '[$today + 106731196d, $today - 5y]'",
                        "timestamp_floor_utc('106751991d', {ts}, -9223372036854775807L::TIMESTAMP, '00:00', 'Pacific/Apia') IN '[$today + 106731196d, $today - 5y]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
                execute("DROP TABLE t");

                // 4. TIMESTAMP_NS: overflow on fixed/named TZ, ISO from + offset, and nested underflow
                //    (including effectiveOffset == 0 '83h' and exact '1n'/'2n'/'3n' boundary).
                execute("CREATE TABLE t (ts TIMESTAMP_NS, ts2 TIMESTAMP_NS, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES ('2025-01-01T00:00:00.000000000Z', '2025-01-01T00:00:00.000000000Z', 1)");
                for (String predicate : new String[]{
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP_NS, '00:00', '-05:00') IN '[1677-09-21T05, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP_NS, '00:00', 'America/New_York') IN '[1677-09-21T05, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP_NS, '00:00', '-03:00') IN '[1677-09-21T03, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP_NS, '00:00', '-05:00') IN '1677-09-21T05'",
                        "timestamp_floor_utc('1h', {ts}, '2262-04-11T20:00:00.000000000Z'::TIMESTAMP_NS, '00:00', '-05:00') IN '[1677-09-21T01, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, '2262-04-11T00:00:00.000000000Z'::TIMESTAMP_NS, '+20:00', '-05:00') IN '[1677-09-21T01, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP_NS, '00:00', '-23:59') IN '[$today - 127545d, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts}, 9223372036854775807L::TIMESTAMP_NS, '00:00', '-23:59') IN '$today - 127545d'",
                        // Nested underflow (2025-01-01 + 7487682436854775809L == Long.MIN_VALUE + 1)
                        "timestamp_floor_utc('1d', {ts} + 7487682436854775809L, -9223372036854775807L::TIMESTAMP_NS, '00:00', '+05:00') IN '[2262-04-11T18, $today - 5y]'",
                        "timestamp_floor_utc('1d', {ts} + 7487682436854775809L, -9223372036854775807L::TIMESTAMP_NS, '00:00', '+05:00') IN '2262-04-11T18'",
                        "timestamp_floor_utc('1d', {ts} + 7487682436854775809L, -9223372036854775807L::TIMESTAMP_NS, '00:00', '+05:00') >= '2026-01-01T00:00:00.000000000Z'",
                        "timestamp_floor_utc('2h', {ts} + 7487682436854775809L, -9223372036854775807L::TIMESTAMP_NS, '00:00', '+05:00') IN '[2262-04-11T22, $today - 5y]'",
                        "timestamp_floor_utc('83h', {ts} + 7487682436854775809L, null, '00:00', '+05:00') IN '[2262-04-11T22, $today - 5y]'",
                        "timestamp_floor_utc('3n', {ts} + 7487682436854775809L, null, '00:00', '+05:00') IN '[2262-04-11T23:47:16.854775807, $today - 5y]'",
                        "timestamp_floor_utc('1h', {ts} + 7487682436854775809L, null, '00:00', 'Asia/Tokyo') IN '[2262-04-11T23:34, $today - 5y]'"
                }) {
                    assertRowFilterKept(predicate);
                    Assert.assertEquals(predicate, 1L, rowCount(predicate));
                }
                assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('1h', ts, 9223372036854775807L::TIMESTAMP_NS, '00:00', '-05:00') IN '[1677-09-21T05, $today - 5y]'")
                        .noLeakCheck()
                        .returns("v\n1\n");
                // Tight boundary: '1n' (identity) and '2n' (floors to MIN + 5h -> LONG_NULL after -5h) do not wrap non-null values.
                for (String nonWrappingUnit : new String[]{"1n", "2n"}) {
                    assertQuery("SELECT v FROM t WHERE timestamp_floor_utc('" + nonWrappingUnit + "', ts + 7487682436854775809L, null, '00:00', '+05:00') IN '[2262-04-11T23:47:16.854775807, $today - 5y]'")
                            .noLeakCheck()
                            .withPlanContaining("Interval forward scan on: t")
                            .withPlanContaining("filter:")
                            .returns("v\n");
                }
                execute("DROP TABLE t");

                // 5. Direct unit check: unbounded probe stays SUPERSET even for extreme origins so
                //    runtime-deferred queries keep pruning for intervals outside the wrapped band.
                final Interval io = new Interval();
                final ObjList<Function> args = new ObjList<>();
                args.add(StrConstant.newInstance("1h"));
                args.add(buildFloorTestInput(ColumnType.TIMESTAMP_MICRO, false));
                args.add(TimestampConstant.newInstance(Long.MAX_VALUE, ColumnType.TIMESTAMP_MICRO));
                args.add(StrConstant.newInstance("00:00"));
                args.add(StrConstant.newInstance("-05:00"));
                try (Function fn = new TimestampFloorFromOffsetUtcFunctionFactory().newInstance(0, args, positions(5), configuration, sqlExecutionContext)) {
                    final MonotonicTimestampFunction floor = (MonotonicTimestampFunction) fn;
                    io.of(Numbers.LONG_NULL, Long.MAX_VALUE);
                    Assert.assertEquals(MonotonicTimestampFunction.SUPERSET, floor.invertTimestampInterval(io));
                    Assert.assertEquals(Numbers.LONG_NULL, io.getLo());
                    Assert.assertEquals(Long.MAX_VALUE, io.getHi());

                    // Exact boundary: Long.MIN_VALUE + 5h - 1 wraps and declines; one microsecond higher stays SUPERSET.
                    final long fiveHoursUs = 5L * 3_600_000_000L;
                    final long maxWrapped = Long.MIN_VALUE + fiveHoursUs - 1;
                    io.of(maxWrapped, maxWrapped);
                    Assert.assertEquals(MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));

                    io.of(maxWrapped + 1, maxWrapped + 1);
                    Assert.assertEquals(MonotonicTimestampFunction.SUPERSET, floor.invertTimestampInterval(io));
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    /**
     * Creates table t with a row every stepMicros from the given time, the timestamp ts, its copy ts2,
     * which is not designated, and v, which counts the rows from one.
     */
    @Test
    public void testToTimezoneInvertsOpenAndExtremeIntervals() throws Exception {
        // to_timezone() with a named zone maps intervals back with the conversion of a TICK timezone,
        // which keeps an open end open, and declines a finite end within a day of the ends of the
        // range, which would overflow the conversion. The intervals before the start index stay.
        assertMemoryLeak(() -> {
            final ObjList<Function> args = new ObjList<>();
            args.add(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP));
            args.add(new StrConstant("Europe/London"));
            final IntList positions = new IntList();
            positions.add(0);
            positions.add(0);
            try (Function function = new ToTimezoneTimestampFunctionFactory().newInstance(0, args, positions, configuration, sqlExecutionContext)) {
                final MonotonicTimestampFunction toTimezone = (MonotonicTimestampFunction) function;
                final Interval scratch = new Interval();
                Assert.assertTrue(toTimezone.isExactForFiniteIntervals(scratch));
                final long hour = 3_600_000_000L;
                assertInverted(toTimezone, scratch, MonotonicTimestampFunction.EXACT, Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE);
                // an open start, and an end at 01:30 on 2024-10-27, which comes at 00:30Z and at 01:30Z
                assertInverted(
                        toTimezone,
                        scratch,
                        MonotonicTimestampFunction.EXACT,
                        Long.MIN_VALUE,
                        parseMicros("2024-10-27T01:30:00.000000Z"),
                        Long.MIN_VALUE,
                        parseMicros("2024-10-27T00:30:00.000000Z"),
                        parseMicros("2024-10-27T01:00:00.000000Z"),
                        parseMicros("2024-10-27T01:30:00.000000Z")
                );
                // a start at 01:30 on 2024-03-31, which the clocks skip from 01:00Z, and an open end
                assertInverted(
                        toTimezone,
                        scratch,
                        MonotonicTimestampFunction.EXACT,
                        parseMicros("2024-03-31T01:30:00.000000Z"),
                        Long.MAX_VALUE,
                        parseMicros("2024-03-31T01:00:00.000000Z"),
                        Long.MAX_VALUE
                );
                assertInverted(toTimezone, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE + 1, Long.MIN_VALUE + 2);
                assertInverted(toTimezone, scratch, MonotonicTimestampFunction.NONE, Long.MIN_VALUE, Long.MIN_VALUE + hour);
                assertInverted(toTimezone, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE - hour, Long.MAX_VALUE);
                assertInverted(toTimezone, scratch, MonotonicTimestampFunction.NONE, Long.MAX_VALUE - 2, Long.MAX_VALUE - 1);
                // after an interval that the call leaves as it is, 2024-01-02 local time is the same in UTC
                final LongList intervals = new LongList();
                intervals.add(1L, 2L);
                intervals.add(parseMicros("2024-01-02T00:00:00.000000Z"), parseMicros("2024-01-02T23:59:59.999999Z"));
                Assert.assertEquals(MonotonicTimestampFunction.EXACT, toTimezone.invertTimestampIntervals(intervals, 2, scratch));
                Assert.assertEquals(4, intervals.size());
                Assert.assertEquals(1, intervals.getQuick(0));
                Assert.assertEquals(2, intervals.getQuick(1));
                Assert.assertEquals(parseMicros("2024-01-02T00:00:00.000000Z"), intervals.getQuick(2));
                Assert.assertEquals(parseMicros("2024-01-02T23:59:59.999999Z"), intervals.getQuick(3));
            }
        });
    }

    @Test
    public void testUtcIntervalsToLocalWideSpansAndEdgeCases() throws Exception {
        final long margin = MicrosTimestampDriver.INSTANCE.fromHours(48);
        final TimeZoneRules london = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Europe/London");
        final TimeZoneRules utc = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "UTC");
        final TimeZoneRules fixedPlus2 = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, "Etc/GMT-2");

        // Empty batch is a no-op
        final LongList intervals = new LongList();
        IntervalUtils.utcIntervalsToLocal(london, intervals, 0, margin);
        Assert.assertEquals(0, intervals.size());
        intervals.add(10L, 20L);
        IntervalUtils.utcIntervalsToLocal(london, intervals, 2, margin);
        assertIntervals(intervals, 10L, 20L);

        // Fixed-offset fast path: open ends, finite shift, inverted interval dropped, prefix kept
        intervals.clear();
        intervals.add(1L, 2L);
        intervals.add(Long.MIN_VALUE, parseMicros("2024-01-02T00:00:00.000000Z"));
        intervals.add(parseMicros("2024-01-03T12:00:00.000000Z"), parseMicros("2024-01-03T10:00:00.000000Z")); // empty
        intervals.add(parseMicros("2024-01-04T00:00:00.000000Z"), Long.MAX_VALUE);
        IntervalUtils.utcIntervalsToLocal(fixedPlus2, intervals, 2, margin);
        assertIntervals(
                intervals,
                1L, 2L,
                Long.MIN_VALUE, parseMicros("2024-01-02T02:00:00.000000Z"),
                parseMicros("2024-01-04T02:00:00.000000Z"), Long.MAX_VALUE
        );
        intervals.clear();
        intervals.add(parseMicros("1976-12-01T00:00:00.000000Z"), parseMicros("2026-11-30T23:59:59.999999Z"));
        IntervalUtils.utcIntervalsToLocal(utc, intervals, 0, margin);
        assertIntervals(intervals, parseMicros("1976-12-01T00:00:00.000000Z"), parseMicros("2026-11-30T23:59:59.999999Z"));

        // Wide finite spans across repeating DST zones emit 1 coalesced interval in O(1) getNextDST calls
        final CountingTimeZoneRules countedLondon = new CountingTimeZoneRules(london);
        intervals.clear();
        intervals.add(parseMicros("1976-12-01T00:00:00.000000Z"), parseMicros("2026-11-30T23:59:59.999999Z"));
        IntervalUtils.utcIntervalsToLocal(countedLondon, intervals, 0, margin);
        assertIntervals(intervals, parseMicros("1976-12-01T00:00:00.000000Z"), parseMicros("2026-11-30T23:59:59.999999Z"));
        Assert.assertEquals("50y span should only inspect the two endpoints", 2, countedLondon.nextDstCalls);
        Assert.assertEquals("50y span should not call getLocalOffset", 0, countedLondon.localOffsetCalls);

        // 250,000-year future span also runs in O(1) getNextDST calls and emits 1 interval
        countedLondon.reset();
        final long start2026 = parseMicros("2026-12-01T00:00:00.000000Z");
        final long end250k = MicrosTimestampDriver.INSTANCE.addYears(start2026, 250_000) - 1;
        intervals.clear();
        intervals.add(start2026, end250k);
        IntervalUtils.utcIntervalsToLocal(countedLondon, intervals, 0, margin);
        assertIntervals(intervals, start2026, end250k);
        Assert.assertEquals("250,000y span should only inspect the two endpoints", 2, countedLondon.nextDstCalls);
        Assert.assertEquals("250,000y span should not call getLocalOffset", 0, countedLondon.localOffsetCalls);

        // Multi-interval narrow list reuses the transition-free run cache across consecutive intervals
        // and still handles intervals crossing DST and empty fall-back preimages
        countedLondon.reset();
        intervals.clear();
        for (int day = 1; day <= 30; day++) {
            final long lo = parseMicros(String.format("2024-01-%02dT09:00:00.000000Z", day));
            intervals.add(lo, lo + 3_600_000_000L - 1);
        }
        // empty preimage (second occurrence of fall-back repeated hour) -> dropped
        intervals.add(parseMicros("2024-10-27T01:10:00.000000Z"), parseMicros("2024-10-27T01:50:00.000000Z"));
        IntervalUtils.utcIntervalsToLocal(countedLondon, intervals, 0, margin);
        Assert.assertEquals(60, intervals.size());
        Assert.assertTrue("expected cached narrow lookups, got " + countedLondon.nextDstCalls, countedLondon.nextDstCalls <= 4);
        Assert.assertEquals("cached narrow batch should not call getLocalOffset", 0, countedLondon.localOffsetCalls);

        // Open-lo, open-hi, and empty (lo > hi) intervals hitting the transition-free run cache
        countedLondon.reset();
        intervals.clear();
        intervals.add(parseMicros("2024-01-10T00:00:00.000000Z"), parseMicros("2024-01-10T01:00:00.000000Z"));
        intervals.add(parseMicros("2024-01-11T02:00:00.000000Z"), parseMicros("2024-01-11T01:00:00.000000Z")); // empty
        intervals.add(Long.MIN_VALUE, parseMicros("2024-01-12T00:00:00.000000Z"));
        intervals.add(parseMicros("2024-01-13T00:00:00.000000Z"), Long.MAX_VALUE);
        IntervalUtils.utcIntervalsToLocal(countedLondon, intervals, 0, margin);
        assertIntervals(intervals, Long.MIN_VALUE, parseMicros("2024-01-12T00:00:00.000000Z"), parseMicros("2024-01-13T00:00:00.000000Z"), Long.MAX_VALUE);
        Assert.assertEquals("all 4 intervals share one transition-free run", 1, countedLondon.nextDstCalls);
        Assert.assertEquals("cached open-end batch should not call getLocalOffset", 0, countedLondon.localOffsetCalls);

        // Wide finite span with BOTH endpoints in spring-forward duplicate-mapping windows -> 3 disjoint intervals
        countedLondon.reset();
        intervals.clear();
        intervals.add(parseMicros("2024-03-31T01:30:00.000000Z"), parseMicros("2034-03-26T01:30:00.000000Z"));
        IntervalUtils.utcIntervalsToLocal(countedLondon, intervals, 0, margin);
        assertIntervals(
                intervals,
                parseMicros("2024-03-31T01:30:00.000000Z"), parseMicros("2024-03-31T01:59:59.999999Z"),
                parseMicros("2024-03-31T02:30:00.000000Z"), parseMicros("2034-03-26T01:30:00.000000Z"),
                parseMicros("2034-03-26T02:00:00.000000Z"), parseMicros("2034-03-26T02:30:00.000000Z")
        );
        Assert.assertEquals("wide spring-forward span should not call getLocalOffset", 0, countedLondon.localOffsetCalls);

        // Wide finite span with BOTH endpoints inside fall-back second occurrence (no preimage at ends)
        intervals.clear();
        intervals.add(parseMicros("2024-10-27T01:30:00.000000Z"), parseMicros("2034-10-29T01:30:00.000000Z"));
        IntervalUtils.utcIntervalsToLocal(london, intervals, 0, margin);
        assertIntervals(
                intervals,
                parseMicros("2024-10-27T02:00:00.000000Z"), parseMicros("2034-10-29T01:59:59.999999Z")
        );

        // Wide finite span with BOTH endpoints in fall-back first occurrence -> adjacent pieces coalesce to 1
        intervals.clear();
        intervals.add(parseMicros("2024-10-27T00:30:00.000000Z"), parseMicros("2034-10-29T00:30:00.000000Z"));
        IntervalUtils.utcIntervalsToLocal(london, intervals, 0, margin);
        assertIntervals(
                intervals,
                parseMicros("2024-10-27T01:30:00.000000Z"), parseMicros("2034-10-29T01:30:00.000000Z")
        );

        // Exact 4 * margin split boundary (<= 4*margin uses single window, 4*margin + 1 uses two windows)
        // across all IANA zones including 24h date-line jumps (Pacific/Apia, Pacific/Kwajalein)
        final long[] boundaryStarts = {
                parseMicros("2011-12-28T00:00:00.000000Z"),
                parseMicros("1993-08-18T00:00:00.000000Z"),
                parseMicros("2024-03-29T00:00:00.000000Z"),
                parseMicros("2024-10-25T00:00:00.000000Z")
        };
        for (String zoneId : ZoneId.getAvailableZoneIds()) {
            final TimeZoneRules rules = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, zoneId);
            for (long lo : boundaryStarts) {
                for (long span : new long[]{4 * margin, 4 * margin + 1, 50L * 365 * 86_400_000_000L}) {
                    final long hi = lo + span;
                    intervals.clear();
                    intervals.add(lo, hi);
                    IntervalUtils.utcIntervalsToLocal(rules, intervals, 0, margin);
                    Assert.assertTrue("zone=" + zoneId + " emitted too many intervals: " + intervals.size() / 2, intervals.size() <= 6);
                    // Every emitted endpoint must satisfy lo <= to_utc(end) <= hi, remain strictly
                    // separated, and exclude its exterior neighbors (resLo - 1, resHi + 1)
                    for (int i = 0; i < intervals.size(); i += 2) {
                        final long resLo = intervals.getQuick(i);
                        final long resHi = intervals.getQuick(i + 1);
                        Assert.assertTrue(zoneId, resLo <= resHi);
                        final long utcLo = resLo - rules.getLocalOffset(resLo);
                        final long utcHi = resHi - rules.getLocalOffset(resHi);
                        Assert.assertTrue(zoneId, utcLo >= lo && utcLo <= hi);
                        Assert.assertTrue(zoneId, utcHi >= lo && utcHi <= hi);
                        final long prevUtc = (resLo - 1) - rules.getLocalOffset(resLo - 1);
                        final long nextUtc = (resHi + 1) - rules.getLocalOffset(resHi + 1);
                        Assert.assertTrue(zoneId, prevUtc < lo || prevUtc > hi);
                        Assert.assertTrue(zoneId, nextUtc < lo || nextUtc > hi);
                        if (i > 0) {
                            Assert.assertTrue("adjacent/overlapping pieces in " + zoneId, resLo > intervals.getQuick(i - 1) + 1);
                        }
                    }
                }
            }
        }

        // Cached multi-interval narrow batches across all IANA zones (micros and nanos, historical
        // and modern): verify exact endpoint round-trip, exterior tightness, and zero getLocalOffset calls
        final long[] narrowBatchBaseMicros = {
                parseMicros("1995-01-10T09:00:00.000000Z"),
                parseMicros("2024-01-10T09:00:00.000000Z"),
                parseMicros("2024-03-30T01:00:00.000000Z"),
                parseMicros("2024-10-26T01:00:00.000000Z")
        };
        final LongList input = new LongList();
        for (int driverIdx = 0; driverIdx < 2; driverIdx++) {
            final TimestampDriver driver = driverIdx == 0 ? MicrosTimestampDriver.INSTANCE : NanosTimestampDriver.INSTANCE;
            final long drvMargin = driver.fromHours(48);
            final long drvHour = driver.fromHours(1);
            final long drvDay = driver.fromHours(24);
            for (String zoneId : ZoneId.getAvailableZoneIds()) {
                final TimeZoneRules rawRules = driver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, zoneId);
                final CountingTimeZoneRules counted = new CountingTimeZoneRules(rawRules);
                input.clear();
                for (long baseMicros : narrowBatchBaseMicros) {
                    final long base = driver == NanosTimestampDriver.INSTANCE ? baseMicros * 1_000L : baseMicros;
                    for (int d = 0; d < 3; d++) {
                        final long lo = base + d * drvDay;
                        input.add(lo, lo + drvHour - 1);
                    }
                }
                intervals.clear();
                intervals.add(input);
                Assert.assertTrue(zoneId, IntervalUtils.utcIntervalsToLocal(counted, intervals, 0, drvMargin));
                Assert.assertEquals(zoneId + " should not call getLocalOffset", 0, counted.localOffsetCalls);
                for (int i = 0; i < intervals.size(); i += 2) {
                    final long resLo = intervals.getQuick(i);
                    final long resHi = intervals.getQuick(i + 1);
                    Assert.assertTrue(zoneId, resLo <= resHi);
                    final long utcLo = resLo - rawRules.getLocalOffset(resLo);
                    final long utcHi = resHi - rawRules.getLocalOffset(resHi);
                    Assert.assertTrue(zoneId, containsInstant(input, utcLo));
                    Assert.assertTrue(zoneId, containsInstant(input, utcHi));
                    final long prevUtc = (resLo - 1) - rawRules.getLocalOffset(resLo - 1);
                    final long nextUtc = (resHi + 1) - rawRules.getLocalOffset(resHi + 1);
                    Assert.assertFalse(zoneId, containsInstant(input, prevUtc));
                    Assert.assertFalse(zoneId, containsInstant(input, nextUtc));
                    if (i > 0) {
                        Assert.assertTrue("adjacent/overlapping pieces in " + zoneId, resLo > intervals.getQuick(i - 1) + 1);
                    }
                }
            }
        }
    }

    @Test
    public void testWideSpanSqlPlanPageFramesAndRows() throws Exception {
        for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
            assertMemoryLeak(() -> {
                // 51 yearly partitions (1976..2026) with rows every 15 days so every year spans
                // pre-spring, summer, and post-autumn DST segments.
                execute("CREATE TABLE t (ts " + type + ", ts2 " + type + ", v LONG) TIMESTAMP(ts) PARTITION BY YEAR");
                final String ts = "dateadd('d', (x * 15)::int, '1976-12-02T12:00:00.000000Z'::timestamp)::" + type;
                execute("INSERT INTO t SELECT " + ts + ", " + ts + ", x FROM long_sequence(1_217)");
                setCurrentMicros(parseMicros("2026-12-01T12:00:00.000000Z"));
                try {
                    final int baselineFrames50y = countPageFrames("SELECT * FROM t WHERE to_timezone(ts, 'Europe/London') IN '$today - 50y;50y'");
                    Assert.assertEquals(51, baselineFrames50y);

                    for (String predicate : new String[]{
                            "to_utc({ts}, 'Europe/London') IN '$today - 50y;50y'",
                            "dateadd('h', 1, {ts}, 'Europe/London') IN '$today - 50y;50y'",
                            "dateadd('d', 1, {ts}, 'Europe/London') IN '$today - 50y;50y'",
                            "timestamp_floor('1h', {ts}, null, '00:00', 'Europe/London') IN '$today - 50y;50y'",
                            "to_utc({ts}, 'UTC') IN '$today - 50y;50y'"
                    }) {
                        assertNoRowFilter(predicate);
                        assertSameRowsAsRowFilter(predicate);
                        final String sql = "SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts");
                        final CharSequence plan = getPlanSink(sql).getSink();
                        Assert.assertEquals("expected 1 coalesced interval for " + sql + "\n" + plan, 1, countPlanIntervals(plan));
                        Assert.assertEquals("expected no PageFrame fragmentation for " + sql, baselineFrames50y, countPageFrames(sql));
                    }

                    // 10-year $now range (easiest trigger)
                    final String pred10y = "to_utc({ts}, 'Europe/London') IN '$now - 10y..$now'";
                    assertNoRowFilter(pred10y);
                    assertSameRowsAsRowFilter(pred10y);
                    final String sql10y = "SELECT * FROM t WHERE " + pred10y.replace("{ts}", "ts");
                    Assert.assertEquals(1, countPlanIntervals(getPlanSink(sql10y).getSink()));
                    Assert.assertEquals(11, countPageFrames(sql10y));

                    // Wide future spans beyond maxIntervalsAfterMerge = 1024 (microseconds only; nanos caps at 2262)
                    if ("TIMESTAMP".equals(type)) {
                        for (String predicate : new String[]{
                                "to_utc({ts}, 'Europe/London') IN '$today;1000y'",
                                "to_utc({ts}, 'Europe/London') IN '$today;250000y'",
                                "dateadd('h', 1, {ts}, 'Europe/London') IN '$today;250000y'",
                                "timestamp_floor('1h', {ts}, null, '00:00', 'Europe/London') IN '$today;250000y'"
                        }) {
                            assertNoRowFilter(predicate);
                            assertSameRowsAsRowFilter(predicate);
                            final String sql = "SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts");
                            final CharSequence plan = getPlanSink(sql).getSink();
                            Assert.assertEquals("expected 1 interval for " + sql + "\n" + plan, 1, countPlanIntervals(plan));
                            Assert.assertTrue("EXPLAIN plan unexpectedly large (" + plan.length() + " chars) for " + sql, plan.length() < 300);
                        }
                    }
                } finally {
                    setCurrentMicros(-1);
                }
                execute("DROP TABLE t");
            });
        }
    }

    // Adds v, its neighbours and the edges of the buckets around v, clipped to [minInput, maxInput]
    // and skipping signed 64-bit overflows.
    private static void addInputsAround(LongList inputs, long v, long size, long minInput, long maxInput) {
        final long toBucketStart = -Math.floorMod(v, size);
        for (long delta : new long[]{
                -1, 0, 1,
                toBucketStart - size - 1, toBucketStart - size,
                toBucketStart - 1, toBucketStart,
                toBucketStart + size - 1, toBucketStart + size,
                toBucketStart + 2 * size - 1, toBucketStart + 2 * size
        }) {
            final long x = v + delta;
            if (((v ^ x) & (delta ^ x)) >= 0 && x >= minInput && x <= maxInput) {
                inputs.add(x);
            }
        }
    }

    private static void assertFloorInversionMatchesEval(
            Function fn,
            MonotonicTimestampFunction floor,
            TimestampRecord record,
            Interval io,
            LongList inputs,
            String label,
            int timestampType,
            boolean isComposed,
            long tzShift,
            long day,
            long minInput,
            long maxInput
    ) {
        final long sampleUnderflow = fn.getTimestamp(record.of(Long.MIN_VALUE + 1));
        final long sampleMaxWrap = tzShift > 0 ? fn.getTimestamp(record.of(Long.MAX_VALUE - tzShift + 1)) : Numbers.LONG_NULL;
        final long sampleStep = Math.max(1L, Math.abs(fn.getTimestamp(record.of(day)) - fn.getTimestamp(record.of(0))));
        final long probeStep = sampleStep > 0 ? sampleStep : day;
        final long wrapPoint = tzShift > 0 ? Long.MAX_VALUE - tzShift : (tzShift < 0 ? Long.MIN_VALUE - tzShift : 0L);
        final long[] bounds = {
                Numbers.LONG_NULL,
                Long.MIN_VALUE + 1,
                Long.MIN_VALUE + 8,
                sampleUnderflow != Numbers.LONG_NULL ? sampleUnderflow - 1 : -day,
                sampleUnderflow != Numbers.LONG_NULL ? sampleUnderflow : 0L,
                sampleUnderflow != Numbers.LONG_NULL ? sampleUnderflow + 1 : day,
                sampleMaxWrap != Numbers.LONG_NULL ? sampleMaxWrap - 1 : -1L,
                sampleMaxWrap != Numbers.LONG_NULL ? sampleMaxWrap : 1L,
                sampleMaxWrap != Numbers.LONG_NULL ? sampleMaxWrap + 1 : 2L,
                -day, -1L, 0L, 1L, day,
                Micros.YEAR_10000 - 1,
                Long.MAX_VALUE - day,
                Long.MAX_VALUE - 1,
                Long.MAX_VALUE
        };
        // Double-open compile probe must never decline when the floor is invertible.
        io.of(Numbers.LONG_NULL, Long.MAX_VALUE);
        Assert.assertNotEquals(label + " declined double-open probe", MonotonicTimestampFunction.NONE, floor.invertTimestampInterval(io));

        for (long lo : bounds) {
            for (long hi : bounds) {
                if (hi < lo || hi == Numbers.LONG_NULL || (lo == Numbers.LONG_NULL && hi == Long.MAX_VALUE)) {
                    continue;
                }
                io.of(lo, hi);
                final int grade = floor.invertTimestampInterval(io);
                if (grade == MonotonicTimestampFunction.NONE) {
                    continue;
                }
                final long selectedLo = io.getLo();
                final long selectedHi = io.getHi();
                inputs.clear();
                final long[] anchors = {
                        minInput, Long.MIN_VALUE + 1, Long.MIN_VALUE + 8,
                        wrapPoint, wrapPoint + 1,
                        0L, Micros.YEAR_10000 - 1, maxInput,
                        lo, hi, selectedLo, selectedHi
                };
                for (long v : anchors) {
                    for (long d : new long[]{-2, -1, 0, 1, 2, -probeStep, probeStep}) {
                        final long x = v + d;
                        if (((v ^ x) & (d ^ x)) >= 0 && x >= minInput && x <= maxInput) {
                            inputs.add(x);
                        }
                    }
                }
                // Include points near Long.MAX_VALUE - tzShift + R when tzShift > 0.
                if (tzShift > 0 && maxInput == Long.MAX_VALUE) {
                    final long rApprox = -(Long.MIN_VALUE % probeStep);
                    final long tailEnd = Long.MAX_VALUE - tzShift + rApprox;
                    for (long d = -2; d <= 2; d++) {
                        final long x = tailEnd + d;
                        if (((tailEnd ^ x) & (d ^ x)) >= 0 && x >= minInput && x <= maxInput) {
                            inputs.add(x);
                        }
                    }
                }
                for (int i = 0, n = inputs.size(); i < n; i++) {
                    final long x = inputs.getQuick(i);
                    final long f = fn.getTimestamp(record.of(x));
                    final boolean isMatch = f != Numbers.LONG_NULL && (lo == Numbers.LONG_NULL || f >= lo) && f <= hi;
                    final boolean isSelected = (selectedLo == Numbers.LONG_NULL || x >= selectedLo) && x <= selectedHi;
                    if (grade == MonotonicTimestampFunction.EXACT ? isMatch != isSelected : isMatch && !isSelected) {
                        Assert.fail("floor(" + label + ") on " + ColumnType.nameOf(timestampType)
                                + (isComposed ? " (composed)" : " (bare)")
                                + " inverted [" + lo + ", " + hi + "] to [" + selectedLo + ", " + selectedHi
                                + "] with grade " + grade + ", but input " + x + " floors to " + f
                                + (isMatch ? ", inside [lo, hi]" : ", outside [lo, hi]"));
                    }
                }
            }
        }
    }

    private Function buildFloorTestInput(int timestampType, boolean isComposed) throws SqlException {
        final Function col = TimestampColumn.newInstance(0, timestampType);
        if (!isComposed) {
            return col;
        }
        // dateadd('M', 0, ts) is the identity at runtime while reporting minOutputTimestamp() == Long.MIN_VALUE + 1
        // and shiftInputCeiling() == Long.MAX_VALUE, modeling an inner shift that can reach the full signed domain.
        final ObjList<Function> addArgs = new ObjList<>();
        addArgs.add(CharConstant.newInstance('M'));
        addArgs.add(IntConstant.newInstance(0));
        addArgs.add(col);
        return new TimestampAddFunctionFactory().newInstance(0, addArgs, positions(3), configuration, sqlExecutionContext);
    }

    private static void assertIntervals(LongList intervals, long... expected) {
        Assert.assertEquals(expected.length, intervals.size());
        for (int i = 0; i < expected.length; i++) {
            Assert.assertEquals("interval end " + i, expected[i], intervals.getQuick(i));
        }
    }

    private static void assertInverted(MonotonicTimestampFunction function, Interval scratch, int expectedGrade, long lo, long hi, long... expected) {
        final LongList intervals = new LongList();
        intervals.add(lo, hi);
        Assert.assertEquals(expectedGrade, function.invertTimestampIntervals(intervals, 0, scratch));
        if (expectedGrade != MonotonicTimestampFunction.NONE) {
            Assert.assertEquals(expected.length, intervals.size());
            for (int i = 0; i < expected.length; i++) {
                Assert.assertEquals("interval end " + i, expected[i], intervals.getQuick(i));
            }
        }
    }

    private static boolean containsInstant(LongList intervals, long instant) {
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            if (instant >= intervals.getQuick(i) && instant <= intervals.getQuick(i + 1)) {
                return true;
            }
        }
        return false;
    }

    private static int countPageFrames(String sql) throws SqlException {
        try (
                RecordCursorFactory factory = select(sql);
                PageFrameCursor cursor = factory.getPageFrameCursor(sqlExecutionContext, PartitionFrameCursorFactory.ORDER_ASC)
        ) {
            int frames = 0;
            while (cursor.next() != null) {
                frames++;
            }
            return frames;
        }
    }

    private static int countPlanIntervals(CharSequence plan) {
        final String s = plan.toString();
        int count = 0;
        int idx = 0;
        while ((idx = s.indexOf("(\"", idx)) >= 0) {
            count++;
            idx += 2;
        }
        return count;
    }

    private static long countRows(String sql) throws SqlException {
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getLong(0);
        }
    }

    private static void createTable(String type, String from, int count, long stepMicros) throws SqlException {
        createTable(type, from, count, stepMicros, "PARTITION BY DAY");
    }

    private static IntList positions(int count) {
        final IntList positions = new IntList();
        for (int i = 0; i < count; i++) {
            positions.add(0);
        }
        return positions;
    }

    private static void createTable(String type, String from, int count, long stepMicros, String partitioning) throws SqlException {
        execute("CREATE TABLE t (ts " + type + ", ts2 " + type + ", v LONG) TIMESTAMP(ts) " + partitioning);
        final String ts = "('" + from + "'::timestamp + (x - 1) * " + stepMicros + ")::" + type;
        execute("INSERT INTO t SELECT " + ts + ", " + ts + ", x FROM long_sequence(" + count + ")");
    }

    private static long parseMicros(String iso) {
        try {
            return MicrosTimestampDriver.INSTANCE.parseFloorLiteral(iso);
        } catch (NumericException e) {
            throw new AssertionError("bad timestamp literal: " + iso, e);
        }
    }

    private static long rowCount(String predicate) throws SqlException {
        try (
                RecordCursorFactory factory = select("SELECT count() FROM t WHERE " + predicate.replace("{ts}", "ts2"));
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertTrue(cursor.hasNext());
            return cursor.getRecord().getLong(0);
        }
    }

    private static void writeLongLE(String filePath, long... values) throws Exception {
        final ByteBuffer buf = ByteBuffer.allocate(8 * values.length).order(ByteOrder.LITTLE_ENDIAN);
        for (long value : values) {
            buf.putLong(value);
        }
        try (RandomAccessFile raf = new RandomAccessFile(filePath, "rw")) {
            raf.seek(0);
            raf.write(buf.array());
        }
    }

    private void assertCompiledTickMetadata(
            CairoConfiguration cfg,
            String exprText,
            boolean expectedParsedOnEvaluation,
            int expectedElementCount,
            int expectedMaxIntervals,
            int expectedNormalIntervals,
            int expectedLeanFor4
    ) throws SqlException {
        try (CompiledTickExpression expr = IntervalUtils.compileTickExpr(
                NanosTimestampDriver.INSTANCE,
                cfg,
                exprText,
                0,
                exprText.length(),
                0
        )) {
            Assert.assertEquals("isParsedOnEvaluation [expr=" + exprText + "]", expectedParsedOnEvaluation, expr.isParsedOnEvaluation());
            Assert.assertEquals("getElementCount [expr=" + exprText + "]", expectedElementCount, expr.getElementCount());
            Assert.assertEquals("getMaxIntervalCount [expr=" + exprText + "]", expectedMaxIntervals, expr.getMaxIntervalCount(16));
            Assert.assertEquals("getNormalIntervalCount [expr=" + exprText + "]", expectedNormalIntervals, expr.getNormalIntervalCount(16));
            Assert.assertEquals("getLeanIntervalCount(4) [expr=" + exprText + "]", expectedLeanFor4, expr.getLeanIntervalCount(4));
            Assert.assertEquals("getLeanIntervalCount(1) [expr=" + exprText + "]", 1, expr.getLeanIntervalCount(1));
        }
    }

    private void assertComputeProbeBounds(String exprText, long nowNanos, Interval out, boolean expected) throws SqlException {
        assertComputeProbeBounds(NanosTimestampDriver.INSTANCE, exprText, nowNanos, out, expected);
    }

    private void assertComputeProbeBounds(
            TimestampDriver driver,
            String exprText,
            long now,
            Interval out,
            boolean expected
    ) throws SqlException {
        try (CompiledTickExpression expr = IntervalUtils.compileTickExpr(
                driver,
                configuration,
                exprText,
                0,
                exprText.length(),
                0
        )) {
            final boolean ok = expr.computeProbeBounds(now, out);
            Assert.assertEquals("computeProbeBounds mismatch [expr=" + exprText + ", now=" + now + "]", expected, ok);
            if (ok) {
                Assert.assertTrue("empty probe bounds [expr=" + exprText + "]", out.getLo() <= out.getHi());
            }
        }
    }

    private void assertDstIntervals(String literal, String intervals, String expected) throws Exception {
        assertDstIntervals("Europe/London", literal, intervals, expected);
    }

    /**
     * Asserts the intervals that the scan reads for the chain IN the literal, when not null, the
     * count, first and last timestamp that the query selects, with no row filter, and the rows
     * against the row filter on the copy of the timestamp.
     */
    private void assertChainIntervals(String chain, String literal, String intervals, String expected) throws Exception {
        final String predicate = chain + " IN '" + literal + "'";
        if (intervals != null) {
            assertQuery("SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts"))
                    .noLeakCheck()
                    .assertsPlanContaining("intervals: " + intervals);
        }
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE " + predicate.replace("{ts}", "ts"))
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("filter: null")
                .returns(expected);
        assertSameRowsAsRowFilter(predicate);
    }

    private void assertDstIntervals(String zone, String literal, String intervals, String expected) throws Exception {
        final String predicate = "to_timezone({ts}, '" + zone + "') IN '" + literal + "'";
        assertQuery("SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts"))
                .noLeakCheck()
                .assertsPlanContaining("intervals: " + intervals);
        assertQuery("SELECT count(), min(ts), max(ts) FROM t WHERE " + predicate.replace("{ts}", "ts"))
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("filter: null")
                .returns(expected);
        assertSameRowsAsRowFilter(predicate);
    }

    private void assertDstNamedZonesMatchRowFilter(String type, String[][] transitions) throws Exception {
        assertMemoryLeak(() -> {
            try {
                for (String[] transition : transitions) {
                    final long change = parseMicros(transition[1]);
                    // a row every five minutes from three days before the change to three days after
                    final long from = change - 3 * 86_400_000_000L;
                    sink.clear();
                    MicrosTimestampDriver.INSTANCE.append(sink, from - from % 300_000_000L);
                    createTable(type, sink.toString(), 1_728, 300_000_000L);
                    final String zone = transition[0];
                    final String[] chains = {
                            "to_timezone({ts}, '" + zone + "')",
                            "timestamp_floor('h', to_timezone({ts}, '" + zone + "'))",
                            "to_timezone(dateadd('m', 30, {ts}), '" + zone + "')",
                            "to_utc({ts}, '" + zone + "')",
                            "dateadd('h', 1, {ts}, '" + zone + "')",
                            "timestamp_floor('h', {ts}, null, '00:00', '" + zone + "')",
                            // buckets that start inside a gap and end after it
                            "timestamp_floor('45m', {ts}, null, '00:00', '" + zone + "')",
                            "timestamp_floor('7m', {ts}, null, '00:00', '" + zone + "')"
                    };
                    int nonEmpty = 0;
                    for (long offset : DST_CLOCK_OFFSETS_MINUTES) {
                        setCurrentMicros(change + offset * 60_000_000L);
                        for (String chain : chains) {
                            for (String literal : DST_LITERALS) {
                                final String predicate = chain + " IN '" + literal + "'";
                                assertNoRowFilter(predicate);
                                assertSameRowsAsRowFilter(predicate);
                                if (rowCount(predicate) > 0) {
                                    nonEmpty++;
                                }
                            }
                        }
                    }
                    // the day before, of and after the change hold rows at every clock
                    Assert.assertTrue("only " + nonEmpty + " predicates selected rows around " + transition[1] + " in " + zone, nonEmpty > DST_CLOCK_OFFSETS_MINUTES.length * chains.length * 3);
                    execute("DROP TABLE t");
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private void assertExactChainsMatchRowFilter(String type, String[] castChains) throws Exception {
        assertMemoryLeak(() -> {
            // a row every ten minutes for five days from 2023-12-31
            createTable(type, "2023-12-31T00:00:00.000000Z", 720, 600_000_000L);
            setCurrentMicros(parseMicros("2024-01-02T10:00:00.000000Z"));
            try {
                for (String[] chains : new String[][]{EXACT_CHAINS, castChains}) {
                    for (String chain : chains) {
                        for (String literal : LITERALS) {
                            final String predicate = chain + " IN '" + literal + "'";
                            assertNoRowFilter(predicate);
                            assertSameRowsAsRowFilter(predicate);
                        }
                        // the days around the clock hold rows for every chain
                        Assert.assertTrue(chain, rowCount(chain + " IN '$today'") > 0);
                        Assert.assertTrue(chain, rowCount(chain + " IN '[$yesterday, $tomorrow]'") > 0);
                        // no day of the literal is a Monday
                        Assert.assertEquals(chain, 0, rowCount(chain + " IN '$today#Mon'"));
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    private void assertHeldFactoryAcrossClocks(String predicate, boolean expectRowFilter, long compileTime, long[] runTimes) throws Exception {
        setCurrentMicros(compileTime);
        final String sql = "SELECT count() FROM t WHERE " + predicate.replace("{ts}", "ts");
        try (RecordCursorFactory factory = select(sql)) {
            planSink.of(factory, sqlExecutionContext);
            final boolean hasFilter = Chars.contains(planSink.getSink(), "ilter");
            Assert.assertEquals("filter presence mismatch [sql=" + sql + "]\n" + planSink.getSink(), expectRowFilter, hasFilter);
            for (long runTime : runTimes) {
                setCurrentMicros(runTime);
                final long expected = rowCount(predicate);
                assertFactory(factory).withContext(sqlExecutionContext).noRandomAccess().expectSize().returns("count\n" + expected + "\n");
            }
        }
    }

    private void assertHeldNoIrFactoryAcrossClocks(
            String tableName,
            String predicate,
            long day1Micros,
            String expectedDay1,
            long day2Micros,
            String expectedDay2
    ) throws Exception {
        final String sql = "SELECT v FROM " + tableName + " WHERE " + predicate.replace("{ts}", "ts");
        final String oracleSql = "SELECT v FROM " + tableName + " WHERE " + predicate.replace("{ts}", "ts2");
        setCurrentMicros(day1Micros);
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery compiled = compiler.compile(sql, sqlExecutionContext);
            Assert.assertTrue("expected cacheable query: " + sql, compiled.isCacheable());
            try (
                    RecordCursorFactory factory = compiled.getRecordCursorFactory();
                    SqlExecutionContextImpl engineJob = TickExprEngineJobTest.newEngineJobContext()
            ) {
                planSink.of(factory, sqlExecutionContext);
                final CharSequence plan = planSink.getSink();
                Assert.assertTrue("expected residual row filter [sql=" + sql + "]\n" + plan, Chars.contains(plan, "ilter"));
                Assert.assertTrue("expected interval pruning [sql=" + sql + "]\n" + plan, Chars.contains(plan, "Interval forward scan on: " + tableName));
                assertFactory(factory).withContext(sqlExecutionContext).returns(expectedDay1);

                setCurrentMicros(day2Micros);
                assertFactory(factory).withContext(sqlExecutionContext).returns(expectedDay2);
                engineJob.setNowAndFixClock(day2Micros * 1_000L, ColumnType.TIMESTAMP_NANO);
                assertFactory(factory).withContext(engineJob).returns(expectedDay2);
                assertQuery(oracleSql).noLeakCheck().returns(expectedDay2);
            }
        }
    }

    private void assertNoRowFilter(String predicate) throws SqlException {
        final String sql = "SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts");
        final CharSequence plan = getPlanSink(sql).getSink();
        if (Chars.contains(plan, "ilter")) {
            Assert.fail("expected no row filter [sql=" + sql + "]\n" + plan);
        }
    }

    private void assertRowFilterAndRowsWithContext(
            String table,
            String predicate,
            SqlExecutionContextImpl ctx,
            long expectedRows
    ) throws Exception {
        final String expected = "count\n" + expectedRows + "\n";
        final String sql = "SELECT count() FROM " + table + " WHERE " + predicate.replace("{ts}", "ts");
        try (RecordCursorFactory factory = select(sql, ctx)) {
            planSink.of(factory, ctx);
            Assert.assertTrue("expected a row filter [sql=" + sql + "]\n" + planSink.getSink(), Chars.contains(planSink.getSink(), "ilter"));
            assertFactory(factory).withContext(ctx).noRandomAccess().expectSize().returns(expected);
        }
        final String controlSql = "SELECT count() FROM " + table + " WHERE " + predicate.replace("{ts}", "ts2");
        try (RecordCursorFactory controlFactory = select(controlSql, ctx)) {
            assertFactory(controlFactory).withContext(ctx).noRandomAccess().expectSize().returns(expected);
        }
    }

    private void assertRowFilterKept(String predicate) throws SqlException {
        final String sql = "SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts");
        final CharSequence plan = getPlanSink(sql).getSink();
        if (!Chars.contains(plan, "ilter")) {
            Assert.fail("expected a row filter [sql=" + sql + "]\n" + plan);
        }
        assertSameRowsAsRowFilter(predicate);
    }

    private static void assertMatchesSingleIntervalFloorOracle(
            LongList actual,
            LongList input,
            TimestampDriver driver,
            TimeZoneRules tzRules,
            char unit,
            int stride,
            long minTs,
            long maxTs
    ) {
        final LongList expected = new LongList();
        final LongList single = new LongList(4);
        final Interval scratch = new Interval();
        for (int i = 0, n = input.size(); i < n; i += 2) {
            single.clear();
            single.add(input.getQuick(i), input.getQuick(i + 1));
            Assert.assertEquals(
                    MonotonicTimestampFunction.EXACT,
                    TimestampFloorFromOffsetFunctionFactory.invertFloorNamedTzIntervalsForTesting(
                            single, 0, scratch, driver, tzRules, unit, stride, minTs, maxTs
                    )
            );
            expected.add(single);
        }
        IntervalUtils.sortAndUnionInPlace(expected, 0);
        Assert.assertEquals(expected, actual);
    }

    private void assertSameRowsAsRowFilter(String predicate) throws SqlException {
        final String sql = "SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts");
        try {
            assertSqlCursors("SELECT * FROM t WHERE " + predicate.replace("{ts}", "ts2"), sql);
        } catch (Throwable th) {
            throw new AssertionError("rows differ [sql=" + sql + ", now=" + currentMicros + ']', th);
        }
    }

    private static class CountingTimeZoneRules implements TimeZoneRules {
        private final TimeZoneRules delegate;
        private int localOffsetCalls;
        private int nextDstCalls;
        private int offsetCalls;

        private CountingTimeZoneRules(TimeZoneRules delegate) {
            this.delegate = delegate;
        }

        @Override
        public long getDstGapOffset(long localEpoch) {
            return delegate.getDstGapOffset(localEpoch);
        }

        @Override
        public long getLocalOffset(long localEpoch, int year) {
            localOffsetCalls++;
            return delegate.getLocalOffset(localEpoch, year);
        }

        @Override
        public long getLocalOffset(long localEpoch) {
            localOffsetCalls++;
            return delegate.getLocalOffset(localEpoch);
        }

        @Override
        public boolean getLocalTransitionFreeRange(long localEpoch, long[] out) {
            return delegate.getLocalTransitionFreeRange(localEpoch, out);
        }

        @Override
        public long getMaxTailOffset() {
            return delegate.getMaxTailOffset();
        }

        @Override
        public long getMinRepeatGap() {
            return delegate.getMinRepeatGap();
        }

        @Override
        public long getMinTailOffset() {
            return delegate.getMinTailOffset();
        }

        @Override
        public long getNextDST(long utcEpoch, int year) {
            nextDstCalls++;
            return delegate.getNextDST(utcEpoch, year);
        }

        @Override
        public long getNextDST(long utcEpoch) {
            nextDstCalls++;
            return delegate.getNextDST(utcEpoch);
        }

        @Override
        public long getOffset(long utcEpoch, int year) {
            offsetCalls++;
            return delegate.getOffset(utcEpoch, year);
        }

        @Override
        public long getOffset(long utcEpoch) {
            offsetCalls++;
            return delegate.getOffset(utcEpoch);
        }

        @Override
        public long getStandardOffset() {
            return delegate.getStandardOffset();
        }

        @Override
        public boolean hasFixedOffset() {
            return delegate.hasFixedOffset();
        }

        @Override
        public boolean hasRepeatedTimesOfDay() {
            return delegate.hasRepeatedTimesOfDay();
        }

        @Override
        public boolean isRepeatedTimeOfDay(long timeOfDay) {
            return delegate.isRepeatedTimeOfDay(timeOfDay);
        }

        private void reset() {
            localOffsetCalls = 0;
            nextDstCalls = 0;
            offsetCalls = 0;
        }
    }

    // A record whose every timestamp column reads the value it was last given.
    private static class TimestampRecord implements Record {
        private long value;

        @Override
        public long getTimestamp(int col) {
            return value;
        }

        private TimestampRecord of(long value) {
            this.value = value;
            return this;
        }
    }
}
