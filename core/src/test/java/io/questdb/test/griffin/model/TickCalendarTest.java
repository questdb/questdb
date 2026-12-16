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

package io.questdb.test.griffin.model;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.TickCalendarService;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.TimeZoneRuleFactory;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.test.cairo.TestTickCalendarService;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.text.DateFormatSymbols;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * Tests for TICK expression parsing with tick calendars.
 * Uses TestTickCalendarService with hardcoded XNYS and XHKG schedules for 2025,
 * covering regular trading weeks, bank holidays, and early closes for both exchanges.
 */
public class TickCalendarTest {

    // the test calendars XNYS and XHKG, see TestTickCalendarService, and X24H
    private static final TickCalendarService CALENDARS = exchange -> Chars.equalsIgnoreCase("X24H", exchange)
            ? TickCalendarTest.X24H
            : TestTickCalendarService.INSTANCE.getSchedule(exchange);
    // a Friday that XNYS trades on from 14:30 to 21:00Z
    private static final String FRIDAY_NOON = "2025-01-24T12:00:00.000000Z";
    private static final Log LOG = LogFactory.getLog(TickCalendarTest.class);
    // the Monday after FRIDAY_NOON, which XNYS trades on from 14:30 to 21:00Z too
    private static final String MONDAY_NOON = "2025-01-27T12:00:00.000000Z";
    private static final String OVER_CAP_ERROR = "Bracket expansion produces too many intervals (max 1024)";
    // a test calendar with one session a UTC day, on 1969-12-31, 1970-01-01, every day of 2025,
    // 2099-01-02 and 2099-01-03, so that a session holds every hour of those days
    private static final LongList X24H = buildX24h();
    private static final StringSink sink = new StringSink();
    private static CairoConfiguration configuration;

    @BeforeClass
    public static void setUp() {
        configuration = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            private final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> CALENDARS;
                }
            };

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return factoryProvider;
            }
        };
    }

    @Test
    public void testBareDateVariableWithTickCalendarAppliesDurationOnce() {
        // A bare date variable expression with a tick calendar and a duration takes each of its days
        // and time slots with its own extent, a day, the minute of 15:00 or the point in time of
        // $now, the tick calendar keeps what its sessions hold of them, and the duration extends
        // what they keep, once, as for the date list spelling of the expression and for its
        // compiled form. XNYS trades from 14:30 to 21:00Z on Thursday 2025-01-23, Friday 2025-01-24,
        // Monday 2025-01-27 and Tuesday 2025-01-28, until 17:00Z on 2025-07-03, and not on Saturday
        // 2025-01-25, on the holiday 2025-01-20, nor outside 2025, which the test calendar has no
        // sessions for. XHKG trades from 01:30 to 04:00Z and from 05:00 to 08:00Z.
        final String[][] cases = {
                // now, expression, intervals
                {FRIDAY_NOON, "$todayT[15:00,16:00]#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:00:59.999999Z}]"},
                {FRIDAY_NOON, "$todayT[15:00@UTC]#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]"},
                {FRIDAY_NOON, "$todayT[15..16]:00#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:00:59.999999Z}]"},
                {FRIDAY_NOON, "$todayT15:00#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]"},
                {FRIDAY_NOON, "$TODAYT15:00#xnys;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]"},
                {FRIDAY_NOON, "$today#XNYS;1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]"},
                {FRIDAY_NOON, " $today #XNYS;1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]"},
                // an empty and a zero duration leave the session as it is, a negative one shortens it
                {FRIDAY_NOON, "$today#XNYS;", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]"},
                {FRIDAY_NOON, "$today#XNYS;0h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]"},
                {FRIDAY_NOON, "$today#XNYS;-1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T19:59:59.999999Z}]"},
                // the minute of 15:00 ends an hour before it ends, an interval that holds no timestamp
                {FRIDAY_NOON, "$todayT15:00#XNYS;-1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T14:00:59.999999Z}]"},
                {FRIDAY_NOON, "$today#XNYS;1M", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-02-24T20:59:59.999999Z}]"},
                {FRIDAY_NOON, "$todayT15:00#XNYS;1y", "[{lo=2025-01-24T15:00:00.000000Z, hi=2026-01-24T15:00:59.999999Z}]"},
                {"2025-01-23T12:00:00.000000Z", "$today#XNYS;2d", "[{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-25T20:59:59.999999Z}]"},
                // the two sessions, each four hours longer, overlap
                {FRIDAY_NOON, "$today#XHKG;4h", "[{lo=2025-01-24T01:30:00.000000Z, hi=2025-01-24T11:59:59.999999Z}]"},
                {"2025-07-03T12:00:00.000000Z", "$todayT16:30#XNYS;1h", "[{lo=2025-07-03T16:30:00.000000Z, hi=2025-07-03T17:30:59.999999Z}]"},
                {FRIDAY_NOON, "$todayT20:30#XNYS;4h", "[{lo=2025-01-24T20:30:00.000000Z, hi=2025-01-25T00:30:59.999999Z}]"},
                {"2025-01-24T15:30:00.000000Z", "$now#XNYS;1h", "[{lo=2025-01-24T15:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]"},
                {FRIDAY_NOON, "$now#XNYS;1h", "[]"},
                {"2025-01-24T15:30:00.000000Z", "$today..$now#XNYS;1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]"},
                {FRIDAY_NOON, "$today+1bd#XNYS;1h", "[{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]"},
                {
                        FRIDAY_NOON,
                        "$today..$today+2bd#XNYS;1h",
                        "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z},"
                                + "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z},"
                                + "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T21:59:59.999999Z}]"
                },
                // the minutes from 14:00 to 20:59 join, and the session keeps 14:30 to 21:00 of them
                {FRIDAY_NOON, "$todayT[14..20]:[00..59]#XNYS;-30s", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:29.999999Z}]"},
                // the days from Friday to Sunday at +08:00 start at 16:00Z on Thursday
                {
                        FRIDAY_NOON,
                        "$today..$today+2d@+08:00#XNYS;-30m",
                        "[{lo=2025-01-23T16:00:00.000000Z, hi=2025-01-23T20:29:59.999999Z},{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:29:59.999999Z}]"
                },
                // a range between two points in time, and slots an hour long, as long as the duration
                {"2025-01-24T15:30:00.000000Z", "$now - 1h..$now#XNYS;1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]"},
                {FRIDAY_NOON, "$todayT[15,16]#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:59:59.999999Z}]"},
                // days without a session
                {"2025-01-25T12:00:00.000000Z", "$todayT[15:00,16:00]#XNYS;1h", "[]"},
                {"2025-01-20T12:00:00.000000Z", "$today#XNYS;1h", "[]"},
                {"2024-01-24T12:00:00.000000Z", "$today#XNYS;1h", "[]"},
                {FRIDAY_NOON, "$today - 20000d#XNYS;1h", "[]"},
                {FRIDAY_NOON, "$today + 20000d#XNYS;1h", "[]"}
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String[] c : cases) {
                assertBareDateVariableMatchesDateList(driver, c[1], driver.parseFloorLiteral(c[0]), forTimestampType(c[2], timestampType));
            }
            // +2_000_000d (~5,475 years) lands in year 7500 on TIMESTAMP (no session -> []),
            // but overflows TIMESTAMP_NS (which ends in 2262) instead of wrapping silently.
            final String farFutureExpected = ColumnType.isTimestampNano(timestampType)
                    ? "error: Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]"
                    : "[]";
            assertBareDateVariableMatchesDateList(driver, "$today + 2000000d#XNYS;1h", driver.parseFloorLiteral(FRIDAY_NOON), farFutureExpected);
        }
    }

    @Test
    public void testBareDateVariableWithTickCalendarFuzz() throws SqlException {
        // Random bare date variable expressions with a tick calendar and a duration, each checked
        // against its date list spelling, its compiled form, the same text without the tick
        // calendar, and, where modelBareDateVariable() models the shape, the documented semantics.
        // questdb.fuzz.tickExpressions sets the number of expressions.
        final int expressionCount = Integer.getInteger("questdb.fuzz.tickExpressions", 1_000);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final BareDateVariableFuzzer fuzzer = new BareDateVariableFuzzer();
        for (int i = 0; i < expressionCount; i++) {
            fuzzer.check(rnd);
        }
        fuzzer.log();
        if (expressionCount >= 1_000) {
            fuzzer.assertEveryShape();
        }
    }

    @Test
    public void testBareDateVariableWithTickCalendarIntervalLimit() throws SqlException {
        // Date variable ranges with a list tick calendar lazily flush raw range intervals through
        // the calendar (and any monotone forward fixed duration) when the raw count exceeds the
        // interval limit, so ranges whose post-calendar result fits within the cap succeed while
        // single-day bracket explosions and genuinely over-cap post-calendar ranges still fail.
        // Its date list spelling matches the bare expression in every case.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final long yearEnd = driver.parseFloorLiteral("2025-12-31T12:00:00.000000Z");
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final String dateRangeError = "error: Date range expansion produces too many intervals (max 1024)";
            final String bracketError = "error: Bracket expansion produces too many intervals (max 1024)";

            // Single-day bracket explosion still fails with Bracket expansion before calendar runs.
            final String seconds = "$todayT[00..12]:[00..59]:[00,30]#XNYS;30s";
            Assert.assertEquals(seconds + context, bracketError, parseTickExpr(driver, seconds, yearEnd));
            Assert.assertEquals(seconds + context, bracketError, parseTickExpr(driver, toDateList(seconds), yearEnd));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, seconds, 0, seconds.length(), 0)) {
                Assert.assertTrue(compiled.isParsedOnEvaluation());
                try {
                    compiled.validate(yearEnd);
                    Assert.fail("validate should fail" + context);
                } catch (SqlException e) {
                    Assert.assertEquals(context, bracketError, "error: " + e.getFlyweightMessage());
                }
            }

            // 200 days of pre-market UTC slots (09:00..12:00) have 1,407 raw intervals (> 1,024),
            // but XNYS drops all of them -> empty result across bare, list, and compiled forms.
            final String emptyRange = "$today-200d..$todayT[09:00,09:30,10:00,10:30,11:00,11:30,12:00]#XNYS;30m";
            assertBareDateVariableMatchesDateList(driver, emptyRange, yearEnd, "[]");
            assertCompiledStaticDate(configuration, driver, toDateList(emptyRange), yearEnd, "[]", true);

            // 365 days of 7 hourly slots (14:30..20:30) have 2,562 raw slots and 1,741 post-calendar
            // slots (> 1,024), but monotone forward ';1h' folds each session's kept slots into one
            // interval -> 250 intervals (<= 1,024).
            final String yearHourly = "$today-365d..$todayT[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
            final LongList expectedYearHourly = new LongList();
            final LongList xnysSessions = sessions(driver, "XNYS");
            final long oneMinMinusTick = driver.fromMinutes(1) - 1;
            final long oneHour = driver.fromHours(1);
            final long[] hourlyOffsets = {
                    driver.fromHours(14) + driver.fromMinutes(30),
                    driver.fromHours(15) + driver.fromMinutes(30),
                    driver.fromHours(16) + driver.fromMinutes(30),
                    driver.fromHours(17) + driver.fromMinutes(30),
                    driver.fromHours(18) + driver.fromMinutes(30),
                    driver.fromHours(19) + driver.fromMinutes(30),
                    driver.fromHours(20) + driver.fromMinutes(30)
            };
            for (int i = 0, n = xnysSessions.size(); i < n; i += 2) {
                final long sLo = xnysSessions.getQuick(i);
                final long sHi = xnysSessions.getQuick(i + 1);
                final long dayStart = driver.startOfDay(sLo, 0);
                for (long offset : hourlyOffsets) {
                    final long lo = Math.max(dayStart + offset, sLo);
                    final long hi = Math.min(dayStart + offset + oneMinMinusTick, sHi);
                    if (lo <= hi) {
                        expectedYearHourly.add(lo, hi + oneHour);
                    }
                }
            }
            final LongList mergedYearHourly = union(expectedYearHourly);
            Assert.assertEquals(250, mergedYearHourly.size() / 2);
            final String expectedYearHourlyStr = intervalToString(driver, mergedYearHourly);
            assertBareDateVariableMatchesDateList(driver, yearHourly, yearEnd, expectedYearHourlyStr);
            assertCompiledStaticDate(configuration, driver, toDateList(yearHourly), yearEnd, expectedYearHourlyStr, true);

            // Without a merging duration (';1m' keeps all 1,741 disjoint XNYS slots > 1,024) or
            // under a 24h calendar ('#X24H;1m' keeps 2,562 > 1,024), the range still fails cleanly.
            for (String overCap : new String[]{
                    "$today-365d..$todayT[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1m",
                    "$today-365d..$todayT[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#X24H;1m"
            }) {
                Assert.assertEquals(overCap + context, dateRangeError, parseTickExpr(driver, overCap, yearEnd));
                Assert.assertEquals(overCap + context, dateRangeError, parseTickExpr(driver, toDateList(overCap), yearEnd));
                assertCompiledStaticDateFails(configuration, driver, toDateList(overCap), yearEnd, false, dateRangeError);
            }
            // whole days join, so only the sessions count: the 250 sessions of 2025, and from Friday
            // 2025-01-24 on, 236, each an hour longer, where the days of the range walk for 8,000 years
            final long hour = driver.fromHours(1);
            Assert.assertEquals(
                    context,
                    sessionsToString(
                            driver,
                            "XNYS",
                            driver.parseFloorLiteral("2022-09-18T00:00:00.000000Z"),
                            driver.parseFloorLiteral("2025-12-31T23:59:59.999999Z"),
                            hour,
                            250
                    ),
                    parseTickExpr(driver, "$today-1200d..$today#XNYS;1h", yearEnd)
            );
            if (timestampType == ColumnType.TIMESTAMP_MICRO) {
                // nanoseconds do not reach 8,000 years ahead
                Assert.assertEquals(
                        context,
                        sessionsToString(driver, "XNYS", driver.parseFloorLiteral("2025-01-24T00:00:00.000000Z"), Long.MAX_VALUE, hour, 236),
                        parseTickExpr(driver, "$today..$today+2900000d#XNYS;1h", friday)
                );
            }

            // At a merge threshold of 8 and a limit of 16, from Thursday 2025-01-02, XNYS has 13 sessions in
            // the 21 days to 2025-01-22, 15 in the 23 days to 2025-01-24, and 20 in the 31 days to
            // 2025-02-01, and XHKG two a day on 10 days in the 14 days to 2025-01-15
            final long januarySecond = driver.parseFloorLiteral("2025-01-02T12:00:00.000000Z");
            final long january = driver.parseFloorLiteral("2025-01-02T00:00:00.000000Z");
            final String smallError = "error: Bracket expansion produces too many intervals (max 16)";
            Assert.assertEquals(
                    context,
                    sessionsToString(driver, "XNYS", january, driver.parseFloorLiteral("2025-01-22T23:59:59.999999Z"), hour, 13),
                    parseTickExpr(smallLimits, driver, "$today..$today+20d#XNYS;1h", januarySecond, IntervalUtils.TICK_CHECK_ALL)
            );
            Assert.assertEquals(context, smallError, parseTickExpr(smallLimits, driver, "$today..$today+13d#XHKG;30m", januarySecond, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(context, smallError, parseTickExpr(smallLimits, driver, toDateList("$today..$today+13d#XHKG;30m"), januarySecond, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(context, smallError, parseTickExpr(smallLimits, driver, "$today..$today+30d#XNYS;1h", januarySecond, IntervalUtils.TICK_CHECK_ALL));
            // the minutes of the session join
            Assert.assertEquals(
                    context,
                    forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:29.999999Z}]", timestampType),
                    parseTickExpr(smallLimits, driver, "$todayT[14..20]:[00..59]#XNYS;-30s", friday, IntervalUtils.TICK_CHECK_ALL)
            );
            // the hours of each day, out of order, merge before the calendar runs
            Assert.assertEquals(
                    context,
                    sessionsToString(driver, "XNYS", january, driver.parseFloorLiteral("2025-01-24T23:59:59.999999Z"), hour, 15),
                    parseTickExpr(smallLimits, driver, "$today..$today+22dT[20,17,00..16,18,19,21..23]#XNYS;1h", januarySecond, IntervalUtils.TICK_CHECK_ALL)
            );
        }
    }

    @Test
    public void testDateVariableRangeFollowedByNonRangeWithCalendar() throws SqlException {
        // A day-level date-variable range that finishes just below maxIntervals (<= 1,024 raw
        // slots) followed by non-range elements under a list tick calendar must not trip a
        // premature "Bracket expansion" cap error before the calendar intersects the list.
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long jan24Start = driver.parseFloorLiteral("2025-01-24T00:00:00.000000Z");
            final long dec30End = driver.parseFloorLiteral("2025-12-30T23:59:59.999999Z");
            final long dec31End = driver.parseFloorLiteral("2025-12-31T23:59:59.999999Z");
            final long oneMinMinusTick = driver.fromMinutes(1) - 1;
            final long oneHour = driver.fromHours(1);
            final long[] threeSlots = {
                    driver.fromHours(9),
                    driver.fromHours(14) + driver.fromMinutes(30),
                    driver.fromHours(17)
            };

            final LongList expected340 = buildCalendarSlotOracle(driver, "XNYS", jan24Start, dec30End, threeSlots, oneMinMinusTick, 0L);
            Assert.assertEquals(469, expected340.size() / 2);
            final String expected340Str = intervalToString(driver, expected340);

            final LongList expected340Dur1h = buildCalendarSlotOracle(driver, "XNYS", jan24Start, dec30End, threeSlots, oneMinMinusTick, oneHour);
            Assert.assertEquals(469, expected340Dur1h.size() / 2);
            final String expected340Dur1hStr = intervalToString(driver, expected340Dur1h);

            final LongList expectedWithDec31 = buildCalendarSlotOracle(driver, "XNYS", jan24Start, dec31End, threeSlots, oneMinMinusTick, 0L);
            Assert.assertEquals(471, expectedWithDec31.size() / 2);
            final String expectedWithDec31Str = intervalToString(driver, expectedWithDec31);

            // 1. 2-element #XNYS list (341*3=1,023 + 3=1,026 raw -> 469 post-XNYS), with and without ';1h'
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today..$today + 340d, $today + 1000d]T[09:00,14:30,17:00]#XNYS",
                    friday,
                    expected340Str,
                    true,
                    false
            );
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today..$today + 340d, $today + 1000d]T[09:00,14:30,17:00]#XNYS;1h",
                    friday,
                    expected340Dur1hStr,
                    true,
                    false
            );

            // 2. Mixed range + static date (falls back to parse-on-evaluation): both literal and bind succeed
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today..$today + 340d, 2025-12-31]T[09:00,14:30,17:00]#XNYS",
                    friday,
                    expectedWithDec31Str,
                    true,
                    true
            );

            // 3. Large post-range single-var tail (>= mergeThreshold=256) under #XNYS
            final StringBuilder largeTail = new StringBuilder("[$today..$today + 340d");
            for (int i = 0; i < 86; i++) {
                largeTail.append(", $today + ").append(1000 + i).append('d');
            }
            largeTail.append("]T[09:00,14:30,17:00]#XNYS");
            assertCompiledStaticDate(configuration, driver, largeTail.toString(), friday, expected340Str, true, false);

            // 4. Interleaved range -> single -> range under #XNYS (second range triggers lazy calendar flush)
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today..$today + 340d, $today + 1000d, $today + 2000d..$today + 2010d]T[09:00,14:30,17:00]#XNYS",
                    friday,
                    expected340Str,
                    true,
                    false
            );

            // 5. Tiny mergeThreshold=3 where a single 3-slot element equals the merge threshold
            final long jan28End = driver.parseFloorLiteral("2025-01-28T23:59:59.999999Z");
            final LongList expected5d = buildCalendarSlotOracle(driver, "XNYS", jan24Start, jan28End, threeSlots, oneMinMinusTick, 0L);
            assertCompiledStaticDate(
                    calendarConfiguration(3, 16),
                    driver,
                    "[$today..$today + 4d, $today + 100d]T[09:00,14:30,17:00]#XNYS",
                    friday,
                    intervalToString(driver, expected5d),
                    true,
                    false
            );

            // 6. Post-range non-range explosion (> maxIntervals raw slots from non-range elements
            // alone) still fails with "Bracket expansion produces too many intervals (max 1024)".
            final StringBuilder overCapTail = new StringBuilder("[$today..$today + 340d");
            for (int i = 0; i < 350; i++) {
                overCapTail.append(", $today + ").append(1000 + i).append('d');
            }
            overCapTail.append("]T[09:00,14:30,17:00]#XNYS");
            Assert.assertEquals(
                    "error: Bracket expansion produces too many intervals (max 1024)",
                    parseTickExpr(driver, overCapTail.toString(), friday)
            );
        }
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testBareDateVariableWithTickCalendarKeepsDurationErrors() {
        // Each day and time slot of a bare date variable expression with a tick calendar still
        // parses with the duration, which fails it as it fails the same text without the tick
        // calendar, whether or not a session holds the day: on Friday 2025-01-24 at 12:00 and at
        // 03:00, on Saturday 2025-01-25, and on the holiday 2025-01-20.
        final String[] expressions = {
                "$today", "$todayT15:00", "$todayT[15:00,16:00]", "$todayT[15:00@UTC]", "$todayT[15..16]:00",
                "$now", "$today..$today+2d", "$today..$now", "$now - 1h..$now"
        };
        final String[] durations = {"1x", "abc", "1", "1h@UTC", "99999999999h", "1H", "1h ", "-1x"};
        final String[] nows = {FRIDAY_NOON, "2025-01-24T03:00:00.000000Z", "2025-01-25T12:00:00.000000Z", "2025-01-20T12:00:00.000000Z"};
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String nowText : nows) {
                final long now = driver.parseFloorLiteral(nowText);
                for (String expression : expressions) {
                    for (String duration : durations) {
                        final String text = expression + "#XNYS;" + duration;
                        final String context = text + " at " + nowText + " [" + ColumnType.nameOf(timestampType) + ']';
                        String expected = null;
                        for (int checks : new int[]{IntervalUtils.TICK_CHECK_ALL, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT, 0}) {
                            expected = parseTickExpr(driver, expression + ';' + duration, now, checks);
                            Assert.assertTrue(context, expected.startsWith("error: "));
                            Assert.assertEquals(context, expected, parseTickExpr(driver, text, now, checks));
                        }
                        // the IR rejects such a duration as it compiles, and a compiled form that parses
                        // the expression on evaluation fails as the parser does
                        final String compiled = evaluateCompiledTickExpr(driver, text, now);
                        Assert.assertTrue(context + ": " + compiled, compiled.startsWith("compile error: ") || compiled.equals(expected));
                    }
                }
            }

            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long saturday = driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
            // the duration fails the first slot before the time of the second, as without the tick
            // calendar, while the date list spelling fails on the time first
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$todayT[15:00,25:00]#XNYS;1x", friday));
            Assert.assertEquals(parseTickExpr(driver, "$todayT[15:00,25:00];1x", friday), parseTickExpr(driver, "$todayT[15:00,25:00]#XNYS;1x", friday));
            Assert.assertEquals("error: Invalid date: 2025-01-24T25:00", parseTickExpr(driver, "$todayT[25:00,15:00]#XNYS;1x", friday));
            // the day parses with the duration before its timezone converts it
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$today@Bogus/Zone#XNYS;1x", friday));
            // a range of business days within a weekend still validates the list duration suffix
            // and the time suffix own extents
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$today..$today+0bd#XNYS;1x", saturday));
            Assert.assertEquals(
                    "error: Bracket expansion produces too many intervals (max 1024)",
                    parseTickExpr(driver, "$today..$today+0bdT[00..23]:[00..59]:00#XNYS;1h", saturday)
            );
            // a range that starts after it ends fails at the expression position, or, without the
            // range order check, still validates its duration suffix
            final String inverted = "$tomorrow..$today#XNYS;1x";
            try {
                IntervalUtils.parseTickExpr(driver, configuration, inverted, 0, inverted.length(), 0, new LongList(), sink, friday, IntervalUtils.TICK_CHECK_ALL);
                Assert.fail("the range should fail: " + inverted);
            } catch (SqlException e) {
                Assert.assertEquals("Invalid date range: start is after end", e.getFlyweightMessage().toString());
                Assert.assertEquals(0, e.getPosition());
            }
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, inverted, friday, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT));
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, inverted, friday, 0));
            Assert.assertEquals("error: Unknown date variable: $tody", parseTickExpr(driver, "$tody#XNYS;1h", friday));
            // a ';' in a bracket leaves the bracket unclosed before the time part
            Assert.assertEquals("error: Unclosed '[' in interval", parseTickExpr(driver, "$todayT[15:00;1h,16:00]#XNYS", friday));
            Assert.assertEquals("error: Unclosed '[' in interval", parseTickExpr(driver, "$todayT[15;16]:00#XNYS", friday));
            // $now keeps its own time, while the list's time part still parses as a day with the
            // same duration does: UTC/z parses with ';1h', fails without ';1h', and bad times fail.
            final long fridayTrading = driver.parseFloorLiteral("2025-01-24T15:30:00.000000Z");
            Assert.assertEquals("[]", parseTickExpr(driver, "$nowT15:00:00UTC#XNYS;1h", friday));
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]", timestampType),
                    parseTickExpr(driver, "$nowT15:00:00UTC#XNYS;1h", fridayTrading)
            );
            Assert.assertEquals("error: Invalid date: 2025-01-24T15:00:00UTC", parseTickExpr(driver, "$nowT15:00:00UTC#XNYS", friday));
            Assert.assertEquals("error: Invalid date: 2025-01-24T25:00", parseTickExpr(driver, "$nowT25:00#XNYS;1h", friday));
            if (timestampType == ColumnType.TIMESTAMP_MICRO) {
                // nine digits of a second are more than microseconds hold
                Assert.assertEquals(
                        "error: Invalid date: 2025-01-24T15:00:00.123456789Z",
                        parseTickExpr(driver, "$todayT15:00:00.123456789Z#XNYS;1h", friday)
                );
            }
        }
    }

    @Test
    public void testBareDateVariableWithTickCalendarKeepsTimeSpellings() {
        // A bare date variable expression with a tick calendar and a duration accepts each spelling
        // of the time that the same text without the tick calendar accepts, with the same error
        // otherwise. A time with a zone is a point in time, which the duration extends by an hour
        // where the session from 14:30 to 21:00Z on Friday 2025-01-24 holds it. Not here: the
        // spelling 15:00:00.1234Z, which the parser reads as 15:00:00.234 with a duration, see
        // bug-duration-date-parse-any-format-misreads.
        final String[][] spellings = {
                // time, the point in time, or null where the time does not parse
                {"15:00:00Z", "2025-01-24T15:00:00.000000Z"},
                {"09:00:00Z", "2025-01-24T09:00:00.000000Z"},
                {"15:00:00UTC", "2025-01-24T15:00:00.000000Z"},
                {"09:00:00UTC", "2025-01-24T09:00:00.000000Z"},
                {"15:00:00GMT", "2025-01-24T15:00:00.000000Z"},
                {"15:00:00z", "2025-01-24T15:00:00.000000Z"},
                {"15:00:00EST", "2025-01-24T20:00:00.000000Z"},
                {"15:00:00+01:00", "2025-01-24T14:00:00.000000Z"},
                {"15:00:00-05", "2025-01-24T20:00:00.000000Z"},
                {"15:00:00.5Z", "2025-01-24T15:00:00.500000Z"},
                {"15:00:00.123456789Z", null},
                {"15:00:00.0000000001", null},
                {"15:00:00 ", null},
                {"15:0", null},
                {"1", null}
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long sessionStart = driver.parseFloorLiteral("2025-01-24T14:30:00.000000Z");
            final long sessionEnd = driver.parseFloorLiteral("2025-01-24T21:00:00.000000Z");
            for (String[] spelling : spellings) {
                final String text = "$todayT" + spelling[0] + "#XNYS;1h";
                final String context = text + " [" + ColumnType.nameOf(timestampType) + ']';
                final String withoutCalendar = "$todayT" + spelling[0] + ";1h";
                final LongList window = new LongList();
                String expected;
                try {
                    IntervalUtils.parseTickExpr(driver, configuration, withoutCalendar, 0, withoutCalendar.length(), 0, window, sink, friday, IntervalUtils.TICK_CHECK_ALL);
                    // without the tick calendar, the duration makes the time an hour-wide window
                    // that starts at it
                    Assert.assertEquals(context, 2, window.size());
                    final long point = window.getQuick(0);
                    expected = point >= sessionStart && point < sessionEnd
                            ? intervalToString(driver, new LongList(new long[]{point, point + driver.fromHours(1)}))
                            : "[]";
                    if (spelling[1] != null) {
                        Assert.assertEquals(context, driver.parseFloorLiteral(spelling[1]), point);
                    }
                } catch (SqlException e) {
                    expected = "error: " + e.getFlyweightMessage();
                    // nanoseconds hold nine digits of a second, which microseconds do not, and
                    // 15:00:00.0000000001 reads as a point in time
                    final boolean isNanoFraction = spelling[0].equals("15:00:00.123456789Z") && timestampType == ColumnType.TIMESTAMP_NANO;
                    Assert.assertTrue(context, spelling[1] == null && !isNanoFraction && !spelling[0].equals("15:00:00.0000000001"));
                    Assert.assertTrue(context, expected.startsWith("error: Invalid date: "));
                }
                Assert.assertEquals(context, expected, parseTickExpr(driver, text, friday));
            }
            // the points from 15:00 and 20:00Z on, and none at 09:00 or 14:00Z, which the session
            // does not hold
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]", timestampType),
                    parseTickExpr(driver, "$todayT15:00:00UTC#XNYS;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T20:00:00.000000Z, hi=2025-01-24T21:00:00.000000Z}]", timestampType),
                    parseTickExpr(driver, "$todayT15:00:00EST#XNYS;1h", friday)
            );
            Assert.assertEquals("[]", parseTickExpr(driver, "$todayT09:00:00UTC#XNYS;1h", friday));
            Assert.assertEquals("[]", parseTickExpr(driver, "$todayT15:00:00+01:00#XNYS;1h", friday));
        }
        final TimestampDriver nanos = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        Assert.assertEquals(
                "[{lo=2025-01-24T15:00:00.123456789Z, hi=2025-01-24T16:00:00.123456789Z}]",
                parseTickExpr(nanos, "$todayT15:00:00.123456789Z#XNYS;1h", nanos.parseFloorLiteral(FRIDAY_NOON))
        );
    }

    @Test
    public void testBareDateVariableWithTickCalendarLeavesLaterParsesAlone() throws SqlException {
        // A bare date variable expression with a tick calendar and a duration marks the steps that
        // its dates take from the pool of the thread to keep their own extent, see
        // PendingSteps.isDurationAfterCalendar. The expressions that the thread parses next take
        // the same steps from the pool, and a duration still makes each of their dates an hour
        // long from 15:00: a bracket expansion without a date list, and the date of a date list
        // beside a date variable, which compileTickExpr() expands as it compiles. Today is Friday
        // 2025-01-24, which XNYS trades on from 14:30 to 21:00Z.
        final String bare = "$todayT[15:00,16:00]#XNYS;1h";
        final String expansion = "2025-01-[23..24]T15:00;1h";
        final String dateList = "[2025-01-[22..23], $today]T15:00;1h";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final String bareExpected = forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:00:59.999999Z}]", timestampType);

            Assert.assertEquals(bare, bareExpected, parseTickExpr(driver, bare, friday));
            Assert.assertEquals(
                    expansion,
                    forTimestampType(
                            "[{lo=2025-01-23T15:00:00.000000Z, hi=2025-01-23T15:59:59.999999Z},{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, expansion, friday)
            );

            Assert.assertEquals(bare, bareExpected, parseTickExpr(driver, bare, friday));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, dateList, 0, dateList.length(), 0)) {
                Assert.assertFalse(dateList, compiled.isParsedOnEvaluation());
                final LongList out = new LongList();
                compiled.evaluate(out, friday);
                Assert.assertEquals(
                        dateList,
                        forTimestampType(
                                "[{lo=2025-01-22T15:00:00.000000Z, hi=2025-01-22T15:59:59.999999Z},{lo=2025-01-23T15:00:00.000000Z, hi=2025-01-23T15:59:59.999999Z},"
                                        + "{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]",
                                timestampType
                        ),
                        intervalToString(driver, out)
                );
            }
        }
    }

    @Test
    public void testBareDateVariableWithTickCalendarMatchesDateList() throws SqlException {
        // Every combination of a bare date variable expression, a time part, a timezone, a tick
        // calendar, a day filter or neither, and a duration, at seven "now"s: the expression parses
        // as its date list spelling does, and with a tick calendar as its IR evaluates it, unless it
        // has a time that only a duration lets the parser read. Time slots that hold one another
        // unite before the tick calendar cuts them in all three. With a tick calendar and a duration of a fixed length, it parses to what
        // modelBareDateVariable() gives where that models it.
        final String[] expressions = {
                "$today", "$TODAY", "$yesterday", "$tomorrow", "$today + 3d", "$today+1bd", "$now", "$now - 2h",
                "$today..$today+2d", "$today..$today+2bd", "$yesterday..$tomorrow", "$today..$now", "$now - 1h..$now",
                "$today + 870m..$now", "$today-10d..$today"
        };
        // the days of each of the expressions above that are days, relative to today, or null
        final int[][] expressionDays = {
                {0, 0}, {0, 0}, {-1, -1}, {1, 1}, {3, 3}, null, null, null,
                {0, 2}, null, {-1, 1}, null, null,
                null, {-10, 0}
        };
        final String[] timeParts = {
                "", "T15:00", "T[15:00,16:00]", "T[15:00@UTC]", "T[15..16]:00", "T20:30", "T[09:00,14:30,15:00]",
                "T[23:30,00:30]", "T15", "T[15:00,15:00:30]", "T15:00:00Z", "T15:00:00UTC", "T09:00:00UTC",
                "T15:00:00+01:00", "T[15:00@America/New_York,16:00]", "T[14..20]:[00,30]"
        };
        // the slots of each of the time parts above that modelBareDateVariable() models, or null
        final String[][] timePartSlots = {
                {}, {"15:00"}, {"15:00", "16:00"}, {"15:00@UTC"}, null, {"20:30"}, {"09:00", "14:30", "15:00"},
                {"23:30", "00:30"}, {"15"}, {"15:00", "15:00:30"}, {"15:00:00Z"}, {"15:00:00UTC"}, {"09:00:00UTC"},
                {"15:00:00+01:00"}, null, null
        };
        final String[] zones = {"", "@America/New_York", "@+08:00"};
        final String[] suffixes = {"#XNYS", "#XHKG", "", "#Fri"};
        final String[] durations = {"1h", "30m", "1h30m", "1d", "4h", "", "0h", "2h-1h", "-30m", "-1h", "1M"};
        // the length of each of the durations above in seconds, or null for a calendar unit
        final Long[] durationSeconds = {3_600L, 1_800L, 5_400L, 86_400L, 14_400L, 0L, 0L, 3_600L, -1_800L, -3_600L, null};
        final String[] nows = {
                "2025-01-24T03:00:00.000000Z", "2025-01-24T15:30:00.000000Z", "2025-01-24T22:00:00.000000Z",
                "2025-01-25T12:00:00.000000Z", "2025-01-20T12:00:00.000000Z", "2025-07-03T12:00:00.000000Z",
                "2025-03-10T12:00:00.000000Z"
        };
        int modelCount = 0;
        int irCount = 0;
        final LongList days = new LongList();
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (int e = 0; e < expressions.length; e++) {
                for (int t = 0; t < timeParts.length; t++) {
                    // a time that only a duration lets the parser read
                    final boolean isReadOnlyWithDuration = timeParts[t].contains("UTC") && !timeParts[t].contains("@UTC");
                    final boolean hasPoint = timeParts[t].contains(":00:00");
                    for (String zone : zones) {
                        for (String suffix : suffixes) {
                            final boolean isCalendar = suffix.startsWith("#X");
                            for (int d = 0; d < durations.length; d++) {
                                final String text = expressions[e] + timeParts[t] + zone + suffix + ';' + durations[d];
                                final String dateList = toDateList(text);
                                CompiledTickExpression compiled = null;
                                try {
                                    if (isCalendar) {
                                        compiled = IntervalUtils.compileTickExpr(driver, configuration, text, 0, text.length(), 0);
                                    }
                                } catch (SqlException ignore) {
                                    // the IR rejects the time, and in() fails such a literal
                                }
                                try {
                                    for (String nowText : nows) {
                                        final long now = driver.parseFloorLiteral(nowText);
                                        final String context = text + " at " + nowText + " [" + ColumnType.nameOf(timestampType) + ']';
                                        final String parsed = parseTickExpr(driver, text, now);
                                        if (!isReadOnlyWithDuration) {
                                            Assert.assertEquals(context, parseTickExpr(driver, dateList, now), parsed);
                                        }
                                        if (isCalendar && compiled != null && !compiled.isParsedOnEvaluation()) {
                                            irCount++;
                                            final LongList out = new LongList();
                                            String evaluated;
                                            try {
                                                compiled.evaluate(out, now);
                                                evaluated = intervalToString(driver, out);
                                            } catch (CairoException ex) {
                                                evaluated = "error: " + ex.getFlyweightMessage();
                                            }
                                            Assert.assertEquals(context, evaluated, parsed);
                                        }
                                        if (isCalendar && expressionDays[e] != null && timePartSlots[t] != null && durationSeconds[d] != null
                                                && (zone.isEmpty() || (zone.equals("@+08:00") && !hasPoint))) {
                                            modelCount++;
                                            final long today = driver.startOfDay(now, 0);
                                            days.clear();
                                            for (int day = expressionDays[e][0]; day <= expressionDays[e][1]; day++) {
                                                days.add(today + driver.fromDays(day));
                                            }
                                            Assert.assertEquals(
                                                    context,
                                                    modelBareDateVariable(
                                                            driver,
                                                            days,
                                                            timePartSlots[t],
                                                            zone.isEmpty() ? 0 : driver.fromHours(8),
                                                            suffix.substring(1),
                                                            driver.fromSeconds(durationSeconds[d])
                                                    ),
                                                    parsed
                                            );
                                        }
                                    }
                                } finally {
                                    Misc.free(compiled);
                                }
                            }
                        }
                    }
                }
            }
        }
        LOG.info().$("bare tick calendar grid [modelCount=").$(modelCount).$(", irCount=").$(irCount).I$();
        Assert.assertTrue(modelCount > 0);
        Assert.assertTrue(irCount > 0);

        // A duration that does not parse fails the expression as it fails the same text without the
        // tick calendar. So does a repeating interval, which each date parses as without the tick
        // calendar, where that fails; the tick calendar then reads it as a duration, which fails
        // the expression where a session keeps something (bug-repeating-suffix-tick-calendar).
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String nowText : nows) {
                final long now = driver.parseFloorLiteral(nowText);
                for (String expression : expressions) {
                    for (String timePart : timeParts) {
                        for (String duration : new String[]{"1x", "1h;1d;3", "1h;1d"}) {
                            final String text = expression + timePart + "#XNYS;" + duration;
                            final String parsed = parseTickExpr(driver, text, now);
                            final String withoutCalendar = parseTickExpr(driver, expression + timePart + ';' + duration, now);
                            if (withoutCalendar.startsWith("error: ") || (parsed.startsWith("error: ") && duration.indexOf(';') < 0)) {
                                Assert.assertEquals(text + " at " + nowText, withoutCalendar, parsed);
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testBareDateVariableWithTickCalendarParsesEveryLeafKind() throws SqlException {
        // A day of a range of days, with and without a time part, a time slot below a time list
        // slot with a timezone of its own, and a date that does not parse, under a tick calendar
        // and a duration. On Friday 2025-01-24, XNYS trades from 14:30 to 21:00Z, and not on the
        // weekend after it.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            assertBareDateVariableMatchesDateList(
                    driver,
                    "$today..$today+2dT15:00#XNYS;1h",
                    friday,
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]", timestampType)
            );
            assertBareDateVariableMatchesDateList(
                    driver,
                    "$today..$today+2d#XNYS;1h",
                    friday,
                    forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]", timestampType)
            );
            // the seconds 00 and 30 of 15:00 and 16:00, an hour longer, join
            assertBareDateVariableMatchesDateList(
                    driver,
                    "$todayT[15:00@UTC,16:00]:[00,30]#XNYS;1h",
                    friday,
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:00:30.999999Z}]", timestampType)
            );
            Assert.assertEquals("error: Invalid date: 2025-01-24T25:00", parseTickExpr(driver, "$todayT25:00#XNYS;1h", friday));
            Assert.assertEquals(parseTickExpr(driver, "$todayT25:00;1h", friday), parseTickExpr(driver, "$todayT25:00#XNYS;1h", friday));
            // a second ';' keeps each date parsing the whole suffix, as without the tick calendar
            Assert.assertEquals("error: Invalid interval format: 2025-01-24;1h;1d", parseTickExpr(driver, "$today#XNYS;1h;1d", friday));
            Assert.assertEquals(parseTickExpr(driver, "$today;1h;1d", friday), parseTickExpr(driver, "$today#XNYS;1h;1d", friday));
            // without a duration, the tick calendar keeps the minutes, and without a tick calendar, the
            // duration makes each minute an hour long
            assertBareDateVariableMatchesDateList(
                    driver,
                    "$todayT[15:00,16:00]#XNYS",
                    friday,
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:59.999999Z},{lo=2025-01-24T16:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]", timestampType)
            );
            assertBareDateVariableMatchesDateList(
                    driver,
                    "$today#XNYS",
                    friday,
                    forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]", timestampType)
            );
            for (String expression : new String[]{"$todayT[15:00,16:00]#Fri;1h", "$todayT[15:00,16:00];1h"}) {
                assertBareDateVariableMatchesDateList(
                        driver,
                        expression,
                        friday,
                        forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:59:59.999999Z}]", timestampType)
                );
            }
        }
    }

    @Test
    public void testBareDateVariableWithTickCalendarSteadyStateAllocatesNoJavaHeap() throws SqlException {
        // Filters parse a bind value per execution and a string column per row. Once the thread has
        // parsed it, a bare date variable expression with a tick calendar and a duration, whose time
        // slots hold one another and unite before the tick calendar runs, parses without allocating.
        // The minute of 15:00 on Friday 2025-01-24 holds the second 15:00:30, the session from 14:30
        // to 21:00Z holds the minute, and the duration extends it by a minute.
        final String expression = "$todayT[15:00,15:00:30]#XNYS;1m";
        try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
            final com.sun.management.ThreadMXBean threadMXBean = scope.getBean();
            for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
                final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                final String context = expression + " [" + ColumnType.nameOf(timestampType) + ']';
                final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
                final long expectedLo = driver.parseFloorLiteral("2025-01-24T15:00:00.000000Z");
                final long expectedHi = driver.parseFloorLiteral("2025-01-24T15:02:00.000000Z") - 1;
                final LongList out = new LongList();
                final StringSink scratch = new StringSink();
                for (int i = 0; i < 20_000; i++) {
                    out.clear();
                    IntervalUtils.parseTickExpr(driver, configuration, expression, 0, expression.length(), 0, out, scratch, friday, IntervalUtils.TICK_CHECK_ALL);
                }
                long minAllocatedBytes = Long.MAX_VALUE;
                int expectedParseCount = 0;
                for (int round = 0; round < 5; round++) {
                    final long allocatedBefore = threadMXBean.getCurrentThreadAllocatedBytes();
                    for (int i = 0; i < 10_000; i++) {
                        out.clear();
                        IntervalUtils.parseTickExpr(driver, configuration, expression, 0, expression.length(), 0, out, scratch, friday, IntervalUtils.TICK_CHECK_ALL);
                        if (out.size() == 2 && out.getQuick(0) == expectedLo && out.getQuick(1) == expectedHi) {
                            expectedParseCount++;
                        }
                    }
                    minAllocatedBytes = Math.min(minAllocatedBytes, threadMXBean.getCurrentThreadAllocatedBytes() - allocatedBefore);
                }
                Assert.assertEquals(context, forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:01:59.999999Z}]", timestampType), intervalToString(driver, out));
                Assert.assertEquals(context, 50_000, expectedParseCount);
                Assert.assertEquals(context, 0, minAllocatedBytes);
            }
        }
    }

    @Test
    public void testBareDateVariableWithTickCalendarUnitesNestedSlots() {
        // Time slots of a bare date variable expression with a tick calendar and a duration that
        // hold one another, a minute and a second in it, an hour and a minute in it, unite before
        // the tick calendar runs, and the duration extends what it keeps once. The tick calendar
        // unites the intervals of the date list spelling and of the IR the same way before it cuts
        // them. On Friday 2025-01-24, XNYS trades from 14:30 to 21:00Z;
        // on Friday 2025-04-04, from 13:30 to 20:00Z, and the point 13:30:00Z lies in the hour 13.
        final String[][] cases = {
                {FRIDAY_NOON, "$todayT[15:00,15:00:30]#XNYS;30s", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:01:29.999999Z}]"},
                {FRIDAY_NOON, "$todayT[15:00:30,15:00]#XNYS;30s", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:01:29.999999Z}]"},
                {FRIDAY_NOON, "$todayT[15,15:30]#XNYS;30m", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:29:59.999999Z}]"},
                {FRIDAY_NOON, "$todayT[15@UTC,10:30@America/New_York]#XNYS;30m", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:29:59.999999Z}]"},
                {FRIDAY_NOON, "$todayT[15:00,15:00:30]#XNYS;1m", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:01:59.999999Z}]"},
                {"2025-04-04T12:00:00.000000Z", "$todayT[13,13:30:00Z]#XNYS;10m", "[{lo=2025-04-04T13:30:00.000000Z, hi=2025-04-04T14:09:59.999999Z}]"},
                {FRIDAY_NOON, "$today..$today+1dT[15:00,15:00:30]#XNYS;1m", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:01:59.999999Z}]"}
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String[] c : cases) {
                Assert.assertEquals(
                        c[1] + " [" + ColumnType.nameOf(timestampType) + ']',
                        forTimestampType(c[2], timestampType),
                        parseTickExpr(driver, c[1], driver.parseFloorLiteral(c[0]))
                );
            }
        }
    }

    @Test
    public void testBareDollarWithExchangeFilter() throws SqlException {
        // $today#XNYS takes the bare $ path (IntervalUtils lines 702-766)
        // With today = 2025-01-24 (Friday, trading day), this should produce
        // XNYS trading hours, not a full-day interval.
        long nowTimestamp = Micros.toMicros(2025, 1, 24, 12, 0);
        assertTickIntervalWithNow(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]",
                "$today#XNYS",
                nowTimestamp
        );
        // Compare: the bracketed equivalent works correctly
        assertTickIntervalWithNow(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]",
                "[$today]#XNYS",
                nowTimestamp
        );
    }

    @Test
    public void testBareDateVariableTickCalendarExtendsOnceAndValidatesShadowedZones() throws SqlException {
        // A bare date variable expression with a tick calendar and a duration keeps each date and
        // time slot at its own extent, cuts by the sessions of the calendar, and extends what the
        // calendar keeps by the duration once. Parser-accepted ISO 'Z' and offset times compile to
        // parse-on-evaluation expressions matching parseTickExpr(); shadowed invalid global
        // timezones fail in both parseTickExpr() and compileTickExpr(). XNYS trades from 14:30 to
        // 21:00Z on Friday 2025-01-24 and the days before it, from 13:30 to 20:00Z on Friday
        // 2025-04-04, and not on Saturday 2025-01-25.
        final String[][] cases = {
                // now, expression, expected parsed intervals/error, compileError (or null when compileTickExpr matches parseTickExpr)
                {
                        FRIDAY_NOON,
                        "$todayT[15:00,16:00]#XNYS;1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:00:59.999999Z}]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$todayT15:00:00Z#XNYS;1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]",
                        null
                },
                // a duration of zero or empty keeps the point itself
                {
                        FRIDAY_NOON,
                        "$todayT15:00:00Z#XNYS;0h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:00.000000Z}]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$todayT15:00:00Z#XNYS;",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:00.000000Z}]",
                        null
                },
                // a negative duration produces an inverted interval from the point
                {
                        FRIDAY_NOON,
                        "$todayT15:00:00Z#XNYS;-1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T14:00:00.000000Z}]",
                        null
                },
                // 14:00Z lies before the session
                {
                        FRIDAY_NOON,
                        "$todayT15:00:00+01:00#XNYS;1h",
                        "[]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$todayT[15:00:00Z,17:00:00Z]#XNYS;1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z},{lo=2025-01-24T17:00:00.000000Z, hi=2025-01-24T18:00:00.000000Z}]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$todayT[15:00:00Z,18:00:00Z]#XNYS;1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z},{lo=2025-01-24T18:00:00.000000Z, hi=2025-01-24T19:00:00.000000Z}]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$todayT20:30:00Z#XNYS;4h",
                        "[{lo=2025-01-24T20:30:00.000000Z, hi=2025-01-25T00:30:00.000000Z}]",
                        null
                },
                // shadowed invalid global timezone fails in both parseTickExpr and compileTickExpr
                {
                        FRIDAY_NOON,
                        "$todayT[15:00@UTC,16:30@UTC]@Bogus#XNYS;1h",
                        "error: invalid timezone: Bogus",
                        "invalid timezone: Bogus"
                },
                {
                        FRIDAY_NOON,
                        "$todayT[15:00@UTC,16:00@UTC]:[00,30]@Bogus#XNYS;1h",
                        "error: invalid timezone: Bogus",
                        "invalid timezone: Bogus"
                },
                {
                        FRIDAY_NOON,
                        "$todayT[15:00,]#XNYS;1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]",
                        "Empty element in time list"
                },
                {
                        FRIDAY_NOON,
                        "$today-3d..$todayT15:00:00Z#XNYS;1h",
                        "[{lo=2025-01-21T15:00:00.000000Z, hi=2025-01-21T16:00:00.000000Z},{lo=2025-01-22T15:00:00.000000Z, hi=2025-01-22T16:00:00.000000Z},"
                                + "{lo=2025-01-23T15:00:00.000000Z, hi=2025-01-23T16:00:00.000000Z},{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$today..$today+2dT15:00:00Z#XNYS;1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]",
                        null
                },
                {FRIDAY_NOON, "$today#XNYS;1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]", null},
                {
                        FRIDAY_NOON,
                        "$todayT[15:00,15:00:30]#XNYS;30s",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:01:29.999999Z}]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$todayT[15:00,15:00:30]#XNYS;1m",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:01:59.999999Z}]",
                        null
                },
                {
                        "2025-04-04T12:00:00.000000Z",
                        "$todayT[13,13:30:00Z]#XNYS;10m",
                        "[{lo=2025-04-04T13:30:00.000000Z, hi=2025-04-04T14:09:59.999999Z}]",
                        null
                },
                {FRIDAY_NOON, "$todayT09:00:00Z#XNYS;1h", "[]", null},
                {"2025-01-25T12:00:00.000000Z", "$todayT15:00:00Z#XNYS;1h", "[]", null},
                // without a ';', with a day filter, and with another ';'
                {
                        FRIDAY_NOON,
                        "$todayT[15:00,16:00]#XNYS",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:59.999999Z},{lo=2025-01-24T16:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]",
                        null
                },
                {
                        FRIDAY_NOON,
                        "$todayT[15:00,16:00]#Fri;1h",
                        "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:59:59.999999Z}]",
                        null
                },
                {FRIDAY_NOON, "$todayT[15:00,16:00]#XNYS;1h;1d;2", "error: Expected number before unit ';'", null},
                // errors
                {FRIDAY_NOON, "$todayT[15:00,25:00]#XNYS;1x", "error: Invalid duration unit: x", "Invalid time in time list: 25:00"},
                {FRIDAY_NOON, "$tody#XNYS;1h", "error: Unknown date variable: $tody", "Unknown date variable: $tody"}
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String[] c : cases) {
                final long now = driver.parseFloorLiteral(c[0]);
                final String context = c[1] + " at " + c[0] + " [" + ColumnType.nameOf(timestampType) + ']';
                final String expected = forTimestampType(c[2], timestampType);
                Assert.assertEquals(context, expected, parseTickExpr(driver, c[1], now));
                if (c[3] != null) {
                    try (CompiledTickExpression ignored = IntervalUtils.compileTickExpr(driver, configuration, c[1], 0, c[1].length(), 0)) {
                        Assert.fail(context + " should have failed to compile with: " + c[3]);
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), c[3]);
                    }
                } else {
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, c[1], 0, c[1].length(), 0)) {
                        final LongList out = new LongList();
                        String evaluated;
                        try {
                            compiled.evaluate(out, now);
                            evaluated = intervalToString(driver, out);
                        } catch (CairoException e) {
                            evaluated = "error: " + e.getFlyweightMessage();
                        }
                        Assert.assertEquals(context + " compiled", expected, evaluated);
                    }
                }
            }
        }
    }

    @Test
    public void testOtherFormsParseAndCompileConsistently() throws SqlException {
        // An interval without a date variable, with or without a timezone, a tick calendar and a
        // duration, a date list, and dates of month precision parse as documented and evaluate to
        // the same intervals via the IR. Without a tick calendar, a duration makes each date as
        // long as the duration; with one, the duration extends what the session of Friday
        // 2025-01-24, from 14:30 to 21:00Z, keeps of the minute.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final String[][] cases = {
                    {"2025-01-24T15:00@UTC#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]"},
                    {"2025-01-24T15:00#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]"},
                    {"2025-01-24T15:00@UTC;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]"},
                    {"2025-01-24T15:00@UTC", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:59.999999Z}]"},
                    {"2025-01-24T15:00;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]"},
                    {"[$today]T15:00#XNYS;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]"},
                    // the IR takes a date of its own beside a date variable
                    {"[2025-01-24, $today]T15:00;1h", "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]"}
            };
            for (String[] c : cases) {
                assertParsedAndCompiledIr(driver, c[0], friday, forTimestampType(c[1], timestampType));
            }
            // every day of January and February 2025 at 09:30, an hour long, and every day of
            // January at 09:30, a minute long, which today, Friday 2025-01-24, is one of
            final LongList twoMonths = new LongList();
            final LongList january = new LongList();
            for (LocalDate day = LocalDate.of(2025, 1, 1); day.getMonthValue() < 3; day = day.plusDays(1)) {
                final long dayStart = driver.fromDays((int) day.toEpochDay());
                twoMonths.add(dayStart + driver.fromMinutes(9 * 60 + 30), dayStart + driver.fromMinutes(10 * 60 + 30) - 1);
                if (day.getMonthValue() == 1) {
                    january.add(dayStart + driver.fromMinutes(9 * 60 + 30), dayStart + driver.fromMinutes(9 * 60 + 31) - 1);
                }
            }
            Assert.assertEquals(2 * 59, twoMonths.size());
            assertParsedAndCompiledIr(driver, "2025-[01,02]T09:30;1h", friday, intervalToString(driver, twoMonths));
            assertParsedAndCompiledIr(driver, "[2025-01, $today]T09:30", friday, intervalToString(driver, january));
        }
    }

    @Test
    public void testBracketExpansionAllFilteredOut() throws SqlException {
        // Bracket expansion where all dates are non-trading days (weekend)
        // 2025-01-[25..26]#XNYS - both are weekend days (Sat, Sun)
        assertTickInterval(
                "[]",
                "2025-01-[25..26]#XNYS"
        );
    }

    @Test
    public void testBracketExpansionSingleElementWithExchangeFilter() throws SqlException {
        // Single bracket expansion element in list with exchange filter
        // [2025-01-[24..28]]#XNYS - single element that expands to multiple dates
        // Jan 24 (Fri), 25 (Sat), 26 (Sun), 27 (Mon), 28 (Tue)
        // Trading days: Jan 24, 27, 28
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}]",
                "[2025-01-[24..28]]#XNYS"
        );
    }

    @Test
    public void testBracketExpansionWithExchangeFilterAndTimeSuffix() throws SqlException {
        // Bracket expansion with exchange filter and time suffix
        // 2025-02-[03..05]T03:00#XHKG - Mon, Tue, Wed
        // 03:00 UTC is within XHKG morning session (01:30-04:00)
        assertTickInterval(
                "[{lo=2025-02-03T03:00:00.000000Z, hi=2025-02-03T03:00:59.999999Z}," +
                        "{lo=2025-02-04T03:00:00.000000Z, hi=2025-02-04T03:00:59.999999Z}," +
                        "{lo=2025-02-05T03:00:00.000000Z, hi=2025-02-05T03:00:59.999999Z}]",
                "2025-02-[03..05]T03:00#XHKG"
        );
    }

    @Test
    public void testBracketExpansionWithExchangeFilterTimeSuffixAfternoon() throws SqlException {
        // Bracket expansion with exchange filter and time suffix in afternoon session
        // 2025-02-[03..05]T06:00#XHKG - Mon, Tue, Wed
        // 06:00 UTC is within XHKG afternoon session (05:00-08:00)
        assertTickInterval(
                "[{lo=2025-02-03T06:00:00.000000Z, hi=2025-02-03T06:00:59.999999Z}," +
                        "{lo=2025-02-04T06:00:00.000000Z, hi=2025-02-04T06:00:59.999999Z}," +
                        "{lo=2025-02-05T06:00:00.000000Z, hi=2025-02-05T06:00:59.999999Z}]",
                "2025-02-[03..05]T06:00#XHKG"
        );
    }

    @Test
    public void testBracketExpansionWithTimezoneAndExchangeFilter() throws SqlException {
        // Bracket expansion with timezone and exchange filter
        // 2025-01-[24..28]@-05:00#XNYS
        // Each date in -05:00 timezone, then intersected with XNYS trading hours
        // Jan 24 (Fri), 27 (Mon), 28 (Tue) are trading days; 25 (Sat), 26 (Sun) are not
        // Each day in -05:00 = [05:00 UTC, next day 04:59:59.999999 UTC]
        // XNYS hours: 14:30-21:00 UTC -> intersection: [14:30, 20:59:59.999999]
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}]",
                "2025-01-[24..28]@-05:00#XNYS"
        );
    }

    @Test
    public void testBracketTimezoneWithExchangeFilter() throws SqlException {
        // Bracket notation with NYSE timezone (EST = -05:00) and exchange filter
        // [2025-01-24@-05:00#XNYS]
        // 2025-01-24 (Fri) in -05:00 = [2025-01-24T05:00:00Z, 2025-01-25T04:59:59.999999Z]
        // XNYS Jan 24 (Fri): 14:30-21:00 UTC -> intersection: [14:30, 20:59:59.999999]
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]",
                "[2025-01-24@-05:00#XNYS]"
        );
    }

    @Test
    public void testCompiledStaticDateConvertsSlotZonesOnce() throws SqlException {
        // A time slot of a fixed date in a compiled list with a tick calendar and a duration converts
        // to UTC once, with its own timezone, or else with the timezone of the list, as the parser
        // converts it for a bind variable. The compiled form used to convert a slot with its own
        // timezone a second time, with the timezone of the list. XNYS trades from 14:30 to 21:00Z on
        // Thursday 2025-01-23, Friday 2025-01-24 and Monday 2025-01-27; 09:30 in New York is 14:30Z,
        // and "today" in Paris, Tokyo or at an offset is the day of that timezone. X24H trades all day,
        // so the hour from 01:00 that New York repeats on 2025-11-02 keeps both of its instants.
        final String nov4 = "2025-11-04T12:00:00.000000Z";
        final String[][] cases = {
                // now, expression, "bind" where the parser reads the text alike, then the intervals
                {MONDAY_NOON, "[$today, 2025-01-24T[09:30@America/New_York]]@Europe/Paris#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T15:30:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[09:30@America/New_York]]@Europe/Paris#XNYS;1h1m", "bind", "2025-01-24T14:30", "2025-01-24T15:31:59.999999", "2025-01-27T14:30", "2025-01-27T22:00:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-[23..24]T[09:30@America/New_York]]@Europe/Paris#XNYS;1h1m", "bind", "2025-01-23T14:30", "2025-01-23T15:31:59.999999", "2025-01-24T14:30", "2025-01-24T15:31:59.999999", "2025-01-27T14:30", "2025-01-27T22:00:59.999999"},
                // today in Tokyo ends at 15:00Z
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]@Asia/Tokyo#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T16:00:59.999999", "2025-01-27T14:30", "2025-01-27T15:59:59.999999"},
                // 16:00 in Tokyo is 07:00Z
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC,16:00]]@Asia/Tokyo#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T16:00:59.999999", "2025-01-27T14:30", "2025-01-27T15:59:59.999999"},
                // both slots are 15:00Z
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC,10:00]]@-05:00#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T16:00:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // 14:00Z lies before the session
                {MONDAY_NOON, "[$today, 2025-01-24T[14:00@UTC]]@-01:00#XNYS;2h", "bind", "2025-01-27T14:30", "2025-01-27T22:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@-01:00]]@+01:00#XNYS;3h", "bind", "2025-01-24T16:00", "2025-01-24T19:00:59.999999", "2025-01-27T14:30", "2025-01-27T23:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@+01:00]]@+01:00#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // a date with an offset of its own reads as an instant, which the timezone of the list
                // shifts again, to 14:00Z, see bug-explicit-offset-shifted-by-zone
                {MONDAY_NOON, "[$today, 2025-01-24T15:00:00Z]@Europe/Paris#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // a slot at 06:30Z on the day New York repeats 01:00, a minute longer, and the day of
                // 2025-11-04 in New York, from 05:00Z, a minute longer; a slot taken to the local time of
                // the list and back would add 05:30Z, which repeats 01:30 too
                {nov4, "[$today, 2025-11-02T[06:30@UTC]]@America/New_York#X24H;1m", "bind", "2025-11-02T06:30", "2025-11-02T06:31:59.999999", "2025-11-04T05:00", "2025-11-05T05:00:59.999999"},
                {nov4, "[$today, 2025-11-02T01:30]@America/New_York#X24H;1m", "bind", "2025-11-02T05:30", "2025-11-02T05:31:59.999999", "2025-11-02T06:30", "2025-11-02T06:31:59.999999", "2025-11-04T05:00", "2025-11-05T05:00:59.999999"}
        };
        assertCompiledStaticDates(configuration, cases);
        // 15:00 at -05:00 is 20:00Z on each trading day of January, which the session holds, an hour
        // longer; today's session, an hour longer, holds it on 2025-01-27
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            final String expected = slotOnSessionDays(driver, "XNYS", "2025-01-01", "2025-02-01", driver.fromHours(20), driver.fromMinutes(1), driver.fromHours(1), "2025-01-27T14:30", "2025-01-27T22:00");
            assertCompiledStaticDate(configuration, driver, "[$today, 2025-01T[15:00@-05:00]]@Europe/Paris#XNYS;1h", now, expected, true);
        }
    }

    @Test
    public void testCompiledStaticDateIntervalLimit() throws SqlException {
        // The compiled form of a list with a fixed date, a tick calendar and a duration counts the own
        // extent of each fixed date against the interval limit, as the parser counts it for a bind
        // variable, where it counted windows as long as the duration, which merged: it fails where the
        // bind variable fails, at the same "now", as its SQL compiles and as it runs. At a merge
        // threshold of 8 and a limit of 16, on Monday 2025-01-27, the minute at 15:00 of each day of a
        // range of days stays apart, and so do the 24 sessions of XHKG on the 12 trading days from
        // 2025-01-02 to 2025-01-17 once each ends 30 minutes later.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String dateRangeError = "error: Date range expansion produces too many intervals (max 16)";
        final String bracketError = "error: Bracket expansion produces too many intervals (max 16)";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            // Date variable ranges lazily filter through the list calendar and monotone forward
            // duration when raw intervals exceed max 16, so ranges whose post-calendar result fits
            // succeed while ranges that still exceed 16 after calendar filtering fail.
            final String expected30d = slotOnSessionDays(
                    driver, "XNYS", "2025-01-07", "2025-01-28",
                    driver.fromHours(15), driver.fromMinutes(1), driver.fromDays(30),
                    "2025-01-02T15:00", "2025-02-01T15:01"
            );
            assertCompiledStaticDate(smallLimits, driver, "[2025-01-02, $today-20d..$today]T15:00#XNYS;30d", now, expected30d, true);
            final LongList expected1dList = new LongList();
            final LongList xnys = sessions(driver, "XNYS");
            final long jan02 = driver.parseFloorLiteral("2025-01-02T00:00:00.000000Z");
            final long jan10 = driver.parseFloorLiteral("2025-01-10T00:00:00.000000Z");
            final long jan15 = driver.parseFloorLiteral("2025-01-15T00:00:00.000000Z");
            final long jan28 = driver.parseFloorLiteral("2025-01-28T00:00:00.000000Z");
            for (int i = 0, n = xnys.size(); i < n; i += 2) {
                final long sLo = xnys.getQuick(i);
                final long sHi = xnys.getQuick(i + 1);
                if ((sLo >= jan02 && sLo < jan10) || (sLo >= jan15 && sLo < jan28)) {
                    final long slotLo = driver.startOfDay(sLo, 0) + driver.fromHours(15);
                    final long lo = Math.max(slotLo, sLo);
                    final long hi = Math.min(slotLo + driver.fromMinutes(1) - 1, sHi);
                    if (lo <= hi) {
                        expected1dList.add(lo, hi + driver.fromDays(1));
                    }
                }
            }
            assertCompiledStaticDate(
                    smallLimits, driver, "[2025-01-[02..09], $today-12d..$today]T15:00#XNYS;1d", now,
                    intervalToString(driver, union(expected1dList)), true
            );

            // the check after each day of a range (when post-calendar intervals still exceed 16),
            // and the check at the end, of the IR
            for (String[] c : new String[][]{
                    {"[2025-01-02, $today-20d..$today]T15:00#X24H;1m", dateRangeError},
                    {"[2025-01-[02..09], $today-12d..$today]T15:00#X24H;1m", dateRangeError},
                    {"[2025-01-02, $today-20d..$today+10d]T15:00#XNYS;1m", dateRangeError},
                    {"[$today, 2025-01-[02..17]]#XHKG;30m", bracketError}
            }) {
                assertCompiledStaticDateFails(smallLimits, driver, c[0], now, false, c[1]);
                Assert.assertEquals(c[0], c[1], parseTickExpr(smallLimits, driver, c[0], now, IntervalUtils.TICK_CHECK_ALL));
            }
            // a fixed date whose own extents alone exceed the limit: the list parses as its bind
            // variable does, which fails where no earlier element holds them
            for (String[] c : new String[][]{
                    {"[$today, 2025-01-24T[00..23]:00:00]#XNYS;1h", bracketError},
                    // the minutes at 15:00Z and at 03:00Z of 20 days, whose windows used to be empty
                    {"[$today, 2025-01-[01..20]T[15:00@UTC]]#XNYS;0h", bracketError},
                    {"[$today, 2025-01-[01..20]T[03:00@UTC]]#XNYS;0h", bracketError}
            }) {
                assertCompiledStaticDateFails(smallLimits, driver, c[0], now, true, c[1]);
                Assert.assertEquals(c[0], c[1], parseTickExpr(smallLimits, driver, c[0], now, IntervalUtils.TICK_CHECK_ALL));
            }
            for (String expression : new String[]{
                    "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m",
                    "[$today, 2025-[01..02]-[01..28]T[00..13]:[00,30]]#XNYS;30m"
            }) {
                assertCompiledStaticDateFails(configuration, driver, expression, now, true, "error: Bracket expansion produces too many intervals (max 1024)");
                Assert.assertEquals(expression, "error: Bracket expansion produces too many intervals (max 1024)", parseTickExpr(driver, expression, now));
            }
            // The IR counts the own extents of a fixed date apart from the elements before it as it
            // compiles, so the list keeps its result where the parser counts the 8 minutes of the fixed
            // date with the 13 of the range before them and fails: the minute at 15:00 of each trading
            // day, a day longer
            final String rangeFirst = "[$today-12d..$today, 2025-01-[02..09]]T15:00#XNYS;1d";
            assertCompiledStaticDate(
                    smallLimits,
                    driver,
                    rangeFirst,
                    now,
                    expectedIntervals(
                            timestampType,
                            "2025-01-02T15:00", "2025-01-04T15:00:59.999999",
                            "2025-01-06T15:00", "2025-01-09T15:00:59.999999",
                            "2025-01-15T15:00", "2025-01-18T15:00:59.999999",
                            "2025-01-21T15:00", "2025-01-25T15:00:59.999999",
                            "2025-01-27T15:00", "2025-01-28T15:00:59.999999"
                    ),
                    false
            );
            Assert.assertEquals(rangeFirst, bracketError, parseTickExpr(smallLimits, driver, rangeFirst, now, IntervalUtils.TICK_CHECK_ALL));
        }
    }

    @Test
    public void testCompiledStaticDateKeepsCompileErrors() throws SqlException {
        // A compiled list with a fixed date, a tick calendar and a duration fails to compile with the
        // error it has always failed with, at the position of the literal: the error of the same list
        // with the day filter #Fri for the tick calendar, which compiles each fixed date with the
        // duration as it always has. A ';' of a fixed date before the ';' of the list makes the parse of
        // the date read a repeating interval, or too many parts; a ';' after a zone of a time slot is
        // part of the zone, see testCompiledStaticDateKeepsZoneSwallowedSemicolon.
        final String[][] cases = {
                {"[$today, 2025-01-24;1h;1d]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-24;1h;1d]#XHKG;1h", "Count not a number"},
                {"[$today, 2025-01-24;1h;1d]@America/New_York#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-24;1h;1d]#XNYS;", "Count not a number"},
                {"[2025-01-24;1h;1d, $today]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-24;1h;1d, 2025-01-23]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-24;1h;1d]T15:00#XNYS;1h", "Period not a number"},
                {"[$today, 2025-01-24;1h]#XNYS;1h", "Invalid interval format: 2025-01-24;1h;1h"},
                {"[$today, 2025-01-24;]#XNYS;1h", "Invalid interval format: 2025-01-24;;1h"},
                {"[$today, 2025-01-24;;]#XNYS;1h", "Period not a number"},
                {"[$today, 2025-01-24;1h;1d;2]#XNYS;1h", "Invalid interval format (too many semicolons): 2025-01-24;1h;1d;2;1h"},
                {"[$today, 2025-01-24;30m;2d;2]#XNYS;1h", "Invalid interval format (too many semicolons): 2025-01-24;30m;2d;2;1h"},
                {"[$today, 2025-01-[24,25];1h;1d]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-24T[15:00;1h;1d]]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-24T[15:00,16:00;1h;1d]]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-24T15:00;1h;1d]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-[01..02]T15:00:00-05;1h;1d]#XNYS;1h", "Count not a number"},
                {"[$today, 2025-01-[24,25;1h;1d]]#XNYS;1h", "Expected ',' or end of bracket"},
                {"[$today;1h;1d, 2025-01-24]#XNYS;1h", "Unknown date variable: $today;1h;1d"},
                // the date, the time or the duration does not parse
                {"[$today, 2025-01-32]#XNYS;1h", "Invalid date: 2025-01-32"},
                {"[$today, 2025-01-[24,32]]#XNYS;1h", "Invalid date: 2025-01-32"},
                {"[$today, 2025-01-24T25:00]#XNYS;1h", "Invalid date: 2025-01-24T25:00"},
                {"[$today, 2025-01-24T15Z]#XNYS;1h", "Invalid date: 2025-01-24T15Z"},
                {"[$today, 2025-01-24 15:00:00]#XNYS;1h", "Invalid date: 2025-01-24 15:00:00"},
                {"[$today, 2025-01-24]#XNYS;1x", "Invalid duration unit: x"},
                {"[$today, 2025-01-24T[15:00,25:00]]#XNYS;1x", "Invalid duration unit: x"},
                {"[$today, 2025-01-24]#XNYS;h", "Expected number before unit 'h'"}
        };
        // A second ';' in the duration suffix parses on evaluation and matches parseTickExpr()
        final String[] secondSemicolonCases = {
                "[$today, 2025-01-24]#XNYS;1h1;1d1;",
                "[$today, 2025-01-24]#XNYS;1;",
                "[$today, 2025-01-24]#XNYS;1;23;",
                "[$today, 2025-01-24]#XNYS;1h;1d;2"
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String[] c : cases) {
                assertCompileError(configuration, driver, c[0], c[1]);
                assertCompileError(configuration, driver, c[0].replace("#XNYS", "#Fri").replace("#XHKG", "#Fri"), c[1]);
            }
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            for (String expr : secondSemicolonCases) {
                Assert.assertEquals(expr, parseTickExpr(driver, expr, friday), evaluateCompiledTickExpr(driver, expr, friday));
                final String dayFilter = expr.replace("#XNYS", "#Fri");
                Assert.assertEquals(dayFilter, parseTickExpr(driver, dayFilter, friday), evaluateCompiledTickExpr(driver, dayFilter, friday));
            }
        }
        // nine digits of a second are more than microseconds hold
        final TimestampDriver micros = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO);
        assertCompileError(configuration, micros, "[$today, 2025-01-24T15:00:00.123456789Z]#XNYS;1h", "Invalid date: 2025-01-24T15:00:00.123456789Z");
        // Adjacent whole-day static dates merge in own-extent mode, matching bind variables
        // (at cap 16, 2025-01-[01..20] yields 14 XNYS sessions; at cap 1024, 48 monthly blocks
        // yield 2025's XNYS sessions). A calendar whose post-calendar sessions still exceed the
        // cap (X24H has 20 sessions in 2025-01-01..20) fails at validate()/evaluate() as bind does.
        final CairoConfiguration cap16 = calendarConfiguration(8, 16);
        final long monday = micros.parseFloorLiteral(MONDAY_NOON);
        for (Object[] c : new Object[][]{
                {cap16, "[$today, 2025-01-[01..20]]#XNYS;1h"},
                {configuration, "[$today, [2022..2025]-[01..12]-[01..28]]#XNYS;1h"}
        }) {
            final CairoConfiguration cfg = (CairoConfiguration) c[0];
            final String expr = (String) c[1];
            final String expected = parseTickExpr(cfg, micros, expr, monday, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertFalse(expr, expected.startsWith("error: "));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micros, cfg, expr, 0, expr.length(), 0)) {
                Assert.assertFalse(expr, compiled.isParsedOnEvaluation());
                final LongList out = new LongList();
                compiled.validate(monday, out);
                Assert.assertEquals(expr, expected, intervalToString(micros, out));
            } catch (SqlException e) {
                Assert.fail(expr + ": " + e.getFlyweightMessage());
            }
        }
        // XNYS has 17 trading days in 2025-01-01..28 (Jan 2-3, 6-8, 10, 13-17, 21-24, 27-28);
        // each session + 1h (14:30..21:59:59Z) stays disjoint, so 17 > 16 still fails at
        // validate()/evaluate() just as the bind variable does.
        assertCompiledStaticDateFails(
                cap16,
                micros,
                "[$today, 2025-01-[01..28]]#XNYS;1h",
                monday,
                false,
                "error: Bracket expansion produces too many intervals (max 16)"
        );
        Assert.assertEquals(
                "error: Bracket expansion produces too many intervals (max 16)",
                parseTickExpr(cap16, micros, "[$today, 2025-01-[01..28]]#XNYS;1h", monday, IntervalUtils.TICK_CHECK_ALL)
        );
    }

    @Test
    public void testCompiledStaticDateOwnExtentFirstAcceptsOverflowingNonTradingDates() throws SqlException {
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final TimestampDriver micros = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO);
        final TimestampDriver nanos = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        final long fridayNs = nanos.parseFloorLiteral(FRIDAY_NOON);
        final long saturdayNs = nanos.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
        final long mondayNs = nanos.parseFloorLiteral(MONDAY_NOON);
        final long fridayUs = micros.parseFloorLiteral(FRIDAY_NOON);
        final long saturdayUs = micros.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
        final long mondayUs = micros.parseFloorLiteral(MONDAY_NOON);

        // 1. TIMESTAMP_NS non-trading fixed dates whose date + duration overflows or underflows
        //    timestamp limits must compile via own-extent IR and match parseTickExpr() (bind variable).
        final String[][] nanoCases = {
                {FRIDAY_NOON, "[$today, 2262-04-01]#XNYS;30d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-02-23T20:59:59.999999999Z}]"},
                {"2025-01-25T12:00:00.000000Z", "[$today, 2262-04-01]#XNYS;30d", "[]"},
                {FRIDAY_NOON, "[$today, 2262-04-10]#XNYS;2d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-01-26T20:59:59.999999999Z}]"},
                {FRIDAY_NOON, "[$today, 2262-04-11]#XNYS;1d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-01-25T20:59:59.999999999Z}]"},
                {FRIDAY_NOON, "[$today, 2262-04-11T00:00:00]#XNYS;1d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-01-25T20:59:59.999999999Z}]"},
                {FRIDAY_NOON, "[$today, 2262-04-01T15:00]#XNYS;30d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-02-23T20:59:59.999999999Z}]"},
                {FRIDAY_NOON, "[$today, 2262-04-[01..02]]#XNYS;30d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-02-23T20:59:59.999999999Z}]"},
                {FRIDAY_NOON, "[$today, 2262-04-01]T15:00#XNYS;30d", "[{lo=2025-01-24T15:00:00.000000000Z, hi=2025-02-23T15:00:59.999999999Z}]"},
                {FRIDAY_NOON, "[$today, 2262-04-01]@+08:00#XNYS;30d", "[{lo=2025-01-23T16:00:00.000000000Z, hi=2025-02-23T15:59:59.999999999Z}]"},
                {FRIDAY_NOON, "[$today, 2262-04-01]@America/New_York#XNYS;30d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-02-23T20:59:59.999999999Z}]"},
                {"2025-01-25T12:00:00.000000Z", "[$today, 2025-01-24T22:00]#XNYS;238y", "[]"},
                {"2025-01-25T12:00:00.000000Z", "[$today, 2025-01-25]#XNYS;2147483647y", "[]"},
                {FRIDAY_NOON, "[$today, 1677-09-22]#XNYS;-10d", "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-01-14T20:59:59.999999999Z}]"}
        };
        for (String[] c : nanoCases) {
            final long now = nanos.parseFloorLiteral(c[0]);
            final long callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, configuration, c[1], 0, c[1].length(), 0)) {
                Assert.assertFalse(c[1], compiled.isParsedOnEvaluation());
                Assert.assertEquals(c[1], 0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                final LongList out = new LongList();
                compiled.validate(now, out);
                Assert.assertEquals(c[1], c[2], intervalToString(nanos, out));
                Assert.assertEquals(c[1], c[2], parseTickExpr(nanos, c[1], now));
            }
        }

        // 2. Microsecond TIMESTAMP non-trading fixed dates with positive overflow and negative underflow.
        final String[][] microCases = {
                {FRIDAY_NOON, "[$today, 9999-12-31]#XNYS;290000y", "[{lo=2025-01-24T14:30:00.000000Z, hi=292025-01-24T20:59:59.999999Z}]"},
                {"2025-01-25T12:00:00.000000Z", "[$today, 9999-12-31]#XNYS;290000y", "[]"},
                {FRIDAY_NOON, "[$today, 1900-01-01]#XNYS;-292300y", "[{lo=2025-01-24T14:30:00.000000Z, hi=-290275-01-24T20:59:59.999999Z}]"},
                {"2025-01-25T12:00:00.000000Z", "[$today, 2025-01-25]#XNYS;2147483647y", "[]"}
        };
        for (String[] c : microCases) {
            final long now = micros.parseFloorLiteral(c[0]);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micros, configuration, c[1], 0, c[1].length(), 0)) {
                Assert.assertFalse(c[1], compiled.isParsedOnEvaluation());
                final LongList out = new LongList();
                compiled.validate(now, out);
                Assert.assertEquals(c[1], c[2], intervalToString(micros, out));
                Assert.assertEquals(c[1], c[2], parseTickExpr(micros, c[1], now));
            }
        }

        // On a trading day, $today itself overflows +2147483647y in both literal validate() and bind.
        final String hugeDur = "[$today, 2025-01-25]#XNYS;2147483647y";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final String expectedErr = parseTickExpr(driver, hugeDur, friday);
            Assert.assertTrue(expectedErr, expectedErr.startsWith("error: Date expression timestamp is outside valid "));
            assertCompiledStaticDateFails(configuration, driver, hugeDur, friday, false, expectedErr);
        }

        // 3. Unknown duration unit, empty elements, unknown date-var offset unit, and date-var cap overflow.
        assertCompileError(configuration, nanos, "[$today, 2262-04-01]#XNYS;1x", "Invalid duration unit: x");
        assertCompileError(configuration, nanos, "[$today, 2025-01-24T[25:00,15:00]]#XNYS;1x", "Invalid date: 2025-01-24T25:00");
        assertCompileError(configuration, nanos, "[$today, ]#XNYS;1h", "Empty element in date list");
        assertCompileError(configuration, nanos, "[]#XNYS;1h", "Empty element in date list");

        // Unknown duration unit with no static element falls back to parse-on-evaluation.
        final String noStaticBadUnit = "[$today, $yesterday]#XNYS;1x";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, configuration, noStaticBadUnit, 0, noStaticBadUnit.length(), 0)) {
            Assert.assertTrue(compiled.isParsedOnEvaluation());
            try {
                compiled.validate(fridayNs);
                Assert.fail(noStaticBadUnit);
            } catch (SqlException e) {
                Assert.assertEquals("Invalid duration unit: x", e.getFlyweightMessage().toString());
            }
        }

        // Unknown date-variable offset unit with an overflowing non-trading fixed date falls back to parse-on-eval.
        final String badOffsetWithOverflow = "[$today + 1q, 2262-04-01]#XNYS;30d";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, configuration, badOffsetWithOverflow, 0, badOffsetWithOverflow.length(), 0)) {
            Assert.assertTrue(compiled.isParsedOnEvaluation());
            try {
                compiled.validate(fridayNs);
                Assert.fail(badOffsetWithOverflow);
            } catch (SqlException e) {
                Assert.assertEquals("Invalid time unit: q", e.getFlyweightMessage().toString());
            }
        }

        // Date-variable cap overflow (>16 distinct variables) with an overflowing fixed date must throw
        // directly at compile time instead of entering the static own-extent fallback path.
        final CairoConfiguration cap16 = calendarConfiguration(8, 16);
        final StringBuilder tooManyVars = new StringBuilder("[2262-04-01");
        for (int i = 0; i < 17; i++) {
            tooManyVars.append(", $today+").append(i).append('d');
        }
        tooManyVars.append("]#XNYS;30d");
        assertCompileError(cap16, nanos, tooManyVars.toString(), "Bracket expansion produces too many intervals (max 16)");

        // 4. Separate static elements tripping mid-list checkStaticIntervalCount (> cap + mergeThreshold)
        //    and end-of-list flushStaticIntervals (cap < count <= cap + mergeThreshold) both set HDR_PARSE_FIRST_BIT.
        final StringBuilder midListOverflow = new StringBuilder("[$today");
        for (int i = 0; i < 25; i++) {
            midListOverflow.append(", 2025-01-24T").append(i < 10 ? "0" : "").append(i < 24 ? i : 23)
                    .append(':').append(i < 24 ? "00:00" : "01:00");
        }
        midListOverflow.append("]#XNYS;1h");
        assertCompiledStaticDateParsesFirst(
                cap16,
                micros,
                midListOverflow.toString(),
                fridayUs,
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]"
        );

        final StringBuilder endListOverflow = new StringBuilder("[$today");
        for (int i = 0; i < 17; i++) {
            endListOverflow.append(", 2025-01-24T").append(i < 10 ? "0" : "").append(i).append(":00:00");
        }
        endListOverflow.append("]#XNYS;1h");
        assertCompiledStaticDateParsesFirst(
                cap16,
                micros,
                endListOverflow.toString(),
                fridayUs,
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]"
        );

        // 5. Multi-segment own-extent overflow after flushing > 42 static entries (irList.capacity() > 128)
        //    compacts irList and sets HDR_PARSE_FIRST_BIT.
        final CairoConfiguration cap64 = calendarConfiguration(16, 64);
        final String multiSegLargeIr = "[2025-01-24T[00..23]:[00,30]:00, $today..$today, 2025-01-27T[00..23]:[00,30]:00]#XNYS;30m";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micros, cap64, multiSegLargeIr, 0, multiSegLargeIr.length(), 0)) {
            Assert.assertTrue(compiled.isParsedOnEvaluation());
            final LongList out = new LongList();
            compiled.validate(fridayUs, out);
            Assert.assertEquals(
                    "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:29:59.999999Z},"
                            + "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:00:00.999999Z}]",
                    intervalToString(micros, out)
            );
        }

        // 6. Fallback Pass 2 edge cases after Pass 1 returns COMPILE_OWN_EXTENT_OVERFLOW:
        //    (a) Overflowing non-trading fixed date in Pass 2 falls back to parse-on-eval (ir == null),
        //        matching bind variables and failing closed in computeProbeBounds().
        final String overflowAndRange = "[$today, 2025-01-24T[00..23]:[00..59]:00, 2262-04-01]#XNYS;30d";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, configuration, overflowAndRange, 0, overflowAndRange.length(), 0)) {
            Assert.assertTrue(compiled.isParsedOnEvaluation());
            Assert.assertFalse(compiled.computeProbeBounds(fridayNs, new Interval()));
            final LongList out = new LongList();
            compiled.validate(fridayNs, out);
            final String expected = "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-02-23T20:59:59.999999999Z}]";
            Assert.assertEquals(expected, intervalToString(nanos, out));
            Assert.assertEquals(expected, parseTickExpr(nanos, overflowAndRange, fridayNs));
            try {
                compiled.validate(mondayNs, new LongList());
                Assert.fail("expected cap overflow on non-matching day");
            } catch (SqlException e) {
                Assert.assertEquals(OVER_CAP_ERROR, e.getFlyweightMessage().toString());
            }
            Assert.assertEquals("error: " + OVER_CAP_ERROR, parseTickExpr(nanos, overflowAndRange, mondayNs));
        }

        //    (b) Syntax error after an overflowing static element still throws at compile time.
        assertCompileError(configuration, nanos, "[2025-01-24T[00..23]:[00..59]:00, 2025-01-32, $today]#XNYS;1m", "Invalid date: 2025-01-32");
        assertCompileError(configuration, nanos, "[2025-01-24T[00..23]:[00..59]:00, $tody]#XNYS;1m", "Unknown date variable: $tody");

        //    (c) Non-merging duration (;1s) overflowing Pass 2 still throws at compile time.
        assertCompileError(configuration, nanos, "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1s", OVER_CAP_ERROR);

        //    (d) Unknown date-var offset unit + own-extent overflow falls back to parse-on-eval via Pass 2.
        final String badOffsetAndOverflow = "[$today + 1q, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, configuration, badOffsetAndOverflow, 0, badOffsetAndOverflow.length(), 0)) {
            Assert.assertTrue(compiled.isParsedOnEvaluation());
            try {
                compiled.validate(saturdayNs);
                Assert.fail(badOffsetAndOverflow);
            } catch (SqlException e) {
                Assert.assertEquals("Invalid time unit: q", e.getFlyweightMessage().toString());
            }
        }

        //    (e) Non-own-extent list exceeding cap throws at compile time via both mid-list
        //        checkStaticIntervalCount (> cap + mergeThreshold) and end-of-list flushStaticIntervals
        //        (cap < count <= cap + mergeThreshold).
        final StringBuilder nonOwnExtentOverflow = new StringBuilder("[$today");
        for (int i = 0; i < 25; i++) {
            nonOwnExtentOverflow.append(", 2025-01-24T").append(i < 10 ? "0" : "").append(i < 24 ? i : 23)
                    .append(':').append(i < 24 ? "00:00" : "01:00");
        }
        nonOwnExtentOverflow.append("]#XNYS");
        assertCompileError(cap16, micros, nonOwnExtentOverflow.toString(), "Bracket expansion produces too many intervals (max 16)");

        final StringBuilder nonOwnExtentEndFlush = new StringBuilder("[$today");
        for (int i = 0; i < 17; i++) {
            nonOwnExtentEndFlush.append(", 2025-01-24T").append(i < 10 ? "0" : "").append(i).append(":00:00");
        }
        nonOwnExtentEndFlush.append("]#XNYS");
        assertCompileError(cap16, micros, nonOwnExtentEndFlush.toString(), "Bracket expansion produces too many intervals (max 16)");

        //    (f) Own-extent static segment overflowing flushStaticIntervals right before a day range
        //        ($today..$today) triggers Pass 2 where 17 disjoint 1h windows exceed cap with
        //        isStaticCapChecked=false, still setting HDR_PARSE_FIRST_BIT and matching bind variables.
        final StringBuilder beforeRangeOverflow = new StringBuilder("[");
        for (int i = 0; i < 12; i++) {
            if (i > 0) {
                beforeRangeOverflow.append(", ");
            }
            beforeRangeOverflow.append("2025-01-24T").append(i * 2 < 10 ? "0" : "").append(i * 2).append(":00:00");
        }
        for (int i = 0; i < 5; i++) {
            beforeRangeOverflow.append(", 2025-01-25T").append(i * 2 < 10 ? "0" : "").append(i * 2).append(":00:00");
        }
        beforeRangeOverflow.append(", $today..$today]#XNYS;1h");
        assertCompiledStaticDateParsesFirst(
                cap16,
                micros,
                beforeRangeOverflow.toString(),
                fridayUs,
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]"
        );
        // On Monday, raw intervals reach 18 (> 16), but lazy calendar filtering drops Saturday and
        // non-trading Friday slots, keeping 4 intervals (<= 16).
        final String expectedBeforeRangeMonday = "[{lo=2025-01-24T16:00:00.000000Z, hi=2025-01-24T17:00:00.999999Z},"
                + "{lo=2025-01-24T18:00:00.000000Z, hi=2025-01-24T19:00:00.999999Z},"
                + "{lo=2025-01-24T20:00:00.000000Z, hi=2025-01-24T21:00:00.999999Z},"
                + "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]";
        assertCompiledStaticDateParsesFirst(
                cap16,
                micros,
                beforeRangeOverflow.toString(),
                mondayUs,
                expectedBeforeRangeMonday
        );
        Assert.assertEquals(
                expectedBeforeRangeMonday,
                parseTickExpr(cap16, micros, beforeRangeOverflow.toString(), mondayUs, IntervalUtils.TICK_CHECK_ALL)
        );
        // Under #X24H;1h, all 18 2-hour-spaced slots survive calendar filtering and still fail on Monday.
        final String beforeRangeOverflowX24h = beforeRangeOverflow.toString().replace("#XNYS;1h", "#X24H;1h");
        assertCompiledStaticDateFails(
                cap16,
                micros,
                beforeRangeOverflowX24h,
                mondayUs,
                true,
                "error: Date range expansion produces too many intervals (max 16)"
        );
        Assert.assertEquals(
                "error: Date range expansion produces too many intervals (max 16)",
                parseTickExpr(cap16, micros, beforeRangeOverflowX24h, mondayUs, IntervalUtils.TICK_CHECK_ALL)
        );

        //    (g) Non-own-extent multi-segment overflow across two distinct day ranges falls back to
        //        parse-on-evaluation (COMPILE_FALLBACK_PARSE) so duplicate static dates across
        //        ranges still merge within cap at evaluation time, matching bind variables.
        final String nonOwnExtentMultiSeg = "[2025-01-24T[15..16]:[00,10,20,30,40]:00, $today..$today,"
                + " 2025-01-24T[15..16]:[00,10,20,30,40]:00, $yesterday..$today, 2025-01-24T17:00:00]#XNYS";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micros, cap16, nonOwnExtentMultiSeg, 0, nonOwnExtentMultiSeg.length(), 0)) {
            Assert.assertTrue(compiled.isParsedOnEvaluation());
            final LongList out = new LongList();
            compiled.validate(fridayUs, out);
            final String expected = "[{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-23T20:59:59.999999Z},"
                    + "{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]";
            Assert.assertEquals(expected, intervalToString(micros, out));
            Assert.assertEquals(expected, parseTickExpr(cap16, micros, nonOwnExtentMultiSeg, fridayUs, IntervalUtils.TICK_CHECK_ALL));
        }

        //    (h) Duplicate own-extent static elements exceeding cap + mergeThreshold union down
        //        within cap in checkStaticIntervalCount() and stay on own-extent IR.
        final StringBuilder duplicateWithinCap = new StringBuilder("[$today");
        for (int i = 0; i < 25; i++) {
            duplicateWithinCap.append(", 2025-01-24T15:00:00");
        }
        duplicateWithinCap.append("]#XNYS;1h");
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micros, cap16, duplicateWithinCap, 0, duplicateWithinCap.length(), 0)) {
            Assert.assertFalse(compiled.isParsedOnEvaluation());
            final LongList out = new LongList();
            compiled.validate(fridayUs, out);
            final String expected = "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]";
            Assert.assertEquals(expected, intervalToString(micros, out));
            Assert.assertEquals(expected, parseTickExpr(cap16, micros, duplicateWithinCap.toString(), fridayUs, IntervalUtils.TICK_CHECK_ALL));
        }

        //    (i) Imprecise date with time override, day filter, and negative duration drops
        //        non-matching days in compileImpreciseDateWithTime() before checking the static cap,
        //        and fails when distinct imprecise-date intervals exceed the cap.
        final String impreciseNegDur = "[$today, 2025-01]T00:30#Fri;-2h";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micros, configuration, impreciseNegDur, 0, impreciseNegDur.length(), 0)) {
            Assert.assertFalse(compiled.isParsedOnEvaluation());
            final LongList out = new LongList();
            compiled.validate(mondayUs, out);
            final String expected = "[{lo=2025-01-03T22:30:00.000000Z, hi=2025-01-04T00:29:59.999999Z},"
                    + "{lo=2025-01-10T22:30:00.000000Z, hi=2025-01-11T00:29:59.999999Z},"
                    + "{lo=2025-01-17T22:30:00.000000Z, hi=2025-01-18T00:29:59.999999Z},"
                    + "{lo=2025-01-24T22:30:00.000000Z, hi=2025-01-25T00:29:59.999999Z}]";
            Assert.assertEquals(expected, intervalToString(micros, out));
            Assert.assertEquals(expected, parseTickExpr(micros, impreciseNegDur, mondayUs));
        }
        assertCompileError(cap16, micros, "[$today, 2025-01]T00:30#XNYS", "Bracket expansion produces too many intervals (max 16)");

        //    (j) Year-level bracketed date with duration suffix falls through
        //        expandImpreciseDateInBracket() and parses directly.
        Assert.assertEquals(
                "[{lo=2025-01-01T00:00:00.000000Z, hi=2025-01-01T00:59:59.999999Z}]",
                parseTickExpr(micros, "20[25..25];1h", mondayUs)
        );

        Assert.assertTrue(IntervalUtils.getCompileTmpCapacityForTesting() <= 4_096);
        Assert.assertTrue(IntervalUtils.getCompileStaticIntervalsCapacityForTesting() <= 4_096);
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testCompiledStaticDateKeepsItsExtentUnderTickCalendar() throws SqlException {
        // A fixed date in a compiled list with a tick calendar and a duration keeps its own extent,
        // a day, an hour, a minute, a second or a point in time, as the parser keeps it for a bind
        // variable: the tick calendar keeps what its sessions hold of it, and the duration extends
        // what they keep, once. The compiled form used to make each fixed date a window as long as the
        // duration from its start, which the calendar cut and the duration extended again. XNYS trades
        // from 14:30 to 21:00Z on Thursday 2025-01-23, Friday 2025-01-24, Monday 2025-01-27 and Tuesday
        // 2025-01-28, from 13:30 to 20:00Z after New York moves to summer time on 2025-03-09, from 13:30
        // to 17:00Z on 2025-07-03, and not on weekends nor on the holiday 2025-01-20. XHKG trades from
        // 01:30 to 04:00Z and from 05:00 to 08:00Z. X24H trades all day on 1969-12-31, 1970-01-01,
        // in 2025 and on 2099-01-02 and 2099-01-03.
        final String jul3 = "2025-07-03T12:00:00.000000Z";
        final String[][] cases = {
                // now, expression, "bind" where the parser reads the text alike, "S2" otherwise, then
                // the intervals
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[2025-01-24, $today]#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[ $TODAY , 2025-01-24 ]#xnys;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-[23..24]]#XNYS;1h", "bind", "2025-01-23T14:30", "2025-01-23T21:59:59.999999", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-W04-5]#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // a Saturday and a holiday without a session
                {MONDAY_NOON, "[$today, 2025-01-24, 2025-01-25]#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-20]#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00]#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T16:00:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00]#XNYS;30s", "bind", "2025-01-24T15:00", "2025-01-24T15:01:29.999999", "2025-01-27T14:30", "2025-01-27T21:00:29.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15]#XNYS;2h", "bind", "2025-01-24T15:00", "2025-01-24T17:59:59.999999", "2025-01-27T14:30", "2025-01-27T22:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00:00Z]#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T16:00", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // 14:00Z lies before the session, 20:00Z in it
                {MONDAY_NOON, "[$today, 2025-01-24T15:00:00+01:00]#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00:00-05]#XNYS;1h", "bind", "2025-01-24T20:00", "2025-01-24T21:00", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // times that the literal reads as it always has, and the parser does not: 15:00:00UTC, which
                // the parser reads only with a duration, and 15:00:00.1234Z, which it reads as 15:00:00.234
                // with a duration, see bug-duration-date-parse-any-format-misreads
                {MONDAY_NOON, "[$today, 2025-01-24T09:00:00UTC]#XNYS;1h", "S2", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00:00UTC]#XNYS;1h", "S2", "2025-01-24T15:00", "2025-01-24T16:00", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00:00.1234Z]#XNYS;1h", "S2", "2025-01-24T15:00:00.234000", "2025-01-24T16:00:00.234000", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // 02:30 in Jerusalem does not exist on 2025-03-28, so no interval is left
                {"2025-03-28T12:00:00.000000Z", "[$today, 2025-03-28]T02:30@Asia/Jerusalem#XHKG;1h", "bind"},
                // a negative, a zero and an empty duration
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;-1h", "bind", "2025-01-24T14:30", "2025-01-24T19:59:59.999999", "2025-01-27T14:30", "2025-01-27T19:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;0h", "bind", "2025-01-24T14:30", "2025-01-24T20:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;", "bind", "2025-01-24T14:30", "2025-01-24T20:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00]#XNYS;", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                // days, months, years and compound durations
                {MONDAY_NOON, "[$today, 2025-01-23]#XNYS;2d", "bind", "2025-01-23T14:30", "2025-01-25T20:59:59.999999", "2025-01-27T14:30", "2025-01-29T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;1M", "bind", "2025-01-24T14:30", "2025-02-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;1y", "bind", "2025-01-24T14:30", "2026-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;1h30m", "bind", "2025-01-24T14:30", "2025-01-24T22:29:59.999999", "2025-01-27T14:30", "2025-01-27T22:29:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;2h-1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // two sessions a day, which an hour longer join, and half an hour shorter do not
                {MONDAY_NOON, "[$today, 2025-01-24]#XHKG;1h", "bind", "2025-01-24T01:30", "2025-01-24T08:59:59.999999", "2025-01-27T01:30", "2025-01-27T08:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XHKG;-30m", "bind", "2025-01-24T01:30", "2025-01-24T03:29:59.999999", "2025-01-24T05:00", "2025-01-24T07:29:59.999999", "2025-01-27T01:30", "2025-01-27T03:29:59.999999", "2025-01-27T05:00", "2025-01-27T07:29:59.999999"},
                // the timezone of the list: the day of 2025-01-24 at +08:00 starts at 16:00Z the day before
                {MONDAY_NOON, "[$today, 2025-01-24]@America/New_York#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]@+08:00#XNYS;1h", "bind", "2025-01-23T16:00", "2025-01-23T21:59:59.999999", "2025-01-24T14:30", "2025-01-24T16:59:59.999999", "2025-01-27T14:30", "2025-01-27T16:59:59.999999"},
                {"2025-03-10T12:00:00.000000Z", "[$today, 2025-03-07, 2025-03-10T13:00]@America/New_York#XNYS;1h", "bind", "2025-03-07T14:30", "2025-03-07T21:59:59.999999", "2025-03-10T13:30", "2025-03-10T20:59:59.999999"},
                // the early close
                {jul3, "[$today, 2025-07-02]#XNYS;1h", "bind", "2025-07-02T13:30", "2025-07-02T20:59:59.999999", "2025-07-03T13:30", "2025-07-03T17:59:59.999999"},
                {jul3, "[$today, 2025-07-03T16:30]#XNYS;1h", "bind", "2025-07-03T13:30", "2025-07-03T17:59:59.999999"},
                // $now before and in the session
                {MONDAY_NOON, "[$now, 2025-01-27]#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {"2025-01-27T15:30:00.000000Z", "[$now, 2025-01-27]#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // times in brackets and time lists of the fixed date, and the time part of the list
                {MONDAY_NOON, "[$today, 2025-01-24T[15,16]:00]#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T17:00:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00,16:00]]#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T17:00:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC,16:00]]#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T17:00:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24, 2025-01-24T16:00]#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today - 1d..$today, 2025-01-24]#XNYS;1h", "bind", "2025-01-24T14:30", "2025-01-24T21:59:59.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today-3d..$today, 2025-01-24]T15:00#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T16:00:59.999999", "2025-01-27T15:00", "2025-01-27T16:00:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]T15:00#XNYS;1h", "bind", "2025-01-24T15:00", "2025-01-24T16:00:59.999999", "2025-01-27T15:00", "2025-01-27T16:00:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]T15:00@America/New_York#XNYS;1h", "bind", "2025-01-24T20:00", "2025-01-24T21:00:59.999999", "2025-01-27T20:00", "2025-01-27T21:00:59.999999"},
                // Fixed dates that hold one another, a minute and a second in it, and a day of today
                // in Hong Kong and its minute at 23:00 or 23:30, unite before the tick calendar cuts
                // them, so the session keeps all of the outer one, as the parser keeps it
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00,15:00:30]]#XNYS;1m", "bind", "2025-01-24T15:00", "2025-01-24T15:01:59.999999", "2025-01-27T14:30", "2025-01-27T21:00:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-27T23:00]@Asia/Hong_Kong#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T16:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-27T23:00]@Asia/Hong_Kong#XNYS;", "bind", "2025-01-27T14:30", "2025-01-27T15:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-27T23:30]@Asia/Hong_Kong#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T16:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-27T23:30]@-02:00#XHKG;1h", "bind", "2025-01-27T02:00", "2025-01-27T08:59:59.999999", "2025-01-28T01:30", "2025-01-28T02:59:59.999999"},
                // the results that do not depend on the extent of the fixed dates
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;1d", "bind", "2025-01-24T14:30", "2025-01-25T20:59:59.999999", "2025-01-27T14:30", "2025-01-28T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS;25h", "bind", "2025-01-24T14:30", "2025-01-25T21:59:59.999999", "2025-01-27T14:30", "2025-01-28T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#XNYS", "bind", "2025-01-24T14:30", "2025-01-24T20:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24]#Fri;1h", "bind", "2025-01-24T00:00", "2025-01-24T00:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24];1h", "bind", "2025-01-24T00:00", "2025-01-24T00:59:59.999999", "2025-01-27T00:00", "2025-01-27T00:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-27T15:00]#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00:00+01:00]@Europe/Paris#XNYS;1h", "bind", "2025-01-27T14:30", "2025-01-27T21:59:59.999999"},
                // dates before 1970 and far in the future, which X24H has sessions on
                {MONDAY_NOON, "[$today, 1969-12-31]#X24H;1h", "bind", "1969-12-31T00:00", "1970-01-01T00:59:59.999999", "2025-01-27T00:00", "2025-01-28T00:59:59.999999"},
                {MONDAY_NOON, "[1969-12-31, $today]#X24H;1h", "bind", "1969-12-31T00:00", "1970-01-01T00:59:59.999999", "2025-01-27T00:00", "2025-01-28T00:59:59.999999"},
                {MONDAY_NOON, "[$today, 2099-01-02]#X24H;1h", "bind", "2025-01-27T00:00", "2025-01-28T00:59:59.999999", "2099-01-02T00:00", "2099-01-03T00:59:59.999999"},
                {MONDAY_NOON, "[$today, 1969-12-31T23:30]#X24H;1h", "bind", "1969-12-31T23:30", "1970-01-01T00:30:59.999999", "2025-01-27T00:00", "2025-01-28T00:59:59.999999"},
                {MONDAY_NOON, "[$today, 2099-01-02T23:30]#X24H;1h", "bind", "2025-01-27T00:00", "2025-01-28T00:59:59.999999", "2099-01-02T23:30", "2099-01-03T00:30:59.999999"},
                {MONDAY_NOON, "[$today, 1969-12-31]@America/New_York#X24H;1h", "bind", "1969-12-31T05:00", "1970-01-01T05:59:59.999999", "2025-01-27T05:00", "2025-01-28T05:59:59.999999"},
                {MONDAY_NOON, "[$today, 1969-12-31]#X24H;", "bind", "1969-12-31T00:00", "1969-12-31T23:59:59.999999", "2025-01-27T00:00", "2025-01-27T23:59:59.999999"},
                {MONDAY_NOON, "[$today, 1969-12-31T[23:30@UTC]]#X24H;0h", "bind", "1969-12-31T23:30", "1969-12-31T23:30:59.999999", "2025-01-27T00:00", "2025-01-27T23:59:59.999999"},
                {MONDAY_NOON, "[$today, 2099-01-02T[23:30@UTC]]#X24H;0h", "bind", "2025-01-27T00:00", "2025-01-27T23:59:59.999999", "2099-01-02T23:30", "2099-01-02T23:30:59.999999"},
                {MONDAY_NOON, "[$today, 1969-12-31]#X24H", "bind", "1969-12-31T00:00", "1969-12-31T23:59:59.999999", "2025-01-27T00:00", "2025-01-27T23:59:59.999999"}
        };
        assertCompiledStaticDates(configuration, cases);
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            // 15:00 at -05:00 is 20:00Z on each trading day of the month, or of the two months, a minute
            // or a point in time that the session holds, an hour longer
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today, 2025-01T[15:00@-05:00]]#XNYS;1h",
                    now,
                    slotOnSessionDays(driver, "XNYS", "2025-01-01", "2025-02-01", driver.fromHours(20), driver.fromMinutes(1), driver.fromHours(1), "2025-01-27T14:30", "2025-01-27T22:00"),
                    true
            );
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today, 2025-[01..02]T15:00:00-05]#XNYS;1h",
                    now,
                    slotOnSessionDays(driver, "XNYS", "2025-01-01", "2025-03-01", driver.fromHours(20), 1, driver.fromHours(1), "2025-01-27T14:30", "2025-01-27T22:00"),
                    true
            );
        }
        // a nanosecond, which only nanosecond timestamps add
        final TimestampDriver nanos = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        assertCompiledStaticDate(
                configuration,
                nanos,
                "[$today, 2025-01-24]#XNYS;1n",
                nanos.parseFloorLiteral(MONDAY_NOON),
                "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-01-24T21:00:00.000000000Z},{lo=2025-01-27T14:30:00.000000000Z, hi=2025-01-27T21:00:00.000000000Z}]",
                true
        );
    }

    @Test
    public void testCalendarDropsZeroDurationInsideDstFallBack() throws SqlException {
        // On Sunday 2025-10-26 London falls back at 01:00Z (01:00..01:59 repeats) and on Sunday
        // 2025-11-02 New York falls back at 06:00Z (01:00..01:59 repeats). X24H is open all day on
        // every day of 2025. An inner ;0h produces an empty interval that must be dropped before the
        // calendar intersection and outer duration extension, across named DST zones, fixed zones,
        // numeric offsets, and unzoned expressions.
        final String[] emptyExpressions = {
                "2025-10-26T[01:30;0h]@Europe/London#X24H;30m",
                "2025-10-26T[01:30;0h]@Europe/London#X24H;1h",
                "2025-10-[01..31]T[01:30;0h]@Europe/London#X24H;30m",
                "[2025-10-26T01:30;0h#X24H]@Europe/London;30m",
                "2025-10-26T[01:30;0h@Europe/London]#X24H;30m",
                "2025-11-02T[01:30;0h]@America/New_York#X24H;30m",
                "2025-10-26T[01:30;0h]@UTC#X24H;30m",
                "2025-10-26T[01:30;0h]@+00:00#X24H;30m",
                "2025-10-26T[01:30;0h]#X24H;30m",
                "2025-10-25T[01:30;0h]@Europe/London#X24H;30m"
        };
        for (String expr : emptyExpressions) {
            assertTickInterval("[]", expr);
            assertTickIntervalNanos("[]", expr);
        }

        // A standalone zero-duration element inside a calendar list drops cleanly even without a
        // covering interval next to it.
        final long mondayNow = Micros.toMicros(2025, 1, 6, 1, 0);
        assertCompiledTickIntervalWithNow(
                "[{lo=2025-01-06T14:30:00.000000Z, hi=2025-01-06T20:59:59.999999Z}]",
                "[$today,2025-01-02T15:30;0s]#XNYS",
                mondayNow
        );
    }

    @Test
    public void testCalendarKeepsSessionsOfNestedIntervals() throws SqlException {
        // The calendar keeps the sessions of the union of the list. The minute 15:30 of 2025-01-02 lies
        // inside the hour 15:00 and ends inside the XNYS session, 14:30 to 21:00 UTC, and it adds no
        // instant to the hour, so the whole hour stays.
        assertTickInterval("[{lo=2025-01-02T15:00:00.000000Z, hi=2025-01-02T15:59:59.999999Z}]", "[2025-01-02T15,2025-01-02T15:30]#XNYS");
        // the hour alone
        assertTickInterval("[{lo=2025-01-02T15:00:00.000000Z, hi=2025-01-02T15:59:59.999999Z}]", "2025-01-02T15#XNYS");
        // The same next to a date variable, $today, or the Monday 2025-01-06 that stands for it.
        final long mondayNow = Micros.toMicros(2025, 1, 6, 1, 0);
        final String hourAndMonday = "[{lo=2025-01-02T15:00:00.000000Z, hi=2025-01-02T15:59:59.999999Z},"
                + "{lo=2025-01-06T14:30:00.000000Z, hi=2025-01-06T20:59:59.999999Z}]";
        assertTickIntervalWithNow(hourAndMonday, "[2025-01-06,2025-01-02T15,2025-01-02T15:30]#XNYS", mondayNow);
        assertCompiledTickIntervalWithNow(hourAndMonday, "[$today,2025-01-02T15,2025-01-02T15:30]#XNYS", mondayNow);
        // An empty interval, which a zero duration yields, adds no instant either. parseTickExpr reads
        // the duration of a list with a calendar from its first ';', so only the compiled expression
        // takes this list.
        assertCompiledTickIntervalWithNow(hourAndMonday, "[$today,2025-01-02T15,2025-01-02T15:30;0s]#XNYS", mondayNow);

        // The compiler unions the static intervals of a list once they exceed the cap and the merge
        // threshold (1,024 + 256) together: six copies of the days 1-20 of February to December hold
        // 1,320 days. The union joins the hours 14:00 and 15:00 of 2025-01-02, across which the date
        // variable range from 14:45 to 15:15 lies, and the session from 14:30 keeps both hours.
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        final LongList expected = new LongList();
        expected.add(Micros.toMicros(2025, 1, 2, 14, 30), Micros.toMicros(2025, 1, 2, 16, 0) - 1);
        addSessions(expected, "XNYS", day -> day.getMonthValue() > 1 && day.getDayOfMonth() <= 20);
        final String expectedIntervals = intervalToString(driver, expected);
        final String straddle = "[$now - 30m..$now,2025-01-02T[14..15]," + repeatedValues("2025-[02..12]-[01..20]", 6) + "]#XNYS";
        final long now = Micros.toMicros(2025, 1, 2, 15, 15);
        assertCompiledTickIntervalWithNow(expectedIntervals, straddle, now);
        assertTickIntervalWithNow(expectedIntervals, straddle, now);
    }

    @Test
    public void testCalendarKeepsSessionsOfNestedIntervalsNanos() throws SqlException {
        // The minute 15:30 of the Friday 2025-01-24 lies inside the hour 15:00 and ends inside the XNYS
        // session, 14:30 to 21:00 UTC, so the whole hour stays; $today is the Monday 2025-01-27.
        assertTickIntervalNanos(
                "[{lo=2025-01-24T15:00:00.000000000Z, hi=2025-01-24T15:59:59.999999999Z}]",
                "[2025-01-24T15,2025-01-24T15:30]#XNYS"
        );
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        final LongList out = new LongList();
        final String expression = "[$today,2025-01-24T15,2025-01-24T15:30]#XNYS";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            compiled.evaluate(out, driver.fromMicros(Micros.toMicros(2025, 1, 27, 1, 0)));
        }
        Assert.assertEquals(
                "[{lo=2025-01-24T15:00:00.000000000Z, hi=2025-01-24T15:59:59.999999999Z},"
                        + "{lo=2025-01-27T14:30:00.000000000Z, hi=2025-01-27T20:59:59.999999999Z}]",
                intervalToString(driver, out)
        );
    }

    @Test
    public void testCompiledStaticDateKeepsZoneSwallowedSemicolon() throws SqlException {
        // The timezone of a time slot runs to the end of the slot, so a ';' after it is part of the zone,
        // which reads as -05:00 up to it, see bug-zone-name-prefix-match. Each day of January keeps the
        // window that the list has always made of it: the minute at 20:00Z an hour long, which the
        // session cuts at 21:00Z and the duration extends by an hour.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today, 2025-01T[15:00@-05:00;1h;1d]]#XNYS;1h",
                    now,
                    slotOnSessionDays(driver, "XNYS", "2025-01-01", "2025-02-01", driver.fromHours(20), driver.fromHours(1), driver.fromHours(1), "2025-01-27T14:30", "2025-01-27T22:00"),
                    false
            );
        }
    }

    @Test
    public void testCompiledStaticDateOverflowParseRangeBatching() throws SqlException {
        // Exercises parse-first compiled lists and bind-variable parses where a short date variable
        // range stays below nextRangeMergeSize() or enters with unmerged intervals already over the
        // limit, across both TIMESTAMP and TIMESTAMP_NS.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String bracketError = "error: Bracket expansion produces too many intervals (max 16)";
        final String rangeError = "error: Date range expansion produces too many intervals (max 16)";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral("2025-01-29T15:30:00.000000Z");

            // Element 1 ($yesterday..$tomorrow) leaves 3 unmerged intervals below nextRangeMergeSize()
            // (12 < 17), so element 2's 7 zoned slots cross the merge threshold (10 >= 8) and trip
            // the bracket limit before element 3 runs.
            final String batchedRange = "[2025-01-27T[10..12]:[00,20,40]:00, $yesterday..$tomorrow, 2025-01-27T[14..20]:00:00, $yesterday..$tomorrow, 2025-01-29T[06..21]:[00,30]:00]@America/New_York#X24H;1h";
            assertCompiledStaticDateFails(smallLimits, driver, batchedRange, now, true, bracketError);
            Assert.assertEquals(batchedRange, bracketError, parseTickExpr(smallLimits, driver, batchedRange, now, IntervalUtils.TICK_CHECK_ALL));

            // Preceding elements leave 10 merged + 7 unmerged intervals ending in 2025-01-27 (already
            // over max 16); under #X24H;1h, lazy calendar + early duration folds the 1-hour-spaced
            // slots down to 3 intervals and absorbs 2025-01-29T[00..23]:00:00 into 2025-01-27..30.
            final String overCapRangeMerges = "[2025-01-20T[00..09]:00:00, 2025-01-25T[00..05]:00:00, 2025-01-27, $yesterday..$tomorrow, 2025-01-29T[00..23]:00:00]#X24H;1h";
            final String expectedMerged = expectedIntervals(
                    timestampType,
                    "2025-01-20T00:00:00.000000", "2025-01-20T10:00:00.999999",
                    "2025-01-25T00:00:00.000000", "2025-01-25T06:00:00.999999",
                    "2025-01-27T00:00:00.000000", "2025-01-31T00:59:59.999999"
            );
            assertCompiledStaticDateParsesFirst(smallLimits, driver, overCapRangeMerges, now, expectedMerged);
            Assert.assertEquals(overCapRangeMerges, expectedMerged, parseTickExpr(smallLimits, driver, overCapRangeMerges, now, IntervalUtils.TICK_CHECK_ALL));

            // With 2-hour-spaced slots, #X24H;1h keeps all 17 disjoint intervals (> 16), so
            // $yesterday..$tomorrow joining 2025-01-27 on day 1 must still merge and fail with
            // Date range expansion instead of deferring coalescing over the cap.
            final String overCapRange = "[2025-01-20T[00,02,04,06,08,10,12,14,16,18]:00:00, 2025-01-25T[00,02,04,06,08,10]:00:00, 2025-01-27, $yesterday..$tomorrow, 2025-01-29T[00..23]:00:00]#X24H;1h";
            assertCompiledStaticDateFails(smallLimits, driver, overCapRange, now, true, rangeError);
            Assert.assertEquals(overCapRange, rangeError, parseTickExpr(smallLimits, driver, overCapRange, now, IntervalUtils.TICK_CHECK_ALL));
        }
    }

    @Test
    public void testCompiledStaticDateOverflowParseFuzz() throws SqlException {
        // Random lists whose fixed date alone has more own extents than the interval limit, which the
        // compiled form parses as their bind variable on each evaluation, see OverflowParseFuzzer: the
        // parse merges the intervals of each date into those merged so far, which leaves the list as
        // merging all of them again does, so it fails where the parser fails before the tick calendar,
        // with the same error, and otherwise evaluates to the documented semantics.
        // questdb.fuzz.tickExpressions sets the number of lists.
        final int listCount = Integer.getInteger("questdb.fuzz.tickExpressions", 1_000);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final OverflowParseFuzzer fuzzer = new OverflowParseFuzzer();
        for (int i = 0; i < listCount; i++) {
            fuzzer.check(rnd);
        }
        fuzzer.log();
        if (listCount >= 1_000) {
            fuzzer.assertEveryShape();
        }
    }

    @Test
    public void testCompiledStaticDateOverflowParseMergesLocally() throws SqlException {
        // A list that parses as its bind variable on each evaluation merges the intervals of each of its
        // dates into those merged so far once the merge range grew by the merge threshold, as the
        // compiled form merges the own extents of a fixed date, see
        // testCompiledStaticDateOwnExtentsMergeLocally, rather than all of them again. At the default
        // threshold of 256 and limit of 1,024, on Monday 2025-01-27:
        // - today holds the 1,440 seconds at the minutes of 2025-01-27, which merge into it at the 255th
        //   second, all 256 intervals, and then every 256 seconds, at the 511th, 767th, 1,023rd and
        //   1,279th: the 256 new ones and today, which they land after, found with one comparison, 258,
        //   four times: 256 + 1,032 = 1,288;
        // - the 161 seconds from 21:19 wait in today for the 840 seconds at the minutes from 00:00 to
        //   13:59 of Friday 2025-01-24, which lie before today and apart. The first merge of the date, at
        //   its 95th second, sorts the 256 new ones, finds with one comparison that they land before
        //   today, and merges today, which holds the 161: 256 + 1 + 1 = 258. The merges at its 351st and
        //   607th seconds sort the 256 new ones, find with 7 and 9 comparisons that they land right
        //   before today, after the second before them, which they read, and move today after them:
        //   256 + 1 + 1 + 7 = 265 and 256 + 1 + 1 + 9 = 267. The merge after the last second does so
        //   with the 233 left among 608 groups: 233 + 1 + 1 + 10 = 245.
        // That makes 1,288 + 258 + 265 + 267 + 245 = 2,323 for each evaluation and each validate(). A
        // merge of every interval so far each time would sort and merge 3,342. The parser of a bind
        // variable merges as it always has, which the count leaves out. The session keeps today, a
        // minute longer.
        final String expression = "[$today, 2025-01-27T[00..23]:[00..59]:00, 2025-01-24T[00..13]:[00..59]:00]#XNYS;1m";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = expression + " [" + ColumnType.nameOf(timestampType) + ']';
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            final String expected = expectedIntervals(timestampType, "2025-01-27T14:30", "2025-01-27T21:00:59.999999");
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
                Assert.assertTrue(context, compiled.isParsedOnEvaluation());
                long before = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
                compiled.validate(now);
                Assert.assertEquals(context + " validate()", 2_323, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() - before);
                final LongList out = new LongList();
                for (int i = 0; i < 2; i++) {
                    out.clear();
                    before = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
                    compiled.evaluate(out, now);
                    Assert.assertEquals(context, 2_323, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() - before);
                    Assert.assertEquals(context, expected, intervalToString(driver, out));
                }
            }
            final long before = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
            Assert.assertEquals(context + " as a bind variable", expected, parseTickExpr(driver, expression, now));
            Assert.assertEquals(context + " as a bind variable", before, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting());
        }
    }

    @Test
    public void testCompiledStaticDateOverflowParseMergesLocallyAfterEarlierIntervals() throws SqlException {
        // RuntimeIntervalModel evaluates a literal into a list that already holds the intervals of the
        // conditions that it applies first, as for ts IN '<literal>' AND ts >= '2025-01-24', see
        // InTimestampTimestampTest#testStaticDateTickCalendarOverflowAfterOtherCondition. A list that
        // parses as its bind variable on each evaluation merges only from where its own intervals start:
        // it leaves the intervals before them, here from 1 to 2 and from 5 to 6, as they are, appends the
        // session of Monday 2025-01-27, from 14:30 to 21:00Z, a minute longer, and its merges count as
        // many intervals as into an empty list, 2,323, see testCompiledStaticDateOverflowParseMergesLocally.
        final String expression = "[$today, 2025-01-27T[00..23]:[00..59]:00, 2025-01-24T[00..13]:[00..59]:00]#XNYS;1m";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = expression + " [" + ColumnType.nameOf(timestampType) + ']';
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            final LongList expected = new LongList();
            expected.add(1L, 2L);
            expected.add(5L, 6L);
            expected.add(driver.parseFloorLiteral("2025-01-27T14:30:00.000000Z"), driver.parseFloorLiteral("2025-01-27T21:01:00.000000Z") - 1);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
                Assert.assertTrue(context, compiled.isParsedOnEvaluation());
                final LongList out = new LongList();
                for (int i = 0; i < 2; i++) {
                    out.clear();
                    out.add(1L, 2L);
                    out.add(5L, 6L);
                    final long before = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
                    compiled.evaluate(out, now);
                    Assert.assertEquals(context, 2_323, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() - before);
                    Assert.assertEquals(context, intervalToString(driver, expected), intervalToString(driver, out));
                }
            }
        }
    }

    @Test
    public void testCompiledStaticDateOverflowParsesAsBindVariable() throws SqlException {
        // A fixed date whose own extents alone exceed the interval limit makes the compiled form parse
        // the list as its bind variable on each evaluation, where earlier elements may hold them, and
        // fail with the error of the bind variable, at its position, where they do not. At a merge
        // threshold of 8 and a limit of 16, on Monday 2025-01-27: the 24 seconds at the hours of the day
        // lie in today; at 03:30Z, the seconds every ten minutes from 01:00 to 03:00 of the range from
        // today to now that lie after now, at 03:40 and 03:50, end the session of XHKG, which ends at
        // 04:00Z, ten minutes later. The text 00:00:00UTC reads as a point in time only with a duration.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String bracketError = "error: Bracket expansion produces too many intervals (max 16)";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            final String hours = "[$today, 2025-01-27T[00..23]:00:00]#XNYS;1h";
            final String session = expectedIntervals(timestampType, "2025-01-27T14:30", "2025-01-27T21:59:59.999999");
            assertCompiledStaticDateParsesFirst(smallLimits, driver, hours, now, session);
            Assert.assertEquals(hours, session, parseTickExpr(smallLimits, driver, hours, now, IntervalUtils.TICK_CHECK_ALL));
            // the 21 seconds to 20:00:00 merge into today as the last of them expands, after each 7th,
            // which leaves the parse a single interval for the tick calendar
            final String toEight = "[$today, 2025-01-27T[00..20]:00:00]#XNYS;1h";
            assertCompiledStaticDateParsesFirst(smallLimits, driver, toEight, now, session);
            Assert.assertEquals(toEight, session, parseTickExpr(smallLimits, driver, toEight, now, IntervalUtils.TICK_CHECK_ALL));

            final String xhkg = "[$today..$now, 2025-01-27T[01..03]:[00,10,20,30,40,50]:00]#XHKG;10m";
            final long earlyMorning = driver.parseFloorLiteral("2025-01-27T03:30:00.000000Z");
            final String xhkgExpected = expectedIntervals(timestampType, "2025-01-27T01:30", "2025-01-27T04:00:00.999999");
            assertCompiledStaticDateParsesFirst(smallLimits, driver, xhkg, earlyMorning, xhkgExpected);
            Assert.assertEquals(xhkg, xhkgExpected, parseTickExpr(smallLimits, driver, xhkg, earlyMorning, IntervalUtils.TICK_CHECK_ALL));

            // the fixed date first: nothing holds its seconds
            final String dateFirst = "[2025-01-27T[00..23]:00:00, $today]#XNYS;1h";
            assertCompiledStaticDateParsesFirst(smallLimits, driver, dateFirst, now, bracketError);
            Assert.assertEquals(dateFirst, bracketError, parseTickExpr(smallLimits, driver, dateFirst, now, IntervalUtils.TICK_CHECK_ALL));

            // the bind variable fails on the time, which the literal reads with the duration
            final String utc = "[$today, 2025-01-27T[00..23]:00:00UTC]#XNYS;1h";
            assertCompiledStaticDateParsesFirst(smallLimits, driver, utc, now, session);
            Assert.assertEquals(utc, "error: Invalid date: 2025-01-27T00:00:00UTC", parseTickExpr(smallLimits, driver, utc, now, IntervalUtils.TICK_CHECK_ALL));

            // at the default limits, the 1,440 seconds at the minutes of the day lie in today on
            // Monday, and nothing holds them on Tuesday
            final String minutes = "[$today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m";
            final String minutesExpected = expectedIntervals(timestampType, "2025-01-27T14:30", "2025-01-27T21:00:59.999999");
            assertCompiledStaticDateParsesFirst(configuration, driver, minutes, now, minutesExpected);
            Assert.assertEquals(minutes, minutesExpected, parseTickExpr(driver, minutes, now));
            final long tuesday = driver.parseFloorLiteral("2025-01-28T12:00:00.000000Z");
            assertCompiledStaticDateParsesFirst(configuration, driver, minutes, tuesday, "error: Bracket expansion produces too many intervals (max 1024)");
            Assert.assertEquals(minutes, "error: Bracket expansion produces too many intervals (max 1024)", parseTickExpr(driver, minutes, tuesday));
        }
    }

    @Test
    public void testCompiledStaticDateOverflowRangeOrderErrorIsBindVariableError() throws SqlException {
        // Every form of a reversed date-variable range -- IR (including per-slot time zones),
        // parse-first (static overflow), probe-only (repeating duration), parse-on-evaluation
        // (per-element time zone, first or later element), and direct parseTickExpr() -- reports
        // the range order error at the expression position (100). At 14:00Z on Monday 2025-01-27
        // the $today..$now-13h range ends at 01:00Z and validates; at 12:00Z it ends on Sunday.
        final String[][] cases = {
                // { expression, expectedParsedOnEval, validateAt1400 }
                {"[$today..$now-13h, $today, 2025-01-24]#XNYS;1h", "false", "true"},
                {"[$today..$now-13h, $today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m", "true", "true"},
                {"$today..$now-13h#XNYS;1m", "false", "true"},
                {"[$today..$now-13h, $today]T[15:00@UTC]#XNYS;1m", "false", "true"},
                {"[$today..$now-13h@UTC, $today]", "true", "true"},
                {"[$today, $today..$now-13h@UTC]", "true", "true"},
                {"[$today, $today+1d..$today]", "false", "false"},
                {"$today..$now-13h;1h;1d;2", "true", "true"}
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long noon = driver.parseFloorLiteral(MONDAY_NOON);
            final long twoPm = driver.parseFloorLiteral("2025-01-27T14:00:00.000000Z");
            for (String[] tc : cases) {
                final String expression = tc[0];
                final boolean expectedParsedOnEval = Boolean.parseBoolean(tc[1]);
                final boolean shouldValidateAtTwoPm = Boolean.parseBoolean(tc[2]);
                final String context = expression + " [" + ColumnType.nameOf(timestampType) + ']';
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 100)) {
                    Assert.assertEquals(context, expectedParsedOnEval, compiled.isParsedOnEvaluation());
                    if (shouldValidateAtTwoPm) {
                        compiled.validate(twoPm);
                    }
                    try {
                        compiled.evaluate(new LongList(), noon);
                        Assert.fail(context);
                    } catch (CairoException e) {
                        Assert.assertEquals(context, "Invalid date range: start is after end", e.getFlyweightMessage().toString());
                        Assert.assertEquals(context, 100, e.getPosition());
                    }
                }
                try {
                    IntervalUtils.parseTickExpr(driver, configuration, expression, 0, expression.length(), 100, new LongList(), sink, noon, IntervalUtils.TICK_CHECK_ALL);
                    Assert.fail(context);
                } catch (SqlException e) {
                    Assert.assertEquals(context, "Invalid date range: start is after end", e.getFlyweightMessage().toString());
                    Assert.assertEquals(context, 100, e.getPosition());
                }
            }
        }
    }

    @Test
    public void testCompiledStaticDateOverflowUnitesBeforeTickCalendar() throws SqlException {
        // A list that parses as its bind variable on each evaluation unites its intervals before the
        // tick calendar cuts them. At a merge threshold of 8 and a limit of 16, the 24 seconds at the
        // hours of 2025-01-27 exceed the limit alone, so the compiled form parses the list. Today,
        // Monday 2025-01-27, holds the seconds, which merge into it, and the session of XNYS, from
        // 14:30 to 21:00Z, keeps today from 14:30, which the duration ends an hour later.
        // With a timezone, each element merges its intervals in a range of its own, so the 24 seconds
        // count against the limit before today holds them, and the list fails as its bind variable
        // does.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String overLimit = "error: Bracket expansion produces too many intervals (max 16)";
        final String zoned = "[$today, 2025-01-27T[00..23]:00:00]@+08:00#XNYS;1h";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            assertCompiledStaticDateParsesFirst(
                    smallLimits,
                    driver,
                    "[$today, 2025-01-27T[00..23]:00:00]#XNYS;1h",
                    now,
                    expectedIntervals(timestampType, "2025-01-27T14:30", "2025-01-27T21:59:59.999999")
            );
            assertCompiledStaticDateParsesFirst(smallLimits, driver, zoned, now, overLimit);
            Assert.assertEquals(zoned, overLimit, parseTickExpr(smallLimits, driver, zoned, now, IntervalUtils.TICK_CHECK_ALL));
        }
    }

    @Test
    public void testCompiledStaticDateOwnExtentsAtTheLimit() throws SqlException {
        // The compiled form counts the own extents of a fixed date alone, as it always has, so at a
        // limit of 16 a fixed date with 16 seconds keeps its IR, and one with 17 parses as its bind
        // variable, which fails. The session of Friday 2025-01-24 holds the second at 15:00:00, an hour
        // longer. The parser counts the seconds with today before them, so the list fails as a bind
        // variable, and as a bind variable with the fixed date first it returns the same intervals.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            final String sixteen = "[$today, 2025-01-24T[00..15]:00:00]#XNYS;1h";
            final String expected = expectedIntervals(timestampType, "2025-01-24T15:00", "2025-01-24T16:00:00.999999", "2025-01-27T14:30", "2025-01-27T21:59:59.999999");
            assertCompiledStaticDate(smallLimits, driver, sixteen, now, expected, false);
            Assert.assertEquals(sixteen, expected, parseTickExpr(smallLimits, driver, "[2025-01-24T[00..15]:00:00, $today]#XNYS;1h", now, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(sixteen, "error: Bracket expansion produces too many intervals (max 16)", parseTickExpr(smallLimits, driver, sixteen, now, IntervalUtils.TICK_CHECK_ALL));

            assertCompiledStaticDateFails(smallLimits, driver, "[$today, 2025-01-24T[00..16]:00:00]#XNYS;1h", now, true, "error: Bracket expansion produces too many intervals (max 16)");

            // the same counts without a duration, where the own extents always counted
            assertCompiledStaticDate(
                    smallLimits,
                    driver,
                    "[$today, 2025-01-24T[00..15]:00:00]#XNYS",
                    now,
                    expectedIntervals(timestampType, "2025-01-24T15:00", "2025-01-24T15:00:00.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"),
                    false
            );
            assertCompileError(smallLimits, driver, "[$today, 2025-01-24T[00..16]:00:00]#XNYS", "Bracket expansion produces too many intervals (max 16)");
        }
    }

    @Test
    public void testCompiledStaticDateOwnExtentsMergeAcrossRepeatedHour() throws SqlException {
        // The 360 seconds every ten seconds of the hour from 01:00 that New York repeats on 2025-11-02
        // turn into 720 instants, each at 05:MM:SS and at 06:MM:SS UTC, past the merge threshold of 256,
        // so each second after the 256th lands two seconds amid those merged so far. X24H trades all
        // day: each second, a second longer, and the day of 2025-11-04 in New York, from 05:00Z, a
        // second longer.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral("2025-11-04T12:00:00.000000Z");
            final LongList expected = new LongList();
            for (int hour = 5; hour <= 6; hour++) {
                for (int minute = 0; minute < 60; minute++) {
                    for (int second = 0; second < 60; second += 10) {
                        final long lo = driver.parseFloorLiteral("2025-11-02T00:00:00.000000Z") + driver.fromHours(hour) + driver.fromMinutes(minute) + driver.fromSeconds(second);
                        expected.add(lo, lo + driver.fromSeconds(2) - 1);
                    }
                }
            }
            expected.add(driver.parseFloorLiteral("2025-11-04T05:00:00.000000Z"), driver.parseFloorLiteral("2025-11-05T05:00:01.000000Z") - 1);
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today, 2025-11-02T01:[00..59]:[00,10,20,30,40,50]]@America/New_York#X24H;1s",
                    now,
                    intervalToString(driver, expected),
                    true
            );
        }
    }

    @Test
    public void testCompiledStaticDateOwnExtentsMergeLocally() throws SqlException {
        // The own extents of a fixed date that stay apart merge into the ones merged so far once as
        // many again as the merge threshold have come, rather than all of them again. The 1,020 seconds
        // at the minutes from 00:00 to 16:59 of 2025-01-24 stay apart at the default threshold of 256:
        // the first merge sorts and merges 256, the merges at the 512th and 768th seconds sort the 256
        // new ones, which land last, as one comparison finds, and merge them with the last merged
        // second, 258 each, and the merge after the last second does so with the 252 left, 254: 1,026
        // in all. A merge of all seconds so far each time would sort and merge 2,556. The session of
        // Friday 2025-01-24 holds the seconds from 14:30 on, which a minute longer join. Neither the IR
        // without a duration nor the parser, which returns the same intervals, merges this way.
        final String ascending = "[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1m";
        final String descending = "[$today, 2025-01-24T[16,15,14,13,12,11,10,09,08,07,06,05,04,03,02,01,00]:[00..59]:00]#XNYS;1m";
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            final String expected = expectedIntervals(timestampType, "2025-01-24T14:30", "2025-01-24T17:00:00.999999", "2025-01-27T14:30", "2025-01-27T21:00:59.999999");
            final long before = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
            try (CompiledTickExpression ignore = IntervalUtils.compileTickExpr(driver, configuration, ascending, 0, ascending.length(), 0)) {
                Assert.assertEquals(ascending, 1_026, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() - before);
            }
            assertCompiledStaticDate(configuration, driver, ascending, now, expected, false);
            assertCompiledStaticDate(configuration, driver, descending, now, expected, false);

            final long afterCompiles = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
            Assert.assertEquals(ascending, expected, parseTickExpr(driver, ascending, now));
            final String withoutDuration = "[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, withoutDuration, 0, withoutDuration.length(), 0)) {
                Assert.assertFalse(withoutDuration, compiled.isParsedOnEvaluation());
            }
            // At a limit of 16, the compiled form expands the months of a year to their days, with a
            // time part of the list and no duration, as it always has, and their 365 minutes at 15:00
            // exceed the limit as the list compiles, before the tick calendar keeps the 250 that XNYS
            // trades on in 2025, which exceed it too
            assertCompileError(smallLimits, driver, "[$today, 2025-[01..12]]T15:00#XNYS", "Bracket expansion produces too many intervals (max 16)");
            Assert.assertEquals(afterCompiles, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting());

            // At a limit of 16, the seconds from 15:00:00 and 16:00:00Z to 6 seconds after each merge as
            // the second time slot expands them, which joins, and each lasts a second longer
            final String slots = "[$today, 2025-01-24T[15:00@UTC,16:00@UTC]:[00..05]]#XNYS;1s";
            assertCompiledStaticDate(
                    smallLimits,
                    driver,
                    slots,
                    now,
                    expectedIntervals(
                            timestampType,
                            "2025-01-24T15:00", "2025-01-24T15:00:06.999999",
                            "2025-01-24T16:00", "2025-01-24T16:00:06.999999",
                            "2025-01-27T14:30", "2025-01-27T21:00:00.999999"
                    ),
                    true
            );
            Assert.assertTrue(slots, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() > afterCompiles);
        }
    }

    @Test
    public void testCompiledStaticDateOwnSemicolonKeepsHeadReading() throws SqlException {
        // A compiled list with a tick calendar and no duration of its own reads the ';' of a fixed date
        // as the duration or the repetition of that date, as it always has, and extends nothing after
        // the tick calendar: the interval of the date, cut by the sessions. Where the parser reads the
        // text, that is what the parser makes of the list without its tick calendar, cut by the
        // sessions; it does not read a ';' in a bracket of a fixed date, nor in a month under the time of
        // the list, see bug-fixed-date-own-semicolon-parser-rejects. With a duration of the list too,
        // the fixed date has two ';' and fails to compile, as it always has.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String[][] cases = {
                // now, expression, "S9" where the parser reads it, "S2" otherwise, then the intervals
                {MONDAY_NOON, "[$today, 2025-01-24T15:00;1h]#XNYS", "S9", "2025-01-24T15:00", "2025-01-24T15:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[2025-01-24T15:00;1h, $today]#XNYS", "S9", "2025-01-24T15:00", "2025-01-24T15:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00;1h]@America/New_York#XNYS", "S9", "2025-01-24T20:00", "2025-01-24T20:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00;1h]@-05:00#XNYS", "S9", "2025-01-24T20:00", "2025-01-24T20:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-[23..24]T15:00;1h]#XNYS", "S9", "2025-01-23T15:00", "2025-01-23T15:59:59.999999", "2025-01-24T15:00", "2025-01-24T15:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00;1h, 2025-01-23T15:00;1h]#XNYS", "S9", "2025-01-23T15:00", "2025-01-23T15:59:59.999999", "2025-01-24T15:00", "2025-01-24T15:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T14:00;2h]#XNYS", "S9", "2025-01-24T14:30", "2025-01-24T15:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T15:00;-1h]#XNYS", "S9", "2025-01-24T14:30", "2025-01-24T14:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24;1h]#XNYS", "S9", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24;1d]#XNYS", "S9", "2025-01-24T14:30", "2025-01-24T20:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T02:00;1h]#XHKG", "S9", "2025-01-24T02:00", "2025-01-24T02:59:59.999999", "2025-01-27T01:30", "2025-01-27T03:59:59.999999", "2025-01-27T05:00", "2025-01-27T07:59:59.999999"},
                {MONDAY_NOON, "[$today..$today+1d, 2025-01-24T15:00;1h]#XNYS", "S9", "2025-01-24T15:00", "2025-01-24T15:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999", "2025-01-28T14:30", "2025-01-28T20:59:59.999999"},
                // a repeating interval: 30 minutes from 15:00 on 2025-01-24 and on the Sunday after
                {MONDAY_NOON, "[$today, 2025-01-24T15:00;30m;2d;2]#XNYS", "S9", "2025-01-24T15:00", "2025-01-24T15:29:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24;30m;2d;2]#XNYS", "S9", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                // the windows of a minute or an hour of the fixed date cover its day
                {MONDAY_NOON, "[$today, 2025-01-27T[00..23]:[00..59]:00;1m]#XNYS", "S9", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                // a ';' in a time slot, after the time or in its zone
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00;1h]]#XNYS", "S2", "2025-01-24T15:00", "2025-01-24T15:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00,16:00;1h]]#XNYS", "S2", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-24T16:00", "2025-01-24T16:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@-05:00;1h]]#XNYS", "S2", "2025-01-24T20:00", "2025-01-24T20:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                // the slot converts once with its own timezone (14:30Z), not again with that of the list
                {MONDAY_NOON, "[$today, 2025-01-24T[09:30@America/New_York;1h]]@Europe/Paris#XNYS", "S2", "2025-01-24T14:30", "2025-01-24T14:30:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                // a month with a duration of its own under the time of the list: the first hour of
                // the month lies on the holiday 2025-01-01
                {MONDAY_NOON, "[$today, 2025-01;1h]T15:00@America/New_York#XNYS", "S2", "2025-01-27T20:00", "2025-01-27T20:00:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01;1h]T15:00#XNYS", "S2", "2025-01-27T15:00", "2025-01-27T15:00:59.999999"}
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String[] c : cases) {
                final long now = driver.parseFloorLiteral(c[0]);
                final String expected = expectedIntervals(timestampType, c, 3);
                assertCompiledStaticDate(configuration, driver, c[1], now, expected, false);
                if (c[2].equals("S9")) {
                    final String calendar = c[1].contains("#XHKG") ? "XHKG" : "XNYS";
                    Assert.assertEquals(c[1] + " without its calendar", expected, parsedWithoutCalendarCutBySessions(driver, c[1], calendar, now));
                }
            }
            final long now = driver.parseFloorLiteral(MONDAY_NOON);
            // 15:00 in New York on each day of the first 24 days of January, which the sessions hold
            // on the trading days, and on today
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today, 2025-01;24d]T15:00@America/New_York#XNYS",
                    now,
                    slotOnSessionDays(driver, "XNYS", "2025-01-01", "2025-01-25", driver.fromHours(20), driver.fromMinutes(1), 0, "2025-01-27T20:00", "2025-01-27T20:01"),
                    false
            );
            // the hourly windows of the fixed dates cover their days
            for (String[] c : new String[][]{
                    {"[$today, 2025-01-27T[00..23]:00:00;1h]#XNYS", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                    {"[$today, 2025-01-24T[00..23]:00:00;1h]#XNYS", "2025-01-24T14:30", "2025-01-24T20:59:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"}
            }) {
                assertCompiledStaticDate(smallLimits, driver, c[0], now, expectedIntervals(timestampType, c, 1), false);
            }
            // the errors
            assertCompileError(configuration, driver, "[$today, 2025-01-24;1h]T15:00#XNYS", "Expected number before unit 'T'");
            assertCompileError(configuration, driver, "[$today, 2025-01-24;1h]T15:00#Fri", "Expected number before unit 'T'");
            assertCompileError(configuration, driver, "[$today, 2025-01-24;1h]T15:00@America/New_York#XNYS", "Expected number before unit 'T'");
            assertCompileError(configuration, driver, "[$today, 2025-01-24;1h]T15:00@America/New_York#Fri", "Expected number before unit 'T'");
            assertCompileError(smallLimits, driver, "[$today, 2025-01-[01..31]T15:00;1h]#XNYS", "Bracket expansion produces too many intervals (max 16)");
            assertCompileError(configuration, driver, "[$today, 2025-01-24T15:00;1h]#XNYS;1h", "Invalid interval format: 2025-01-24T15:00;1h;1h");
            assertCompileError(configuration, driver, "[$today, 2025-01-24T15:00;1h]#XNYS;", "Invalid interval format: 2025-01-24T15:00;1h;");
            // a fixed date with a time of its own under the time of the list has no IR, and the parser
            // takes the list to its first ';'
            final String listTime = "[$today, 2025-01-24T15:00;1h]T16:00#XNYS";
            assertCompiledParsesOnEvaluation(driver, listTime, now, "error: Unclosed '[' in date list");
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, listTime, 0, listTime.length(), 0)) {
                compiled.validate(now);
                Assert.fail(listTime);
            } catch (SqlException e) {
                Assert.assertEquals(listTime, "Unclosed '[' in date list", e.getFlyweightMessage().toString());
            }
        }
    }

    @Test
    public void testCompiledStaticDateRangeBetweenEvaluatesIr() throws SqlException {
        // compileBracketListElements() flushes each static segment before the next distinct date
        // variable range (and at the end of the list), so each range's interval limit check counts
        // only the fixed dates before it, as the parser counts them for a bind variable. Such a list
        // evaluates from its IR and keeps its JIT interval bound. At a merge threshold of 8 and a
        // limit of 16:
        // - on Monday 2025-01-27, XHKG trades on Friday 01-24 and Monday 01-27 only, so of the 14
        //   minutes of Saturday 01-18, the Sundays 01-19 and 01-12 and the four days of the range,
        //   the four sessions of the range stay, each a minute longer;
        // - on 2025-01-10, the ten days of the range to today hold the 15 minutes of 2025-01-10,
        //   which leaves 2024-12-01 and the range; on 2025-01-20 the range holds none of them, and
        //   2024-12-01, the range and the 15 minutes are 17 intervals once the final union counts
        //   the minutes, after the range;
        // - on 2025-03-10, the 15 intervals of the fixed dates before the range, the 21 days of the
        //   range and 2025-01-24 stay within the limit until XHKG cuts the days into sessions.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String dateRangeError = "error: Date range expansion produces too many intervals (max 16)";
        final String bracketError = "error: Bracket expansion produces too many intervals (max 16)";
        final String minutes = "[2024-12-01, $today-9d..$today, 2025-01-10T[00..14]:00]";
        final String rangeLast = "[2024-12-01, 2025-01-10T[00..14]:00, $today-9d..$today]";
        final String sessions = "[2025-01-27T[14..20]:[00,30], 2025-01-20, $today-20d..$today, 2025-01-24]@-05:00#XHKG;1m";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            assertCompiledStaticDate(
                    smallLimits,
                    driver,
                    "[2025-01-18T[14..20]:[00,30], 2025-01-19, $today-3d..$today, 2025-01-12]#XHKG;1m",
                    driver.parseFloorLiteral(MONDAY_NOON),
                    sessionsToString(
                            driver,
                            "XHKG",
                            driver.parseFloorLiteral("2025-01-24T00:00:00.000000Z"),
                            driver.parseFloorLiteral("2025-01-28T00:00:00.000000Z") - 1,
                            driver.fromMinutes(1),
                            4
                    ),
                    true,
                    false
            );
            final long jan10 = driver.parseFloorLiteral("2025-01-10T12:00:00.000000Z");
            final long jan20 = driver.parseFloorLiteral("2025-01-20T12:00:00.000000Z");
            final long mar10 = driver.parseFloorLiteral("2025-03-10T12:00:00.000000Z");
            final String rangeDays = expectedIntervals(
                    timestampType,
                    "2024-12-01T00:00", "2024-12-01T23:59:59.999999",
                    "2025-01-01T00:00", "2025-01-10T23:59:59.999999"
            );
            assertCompiledStaticDate(smallLimits, driver, minutes, jan10, rangeDays, true, false);
            assertCompiledStaticDateFails(smallLimits, driver, minutes, jan20, false, bracketError);
            Assert.assertEquals(minutes, bracketError, parseTickExpr(smallLimits, driver, minutes, jan20, IntervalUtils.TICK_CHECK_ALL));
            assertCompiledStaticDateFails(smallLimits, driver, sessions, mar10, false, bracketError);
            Assert.assertEquals(sessions, bracketError, parseTickExpr(smallLimits, driver, sessions, mar10, IntervalUtils.TICK_CHECK_ALL));

            // A calendar list whose static own-extent segments split by a range exceed the limit
            // together sets HDR_PARSE_FIRST_BIT in Phase 6 while Phase 4 keeps the merged window IR.
            final String multiSegmentOwnExtent = "[2025-01-24T[14..18]:[00,30], $today..$today, 2025-01-27T[14..18]:[00,30]]#XNYS;24h";
            assertCompiledStaticDateFails(smallLimits, driver, multiSegmentOwnExtent, jan20, true, bracketError);
            Assert.assertEquals(
                    multiSegmentOwnExtent,
                    bracketError,
                    parseTickExpr(smallLimits, driver, multiSegmentOwnExtent, jan20, IntervalUtils.TICK_CHECK_ALL)
            );

            // the IR evaluates a range before the first fixed date, a range after the last one and a
            // single date variable between them, which count as the parser counts them
            assertCompiledStaticDate(smallLimits, driver, "[$today-9d..$today, 2024-12-01, 2025-01-10T[00..14]:00]", jan10, rangeDays, true);
            assertCompiledStaticDateFails(smallLimits, driver, rangeLast, jan10, false, dateRangeError);
            Assert.assertEquals(rangeLast, dateRangeError, parseTickExpr(smallLimits, driver, rangeLast, jan10, IntervalUtils.TICK_CHECK_ALL));
            assertCompiledStaticDate(
                    smallLimits,
                    driver,
                    "[2024-12-01, $today, 2025-01-10T[00..14]:00]",
                    jan10,
                    expectedIntervals(
                            timestampType,
                            "2024-12-01T00:00", "2024-12-01T23:59:59.999999",
                            "2025-01-10T00:00", "2025-01-10T23:59:59.999999"
                    ),
                    true
            );

            // At the default limits, the IR evaluates and bounds the list with a range between fixed
            // dates just as it does the list that ends with the range: 2024-12-01 and the 15 minutes
            // form 16 runs, and the contiguous range one more interval
            try (
                    CompiledTickExpression between = IntervalUtils.compileTickExpr(driver, configuration, minutes, 0, minutes.length(), 0);
                    CompiledTickExpression last = IntervalUtils.compileTickExpr(driver, configuration, rangeLast, 0, rangeLast.length(), 0)
            ) {
                Assert.assertFalse(minutes, between.isParsedOnEvaluation());
                Assert.assertEquals(minutes, 17, between.getMaxIntervalCount(Integer.MAX_VALUE));
                Assert.assertFalse(rangeLast, last.isParsedOnEvaluation());
                Assert.assertEquals(rangeLast, 17, last.getMaxIntervalCount(Integer.MAX_VALUE));
            }
            // An expression without IR, one that parses first as the own extents of its fixed date
            // exceed the limit, and a list with a tick calendar get no bound, while a bare range,
            // which holds no fixed date, keeps its IR and its bound
            final String noIr = "[$today#Mon]";
            final String parsesFirst = "[$today, 2025-01-24T[00..23]:00:00]#XNYS;1h";
            final String weekends = "[2025-01-18T[14..20]:[00,30], 2025-01-19, $today-3d..$today, 2025-01-12]#XHKG;1m";
            final String bareRange = "$today-9d..$today";
            try (
                    CompiledTickExpression noIrCompiled = IntervalUtils.compileTickExpr(driver, configuration, noIr, 0, noIr.length(), 0);
                    CompiledTickExpression parsesFirstCompiled = IntervalUtils.compileTickExpr(driver, smallLimits, parsesFirst, 0, parsesFirst.length(), 0);
                    CompiledTickExpression weekendsCompiled = IntervalUtils.compileTickExpr(driver, configuration, weekends, 0, weekends.length(), 0);
                    CompiledTickExpression bareRangeCompiled = IntervalUtils.compileTickExpr(driver, configuration, bareRange, 0, bareRange.length(), 0)
            ) {
                Assert.assertTrue(noIr, noIrCompiled.isParsedOnEvaluation());
                Assert.assertEquals(noIr, -1, noIrCompiled.getMaxIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(noIr, -1, noIrCompiled.getNormalIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(noIr, 2, noIrCompiled.getLeanIntervalCount(2));
                Assert.assertTrue(parsesFirst, parsesFirstCompiled.isParsedOnEvaluation());
                Assert.assertEquals(parsesFirst, -1, parsesFirstCompiled.getMaxIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(parsesFirst, -1, parsesFirstCompiled.getNormalIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(parsesFirst, 2, parsesFirstCompiled.getLeanIntervalCount(2));
                Assert.assertFalse(weekends, weekendsCompiled.isParsedOnEvaluation());
                Assert.assertEquals(weekends, -1, weekendsCompiled.getMaxIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(weekends, -1, weekendsCompiled.getNormalIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(weekends, 2, weekendsCompiled.getLeanIntervalCount(2));
                Assert.assertFalse(bareRange, bareRangeCompiled.isParsedOnEvaluation());
                Assert.assertEquals(bareRange, 1, bareRangeCompiled.getMaxIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(bareRange, 1, bareRangeCompiled.getNormalIntervalCount(Integer.MAX_VALUE));
                Assert.assertEquals(bareRange, 1, bareRangeCompiled.getLeanIntervalCount(1));
            }
        }
    }

    @Test
    public void testCompiledStaticDateRunOneDropsEveryWindow() throws SqlException {
        // A fixed date keeps its own extent where the window that the compiled form used to make of it
        // was empty, so that nothing of it remained: a zero or an empty duration made each time slot an
        // empty window, which a slot with a named timezone of its own dropped, and so did a negative
        // duration whose window lay in the hour that New York skips on 2025-03-09 from 02:00. An offset
        // timezone kept the empty window instead. A slot in the skipped hour has no instant either way.
        // A list without a fixed date keeps its intervals as they were, the ones of the range from an
        // hour before now to an hour after included, which hold now. The calendar unites them before it
        // cuts them, so the session keeps the range to an hour after now.
        final String mar10 = "2025-03-10T12:00:00.000000Z";
        final String mon1500 = "2025-01-27T15:00:00.000000Z";
        final String[][] cases = {
                // now, expression, "bind" where the parser reads the text alike and nothing nests, then the intervals
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]#XNYS;", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]#XNYS;0m", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]#XNYS;0s", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]#XNYS;1h-1h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@GMT]]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]@America/New_York#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC]]@-05:00#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[2025-01-24T[15:00@UTC], $today]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[ $today , 2025-01-24T[15:00@UTC] ]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC], 2025-01-23T[15:00@UTC]]#XNYS;0h", "bind", "2025-01-23T15:00", "2025-01-23T15:00:59.999999", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[2025-01-24T[15:00@UTC], $today, 2025-01-23T[15:00@UTC]]#XNYS;0h", "bind", "2025-01-23T15:00", "2025-01-23T15:00:59.999999", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-[23..24]T[15:00@UTC]]#XNYS;0h", "bind", "2025-01-23T15:00", "2025-01-23T15:00:59.999999", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-[23,24]T[15:00@UTC]]#XNYS;0h", "bind", "2025-01-23T15:00", "2025-01-23T15:00:59.999999", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC,16:00@UTC]]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-24T16:00", "2025-01-24T16:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[09:30@America/New_York]]#XNYS;0h", "bind", "2025-01-24T14:30", "2025-01-24T14:30:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[09:30@America/New_York]]#XNYS;", "bind", "2025-01-24T14:30", "2025-01-24T14:30:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                // offset timezones kept the empty window, which held nothing
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@Z]]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@+00:00]]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[10:00@-05:00]]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {MONDAY_NOON, "[$today, 2025-01-24T[15:00@UTC+00:00]]#XNYS;0h", "bind", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                // 03:00 in New York on 2025-03-09 is 07:00Z, right after the skipped hour, 30 seconds
                // shorter; 03:30 is 07:30Z
                {mar10, "[$today, 2025-03-09T[03:00@America/New_York]]#X24H;-30s", "bind", "2025-03-09T07:00", "2025-03-09T07:00:29.999999", "2025-03-10T00:00", "2025-03-10T23:59:29.999999"},
                {mar10, "[$today, 2025-03-09T[03:30@America/New_York]]#X24H;-30s", "bind", "2025-03-09T07:30", "2025-03-09T07:30:29.999999", "2025-03-10T00:00", "2025-03-10T23:59:29.999999"},
                // 02:30 in New York on 2025-03-09 does not exist
                {mar10, "[$today, 2025-03-09T[02:30@America/New_York]]#X24H;1m", "bind", "2025-03-10T00:00", "2025-03-11T00:00:59.999999"},
                {mar10, "[$today, 2025-03-09T[02:30@America/New_York]]#X24H;0h", "bind", "2025-03-10T00:00", "2025-03-10T23:59:59.999999"},
                // lists without a fixed date, and a date variable without a list
                {MONDAY_NOON, "[$today, $yesterday]#XNYS;0h", "bind", "2025-01-27T14:30", "2025-01-27T20:59:59.999999"},
                {mon1500, "[$now-1h..$now+1h, $now]#XNYS;0h", "bind", "2025-01-27T14:30", "2025-01-27T16:00"},
                {MONDAY_NOON, "$todayT15:00#XNYS;1h", "bind", "2025-01-27T15:00", "2025-01-27T16:00:59.999999"},
                // the fixed date makes the list unite its intervals before the calendar cuts them
                {mon1500, "[$now-1h..$now+1h, $now, 2025-01-24T[15:00@UTC]]#XNYS;0h", "S2", "2025-01-24T15:00", "2025-01-24T15:00:59.999999", "2025-01-27T14:30", "2025-01-27T16:00"},
                {mon1500, "[$now-1h..$now+1h, $now, 2025-01-24T[15:00@UTC]]#XNYS;1h", "S2", "2025-01-24T15:00", "2025-01-24T16:00:59.999999", "2025-01-27T14:30", "2025-01-27T17:00"}
        };
        assertCompiledStaticDates(configuration, cases);
    }

    @Test
    public void testCompiledStaticDateSteadyStateAllocatesNoJavaHeap() throws SqlException {
        // Filters evaluate a compiled tick expression per execution, and per worker. Once warm, a list
        // with fixed dates, a tick calendar and a duration evaluates without allocating, with an IR
        // whose fixed dates keep their own extent, and parsed as its bind variable where a fixed date
        // alone has more own extents than the limit.
        final String[][] cases = {
                // expression, intervals, evaluations to warm up with, evaluations in each of 5 rounds;
                // the parse of the 1,440 seconds of the second takes far longer than the IR of the first
                {"[$today, 2025-01-24, 2025-01-27T15:00]#XNYS;1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z},{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]", "20000", "10000"},
                {"[$today, 2025-01-27T[00..23]:[00..59]:00]#XNYS;1m", "[{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:00:59.999999Z}]", "2000", "1000"}
        };
        try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
            final com.sun.management.ThreadMXBean threadMXBean = scope.getBean();
            for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
                final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
                final long now = driver.parseFloorLiteral(MONDAY_NOON);
                for (String[] c : cases) {
                    final String context = c[0] + " [" + ColumnType.nameOf(timestampType) + ']';
                    final int warmUpCount = Integer.parseInt(c[2]);
                    final int roundCount = Integer.parseInt(c[3]);
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, c[0], 0, c[0].length(), 0)) {
                        final LongList out = new LongList();
                        for (int i = 0; i < warmUpCount; i++) {
                            out.clear();
                            compiled.evaluate(out, now);
                        }
                        final String expected = forTimestampType(c[1], timestampType);
                        Assert.assertEquals(context, expected, intervalToString(driver, out));
                        final long first = out.getQuick(0);
                        final long last = out.getQuick(out.size() - 1);
                        final int size = out.size();
                        long minAllocatedBytes = Long.MAX_VALUE;
                        int expectedEvaluationCount = 0;
                        for (int round = 0; round < 5; round++) {
                            final long allocatedBefore = threadMXBean.getCurrentThreadAllocatedBytes();
                            for (int i = 0; i < roundCount; i++) {
                                out.clear();
                                compiled.evaluate(out, now);
                                if (out.size() == size && out.getQuick(0) == first && out.getQuick(size - 1) == last) {
                                    expectedEvaluationCount++;
                                }
                            }
                            minAllocatedBytes = Math.min(minAllocatedBytes, threadMXBean.getCurrentThreadAllocatedBytes() - allocatedBefore);
                        }
                        Assert.assertEquals(context, expected, intervalToString(driver, out));
                        Assert.assertEquals(context, 5 * roundCount, expectedEvaluationCount);
                        Assert.assertEquals(context, 0, minAllocatedBytes);
                    }
                }
            }
        }
    }

    @Test
    public void testCompiledStaticDateWithTickCalendarFuzz() throws SqlException {
        // Random compiled lists of fixed dates and date variables with a tick calendar, checked against
        // the documented semantics where StaticDateListFuzzer models the list, the parser, which a bind
        // variable takes, where it reads the list alike, the same list with the day filter #Fri for a
        // compile error, and the parser without the tick calendar for a list without a duration of its
        // own. questdb.fuzz.tickExpressions sets the number of lists.
        final int listCount = Integer.getInteger("questdb.fuzz.tickExpressions", 1_000);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final StaticDateListFuzzer fuzzer = new StaticDateListFuzzer();
        for (int i = 0; i < listCount; i++) {
            fuzzer.check(rnd);
        }
        fuzzer.log();
        if (listCount >= 1_000) {
            fuzzer.assertEveryShape();
        }
    }

    @Test
    public void testCompiledCalendarListFuzz() throws SqlException {
        // Builds random date lists of 2025 days, hours, pairs of hours, minutes and day ranges with a
        // date variable, written one to three times in random spellings, under the XNYS or XHKG
        // calendar and maybe a zone, and expects evaluate() at random nows of 2025 to return what
        // parseTickExpr returns at the same now, and the parts of the sessions that the union of the
        // list covers, from java.time and the test calendar. The compiled list keeps one IR element
        // for the copies of the date variable. Half of the lists add six copies of the days 1-20 of
        // each month, which take the static intervals past the cap and the merge threshold
        // (1,024 + 256), so that the compiler unions them before the calendar runs. The other
        // elements fall on a trading day after the 20th, within one of its sessions. The lists must
        // reach each shape that the assertions at the end name, so the test builds more lists, up to
        // ten times as many, until they do.
        final int listCount = Integer.getInteger("questdb.fuzz.tick.lists", 200);
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        final String copies = repeatedValues("2025-[01..12]-[01..20]", 6);
        final LongList copyDays = new LongList();
        for (int month = 1; month <= 12; month++) {
            copyDays.add(Micros.toMicros(2025, month, 1, 0, 0), Micros.toMicros(2025, month, 21, 0, 0) - 1);
        }
        final ObjList<String> elements = new ObjList<>();
        final LongList staticIntervals = new LongList();
        final LongList listIntervals = new LongList();
        final LongList compiledIntervals = new LongList();
        final LongList parsedIntervals = new LongList();
        final LongList modelIntervals = new LongList();
        final StringSink expression = new StringSink();
        final StringSink staticElementList = new StringSink();
        final StringSink spelling = new StringSink();
        boolean hasNestedPairInSession = false;
        boolean hasDateVariableAcrossJoinedParts = false;
        for (int i = 0; i < listCount || (i < 10 * listCount && !(hasNestedPairInSession && hasDateVariableAcrossJoinedParts)); i++) {
            final String exchange = rnd.nextBoolean() ? "XNYS" : "XHKG";
            final LongList schedule = TestTickCalendarService.INSTANCE.getSchedule(exchange);
            final boolean isZoned = rnd.nextBoolean();
            // the local time of the zone -05:00 lies 5 hours behind UTC
            final long localOffset = isZoned ? -5 * Micros.HOUR_MICROS : 0;
            final boolean hasCopies = rnd.nextBoolean();
            // a session after the 20th day of its month, and an instant within it
            int session;
            do {
                session = rnd.nextInt(schedule.size() / 2);
            } while (toUtcDateTime(schedule.getQuick(2 * session)).getDayOfMonth() <= 20);
            final long sessionLo = schedule.getQuick(2 * session);
            final long sessionHi = schedule.getQuick(2 * session + 1);

            elements.clear();
            staticIntervals.clear();
            final int elementCount = 2 + rnd.nextInt(4);
            int lastHourIndex = -1;
            long pairNow = Long.MIN_VALUE;
            for (int e = 0; e < elementCount; e++) {
                final LocalDateTime local = toUtcDateTime(sessionLo + (long) (rnd.nextDouble() * (sessionHi - sessionLo)) + localOffset);
                final long localDayStart = Micros.toMicros(local.getYear(), local.getMonthValue(), local.getDayOfMonth(), 0, 0);
                final long localHourStart = localDayStart + local.getHour() * Micros.HOUR_MICROS;
                final String date = String.format("%04d-%02d-%02d", local.getYear(), local.getMonthValue(), local.getDayOfMonth());
                switch (rnd.nextInt(6)) {
                    case 0 -> {
                        elements.add(date);
                        staticIntervals.add(localDayStart, localDayStart + Micros.DAY_MICROS - 1);
                    }
                    case 1 -> {
                        elements.add(date + String.format("T%02d", local.getHour()));
                        staticIntervals.add(localHourStart, localHourStart + Micros.HOUR_MICROS - 1);
                        lastHourIndex = staticIntervals.size() - 2;
                    }
                    case 2, 3 -> {
                        // two hours that touch, which a union joins, the second the hour of the instant
                        // in the session, and an instant in it off the full hour
                        final int hour = Math.max(local.getHour(), 1) - 1;
                        final long hourStart = localDayStart + hour * Micros.HOUR_MICROS;
                        elements.add(date + String.format("T[%02d..%02d]", hour, hour + 1));
                        staticIntervals.add(hourStart, hourStart + Micros.HOUR_MICROS - 1);
                        staticIntervals.add(hourStart + Micros.HOUR_MICROS, hourStart + 2 * Micros.HOUR_MICROS - 1);
                        pairNow = hourStart + Micros.HOUR_MICROS + Math.max(1, local.getMinute()) * Micros.MINUTE_MICROS;
                    }
                    case 4 -> {
                        // a minute of an earlier hour element, which lies inside that hour
                        final long minuteStart = (lastHourIndex >= 0 ? staticIntervals.getQuick(lastHourIndex) : localHourStart)
                                + rnd.nextInt(60) * Micros.MINUTE_MICROS;
                        final LocalDateTime minute = toUtcDateTime(minuteStart);
                        elements.add(String.format(
                                "%04d-%02d-%02dT%02d:%02d",
                                minute.getYear(), minute.getMonthValue(), minute.getDayOfMonth(), minute.getHour(), minute.getMinute()
                        ));
                        staticIntervals.add(minuteStart, minuteStart + Micros.MINUTE_MICROS - 1);
                    }
                    default -> {
                        final int firstDay = Math.max(1, local.getDayOfMonth() - rnd.nextInt(3));
                        final int lastDay = Math.min(28, local.getDayOfMonth() + rnd.nextInt(3));
                        elements.add(String.format("%04d-%02d-[%02d..%02d]", local.getYear(), local.getMonthValue(), firstDay, Math.max(firstDay, lastDay)));
                        final long firstDayStart = Micros.toMicros(local.getYear(), local.getMonthValue(), firstDay, 0, 0);
                        staticIntervals.add(firstDayStart, firstDayStart + (Math.max(firstDay, lastDay) - firstDay + 1) * Micros.DAY_MICROS - 1);
                    }
                }
            }
            if (hasCopies) {
                staticIntervals.add(copyDays);
            }
            // the static intervals in UTC
            for (int k = 0, n = staticIntervals.size(); k < n; k++) {
                staticIntervals.setQuick(k, staticIntervals.getQuick(k) - localOffset);
            }
            final boolean isRange = rnd.nextInt(3) > 0;
            final int rangeHours = rnd.nextBoolean() ? 1 : 2 + rnd.nextInt(2);
            if (hasCopies) {
                elements.add(copies);
            }
            // the date variable one to three times, each at a random place in a random spelling
            for (int c = 0, copyCount = 1 + rnd.nextInt(3); c < copyCount; c++) {
                spelling.clear();
                appendDateVariableSpelling(rnd, spelling, isRange, rangeHours);
                elements.insert(rnd.nextInt(elements.size() + 1), 1, spelling.toString());
            }
            // the list, and the list without the date variable
            expression.clear();
            staticElementList.clear();
            for (int e = 0, n = elements.size(); e < n; e++) {
                final String element = elements.getQuick(e);
                expression.put(e == 0 ? '[' : ',').put(element);
                if (element.charAt(0) != '$') {
                    staticElementList.put(staticElementList.length() == 0 ? '[' : ',').put(element);
                }
            }
            final String listSuffix = ']' + (isZoned ? "@-05:00" : "") + '#' + exchange;
            final String tick = expression + listSuffix;
            final String staticElements = staticElementList + listSuffix;

            try (
                    CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, tick, 0, tick.length(), 0);
                    CompiledTickExpression staticOnly = IntervalUtils.compileTickExpr(driver, configuration, staticElements, 0, staticElements.length(), 0)
            ) {
                // one IR element for the copies of the date variable, next to the STATIC entries
                Assert.assertEquals(tick, staticOnly.getElementCount() + 1, compiled.getElementCount());
                for (int trial = 0; trial < 3; trial++) {
                    // The first now falls in the second hour of a pair, so that a range of an hour or more
                    // crosses the start of that hour. The others fall anywhere in 2025. A now off the full
                    // hour gives both ends of the range a time of day.
                    final long now;
                    if (trial == 0 && pairNow != Long.MIN_VALUE) {
                        now = pairNow;
                    } else {
                        now = Micros.toMicros(2025, 1, 1, 0, 0) + rnd.nextInt(365) * Micros.DAY_MICROS
                                + rnd.nextInt(24) * Micros.HOUR_MICROS + (1 + rnd.nextInt(59)) * Micros.MINUTE_MICROS;
                    }
                    // the date variable takes now as a local time
                    final long variableLo = isRange ? now - rangeHours * Micros.HOUR_MICROS : now - now % Micros.DAY_MICROS;
                    final long variableHi = isRange ? now : variableLo + Micros.DAY_MICROS - 1;
                    listIntervals.clear();
                    listIntervals.add(staticIntervals);
                    listIntervals.add(variableLo - localOffset, variableHi - localOffset);
                    modelIntervals.clear();
                    addSessionParts(modelIntervals, unionOf(listIntervals), schedule);
                    final String expected = intervalToString(driver, modelIntervals);

                    compiledIntervals.clear();
                    compiled.evaluate(compiledIntervals, now);
                    Assert.assertEquals(tick + " at " + Micros.toString(now), expected, intervalToString(driver, compiledIntervals));
                    parsedIntervals.clear();
                    IntervalUtils.parseTickExpr(driver, configuration, tick, 0, tick.length(), 0, parsedIntervals, sink, now);
                    Assert.assertEquals(tick + " at " + Micros.toString(now), expected, intervalToString(driver, parsedIntervals));

                    hasNestedPairInSession |= hasNestedPairInSession(listIntervals, schedule);
                    hasDateVariableAcrossJoinedParts |= hasCopies && isRange
                            && hasNestedPairInSession(unionOf(staticIntervals), variableLo - localOffset, variableHi - localOffset, schedule)
                            && !hasNestedPairInSession(staticIntervals, variableLo - localOffset, variableHi - localOffset, schedule);
                }
            }
        }
        Assert.assertTrue("an interval inside another one that ends inside a session", hasNestedPairInSession);
        Assert.assertTrue("a date variable range that lies across two static intervals the compiler joins", hasDateVariableAcrossJoinedParts);
    }

    @Test
    public void testCompiledListStaticIntervalsWithCalendar() throws SqlException {
        // The compiler keeps at most the cap (1,024) of static intervals of a list before the calendar
        // runs, as parseTickExpr does: six copies of the days 1-20 of each month of 2025 hold 1,440
        // days, which the list unions into 12 intervals. Their XNYS sessions are the 163 of those days.
        // $today is the Wednesday 2025-01-08, one of them.
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        final long now = Micros.toMicros(2025, 1, 8, 1, 0);
        final String days = repeatedValues("2025-[01..12]-[01..20]", 6);
        final LongList sessions = new LongList();
        addSessions(sessions, "XNYS", day -> day.getDayOfMonth() <= 20);
        Assert.assertEquals(2 * 163, sessions.size());
        final String expected = intervalToString(driver, sessions);
        final String expression = "[$today," + days + "]#XNYS";
        final LongList out = new LongList();
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            Assert.assertEquals(13, compiled.getElementCount());
            compiled.evaluate(out, now);
        }
        Assert.assertEquals(expected, intervalToString(driver, out));
        assertTickIntervalWithNow(expected, "[2025-01-08," + days + "]#XNYS", now);

        // With a time, a year turns into one interval per day before the calendar runs: the 1,461 days
        // of 2025-2028 at 09:30 never touch.
        assertCompiledOverMaxIntervals("[$today,[2025..2028]]T09:30#XNYS");
        assertTickIntervalErrorWithNow("[2025-01-08,[2025..2028]-[01..12]]T09:30#XNYS", OVER_CAP_ERROR, now);

        // A static nested time-list with per-slot timezone and a global timezone under a calendar
        // without a list duration converts each slot once (per-slot first, global fallback).
        assertCompiledStaticDates(configuration, new String[][]{
                {FRIDAY_NOON, "[$today, 2025-01-23T[09:30@America/New_York]]@Asia/Tokyo#XNYS", "bind",
                        "2025-01-23T14:30", "2025-01-23T14:30:59.999999",
                        "2025-01-23T15:00", "2025-01-23T20:59:59.999999",
                        "2025-01-24T14:30", "2025-01-24T14:59:59.999999"},
                {FRIDAY_NOON, "[$today, 2025-01-23T[09:30@America/New_York, 23:45]]@Asia/Tokyo#XNYS", "bind",
                        "2025-01-23T14:30", "2025-01-23T14:30:59.999999",
                        "2025-01-23T14:45", "2025-01-23T14:45:59.999999",
                        "2025-01-23T15:00", "2025-01-23T20:59:59.999999",
                        "2025-01-24T14:30", "2025-01-24T14:59:59.999999"}
        });
    }

    @Test
    public void testCompiledListStaticIntervalsWithCalendarNanos() throws SqlException {
        // The list of testCompiledListStaticIntervalsWithCalendar with TIMESTAMP_NS: the sessions end
        // on their last nanosecond.
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        final LongList sessions = new LongList();
        addSessions(sessions, "XNYS", day -> day.getDayOfMonth() <= 20);
        for (int k = 0, n = sessions.size(); k < n; k += 2) {
            sessions.setQuick(k, driver.fromMicros(sessions.getQuick(k)));
            sessions.setQuick(k + 1, driver.fromMicros(sessions.getQuick(k + 1)) + 999);
        }
        final String expected = intervalToString(driver, sessions);
        final String days = repeatedValues("2025-[01..12]-[01..20]", 6);
        final String expression = "[$today," + days + "]#XNYS";
        final LongList out = new LongList();
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            Assert.assertEquals(13, compiled.getElementCount());
            compiled.evaluate(out, driver.fromMicros(Micros.toMicros(2025, 1, 8, 1, 0)));
        }
        Assert.assertEquals(expected, intervalToString(driver, out));
        assertTickIntervalNanos(expected, "[2025-01-08," + days + "]#XNYS");
    }

    @Test
    public void testCompiledRepeatedDateVariableWithCalendar() throws SqlException {
        // The list stores the copies of $today, in any case, as one element. The calendar runs on the
        // union of the list, so they yield what one copy yields: the hour 15:00 of 2025-01-02 within
        // its XNYS session, and the session of $today, the Monday 2025-01-06.
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        final String expression = "[$today,2025-01-02T15,$TODAY,$today]#XNYS";
        final LongList out = new LongList();
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            Assert.assertEquals(2, compiled.getElementCount());
            compiled.evaluate(out, Micros.toMicros(2025, 1, 6, 1, 0));
        }
        Assert.assertEquals(
                "[{lo=2025-01-02T15:00:00.000000Z, hi=2025-01-02T15:59:59.999999Z},"
                        + "{lo=2025-01-06T14:30:00.000000Z, hi=2025-01-06T20:59:59.999999Z}]",
                intervalToString(driver, out)
        );
    }

    @Test
    public void testCompiledTickExprWithExchangeFilterHasNoIntervalBound() throws SqlException {
        // The sessions of a day and its holidays set the interval count, so the JIT filter cannot
        // compile a fixed number of range checks for the expression and leaves it to the Java filter.
        for (String expression : new String[]{
                "$today#XNYS",
                "[$today, $tomorrow]#XNYS",
                "$today#XNYS;1h",
                "[$today]T[09:30@America/New_York,14:30@Europe/London]#XNYS",
                "[$today]T[09:30@America/New_York,14:30@Europe/London]#XNYS;1h"
        }) {
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                    ColumnType.getTimestampDriver(ColumnType.TIMESTAMP), configuration, expression, 0, expression.length(), 0)) {
                Assert.assertFalse(expression, compiled.isParsedOnEvaluation());
                Assert.assertEquals(expression, -1, compiled.getMaxIntervalCount(Integer.MAX_VALUE));
            }
        }
    }

    @Test
    public void testCompiledPerSlotZoneTimeListWithCalendar() throws SqlException {
        final long friNoonMicros = Micros.toMicros(2025, 1, 24, 12, 0);
        final CairoConfiguration overflowCap = calendarConfiguration(64, 600);
        final String[] exprs = {
                "[$today]T[09:30@America/New_York,14:30@Europe/London]#XNYS",
                "[$today]T[09:30@America/New_York,14:30@Europe/London]#XNYS;1h",
                "[$today-400d..$today]T[09:30@America/New_York,14:30@Europe/London]#XNYS",
                "[$today-400d..$today]T[09:30@America/New_York,14:30@Europe/London]#XNYS;1h",
                "$today-400d..$todayT[09:30@America/New_York,14:30@Europe/London]#XNYS;1h"
        };
        final StringSink sink = new StringSink();
        final LongList parsed = new LongList();
        final LongList evaluated = new LongList();
        for (TimestampDriver driver : new TimestampDriver[]{
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP),
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO)
        }) {
            final long now = ColumnType.isTimestampNano(driver.getTimestampType())
                    ? driver.fromMicros(friNoonMicros)
                    : friNoonMicros;
            for (String expr : exprs) {
                final CairoConfiguration cfg = expr.contains("400d") ? overflowCap : configuration;
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, expr, 0, expr.length(), 0)) {
                    Assert.assertFalse(expr + " should compile to IR", compiled.isParsedOnEvaluation());
                    Assert.assertEquals(-1, compiled.getMaxIntervalCount(Integer.MAX_VALUE));
                    parsed.clear();
                    sink.clear();
                    IntervalUtils.parseTickExpr(driver, cfg, expr, 0, expr.length(), 0, parsed, sink, now);
                    evaluated.clear();
                    compiled.evaluate(evaluated, now);
                    Assert.assertEquals(expr, parsed, evaluated);
                }
            }
        }
    }

    @Test
    public void testDateListBracketExpansionWithPerElementExchangeFilter() throws SqlException {
        // Bracket expansion inside element WITH per-element exchange filter
        // [2025-01-[24..28]#XNYS,2025-02-03] - the #XNYS applies to all expanded dates from 24..28
        // 24 (Fri), 27 (Mon), 28 (Tue) are trading days; 25 (Sat), 26 (Sun) are not
        // 2025-02-03 has no filter so returns full day
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}," +
                        "{lo=2025-02-03T00:00:00.000000Z, hi=2025-02-03T23:59:59.999999Z}]",
                "[2025-01-[24..28]#XNYS,2025-02-03]"
        );
    }

    @Test
    public void testDateListCoveredElementOverMaxIntervalsWithCalendar() throws SqlException {
        // The 1,200 slots of 10 ms of the second element never touch. With no calendar of its own,
        // the element adds them to the merge range of the list, whose first element covers them,
        // and the global calendar keeps the session of 2025-01-02, 14:30 to 21:00 UTC.
        assertTickInterval(
                "[{lo=2025-01-02T14:30:00.000000Z, hi=2025-01-02T20:59:59.999999Z}]",
                "[2025-01-02,2025-01-02T[14..15]:00:[00..59].[0..9]0]#XNYS"
        );
        // Its own calendar runs on the element's intervals only, so the element keeps a merge range
        // of its own and counts its 1,200 slots against the cap (1,024).
        assertTickIntervalErrorWithNow(
                "[2025-01-02,2025-01-02T[14..15]:00:[00..59].[0..9]0#XNYS]",
                "Bracket expansion produces too many intervals (max 1024)",
                Micros.toMicros(2025, 1, 2, 12, 0)
        );
        // The same for a day of a date variable range, $today is 2025-01-02: its calendar cuts the
        // merged minutes 14:00 to 20:59 at the open. A merge from the start of the list would join
        // the first element's minute of 2025-01-01 and move the day's first block below the day's
        // start, where the calendar never reaches it.
        assertTickIntervalWithNow(
                "[{lo=2025-01-01T00:00:00.000000Z, hi=2025-01-01T00:00:59.999999Z},{lo=2025-01-02T14:30:00.000000Z, hi=2025-01-02T20:59:59.999999Z}]",
                "[2025-01-01T00:00:[00..59],$today..$today#XNYS]T[14..20]:[00..59]",
                Micros.toMicros(2025, 1, 2, 12, 0)
        );
    }

    @Test
    public void testDateListElementOverMaxIntervalsAtLastLeafWithCalendar() throws SqlException {
        // The second element's own calendar gives it a merge range of its own, whose unions wait
        // until it grew by the merge threshold (256) since the last one. The outermost bracket of
        // the element unions the range once more after its last leaf, so the element counts its
        // intervals against the cap (1,024) before its calendar runs: 25 days x 41 minutes are
        // 1,025 seconds that never touch, one leaf after the last union by the threshold, although
        // the first element covers them and the calendar keeps only those of the trading days.
        assertTickIntervalErrorWithNow(
                "[2025-01,2025-01-[01..25]T15:[00..40]:00#XNYS]",
                "Bracket expansion produces too many intervals (max 1024)",
                Micros.toMicros(2025, 1, 2, 12, 0)
        );
        // control: 16 days x 8 hours x 8 minutes are 1,024 seconds, at the cap, and the month covers
        // those that the calendar keeps
        assertTickInterval(
                "[{lo=2025-01-01T00:00:00.000000Z, hi=2025-01-31T23:59:59.999999Z}]",
                "[2025-01,2025-01-[01..16]T[15..22]:[00..07]:00#XNYS]"
        );
    }

    @Test
    public void testDateListGlobalFilterWithDuration() throws SqlException {
        // Date list with global exchange filter and duration
        // [2025-01-24,2025-01-27]#XNYS;1h - Fri and Mon
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]",
                "[2025-01-24,2025-01-27]#XNYS;1h"
        );
    }

    @Test
    public void testDateListMixedPerElementAndGlobalExchangeFilter() throws SqlException {
        // Mix of per-element and global exchange filter
        // [2025-01-24#XNYS,2025-02-03]#XHKG
        // Per-element filter is applied first, then global filter intersects with the result:
        // - 2025-01-24#XNYS produces 14:30-21:00 UTC, intersected with XHKG (01:30-04:00, 05:00-08:00 UTC) -> empty
        // - 2025-02-03 (full day), intersected with XHKG -> XHKG hours
        assertTickInterval(
                "[{lo=2025-02-03T01:30:00.000000Z, hi=2025-02-03T03:59:59.999999Z}," +
                        "{lo=2025-02-03T05:00:00.000000Z, hi=2025-02-03T07:59:59.999999Z}]",
                "[2025-01-24#XNYS,2025-02-03]#XHKG"
        );
    }

    @Test
    public void testDateListNestedElementsWithGlobalExchangeFilter() throws SqlException {
        // Nested date list elements with a global exchange filter
        // [2025-01, 2025-01-10]#XNYS: the month element [Jan 1, Jan 31] fully contains
        // the day element [Jan 10, Jan 10]. After the lo-sort inside
        // applyTickCalendarFilter, the LAST interval (Jan 10) has a smaller hi than the
        // month element, so the schedule scan window must use the maximum hi (Jan 31),
        // not the last interval's hi - otherwise all sessions after Jan 10 are dropped.
        // XNYS January 2025 trading days: 2, 3, 6, 7, 8, 10, 13, 14, 15, 16, 17,
        // 21, 22, 23, 24, 27, 28, 29, 30, 31 (closed Jan 9 and Jan 20).
        assertTickInterval(
                "[{lo=2025-01-02T14:30:00.000000Z, hi=2025-01-02T20:59:59.999999Z}," +
                        "{lo=2025-01-03T14:30:00.000000Z, hi=2025-01-03T20:59:59.999999Z}," +
                        "{lo=2025-01-06T14:30:00.000000Z, hi=2025-01-06T20:59:59.999999Z}," +
                        "{lo=2025-01-07T14:30:00.000000Z, hi=2025-01-07T20:59:59.999999Z}," +
                        "{lo=2025-01-08T14:30:00.000000Z, hi=2025-01-08T20:59:59.999999Z}," +
                        "{lo=2025-01-10T14:30:00.000000Z, hi=2025-01-10T20:59:59.999999Z}," +
                        "{lo=2025-01-13T14:30:00.000000Z, hi=2025-01-13T20:59:59.999999Z}," +
                        "{lo=2025-01-14T14:30:00.000000Z, hi=2025-01-14T20:59:59.999999Z}," +
                        "{lo=2025-01-15T14:30:00.000000Z, hi=2025-01-15T20:59:59.999999Z}," +
                        "{lo=2025-01-16T14:30:00.000000Z, hi=2025-01-16T20:59:59.999999Z}," +
                        "{lo=2025-01-17T14:30:00.000000Z, hi=2025-01-17T20:59:59.999999Z}," +
                        "{lo=2025-01-21T14:30:00.000000Z, hi=2025-01-21T20:59:59.999999Z}," +
                        "{lo=2025-01-22T14:30:00.000000Z, hi=2025-01-22T20:59:59.999999Z}," +
                        "{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-23T20:59:59.999999Z}," +
                        "{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}," +
                        "{lo=2025-01-29T14:30:00.000000Z, hi=2025-01-29T20:59:59.999999Z}," +
                        "{lo=2025-01-30T14:30:00.000000Z, hi=2025-01-30T20:59:59.999999Z}," +
                        "{lo=2025-01-31T14:30:00.000000Z, hi=2025-01-31T20:59:59.999999Z}]",
                "[2025-01, 2025-01-10]#XNYS"
        );
    }

    @Test
    public void testDateListNestedElementsWithGlobalExchangeFilterNanos() throws SqlException {
        // Nanos variant of the nested-element case: the month element [Feb 1, Feb 28]
        // contains the day element [Feb 3, Feb 3]. The max-hi query bound (Feb 28 end)
        // must survive the nanos-to-micros ceiling conversion so that all February
        // sessions after Feb 3 stay in the schedule scan window.
        // XNYS February 2025 trading days: 3-7, 10-14, 18-21, 24-28 (closed Feb 17).
        assertTickIntervalNanos(
                "[{lo=2025-02-03T14:30:00.000000000Z, hi=2025-02-03T20:59:59.999999999Z}," +
                        "{lo=2025-02-04T14:30:00.000000000Z, hi=2025-02-04T20:59:59.999999999Z}," +
                        "{lo=2025-02-05T14:30:00.000000000Z, hi=2025-02-05T20:59:59.999999999Z}," +
                        "{lo=2025-02-06T14:30:00.000000000Z, hi=2025-02-06T20:59:59.999999999Z}," +
                        "{lo=2025-02-07T14:30:00.000000000Z, hi=2025-02-07T20:59:59.999999999Z}," +
                        "{lo=2025-02-10T14:30:00.000000000Z, hi=2025-02-10T20:59:59.999999999Z}," +
                        "{lo=2025-02-11T14:30:00.000000000Z, hi=2025-02-11T20:59:59.999999999Z}," +
                        "{lo=2025-02-12T14:30:00.000000000Z, hi=2025-02-12T20:59:59.999999999Z}," +
                        "{lo=2025-02-13T14:30:00.000000000Z, hi=2025-02-13T20:59:59.999999999Z}," +
                        "{lo=2025-02-14T14:30:00.000000000Z, hi=2025-02-14T20:59:59.999999999Z}," +
                        "{lo=2025-02-18T14:30:00.000000000Z, hi=2025-02-18T20:59:59.999999999Z}," +
                        "{lo=2025-02-19T14:30:00.000000000Z, hi=2025-02-19T20:59:59.999999999Z}," +
                        "{lo=2025-02-20T14:30:00.000000000Z, hi=2025-02-20T20:59:59.999999999Z}," +
                        "{lo=2025-02-21T14:30:00.000000000Z, hi=2025-02-21T20:59:59.999999999Z}," +
                        "{lo=2025-02-24T14:30:00.000000000Z, hi=2025-02-24T20:59:59.999999999Z}," +
                        "{lo=2025-02-25T14:30:00.000000000Z, hi=2025-02-25T20:59:59.999999999Z}," +
                        "{lo=2025-02-26T14:30:00.000000000Z, hi=2025-02-26T20:59:59.999999999Z}," +
                        "{lo=2025-02-27T14:30:00.000000000Z, hi=2025-02-27T20:59:59.999999999Z}," +
                        "{lo=2025-02-28T14:30:00.000000000Z, hi=2025-02-28T20:59:59.999999999Z}]",
                "[2025-02, 2025-02-03]#XNYS"
        );
    }

    @Test
    public void testDateListPerElementExchangeFilter() throws SqlException {
        // Per-element exchange filter inside date list
        // [2025-01-24#XNYS,2025-02-03#XHKG] - each element has its own exchange
        // 2025-01-24 (Fri) uses XNYS (single interval), 2025-02-03 (Mon) uses XHKG (two intervals with lunch break)
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-02-03T01:30:00.000000Z, hi=2025-02-03T03:59:59.999999Z}," +
                        "{lo=2025-02-03T05:00:00.000000Z, hi=2025-02-03T07:59:59.999999Z}]",
                "[2025-01-24#XNYS,2025-02-03#XHKG]"
        );
    }

    @Test
    public void testDateListPerElementExchangeFilterFiltersOut() throws SqlException {
        // Per-element exchange filter that filters out the element
        // 2025-01-25 is Saturday (not a trading day for XNYS), 2025-02-03 is Monday (trading day for XHKG)
        assertTickInterval(
                "[{lo=2025-02-03T01:30:00.000000Z, hi=2025-02-03T03:59:59.999999Z}," +
                        "{lo=2025-02-03T05:00:00.000000Z, hi=2025-02-03T07:59:59.999999Z}]",
                "[2025-01-25#XNYS,2025-02-03#XHKG]"
        );
    }

    @Test
    public void testDateListPerElementExchangeFilterWithTimeSuffix() throws SqlException {
        // Per-element exchange filter with time suffix
        // [2025-01-24#XNYS,2025-02-03#XHKG]T03:00
        // 03:00 UTC is within XHKG morning session (02:00-04:00) but outside XNYS hours (14:30-21:00)
        assertTickInterval(
                "[{lo=2025-02-03T03:00:00.000000Z, hi=2025-02-03T03:00:59.999999Z}]",
                "[2025-01-24#XNYS,2025-02-03#XHKG]T03:00"
        );
    }

    @Test
    public void testDateListPerElementTimeWithGlobalTimeSuffix() throws SqlException {
        // Date list with per-element time and global time suffix
        // [2025-01-24T15:00,2025-01-27]T16:00#XNYS
        // Element with time (15:00) keeps its time, element without (Jan 27) uses global (16:00)
        assertTickInterval(
                "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:59.999999Z}," +
                        "{lo=2025-01-27T16:00:00.000000Z, hi=2025-01-27T16:00:59.999999Z}]",
                "[2025-01-24T15:00,2025-01-27]T16:00#XNYS"
        );
    }

    @Test
    public void testDateListWithBracketExpansionAndGlobalExchangeFilter() throws SqlException {
        // Date list with bracket expansion AND global exchange filter
        // [2025-01-[24..28],2025-01-31]#XNYS should expand Jan 24-28 and Jan 31, then apply XNYS
        // Trading days: Jan 24 (Fri), Jan 27 (Mon), Jan 28 (Tue), Jan 31 (Fri)
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}," +
                        "{lo=2025-01-31T14:30:00.000000Z, hi=2025-01-31T20:59:59.999999Z}]",
                "[2025-01-[24..28],2025-01-31]#XNYS"
        );
    }

    @Test
    public void testDateListWithGlobalTimezoneAndExchangeFilter() throws SqlException {
        // Date list with NYSE timezone (EST = -05:00) and exchange filter
        // [2025-01-24,2025-01-27]@-05:00#XNYS
        // Jan 24 in -05:00 = [2025-01-24T05:00:00Z, 2025-01-25T04:59:59.999999Z]
        // Jan 27 in -05:00 = [2025-01-27T05:00:00Z, 2025-01-28T04:59:59.999999Z]
        // XNYS Jan 24 (Fri): 14:30-21:00 UTC -> [14:30, 20:59:59.999999]
        // Jan 25 (Sat) - no trading
        // XNYS Jan 27 (Mon): 14:30-21:00 UTC -> [14:30, 20:59:59.999999]
        // Jan 28 (Tue) - overlaps but query ends at 04:59:59.999999, so no intersection
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}]",
                "[2025-01-24,2025-01-27]@-05:00#XNYS"
        );
    }

    @Test
    public void testDateListWithSpacesAndExchangeFilter() throws SqlException {
        // Date list with spaces around comma
        // [2025-01-24, 2025-01-27]#XNYS - note the space after comma
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}]",
                "[2025-01-24, 2025-01-27]#XNYS"
        );
    }

    @Test
    public void testDateListWithTimeSuffixAndGlobalExchangeFilter() throws SqlException {
        // Date list with time suffix + global exchange filter
        // The time suffix restricts the interval, then exchange filter applies
        // [2025-01-24,2025-01-27]T15:00#XNYS
        // 15:00 UTC is within XNYS trading hours (14:30-21:00 UTC)
        assertTickInterval(
                "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:59.999999Z}," +
                        "{lo=2025-01-27T15:00:00.000000Z, hi=2025-01-27T15:00:59.999999Z}]",
                "[2025-01-24,2025-01-27]T15:00#XNYS"
        );
    }

    @Test
    public void testDateVariableMixedWithExchangeFilters() throws SqlException {
        // Mix date variable with fixed date, each with different exchange filter
        // [$today#XNYS,2025-02-03#XHKG] with now = 2025-01-24 (Friday, trading day)
        // $today resolves to 2025-01-24, XNYS hours: 14:30-20:59:59.999999
        // 2025-02-03 XHKG: two sessions (01:30-03:59:59.999999, 05:00-07:59:59.999999)
        long nowTimestamp = Micros.toMicros(2025, 1, 24, 12, 0);
        assertTickIntervalWithNow(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-02-03T01:30:00.000000Z, hi=2025-02-03T03:59:59.999999Z}," +
                        "{lo=2025-02-03T05:00:00.000000Z, hi=2025-02-03T07:59:59.999999Z}]",
                "[$today#XNYS,2025-02-03#XHKG]",
                nowTimestamp
        );
    }

    @Test
    public void testDateVariableRangeAddingNoIntervalWithTickCalendar() throws SqlException {
        // A date variable range that adds no interval, one that starts after it ends, without the
        // range order check, or a range of business days that holds no business day, takes the
        // tick calendar of its element for one, as a day of the range does. A timezone before the
        // calendar ends at its '#'. 2025-01-28 is a Tuesday, and 2025-01-25 a Saturday.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final long tuesday = driver.parseFloorLiteral("2025-01-28T10:00:00.000000Z");
            final long saturday = driver.parseFloorLiteral("2025-01-25T10:00:00.000000Z");
            final String zoneError = "error: invalid timezone: Bogus/Zone";
            Assert.assertEquals(context, "error: Invalid date range: start is after end", parseTickExpr(driver, "[$tomorrow..$today@Bogus/Zone#XNYS]", tuesday));
            for (int checks : new int[]{IntervalUtils.TICK_CHECK_INTERVAL_LIMIT, 0}) {
                Assert.assertEquals(context, "[]", parseTickExpr(driver, "[$tomorrow..$today#XNYS]", tuesday, checks));
                Assert.assertEquals(context, "[]", parseTickExpr(driver, "[$tomorrow..$today@UTC#XNYS]", tuesday, checks));
                Assert.assertEquals(context, zoneError, parseTickExpr(driver, "[$tomorrow..$today@Bogus/Zone#XNYS]", tuesday, checks));
            }
            for (int checks : new int[]{IntervalUtils.TICK_CHECK_ALL, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT, 0}) {
                Assert.assertEquals(context, "[]", parseTickExpr(driver, "[$today..$today + 0bd#XNYS]", saturday, checks));
                Assert.assertEquals(context, "[]", parseTickExpr(driver, "[$today..$today + 0bd@UTC#XNYS]", saturday, checks));
                Assert.assertEquals(context, zoneError, parseTickExpr(driver, "[$today..$today + 0bd@Bogus/Zone#XNYS]", saturday, checks));
            }
            // the compiled form parses an element with a tick calendar of its own on every
            // evaluation, and fails as the SQL that holds it is validated
            for (String expression : new String[]{"[$tomorrow..$today@Bogus/Zone#XNYS]", "[$today..$today + 0bd@Bogus/Zone#XNYS]"}) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
                    Assert.assertTrue(expression + context, compiled.isParsedOnEvaluation());
                    try {
                        compiled.validate(expression.contains("bd") ? saturday : tuesday);
                        Assert.fail("validate should fail: " + expression + context);
                    } catch (SqlException e) {
                        Assert.assertEquals(expression + context, zoneError, "error: " + e.getFlyweightMessage());
                    }
                }
            }
            // the same ranges where they add intervals: the trading sessions of the Tuesday and of
            // the Wednesday from 14:30 to 21:00Z
            final String sessions = "[{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z},{lo=2025-01-29T14:30:00.000000Z, hi=2025-01-29T20:59:59.999999Z}]";
            Assert.assertEquals(
                    context,
                    ColumnType.isTimestampNano(timestampType) ? sessions.replace("00Z", "00000Z").replace("99Z", "99999Z") : sessions,
                    parseTickExpr(driver, "[$today..$tomorrow#XNYS]", tuesday)
            );
            Assert.assertEquals(context, zoneError, parseTickExpr(driver, "[$today..$tomorrow@Bogus/Zone#XNYS]", tuesday));
            Assert.assertEquals(context, zoneError, parseTickExpr(driver, "[$today..$today + 0bd@Bogus/Zone#XNYS]", tuesday));
        }
    }

    @Test
    public void testDateVariableRangeElementCalendarMatchesListCalendarFuzz() throws SqlException {
        // A date variable range of either kind with a timezone and a tick calendar of its element
        // selects, among other elements, what the range selects alone with the same suffix on the
        // list, see TickExprTest.ElementSuffixChecker. A range of days runs the tick calendar of
        // its element on each of its days, and takes no negative duration here.
        // questdb.fuzz.tickExpressions sets the number of expressions.
        final int expressionCount = Integer.getInteger("questdb.fuzz.tickExpressions", 1_000);
        final String[] nows = {
                "2025-01-24T15:30:00.000000Z", // a Friday, in the XNYS session
                "2025-01-24T03:00:00.000000Z", // a Friday, in the morning XHKG session
                "2025-01-27T04:30:00.000000Z", // a Monday, in the XHKG lunch break
                "2025-01-20T15:00:00.000000Z", // a Monday that XNYS closes for
                "2025-01-25T12:00:00.000000Z", // a Saturday
                "2025-01-26T23:30:00.000000Z", // half an hour before a Monday
                "2025-03-10T14:00:00.000000Z" // the Monday after New York moves to summer time
        };
        final String[] calendars = {"", "#XNYS", "#XHKG", "#xnys"};
        final String[] dayRangeDurations = {"", ";1h", ";30m", ";0s", ";1d"};
        final String[] pointRangeDurations = {"", ";1h", ";30m", ";0s", ";-30m", ";1d"};
        final Rnd rnd = TestUtils.generateRandom(LOG);
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TickExprTest.ElementSuffixChecker checker = new TickExprTest.ElementSuffixChecker(
                    ColumnType.getTimestampDriver(timestampType),
                    configuration,
                    calendars,
                    dayRangeDurations,
                    pointRangeDurations,
                    nows
            );
            for (int i = 0; i < expressionCount; i++) {
                checker.check(rnd);
            }
            checker.log("tick calendar");
            if (expressionCount >= 1_000) {
                checker.assertEveryShape();
                // a tick calendar after a timezone that reads as another zone, or fails, where it
                // runs on into the tick calendar, such as UTC+05 or Z
                Assert.assertTrue(checker.zoneBeforeSuffixCount > 0);
            }
        }
    }

    @Test
    public void testDateVariableRangeElementZoneBeforeCalendar() throws SqlException {
        // The timezone of a date variable range element ends at the tick calendar of the element,
        // as the one of a single element and the one of the list do, so UTC-05 is an offset rather
        // than UTC, and one that does not parse fails without the calendar in its text. On Friday
        // 2025-01-24 XNYS trades from 14:30 to 21:00Z.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral("2025-01-24T15:30:00.000000Z");
            // 13:30 to 15:30 at -05:00 is 18:30 to 20:30Z
            final String evening = forTimestampType("[{lo=2025-01-24T18:30:00.000000Z, hi=2025-01-24T20:30:00.000000Z}]", timestampType);
            Assert.assertEquals(evening, parseTickExpr(driver, "[$now - 2h..$now]@UTC-05#XNYS", friday));
            assertParsedAtEveryCheckLevel(driver, "[$now - 2h..$now@UTC-05#XNYS]", friday, evening);
            assertCompiledParsesOnEvaluation(driver, "[$now - 2h..$now@UTC-05#XNYS]", friday, evening);
            // 10:00 at -05:00 is 15:00Z, and the duration ends the minute an hour later
            final String ten = forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]", timestampType);
            Assert.assertEquals(ten, parseTickExpr(driver, "[$today@UTC-05#XNYS]T10:00;1h", friday));
            Assert.assertEquals(ten, parseTickExpr(driver, "[$today..$today]T10:00@UTC-05#XNYS;1h", friday));
            assertParsedAtEveryCheckLevel(driver, "[$today..$today@UTC-05#XNYS]T10:00;1h", friday, ten);
            assertCompiledParsesOnEvaluation(driver, "[$today..$today@UTC-05#XNYS]T10:00;1h", friday, ten);
            // a range that starts after it ends
            Assert.assertEquals("error: Invalid date range: start is after end", parseTickExpr(driver, "[$now..$now - 1h@Bogus/Zone#XNYS]", friday));
            for (int checks : new int[]{IntervalUtils.TICK_CHECK_INTERVAL_LIMIT, 0}) {
                Assert.assertEquals("error: invalid timezone: Bogus/Zone", parseTickExpr(driver, "[$now..$now - 1h@Bogus/Zone#XNYS]", friday, checks));
                Assert.assertEquals("[]", parseTickExpr(driver, "[$now..$now - 1h#XNYS]", friday, checks));
                Assert.assertEquals("[]", parseTickExpr(driver, "[$now..$now - 1h@UTC-05#XNYS]", friday, checks));
            }
        }
    }

    @Test
    public void testDateVariableRangeWithExchangeFilter() throws SqlException {
        // $today..$today+10d with exchange filter, now = 2025-01-24 (Friday)
        // Range: Jan 24 to Feb 3 (11 days)
        // Trading days: Jan 24(Fri), 27(Mon), 28(Tue), 29(Wed), 30(Thu), 31(Fri), Feb 3(Mon) = 7
        long nowTimestamp = Micros.toMicros(2025, 1, 24, 12, 0);
        assertTickIntervalWithNow(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}," +
                        "{lo=2025-01-29T14:30:00.000000Z, hi=2025-01-29T20:59:59.999999Z}," +
                        "{lo=2025-01-30T14:30:00.000000Z, hi=2025-01-30T20:59:59.999999Z}," +
                        "{lo=2025-01-31T14:30:00.000000Z, hi=2025-01-31T20:59:59.999999Z}," +
                        "{lo=2025-02-03T14:30:00.000000Z, hi=2025-02-03T20:59:59.999999Z}]",
                "[$today..$today+10d]#XNYS",
                nowTimestamp
        );
    }

    @Test
    public void testDateVariableRangeWithPerElementExchangeFilter() throws SqlException {
        // Per-element exchange filter on a date variable range (inside brackets)
        // [$today..$today+10d#XNYS] with now = 2025-01-24 (Friday)
        long nowTimestamp = Micros.toMicros(2025, 1, 24, 12, 0);
        assertTickIntervalWithNow(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}," +
                        "{lo=2025-01-29T14:30:00.000000Z, hi=2025-01-29T20:59:59.999999Z}," +
                        "{lo=2025-01-30T14:30:00.000000Z, hi=2025-01-30T20:59:59.999999Z}," +
                        "{lo=2025-01-31T14:30:00.000000Z, hi=2025-01-31T20:59:59.999999Z}," +
                        "{lo=2025-02-03T14:30:00.000000Z, hi=2025-02-03T20:59:59.999999Z}]",
                "[$today..$today+10d#XNYS]",
                nowTimestamp
        );
    }

    @Test
    public void testDateVariableRangeWithTickCalendarLazyFlush() throws SqlException {
        // Date variable ranges with a list tick calendar lazily flush raw range intervals through
        // the calendar (and any monotone forward fixed duration) when the raw count exceeds the
        // interval limit, keeping compiled IR, bind-variable parseTickExpr(), and bare range
        // spellings identical across TIMESTAMP and TIMESTAMP_NS.
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final ZoneId nyZone = ZoneId.of("America/New_York");
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);

        // Multi-year weekday schedule (2022-2025, 14:30-21:00 UTC) for testing > 1,024 raw days
        // with a single time slot per day.
        final LongList multiYearSchedule = new LongList();
        for (LocalDate d = LocalDate.of(2022, 1, 1); !d.isAfter(LocalDate.of(2025, 12, 31)); d = d.plusDays(1)) {
            if (d.getDayOfWeek() != DayOfWeek.SATURDAY && d.getDayOfWeek() != DayOfWeek.SUNDAY) {
                final long dayStart = d.toEpochDay() * Micros.DAY_MICROS;
                multiYearSchedule.add(
                        dayStart + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS,
                        dayStart + 21 * Micros.HOUR_MICROS - 1
                );
            }
        }
        final CairoConfiguration multiYearConfig = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            private final FactoryProvider fp = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> exchange -> Chars.equalsIgnoreCase("XMULTI", exchange) ? multiYearSchedule : CALENDARS.getSchedule(exchange);
                }
            };

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return fp;
            }
        };

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final long yearEnd = driver.parseFloorLiteral("2025-12-31T12:00:00.000000Z");
            final LongList xnysSessions = sessions(driver, "XNYS");
            final long oneMinMinusTick = driver.fromMinutes(1) - 1;

            // 1. 1-year 3-slot named-zone range: 1,098 raw slots (> 1,024) -> 747 kept slots
            //    (250 XNYS sessions * 3 slots minus the 3 early-close days at 13:00 NY, <= 1,024),
            //    succeeding both WITHOUT duration and WITH ';30m'.
            final LongList expectedNoDur = new LongList();
            final LongList expected30m = new LongList();
            final int[][] nyTimes = {{9, 30}, {12, 0}, {15, 30}};
            for (LocalDate day = LocalDate.of(2024, 12, 31); !day.isAfter(LocalDate.of(2025, 12, 31)); day = day.plusDays(1)) {
                for (int[] hm : nyTimes) {
                    final long lo = driver.fromSeconds(day.atTime(hm[0], hm[1]).atZone(nyZone).toEpochSecond());
                    expectedNoDur.add(lo, lo + oneMinMinusTick);
                }
            }
            final LongList keptNoDur = union(intersect(union(expectedNoDur), xnysSessions));
            Assert.assertEquals(context, 747, keptNoDur.size() / 2);
            for (int i = 0, n = keptNoDur.size(); i < n; i += 2) {
                expected30m.add(keptNoDur.getQuick(i), keptNoDur.getQuick(i + 1) + driver.fromMinutes(30));
            }
            final String expectedNoDurStr = intervalToString(driver, keptNoDur);
            final String expected30mStr = intervalToString(driver, union(expected30m));

            final String oneYearNoDur = "[$today-1y..$today]T[09:30,12:00,15:30]@America/New_York#XNYS";
            final String oneYear30m = "[$today-1y..$today]T[09:30,12:00,15:30]@America/New_York#XNYS;30m";
            assertCompiledStaticDate(configuration, driver, oneYearNoDur, yearEnd, expectedNoDurStr, true);
            assertCompiledStaticDate(configuration, driver, oneYear30m, yearEnd, expected30mStr, true);
            if (timestampType == ColumnType.TIMESTAMP_MICRO) {
                // Zero-delta cancelling duration enters applyMonotoneForwardFixedDuration() loop
                // (maxSafeTimestamp < Long.MAX_VALUE) and preserves all 747 intervals when it fits.
                assertCompiledStaticDate(configuration, driver, oneYearNoDur + ";100_000d-100_000d", yearEnd, expectedNoDurStr, true);
            }
            assertBareDateVariableMatchesDateList(driver, "$today-1y..$todayT[09:30,12:00,15:30]@America/New_York#XNYS", yearEnd, expectedNoDurStr);
            assertBareDateVariableMatchesDateList(driver, "$today-1y..$todayT[09:30,12:00,15:30]@America/New_York#XNYS;30m", yearEnd, expected30mStr);

            // 2. Multi-year single-slot range: 1,201 raw days (> 1,024) -> ~858 trading days (<= 1,024)
            //    succeeds with and without duration, while 1,501 raw days (~1,072 trading days > 1,024) fails.
            final String multiYear30m = "[$today-1200d..$today]T15:00#XMULTI;30m";
            final String multiYearNoDur = "[$today-1200d..$today]T15:00#XMULTI";
            final String multiYearBare = "$today-1200d..$todayT15:00#XMULTI;30m";
            final String multiYearParsed30m = parseTickExpr(multiYearConfig, driver, multiYear30m, yearEnd, IntervalUtils.TICK_CHECK_ALL);
            final String multiYearParsedNoDur = parseTickExpr(multiYearConfig, driver, multiYearNoDur, yearEnd, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertFalse(context, multiYearParsed30m.startsWith("error:"));
            Assert.assertEquals(context, multiYearParsed30m, parseTickExpr(multiYearConfig, driver, multiYearBare, yearEnd, IntervalUtils.TICK_CHECK_ALL));
            assertCompiledStaticDate(multiYearConfig, driver, multiYear30m, yearEnd, multiYearParsed30m, true);
            assertCompiledStaticDate(multiYearConfig, driver, multiYearNoDur, yearEnd, multiYearParsedNoDur, true);
            final String multiYearOverCap = "[$today-1500d..$today]T15:00#XMULTI;30m";
            final String rangeError1024 = "error: Date range expansion produces too many intervals (max 1024)";
            assertCompiledStaticDateFails(multiYearConfig, driver, multiYearOverCap, yearEnd, false, rangeError1024);
            Assert.assertEquals(context, rangeError1024, parseTickExpr(multiYearConfig, driver, multiYearOverCap, yearEnd, IntervalUtils.TICK_CHECK_ALL));

            // 3. Numeric brackets on zoneless and zoned date-variable ranges do not falsely trip
            //    mid-day Bracket expansion when each day fits the cap, while single-day > 1,024
            //    bracket explosion still fails with Bracket expansion.
            final String numericZoneless = "$today-365d..$todayT[14..20]:[30]#XNYS;1h";
            final String timeListZoneless = "$today-365d..$todayT[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
            final String expectedNumericZoneless = parseTickExpr(driver, timeListZoneless, yearEnd);
            Assert.assertEquals(context, expectedNumericZoneless, parseTickExpr(driver, numericZoneless, yearEnd));
            assertCompiledStaticDate(configuration, driver, toDateList(numericZoneless), yearEnd, expectedNumericZoneless, true, true);

            final String numericZoned = "[$today-365d..$today]T[09..15]:[00,30]@America/New_York#XNYS;30m";
            final String numericZonedParsed = parseTickExpr(driver, numericZoned, yearEnd);
            Assert.assertFalse(context, numericZonedParsed.startsWith("error:"));
            assertCompiledStaticDate(configuration, driver, numericZoned, yearEnd, numericZonedParsed, true, true);

            final String singleDayExplosion = "$today-2d..$todayT[00..12]:[00..59]:[00,30]#XNYS;30s";
            Assert.assertEquals(
                    context,
                    "error: Bracket expansion produces too many intervals (max 1024)",
                    parseTickExpr(driver, singleDayExplosion, yearEnd)
            );

            // 4. Touching 24h sessions across multiple batch flushes fold into one contiguous interval.
            final long jan31 = driver.parseFloorLiteral("2025-01-31T12:00:00.000000Z");
            final String touching24h = "[$today-30d..$today]T[00:00,06:00,12:00,18:00]#X24H;6h";
            final String expectedTouching = expectedIntervals(
                    timestampType,
                    "2025-01-01T00:00:00.000000", "2025-02-01T00:00:59.999999"
            );
            assertCompiledStaticDate(smallLimits, driver, touching24h, jan31, expectedTouching, true);

            // 5. Exact 1-tick adjacency coalescing (lo == prevHi + 1) in applyMonotoneForwardFixedDuration():
            //    1-minute hourly slots + ';59m' and 1-second 30-second slots + ';29s' touch the next slot
            //    with zero overlap and must coalesce across prefix and tail flushes, while 1 tick shorter
            //    (lo == prevHi + 2) must stay disjoint and trip the cap.
            final long fiftyNineMin = driver.fromMinutes(59);
            final long[] hourlyOffsets = {
                    driver.fromHours(14) + driver.fromMinutes(30),
                    driver.fromHours(15) + driver.fromMinutes(30),
                    driver.fromHours(16) + driver.fromMinutes(30),
                    driver.fromHours(17) + driver.fromMinutes(30),
                    driver.fromHours(18) + driver.fromMinutes(30),
                    driver.fromHours(19) + driver.fromMinutes(30),
                    driver.fromHours(20) + driver.fromMinutes(30)
            };
            final long jan11Start = driver.parseFloorLiteral("2025-01-11T00:00:00.000000Z");
            final long jan31End = driver.parseFloorLiteral("2025-02-01T00:00:00.000000Z") - 1;
            final LongList expected59m = new LongList();
            final LongList expectedJan59m = new LongList();
            for (int i = 0, n = xnysSessions.size(); i < n; i += 2) {
                final long sLo = xnysSessions.getQuick(i);
                final long sHi = xnysSessions.getQuick(i + 1);
                final long dayStart = driver.startOfDay(sLo, 0);
                for (long offset : hourlyOffsets) {
                    final long lo = Math.max(dayStart + offset, sLo);
                    final long hi = Math.min(dayStart + offset + oneMinMinusTick, sHi);
                    if (lo <= hi) {
                        expected59m.add(lo, hi + fiftyNineMin);
                        if (lo >= jan11Start && hi <= jan31End) {
                            expectedJan59m.add(lo, hi + fiftyNineMin);
                        }
                    }
                }
            }
            final LongList merged59m = union(expected59m);
            Assert.assertEquals(context, 250, merged59m.size() / 2);
            final String expected59mStr = intervalToString(driver, merged59m);
            final LongList mergedJan59m = union(expectedJan59m);
            Assert.assertEquals(context, 14, mergedJan59m.size() / 2);
            final String expectedJan59mStr = intervalToString(driver, mergedJan59m);

            final String yearHourly59m = "[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;59m";
            assertCompiledStaticDate(configuration, driver, yearHourly59m, yearEnd, expected59mStr, true);
            assertBareDateVariableMatchesDateList(driver, "$today-365d..$todayT[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;59m", yearEnd, expected59mStr);

            final String janHourly59m = "[$today-20d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;59m";
            assertCompiledStaticDate(smallLimits, driver, janHourly59m, jan31, expectedJan59mStr, true);

            final String oneTickShortSuffix = timestampType == ColumnType.TIMESTAMP_NANO ? ";59m-1n" : ";59m-1u";
            final String janHourlyShortGap = "[$today-20d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS" + oneTickShortSuffix;
            final String rangeError16 = "error: Date range expansion produces too many intervals (max 16)";
            assertCompiledStaticDateFails(smallLimits, driver, janHourlyShortGap, jan31, false, rangeError16);
            Assert.assertEquals(context, rangeError16, parseTickExpr(smallLimits, driver, janHourlyShortGap, jan31, IntervalUtils.TICK_CHECK_ALL));

            final long oneSecMinusTick = driver.fromSeconds(1) - 1;
            final long twentyNineSec = driver.fromSeconds(29);
            final long range200Start = driver.parseFloorLiteral("2025-06-14T00:00:00.000000Z");
            final LongList expected29sIr = new LongList();
            for (int i = 0, n = xnysSessions.size(); i < n; i += 2) {
                final long sLo = xnysSessions.getQuick(i);
                final long sHi = xnysSessions.getQuick(i + 1);
                if (sHi < range200Start) {
                    continue;
                }
                final long dayStart = driver.startOfDay(sLo, 0);
                for (int slot = 0; slot < 8; slot++) {
                    final long offset = driver.fromHours(14) + driver.fromMinutes(30) + slot * driver.fromSeconds(30);
                    final long lo = Math.max(dayStart + offset, sLo);
                    final long hi = Math.min(dayStart + offset + oneSecMinusTick, sHi);
                    if (lo <= hi) {
                        expected29sIr.add(lo, hi + twentyNineSec);
                    }
                }
            }
            final LongList merged29sIr = union(expected29sIr);
            Assert.assertEquals(context, 138, merged29sIr.size() / 2);
            final String expr29sIr = "[$today-200d..$today]T[14:30:00,14:30:30,14:31:00,14:31:30,14:32:00,14:32:30,14:33:00,14:33:30]#XNYS;29s";
            assertCompiledStaticDate(configuration, driver, expr29sIr, yearEnd, intervalToString(driver, merged29sIr), true, false);

            // 3 days x 720 30-second slots = 2,160 raw slots; the prefix flush receives 1,440 kept
            // slots (> 1,024) and must coalesce each day down to 1 interval under default max 1024.
            final String expr29sPrefixCap = "[$today-2d..$today]T[15..20]:[00..59]:[00,30]#XNYS;29s";
            final String expected29sPrefixCap = expectedIntervals(
                    timestampType,
                    "2025-12-29T15:00:00.000000", "2025-12-29T20:59:59.999999",
                    "2025-12-30T15:00:00.000000", "2025-12-30T20:59:59.999999",
                    "2025-12-31T15:00:00.000000", "2025-12-31T20:59:59.999999"
            );
            assertCompiledStaticDate(configuration, driver, expr29sPrefixCap, yearEnd, expected29sPrefixCap, true, true);
        }
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testDateVariableRangeWithTickCalendarLazyFlushEdgeCases() throws SqlException {
        // Verifies duration eligibility, element order independence, caller out[] rollback on
        // overflow/error, maxPrefix intermediate overflow, lenient mode, maxExpandedLeaves, and
        // circuit breaker interruption when lazy calendar range flushing activates.
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final long yearEnd = driver.parseFloorLiteral("2025-12-31T12:00:00.000000Z");
            final long jan31 = driver.parseFloorLiteral("2025-01-31T12:00:00.000000Z");

            // 1. Zero, compound monotone (early-eligible), negative, compound non-monotone, and
            //    calendar-unit durations (not early-eligible) all preserve exact semantics.
            final String baseNoDur = "[$today-1y..$today]T[09:30,12:00,15:30]@America/New_York#XNYS";
            final String expectedNoDur = parseTickExpr(driver, baseNoDur, yearEnd);
            assertCompiledStaticDate(configuration, driver, baseNoDur + ";0h", yearEnd, expectedNoDur, true);

            final String hourly1h = "[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
            final String expectedHourly1h = parseTickExpr(driver, hourly1h, yearEnd);
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;2h-1h",
                    yearEnd,
                    expectedHourly1h,
                    true
            );

            // Non-early durations still benefit from calendar intersection dropping non-session slots.
            assertCompiledStaticDate(
                    configuration,
                    driver,
                    "[$today-200d..$today]T[09:00,09:30,10:00,10:30,11:00,11:30,12:00]#XNYS;-30m",
                    yearEnd,
                    "[]",
                    true
            );
            for (String suffix : new String[]{";-30m", ";-1h+2h", ";1M"}) {
                final String expr = baseNoDur + suffix;
                final String parsed = parseTickExpr(driver, expr, yearEnd);
                Assert.assertFalse(expr + context, parsed.startsWith("error:"));
                assertCompiledStaticDate(configuration, driver, expr, yearEnd, parsed, true);
            }
            // Non-early ';1M' keeps 1,741 post-calendar slots before duration -> still fails over cap.
            final String nonEarlyOverCap = "[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1M";
            final String rangeError1024 = "error: Date range expansion produces too many intervals (max 1024)";
            assertCompiledStaticDateFails(configuration, driver, nonEarlyOverCap, yearEnd, false, rangeError1024);
            Assert.assertEquals(context, rangeError1024, parseTickExpr(driver, nonEarlyOverCap, yearEnd));

            // 2. Multiple overlapping/out-of-order ranges with static dates before, between, and after
            //    (Jan 11..31 has 14 XNYS trading days <= 16, while raw slots exceed 16 across ranges).
            //    Test regular IR (single time with static dates, and multi-slot without static dates)
            //    as well as parse-on-evaluation (static dates + time list).
            final String mixedSingleTimeA = "[2025-01-24, $today-10d..$today, 2025-01-27, $today-20d..$today-8d]T15:00#XNYS;1h";
            final String mixedSingleTimeB = "[$today-20d..$today-8d, 2025-01-27, $today-10d..$today, 2025-01-24]T15:00#XNYS;1h";
            final String expectedSingleTime = parseTickExpr(smallLimits, driver, mixedSingleTimeA, jan31, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertFalse(context, expectedSingleTime.startsWith("error:"));
            assertCompiledStaticDate(smallLimits, driver, mixedSingleTimeA, jan31, expectedSingleTime, true, false);
            assertCompiledStaticDate(smallLimits, driver, mixedSingleTimeB, jan31, expectedSingleTime, true, false);

            final String multiRangeIrA = "[$today-10d..$today, $today-20d..$today-8d]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
            final String multiRangeIrB = "[$today-20d..$today-8d, $today-10d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
            final String expectedMultiRange = parseTickExpr(smallLimits, driver, multiRangeIrA, jan31, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertFalse(context, expectedMultiRange.startsWith("error:"));
            assertCompiledStaticDate(smallLimits, driver, multiRangeIrA, jan31, expectedMultiRange, true, false);
            assertCompiledStaticDate(smallLimits, driver, multiRangeIrB, jan31, expectedMultiRange, true, false);

            final String mixedParseA = "[2025-01-24, $today-10d..$today, 2025-01-20, $today-20d..$today-8d, 2025-01-27]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
            final String mixedParseB = "[$today-20d..$today-8d, 2025-01-27, $today-10d..$today, 2025-01-20, 2025-01-24]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;1h";
            assertCompiledStaticDate(smallLimits, driver, mixedParseA, jan31, expectedMultiRange, true, true);
            assertCompiledStaticDate(smallLimits, driver, mixedParseB, jan31, expectedMultiRange, true, true);

            // 3. Pre-existing caller intervals in out[] are preserved on both success and over-cap error.
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, hourly1h, 0, hourly1h.length(), 7)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                compiled.evaluate(out, yearEnd);
                Assert.assertEquals(context, 1L, out.getQuick(0));
                Assert.assertEquals(context, 2L, out.getQuick(1));
                Assert.assertEquals(context, 2 + 2 * 250, out.size());
            }
            final String overCapExpr = "[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#X24H;1m";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, overCapExpr, 0, overCapExpr.length(), 9)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                try {
                    compiled.evaluate(out, yearEnd);
                    Assert.fail("expected over-cap error" + context);
                } catch (CairoException e) {
                    Assert.assertEquals(context, 9, e.getPosition());
                    Assert.assertEquals(context, 2, out.size());
                    Assert.assertEquals(context, 1L, out.getQuick(0));
                    Assert.assertEquals(context, 2L, out.getQuick(1));
                }
            }

            // 4. Lenient mode succeeds without throwing even when post-calendar intervals exceed maxIntervals.
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, overCapExpr, 0, overCapExpr.length(), 0)) {
                final LongList out = new LongList();
                compiled.init(null, tickContext(yearEnd, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                compiled.evaluate(out);
                Assert.assertTrue(context, out.size() / 2 > 16);
            }

            // 5. Circuit breaker interruption rolls back out[] cleanly during lazy calendar range flush.
            final SqlExecutionCircuitBreaker tripped = (SqlExecutionCircuitBreaker) Proxy.newProxyInstance(
                    SqlExecutionCircuitBreaker.class.getClassLoader(),
                    new Class<?>[]{SqlExecutionCircuitBreaker.class},
                    (proxy, method, args) -> {
                        if (method.getName().startsWith("statefulThrowExceptionIfTripped")) {
                            throw CairoException.queryCancelled();
                        }
                        if ("checkIfTripped".equals(method.getName())) {
                            return true;
                        }
                        if ("getState".equals(method.getName())) {
                            return SqlExecutionCircuitBreaker.STATE_CANCELLED;
                        }
                        final Class<?> rt = method.getReturnType();
                        if (rt == boolean.class) {
                            return false;
                        }
                        if (rt == int.class) {
                            return 0;
                        }
                        if (rt == long.class) {
                            return -1L;
                        }
                        return null;
                    }
            );
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, hourly1h, 0, hourly1h.length(), 0)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                try {
                    compiled.init(null, tickContext(yearEnd, tripped, false));
                    compiled.evaluate(out);
                    Assert.fail("expected cancellation" + context);
                } catch (CairoException e) {
                    Assert.assertTrue(context, e.isInterruption());
                    Assert.assertEquals(context, 2, out.size());
                    Assert.assertEquals(context, 1L, out.getQuick(0));
                    Assert.assertEquals(context, 2L, out.getQuick(1));
                }
            }
            {
                final LongList out = new LongList();
                out.add(1L, 2L);
                try {
                    IntervalUtils.parseTickExpr(driver, configuration, hourly1h, 0, hourly1h.length(), 0, out, new StringSink(), yearEnd, IntervalUtils.TICK_CHECK_ALL, tripped);
                    Assert.fail("expected cancellation in parseTickExpr" + context);
                } catch (CairoException e) {
                    Assert.assertTrue(context, e.isInterruption());
                    Assert.assertEquals(context, 2, out.size());
                    Assert.assertEquals(context, 1L, out.getQuick(0));
                    Assert.assertEquals(context, 2L, out.getQuick(1));
                }
            }
        }

        // 6. Intermediate maxPrefix overflow (';24h-2h' in TIMESTAMP_NS where net hi + 22h fits
        //    below Long.MAX_VALUE = 2262-04-11T23:47:16.854775807Z, but intermediate hi + 24h
        //    overflows) rolls back out[] cleanly in both compiled IR and bind-variable parse, and
        //    returns empty in lenient mode.
        final TimestampDriver nanos = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        final long maxWholeDayNanos = nanos.parseFloorLiteral("2262-04-10T00:00:00.000000000Z");
        final long maxWholeDayMicros = Micros.toMicros(2262, 4, 10, 0, 0);
        final LongList nearMaxSchedule = new LongList();
        for (int i = 19; i >= 0; i--) {
            final long d = maxWholeDayMicros - i * Micros.DAY_MICROS;
            nearMaxSchedule.add(d, d + Micros.DAY_MICROS - 1);
        }
        final CairoConfiguration nearMaxConfig = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            private final FactoryProvider fp = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> exchange -> Chars.equalsIgnoreCase("XMAX", exchange) ? nearMaxSchedule : null;
                }
            };

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return fp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 8;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 16;
            }
        };
        final String overflowMaxPrefix = "[$today-19d..$today]T[00:00,12:00,23:59]#XMAX;24h-2h";
        final String fitsNetDelta = "[$today-19d..$today]T[00:00,12:00,23:59]#XMAX;22h";
        final String fitsResult = parseTickExpr(nearMaxConfig, nanos, fitsNetDelta, maxWholeDayNanos, IntervalUtils.TICK_CHECK_ALL);
        Assert.assertFalse(fitsResult.startsWith("error:"));
        assertCompiledStaticDate(nearMaxConfig, nanos, fitsNetDelta, maxWholeDayNanos, fitsResult, true);

        final String overflowMsg = "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]";
        // Test both tail-batch overflow (single range) and post-loop tail overflow (trailing element
        // after a lazily flushed range prefix).
        final String overflowPostLoopTail = "[$today-19d..$today-1d, $today]T[00:00,12:00,23:59]#XMAX;24h-2h";
        for (String overflowExpr : new String[]{overflowMaxPrefix, overflowPostLoopTail}) {
            Assert.assertEquals(overflowExpr, "error: " + overflowMsg, parseTickExpr(nearMaxConfig, nanos, overflowExpr, maxWholeDayNanos, IntervalUtils.TICK_CHECK_ALL));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, nearMaxConfig, overflowExpr, 0, overflowExpr.length(), 13)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                try {
                    compiled.evaluate(out, maxWholeDayNanos);
                    Assert.fail("expected intermediate maxPrefix overflow for " + overflowExpr);
                } catch (CairoException e) {
                    Assert.assertEquals(13, e.getPosition());
                    Assert.assertEquals(overflowMsg, e.getFlyweightMessage().toString());
                    Assert.assertEquals(2, out.size());
                    Assert.assertEquals(1L, out.getQuick(0));
                    Assert.assertEquals(2L, out.getQuick(1));
                }
                // In lenient mode, overflow rolls back cleanly without throwing.
                compiled.init(null, tickContext(maxWholeDayNanos, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                compiled.evaluate(out);
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(1L, out.getQuick(0));
                Assert.assertEquals(2L, out.getQuick(1));
            }
        }

        // Cancelling zero-delta durations (delta == 0L && maxSafeTimestamp < Long.MAX_VALUE) must not
        // short-circuit the overflow check in applyMonotoneForwardFixedDuration() during prefix flush:
        // TIMESTAMP_NS ';100_000d-100_000d' and TIMESTAMP ';106_751_900d-106_751_900d' overflow on
        // 2025 dates (matching the non-lazy short range), while TIMESTAMP ';100_000d-100_000d' fits.
        final TimestampDriver micros = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO);
        final long yearEndNanos = nanos.parseFloorLiteral("2025-12-31T12:00:00.000000Z");
        final long yearEndMicros = micros.parseFloorLiteral("2025-12-31T12:00:00.000000Z");
        final String zeroDeltaPrefixNano = "[$today-1y..$today]T[09:30,12:00,15:30]@America/New_York#XNYS;100_000d-100_000d";
        final String zeroDeltaShortNano = "[$today-2d..$today]T[09:30,12:00,15:30]@America/New_York#XNYS;100_000d-100_000d";
        final String zeroDeltaOverCapNano = "[$today-365d..$today]T[14:30,15:30,16:30,17:30,18:30,19:30,20:30]#XNYS;100_000d-100_000d";
        Assert.assertEquals("error: " + overflowMsg, parseTickExpr(configuration, nanos, zeroDeltaShortNano, yearEndNanos, IntervalUtils.TICK_CHECK_ALL));
        for (String expr : new String[]{zeroDeltaPrefixNano, zeroDeltaOverCapNano}) {
            Assert.assertEquals(expr, "error: " + overflowMsg, parseTickExpr(configuration, nanos, expr, yearEndNanos, IntervalUtils.TICK_CHECK_ALL));
            assertCompiledStaticDateFails(configuration, nanos, expr, yearEndNanos, false, "error: " + overflowMsg);
        }
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, configuration, zeroDeltaPrefixNano, 0, zeroDeltaPrefixNano.length(), 17)) {
            final LongList out = new LongList();
            out.add(1L, 2L);
            try {
                compiled.evaluate(out, yearEndNanos);
                Assert.fail("expected zero-delta intermediate overflow in TIMESTAMP_NS");
            } catch (CairoException e) {
                Assert.assertEquals(17, e.getPosition());
                Assert.assertEquals(overflowMsg, e.getFlyweightMessage().toString());
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(1L, out.getQuick(0));
                Assert.assertEquals(2L, out.getQuick(1));
            }
            compiled.init(null, tickContext(yearEndNanos, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
            compiled.evaluate(out);
            Assert.assertEquals(2, out.size());
            Assert.assertEquals(1L, out.getQuick(0));
            Assert.assertEquals(2L, out.getQuick(1));
        }
        {
            final LongList out = new LongList();
            out.add(1L, 2L);
            try {
                IntervalUtils.parseTickExpr(nanos, configuration, zeroDeltaPrefixNano, 0, zeroDeltaPrefixNano.length(), 19, out, new StringSink(), yearEndNanos, IntervalUtils.TICK_CHECK_ALL);
                Assert.fail("expected zero-delta intermediate overflow in parseTickExpr");
            } catch (SqlException e) {
                Assert.assertEquals(19, e.getPosition());
                Assert.assertEquals(overflowMsg, e.getFlyweightMessage().toString());
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(1L, out.getQuick(0));
                Assert.assertEquals(2L, out.getQuick(1));
            }
        }

        // In TIMESTAMP (micros), ';106_751_900d-106_751_900d' overflows on 2025 dates
        // (testDateVariableRangeWithTickCalendarLazyFlush verifies ';100_000d-100_000d' fits).
        final String overflowMicroMsg = "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
        final String zeroDeltaPrefixMicro = "[$today-1y..$today]T[09:30,12:00,15:30]@America/New_York#XNYS;106_751_900d-106_751_900d";
        final String zeroDeltaShortMicro = "[$today-2d..$today]T[09:30,12:00,15:30]@America/New_York#XNYS;106_751_900d-106_751_900d";
        Assert.assertEquals("error: " + overflowMicroMsg, parseTickExpr(configuration, micros, zeroDeltaShortMicro, yearEndMicros, IntervalUtils.TICK_CHECK_ALL));
        Assert.assertEquals("error: " + overflowMicroMsg, parseTickExpr(configuration, micros, zeroDeltaPrefixMicro, yearEndMicros, IntervalUtils.TICK_CHECK_ALL));
        assertCompiledStaticDateFails(configuration, micros, zeroDeltaPrefixMicro, yearEndMicros, false, "error: " + overflowMicroMsg);
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(micros, configuration, zeroDeltaPrefixMicro, 0, zeroDeltaPrefixMicro.length(), 23)) {
            final LongList out = new LongList();
            out.add(1L, 2L);
            compiled.init(null, tickContext(yearEndMicros, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
            compiled.evaluate(out);
            Assert.assertEquals(2, out.size());
            Assert.assertEquals(1L, out.getQuick(0));
            Assert.assertEquals(2L, out.getQuick(1));
        }

        // 7. maxExpandedLeaves budget still bounds total work during lazy calendar range flushing.
        final CairoConfiguration tinyLeaves = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            private final FactoryProvider fp = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> CALENDARS;
                }
            };

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return fp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 8;
            }

            @Override
            public int getSqlIntervalMaxExpandedLeaves() {
                return 100;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 16;
            }
        };
        final String leafOverBudget = "[$today-200d..$today]T[09:00,09:30,10:00,10:30,11:00,11:30,12:00]#XNYS;30m";
        final String leafError = "error: Interval expansion exceeds maximum leaf count (max 100)";
        assertCompiledStaticDateFails(tinyLeaves, micros, leafOverBudget, yearEndMicros, false, leafError);
        Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, micros, leafOverBudget, yearEndMicros, IntervalUtils.TICK_CHECK_ALL));

        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testDateVariableRangeWithTickCalendarLazyFlushTailNonEarlyDuration() throws SqlException {
        // Exercises lazy-calendar prefix + trailing elements with non-early durations (negative,
        // non-monotone fixed, and calendar-unit): verifies pre-duration union preserves touching
        // intervals under shrinking durations, enforces pre-duration cap parity across compiled IR,
        // bind-variable parsing, and element orders (including empty-prefix, trailing static
        // segments, and lenient mode), and preserves caller out[] on lenient timestamp overflow.
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final ZoneId nyZone = ZoneId.of("America/New_York");
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);

        // Multi-year weekday schedule spanning 2022-2026 (14:30-21:00 UTC) so range + 2026 tail
        // exceeds the default 1,024 post-calendar cap while each part fits on its own.
        final LongList multiYearSchedule = new LongList();
        for (LocalDate d = LocalDate.of(2022, 1, 1); !d.isAfter(LocalDate.of(2026, 12, 31)); d = d.plusDays(1)) {
            if (d.getDayOfWeek() != DayOfWeek.SATURDAY && d.getDayOfWeek() != DayOfWeek.SUNDAY) {
                final long dayStart = d.toEpochDay() * Micros.DAY_MICROS;
                multiYearSchedule.add(
                        dayStart + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS,
                        dayStart + 21 * Micros.HOUR_MICROS - 1
                );
            }
        }
        final CairoConfiguration multiYearConfig = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            private final FactoryProvider fp = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> exchange -> Chars.equalsIgnoreCase("XMULTI", exchange) ? multiYearSchedule : CALENDARS.getSchedule(exchange);
                }
            };

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return fp;
            }
        };

        final String bracketError1024 = "error: Bracket expansion produces too many intervals (max 1024)";
        final String rangeError1024 = "error: Date range expansion produces too many intervals (max 1024)";
        final String bracketError16 = "error: Bracket expansion produces too many intervals (max 16)";

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final long yearEnd = driver.parseFloorLiteral("2025-12-31T12:00:00.000000Z");
            final LongList xnysSessions = sessions(driver, "XNYS");
            final long oneMinMinusTick = driver.fromMinutes(1) - 1;

            // 1. Negative duration (';-30s') after a lazy-flushed range + touching point-in-time
            //    tail ($today - 6299m..$today - 6298m = 2025-12-26T15:01..15:02Z, directly adjacent
            //    to 2025-12-26T15:00..15:00:59.999999Z). Pre-duration union joins them into
            //    [15:00:00, 15:02:00] so ';-30s' yields [15:00:00, 15:01:30] without opening a
            //    30-second gap at [15:00:30, 15:00:59.999999].
            final LongList negRaw = new LongList();
            final int[] negHours = {1, 2, 3, 4, 5, 6, 15};
            for (LocalDate day = LocalDate.of(2025, 12, 31).minusDays(200); !day.isAfter(LocalDate.of(2025, 12, 31)); day = day.plusDays(1)) {
                final long dayStart = driver.fromDays((int) day.toEpochDay());
                for (int h : negHours) {
                    final long lo = dayStart + driver.fromHours(h);
                    negRaw.add(lo, lo + oneMinMinusTick);
                }
            }
            final long todayStart = driver.startOfDay(yearEnd, 0);
            negRaw.add(todayStart - driver.fromMinutes(6_299), todayStart - driver.fromMinutes(6_298));
            final LongList negKept = union(intersect(union(negRaw), xnysSessions));
            final LongList negExpected = new LongList();
            for (int i = 0, n = negKept.size(); i < n; i += 2) {
                negExpected.add(negKept.getQuick(i), negKept.getQuick(i + 1) - driver.fromSeconds(30));
            }
            final String negExpr = "[$today-200d..$today, $today - 6299m..$today - 6298m]T[01:00,02:00,03:00,04:00,05:00,06:00,15:00]#XNYS;-30s";
            assertCompiledStaticDate(configuration, driver, negExpr, yearEnd, intervalToString(driver, union(negExpected)), true);

            // 2. Calendar-unit (';1M') and non-monotone fixed (';-1h+2h') durations after a
            //    lazy-flushed range + trailing date variable.
            final LongList nyRaw = new LongList();
            final int[][] nyTimes = {{9, 30}, {12, 0}, {15, 30}};
            for (LocalDate day = LocalDate.of(2024, 12, 31); !day.isAfter(LocalDate.of(2025, 12, 31)); day = day.plusDays(1)) {
                for (int[] hm : nyTimes) {
                    final long lo = driver.fromSeconds(day.atTime(hm[0], hm[1]).atZone(nyZone).toEpochSecond());
                    nyRaw.add(lo, lo + oneMinMinusTick);
                }
            }
            final LongList nyKept = union(intersect(union(nyRaw), xnysSessions));
            final LongList nyPlus1M = new LongList();
            final LongList nyNet1h = new LongList();
            for (int i = 0, n = nyKept.size(); i < n; i += 2) {
                nyPlus1M.add(nyKept.getQuick(i), driver.addMonths(nyKept.getQuick(i + 1), 1));
                nyNet1h.add(nyKept.getQuick(i), nyKept.getQuick(i + 1) + driver.fromHours(1));
            }
            final String nyTail1M = "[$today-1y..$today, $today-9d]T[09:30,12:00,15:30]@America/New_York#XNYS;1M";
            final String nyTailNonMono = "[$today-1y..$today, $today-9d]T[09:30,12:00,15:30]@America/New_York#XNYS;-1h+2h";
            assertCompiledStaticDate(configuration, driver, nyTail1M, yearEnd, intervalToString(driver, union(nyPlus1M)), true);
            assertCompiledStaticDate(configuration, driver, nyTailNonMono, yearEnd, intervalToString(driver, union(nyNet1h)), true);

            // 3. Pre-duration cap parity across compiled IR, bind-variable parse, and element order
            //    when lazy calendar flush combines a <= 1,024-session range with a trailing element
            //    under a non-early duration (';1M').
            //    - 1200d range = 858 weekdays; 2026-[01..12]-[01..28] = 240 weekdays -> 1,098 > 1,024
            //    - 1433d range = 1,024 weekdays; $today+2d / 2026-01-02 / 2026-01-[02] = +1 -> 1,025 > 1,024
            final String[] overCapForward = {
                    "[$today-1200d..$today, 2026-[01..12]-[01..28]]T15:00#XMULTI;1M",
                    "[$today-1200d..$today, $today+2d, 2026-[01..12]-[01..28]]T15:00#XMULTI;1M",
                    "[$today-1433d..$today, 2026-01-[02]]T15:00#XMULTI;1M",
                    "[$today-1433d..$today, 2026-01-02]T15:00#XMULTI;1M",
                    "[$today-1433d..$today, $today+2d]T15:00#XMULTI;1M"
            };
            final String[] overCapReversed = {
                    "[2026-[01..12]-[01..28], $today-1200d..$today]T15:00#XMULTI;1M",
                    "[2026-01-[02], $today-1433d..$today]T15:00#XMULTI;1M",
                    "[2026-01-02, $today-1433d..$today]T15:00#XMULTI;1M",
                    "[$today+2d, $today-1433d..$today]T15:00#XMULTI;1M"
            };
            for (String expr : overCapForward) {
                assertCompiledStaticDateFails(multiYearConfig, driver, expr, yearEnd, false, bracketError1024);
                Assert.assertEquals(expr + context, bracketError1024, parseTickExpr(multiYearConfig, driver, expr, yearEnd, IntervalUtils.TICK_CHECK_ALL));
            }
            for (String expr : overCapReversed) {
                assertCompiledStaticDateFails(multiYearConfig, driver, expr, yearEnd, false, rangeError1024);
                Assert.assertEquals(expr + context, rangeError1024, parseTickExpr(multiYearConfig, driver, expr, yearEnd, IntervalUtils.TICK_CHECK_ALL));
            }

            // Pre-existing caller intervals in out[] stay intact on failure, and lenient mode succeeds.
            for (String expr : new String[]{overCapForward[0], overCapForward[4]}) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, multiYearConfig, expr, 0, expr.length(), 17)) {
                    final LongList out = new LongList();
                    out.add(3L, 4L);
                    try {
                        compiled.evaluate(out, yearEnd);
                        Assert.fail("expected over-cap error for " + expr + context);
                    } catch (CairoException e) {
                        Assert.assertEquals(expr + context, 17, e.getPosition());
                        Assert.assertEquals(expr + context, "Bracket expansion produces too many intervals (max 1024)", e.getFlyweightMessage().toString());
                        Assert.assertEquals(expr + context, 2, out.size());
                        Assert.assertEquals(expr + context, 3L, out.getQuick(0));
                        Assert.assertEquals(expr + context, 4L, out.getQuick(1));
                    }
                    // Lenient mode (checks == 0) skips the interval cap and collapses via ';1M'.
                    compiled.init(null, tickContext(yearEnd, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                    compiled.evaluate(out);
                    Assert.assertTrue(expr + context, out.size() > 2);
                    Assert.assertEquals(expr + context, 3L, out.getQuick(0));
                    Assert.assertEquals(expr + context, 4L, out.getQuick(1));
                }
                final LongList parsedOut = new LongList();
                parsedOut.add(5L, 6L);
                try {
                    IntervalUtils.parseTickExpr(driver, multiYearConfig, expr, 0, expr.length(), 19, parsedOut, new StringSink(), yearEnd, IntervalUtils.TICK_CHECK_ALL, null);
                    Assert.fail("expected parse over-cap error for " + expr + context);
                } catch (SqlException e) {
                    Assert.assertEquals(expr + context, 19, e.getPosition());
                    Assert.assertEquals(expr + context, "Bracket expansion produces too many intervals (max 1024)", e.getFlyweightMessage().toString());
                    Assert.assertEquals(expr + context, 2, parsedOut.size());
                    Assert.assertEquals(expr + context, 5L, parsedOut.getQuick(0));
                    Assert.assertEquals(expr + context, 6L, parsedOut.getQuick(1));
                }
                // Lenient parseTickExpr (checks == 0) skips the interval cap too.
                IntervalUtils.parseTickExpr(driver, multiYearConfig, expr, 0, expr.length(), 0, parsedOut, new StringSink(), yearEnd, 0, null);
                Assert.assertTrue(expr + context, parsedOut.size() > 2);
            }
            // Lenient parseTickExpr (checks == 0) past geometric merge threshold still sets
            // hasCalendarMergedPrefix and bypasses the pre-duration cap in finishListCalendarFilter().
            final String lenientLargeRange = "[$today-2100d..$today, $today+2d]T15:00#XMULTI;1M";
            final LongList lenientParsedOut = new LongList();
            IntervalUtils.parseTickExpr(driver, multiYearConfig, lenientLargeRange, 0, lenientLargeRange.length(), 0, lenientParsedOut, new StringSink(), yearEnd, 0, null);
            Assert.assertEquals(
                    lenientLargeRange + context,
                    expectedIntervals(timestampType, "2022-01-03T15:00:00.000000", "2026-02-02T15:00:59.999999"),
                    intervalToString(driver, lenientParsedOut)
            );

            // 4. Empty lazy-flushed range prefix (2024 range yields 0 XNYS sessions, mergedEnd ==
            //    outStart) + over-cap 2025 tail (9 static + 8 dynamic = 17 sessions > 16) enforces
            //    the pre-duration cap in both compiled IR and bind-variable parse.
            final String emptyPrefixOverCap = "[$today-400d..$today-380d, 2025-01-[02..15], $today, $today-1d, $today-2d, $today-5d, $today-7d, $today-8d, $today-9d, $today-12d]T15:00#XNYS;1M";
            assertCompiledStaticDateFails(smallLimits, driver, emptyPrefixOverCap, yearEnd, false, bracketError16);
            Assert.assertEquals(emptyPrefixOverCap + context, bracketError16, parseTickExpr(smallLimits, driver, emptyPrefixOverCap, yearEnd, IntervalUtils.TICK_CHECK_ALL));

            // 5. At-cap range (1,024 weekdays) + overlapping duplicate tail ($today-5d = 2025-12-26)
            //    deduplicates to 1,024 <= 1,024 after pre-duration union -> succeeds on both paths.
            final String atCapOverlap = "[$today-1433d..$today, $today-5d]T15:00#XMULTI;1M";
            final String atCapExpected = expectedIntervals(
                    timestampType,
                    "2022-01-28T15:00:00.000000", "2026-01-31T15:00:59.999999"
            );
            assertCompiledStaticDate(multiYearConfig, driver, atCapOverlap, yearEnd, atCapExpected, true);

            // 6. Non-regression guards: early-eligible ';30d' still succeeds in both orders, and
            //    whole-day / multi-year static lists (which never trigger lazy range flush) still
            //    succeed under ';1M'.
            final String earlyFwd = "[$today-1200d..$today, 2026-[01..12]-[01..28]]T15:00#XMULTI;30d";
            final String earlyRev = "[2026-[01..12]-[01..28], $today-1200d..$today]T15:00#XMULTI;30d";
            final String earlyExpected = expectedIntervals(
                    timestampType,
                    "2022-09-19T15:00:00.000000", "2027-01-27T15:00:59.999999"
            );
            assertCompiledStaticDate(multiYearConfig, driver, earlyFwd, yearEnd, earlyExpected, true);
            assertCompiledStaticDate(multiYearConfig, driver, earlyRev, yearEnd, earlyExpected, true);

            final String wholeDayRange = "[$today-1500d..$today]#XMULTI;1M";
            final String wholeDayExpected = expectedIntervals(
                    timestampType,
                    "2022-01-03T14:30:00.000000", "2026-01-31T20:59:59.999999"
            );
            assertCompiledStaticDate(multiYearConfig, driver, wholeDayRange, yearEnd, wholeDayExpected, true);

            final String multiYearStatic = "[2022, 2023, 2024, 2025, 2026]#XMULTI;1M";
            final String multiYearStaticExpected = expectedIntervals(
                    timestampType,
                    "2022-01-03T14:30:00.000000", "2027-01-31T20:59:59.999999"
            );
            Assert.assertEquals(
                    multiYearStatic + context,
                    multiYearStaticExpected,
                    parseTickExpr(multiYearConfig, driver, multiYearStatic, yearEnd, IntervalUtils.TICK_CHECK_ALL)
            );
        }

        // 7. Lenient timestamp-overflow exit on lazy-calendar non-early duration (';1M' in
        //    TIMESTAMP_NS near 2262-04-11) throws and rolls back out[] in strict mode and unwinds
        //    cleanly in lenient mode.
        final TimestampDriver nanos = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        final long maxWholeDayNanos = nanos.parseFloorLiteral("2262-04-10T00:00:00.000000000Z");
        final long maxWholeDayMicros = Micros.toMicros(2262, 4, 10, 0, 0);
        final LongList nearMaxSchedule = new LongList();
        for (int i = 9; i >= 0; i--) {
            final long d = maxWholeDayMicros - i * Micros.DAY_MICROS;
            nearMaxSchedule.add(d + 14 * Micros.HOUR_MICROS, d + 21 * Micros.HOUR_MICROS - 1);
        }
        final CairoConfiguration nearMaxConfig = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            private final FactoryProvider fp = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> exchange -> Chars.equalsIgnoreCase("XMAX", exchange) ? nearMaxSchedule : null;
                }
            };

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return fp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 8;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 16;
            }
        };
        final String lenientOverflowExpr = "[$today-20d..$today, $today-1d]T[09:00,15:00]#XMAX;1M";
        final String overflowMsg = "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]";
        Assert.assertEquals(
                "error: " + overflowMsg,
                parseTickExpr(nearMaxConfig, nanos, lenientOverflowExpr, maxWholeDayNanos, IntervalUtils.TICK_CHECK_ALL)
        );
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, nearMaxConfig, lenientOverflowExpr, 0, lenientOverflowExpr.length(), 23)) {
            final LongList out = new LongList();
            out.add(7L, 8L);
            try {
                compiled.evaluate(out, maxWholeDayNanos);
                Assert.fail("expected timestamp overflow on lazy-calendar non-early ';1M'");
            } catch (CairoException e) {
                Assert.assertEquals(23, e.getPosition());
                Assert.assertEquals(overflowMsg, e.getFlyweightMessage().toString());
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(7L, out.getQuick(0));
                Assert.assertEquals(8L, out.getQuick(1));
            }
            compiled.init(null, tickContext(maxWholeDayNanos, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
            compiled.evaluate(out);
            Assert.assertEquals(2, out.size());
            Assert.assertEquals(7L, out.getQuick(0));
            Assert.assertEquals(8L, out.getQuick(1));
        }

        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testPostCalendarDurationWorkBudget() throws SqlException {
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final CairoConfiguration tinyLeaves = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            private final FactoryProvider fp = new DefaultFactoryProvider() {
                @Override
                public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                    return () -> CALENDARS;
                }
            };

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return fp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 8;
            }

            @Override
            public int getSqlIntervalMaxExpandedLeaves() {
                return 100;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 16;
            }
        };
        final String leafError = "error: Interval expansion exceeds maximum leaf count (max 100)";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friNow = driver.parseFloorLiteral("2025-01-17T12:00:00.000000Z");

            // Trading sessions x calendar steps > 100 fails on non-bracketed static (both
            // imprecise month and single-day), bracketed static, and compiled date-variable paths.
            final String calDurationOver = "1M-1M".repeat(15);
            final String calDurationWithin = "1M-1M".repeat(4); // 5 * 8 = 40 <= 100
            final String nonBracketMonthOver = "2025-01#XNYS;" + calDurationOver;
            final String nonBracketDayOver = "2025-01-13#XNYS;" + "1M-1M".repeat(51); // 1 * 102 > 100
            final String bracketOver = "2025-01-[13..17]#XNYS;" + calDurationOver;
            final String dynamicOver = "[$today-4d..$today]#XNYS;" + calDurationOver;
            final String dynamicWithin = "[$today-4d..$today]#XNYS;" + calDurationWithin;
            final String dynamicFixedMany = "[$today-4d..$today]#XNYS;" + "1s".repeat(200);

            // Within budget and folded fixed runs succeed identically between compiled and parsed.
            for (String okExpr : new String[]{dynamicWithin, dynamicFixedMany}) {
                final String parsed = parseTickExpr(tinyLeaves, driver, okExpr, friNow, IntervalUtils.TICK_CHECK_ALL);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, okExpr, 0, okExpr.length(), 0)) {
                    final LongList eval = new LongList();
                    compiled.validate(friNow);
                    compiled.evaluate(eval, friNow);
                    Assert.assertEquals(okExpr, parsed, intervalToString(driver, eval));
                }
            }

            // Non-bracketed and bracketed static post-calendar paths (within & over budget, including
            // 2-session XHKG lunch-break schedule for mergeRange == null remainingIntervals > 0).
            Assert.assertFalse(parseTickExpr(configuration, driver, "2025-01#XNYS;1M-1M", friNow, IntervalUtils.TICK_CHECK_ALL).startsWith("error:"));
            Assert.assertFalse(parseTickExpr(tinyLeaves, driver, "2025-01-13#XNYS", friNow, IntervalUtils.TICK_CHECK_ALL).startsWith("error:"));
            Assert.assertFalse(parseTickExpr(tinyLeaves, driver, "2025-01-13#XHKG;1M-1M", friNow, IntervalUtils.TICK_CHECK_ALL).startsWith("error:"));
            Assert.assertFalse(parseTickExpr(tinyLeaves, driver, "2025-01-[13..17]#XNYS;1M-1M", friNow, IntervalUtils.TICK_CHECK_ALL).startsWith("error:"));
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, "2025-01-13#XHKG;" + "1M-1M".repeat(30), friNow, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, nonBracketMonthOver, friNow, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, nonBracketDayOver, friNow, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, bracketOver, friNow, IntervalUtils.TICK_CHECK_ALL));
            {
                final LongList out = new LongList();
                out.add(3L, 4L);
                try {
                    IntervalUtils.parseTickExpr(driver, tinyLeaves, nonBracketDayOver, 0, nonBracketDayOver.length(), 11, out, new StringSink(), friNow);
                    Assert.fail("Expected leaf budget failure on non-bracketed post-calendar duration");
                } catch (SqlException e) {
                    Assert.assertEquals(11, e.getPosition());
                    Assert.assertEquals("Interval expansion exceeds maximum leaf count (max 100)", e.getFlyweightMessage().toString());
                }
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(3L, out.getQuick(0));
                Assert.assertEquals(4L, out.getQuick(1));
            }

            // Pre-intersected static + dynamic var (hasPreIntersectedStatic) and lazy calendar flush
            // (hasCalendarMergedPrefix && !canApplyCalendarDurationEarly) enforce post-calendar duration budget.
            final String preIntersectWithin = "[2025-01-13,2025-01-15,$today]#XNYS;1M-1M";
            final String preIntersectOver = "[2025-01-13,2025-01-15,$today]#XNYS;" + "1M-1M".repeat(20);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, preIntersectWithin, 0, preIntersectWithin.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                final LongList eval = new LongList();
                compiled.evaluate(eval, friNow);
                Assert.assertEquals(parseTickExpr(tinyLeaves, driver, preIntersectWithin, friNow, IntervalUtils.TICK_CHECK_ALL), intervalToString(driver, eval));
            }
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, preIntersectOver, friNow, IntervalUtils.TICK_CHECK_ALL));
            assertCompiledStaticDateFails(tinyLeaves, driver, preIntersectOver, friNow, false, leafError);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, preIntersectOver, 0, preIntersectOver.length(), 0)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                compiled.init(null, tickContext(friNow, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                compiled.evaluate(out);
                Assert.assertEquals(2, out.size());
            }

            // Disjoint time slots > maxIntervals (16) trigger lazy calendar prefix flush (hasCalendarMergedPrefix)
            // before post-calendar duration; 08:00 falls outside XNYS hours so surviving sessions stay <= 16.
            final String lazyFlushWithin = "[$today-10d..$today]T[08:00,15:00]#XNYS;1M-1M";
            final String lazyFlushOver = "[$today-10d..$today]T[08:00,15:00]#XNYS;" + "1M-1M".repeat(7);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, lazyFlushWithin, 0, lazyFlushWithin.length(), 0)) {
                final LongList eval = new LongList();
                compiled.validate(friNow);
                compiled.evaluate(eval, friNow);
                Assert.assertEquals(parseTickExpr(tinyLeaves, driver, lazyFlushWithin, friNow, IntervalUtils.TICK_CHECK_ALL), intervalToString(driver, eval));
            }
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, lazyFlushOver, friNow, IntervalUtils.TICK_CHECK_ALL));
            assertCompiledStaticDateFails(tinyLeaves, driver, lazyFlushOver, friNow, false, leafError);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, lazyFlushOver, 0, lazyFlushOver.length(), 0)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                compiled.init(null, tickContext(friNow, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                compiled.evaluate(out);
                Assert.assertEquals(2, out.size());
            }
            // Zero surviving sessions after calendar filter (weekend) skips post-calendar duration work charge.
            final long satNow = driver.parseFloorLiteral("2025-01-18T12:00:00.000000Z");
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, "$today#XNYS;1M-1M", 0, "$today#XNYS;1M-1M".length(), 0)) {
                final LongList eval = new LongList();
                compiled.evaluate(eval, satNow);
                Assert.assertEquals(0, eval.size());
            }

            // Point-in-time range with element calendar suffix (with and without duration).
            final long tradingMid = driver.parseFloorLiteral("2025-01-17T16:00:00.000000Z");
            Assert.assertFalse(parseTickExpr(tinyLeaves, driver, "[$now-1h..$now#XNYS]", tradingMid, IntervalUtils.TICK_CHECK_ALL).startsWith("error:"));
            Assert.assertFalse(parseTickExpr(tinyLeaves, driver, "[$now-1h..$now#XNYS];1M-1M", tradingMid, IntervalUtils.TICK_CHECK_ALL).startsWith("error:"));
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, "[$now-1h..$now#XNYS];" + "1M-1M".repeat(51), tradingMid, IntervalUtils.TICK_CHECK_ALL));

            // Own-extent calendar list: unknown unit fails validation; static own-extent overflow hits parseFirst with
            // normal duration and falls back cleanly with oversized duration.
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(tinyLeaves, driver, "[2025-01-13,$today]#XNYS;1x", friNow, IntervalUtils.TICK_CHECK_ALL));
            try {
                IntervalUtils.compileTickExpr(driver, tinyLeaves, "[2025-01-13,$today]#XNYS;1x", 0, "[2025-01-13,$today]#XNYS;1x".length(), 0);
                Assert.fail("Expected unknown duration unit error");
            } catch (SqlException e) {
                Assert.assertEquals("Invalid duration unit: x", e.getFlyweightMessage().toString());
            }
            final String ownExtentNormalOverflow = "[2025-01-[01..25]T09:00,$today]#XNYS;24h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, ownExtentNormalOverflow, 0, ownExtentNormalOverflow.length(), 0)) {
                Assert.assertTrue(compiled.isParsedOnEvaluation());
            }
            final String ownExtentOversized = "[2025-01-[01..25]T09:00,$today]#XNYS;" + "1M-1M".repeat(2_050);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, ownExtentOversized, 0, ownExtentOversized.length(), 0)) {
                Assert.assertTrue(compiled.isParsedOnEvaluation());
                Assert.assertFalse(compiled.computeProbeBounds(friNow, new Interval()));
            }
            // Probe-only with exchange calendar and duration.
            final String probeCalExpr = "$todayT15:00:00Z#XNYS;1h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, probeCalExpr, 0, probeCalExpr.length(), 0)) {
                Assert.assertTrue(compiled.isParsedOnEvaluation());
                Assert.assertTrue(compiled.computeProbeBounds(friNow, new Interval()));
            }

            // Compiled and parsed dynamic post-calendar paths both fail strict and unwind cleanly in lenient mode.
            Assert.assertEquals(leafError, parseTickExpr(tinyLeaves, driver, dynamicOver, friNow, IntervalUtils.TICK_CHECK_ALL));
            assertCompiledStaticDateFails(tinyLeaves, driver, dynamicOver, friNow, false, leafError);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, tinyLeaves, dynamicOver, 0, dynamicOver.length(), 0)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                compiled.init(null, tickContext(friNow, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                compiled.evaluate(out);
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(1L, out.getQuick(0));
                Assert.assertEquals(2L, out.getQuick(1));
            }
        }
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testDateVariableRangesInAnyOrderWithExchangeFilterAndDuration() throws SqlException {
        // 200 later days first, then the 201 days before them, two 1-minute slots a day: 802 intervals,
        // which merge after each day once there are 256 of them, in front of the later days, before
        // the tick calendar runs. It keeps the slots of the XNYS sessions, then the duration ends each
        // an hour later, and the final union joins the two: 14:30 to 16:30:59Z on each of the 250
        // sessions of 2025 in the 401 days around 2025-07-01, the same as with the days in order and
        // as with a bind variable.
        final LocalDate[] holidays = {
                LocalDate.of(2025, 1, 1), LocalDate.of(2025, 1, 9), LocalDate.of(2025, 1, 20), LocalDate.of(2025, 2, 17),
                LocalDate.of(2025, 4, 18), LocalDate.of(2025, 5, 26), LocalDate.of(2025, 6, 19), LocalDate.of(2025, 7, 4),
                LocalDate.of(2025, 9, 1), LocalDate.of(2025, 11, 27), LocalDate.of(2025, 12, 25)
        };
        final String laterDaysFirst = "[$today+1d..$today+200d, $today-200d..$today]T[14:30,15:30]#XNYS;1h";
        final String inOrder = "[$today-200d..$today+200d]T[14:30,15:30]#XNYS;1h";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final LongList expected = new LongList();
            for (LocalDate day = LocalDate.of(2025, 1, 1); day.getYear() == 2025; day = day.plusDays(1)) {
                if (day.getDayOfWeek() != DayOfWeek.SATURDAY && day.getDayOfWeek() != DayOfWeek.SUNDAY && !Arrays.asList(holidays).contains(day)) {
                    final long dayStart = driver.fromDays((int) day.toEpochDay());
                    expected.add(dayStart + driver.fromMinutes(14 * 60 + 30), dayStart + driver.fromMinutes(16 * 60 + 31) - 1);
                }
            }
            Assert.assertEquals(context, 2 * 250, expected.size());
            final String expectedText = intervalToString(driver, expected);
            final long now = driver.parseFloorLiteral("2025-07-01T12:00:00.000000Z");
            for (String expression : new String[]{laterDaysFirst, inOrder}) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
                    Assert.assertFalse(expression + context, compiled.isParsedOnEvaluation());
                }
                Assert.assertEquals(expression + context, expectedText, evaluateCompiledTickExpr(driver, expression, now));
                Assert.assertEquals(expression + context, expectedText, parseTickExpr(driver, expression, now));
            }
        }
    }

    @Test
    public void testDateVariableRangeWithPerElementExchangeFilterAndDayFilter() throws SqlException {
        // An element's own exchange filter replaces the list's day filter for that element, as in the
        // date list below: #Mon keeps Tuesday 2025-01-28 too. The 420 minutes of each day reach the
        // incremental merge threshold (256), and that merge must not apply the day filter either.
        // XNYS trades 14:30-21:00 UTC on both days, and the time list covers 14:00-20:59.
        // now = 2025-01-27 (Monday)
        final long nowTimestamp = Micros.toMicros(2025, 1, 27, 12, 0);
        final String expected = "[{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}]";
        assertTickIntervalWithNow(expected, "[$today..$today+1d#XNYS]T[14..20]:[00..59]#Mon", nowTimestamp);
        assertTickInterval(expected, "[2025-01-27#XNYS,2025-01-28#XNYS]T[14..20]:[00..59]#Mon");
    }

    @Test
    public void testDateVariableWithExchangeFilter() throws SqlException {
        // $today with exchange filter, now = 2025-01-24 (Friday, trading day)
        // Should return XNYS trading hours for Jan 24
        long nowTimestamp = Micros.toMicros(2025, 1, 24, 12, 0);
        assertTickIntervalWithNow(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]",
                "[$today#XNYS]",
                nowTimestamp
        );
    }

    @Test
    public void testDatesOutOfOrderWithExchangeFilter() throws SqlException {
        // Dates out of order should be sorted in output
        // [2025-01-28,2025-01-24,2025-01-27]#XNYS - Tue, Fri, Mon out of order
        // Should output in chronological order: Fri, Mon, Tue
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}]",
                "[2025-01-28,2025-01-24,2025-01-27]#XNYS"
        );
    }

    @Test
    public void testEmptyDayLevelRangeCalendarValidation() throws SqlException {
        // Empty day-level ranges (weekend business-day ranges and reversed day ranges without
        // TICK_CHECK_RANGE_ORDER) must preserve per-element calendar semantics (expanding time
        // suffixes without ';duration') and validate stripped list durations when a bracketed
        // calendar list emits zero intervals.
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final String limitError = "error: Bracket expansion produces too many intervals (max 1024)";
        final String rangeOrderError = "error: Invalid date range: start is after end";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final boolean isNano = ColumnType.isTimestampNano(timestampType);
            final String overflowError = isNano
                    ? "error: Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]"
                    : "error: Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long saturday = driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
            final long sunday = driver.parseFloorLiteral("2025-01-26T12:00:00.000000Z");
            final long monday = driver.parseFloorLiteral("2025-01-27T12:00:00.000000Z");
            final long earlyMonday = driver.parseFloorLiteral("2025-01-27T03:00:00.000000Z");

            // 1. Per-element calendar + >cap time suffix + single merging duration fails on
            //    Sat/Sun/Mon alike (including mixed lists with an active non-calendar element).
            final String[] perElemCapExprs = {
                    "[$today..$today + 0bd#XNYS]T[00..23]:[00..59]:00;1h",
                    "[$today..$today + 0bd#XNYS]T[00..23]:[00..59]:00;1x",
                    "[2025-01-27, $today..$today + 0bd#XNYS]T[00..23]:[00..59]:00;1h",
                    "[$today..$today + 0bd#XNYS, 2025-01-27]T[00..23]:[00..59]:00;1h",
                    "[$today..$today + 0bd#XNYS, $today..$today + 0bd]T[00..23]:[00..59]:00;1h"
            };
            for (String expr : perElemCapExprs) {
                for (long now : new long[]{saturday, sunday, monday}) {
                    Assert.assertEquals(expr, limitError, parseTickExpr(driver, expr, now, IntervalUtils.TICK_CHECK_ALL));
                    Assert.assertEquals(expr, limitError, parseTickExpr(driver, expr, now, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT));
                    Assert.assertEquals(expr, limitError, evaluateCompiledTickExpr(driver, expr, now));
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 7)) {
                        Assert.assertTrue(compiled.isParsedOnEvaluation());
                        try {
                            compiled.validate(now);
                            Assert.fail("validate should fail: " + expr);
                        } catch (SqlException e) {
                            Assert.assertEquals(limitError, "error: " + e.getFlyweightMessage());
                        }
                    }
                }
            }
            // Without TICK_CHECK_INTERVAL_LIMIT, valid merging duration on empty Saturday range succeeds.
            Assert.assertEquals("[]", parseTickExpr(driver, "[$today..$today + 0bd#XNYS]T[00..23]:[00..59]:00;1h", saturday, 0));

            // Reversed per-element calendar range: TICK_CHECK_ALL fails range order, while
            // TICK_CHECK_INTERVAL_LIMIT and validate() reject the unmerged >cap time suffix.
            final String reversedPerElem = "[$today..$now - 6h#XNYS]T[00..23]:[00..59]:00;1h";
            Assert.assertEquals(rangeOrderError, parseTickExpr(driver, reversedPerElem, earlyMonday, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(limitError, parseTickExpr(driver, reversedPerElem, earlyMonday, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, reversedPerElem, 0, reversedPerElem.length(), 7)) {
                try {
                    compiled.validate(earlyMonday);
                    Assert.fail("validate should fail: " + reversedPerElem);
                } catch (SqlException e) {
                    Assert.assertEquals(limitError, "error: " + e.getFlyweightMessage());
                }
            }

            // Well-formed and invalid-unit per-element calendar cases on Saturday.
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd#XNYS]T10:00;1x", saturday, "error: Invalid duration unit: x");
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd#XNYS]T15:00;1h", saturday, "[]");
            final String expectedMon1500 = forTimestampType("[{lo=2025-01-27T15:00:00.000000Z, hi=2025-01-27T16:00:59.999999Z}]", timestampType);
            final String expectedMon1500NoDur = forTimestampType("[{lo=2025-01-27T15:00:00.000000Z, hi=2025-01-27T15:00:59.999999Z}]", timestampType);
            assertParsedAtEveryCheckLevel(driver, "[2025-01-27#XNYS, $today..$today + 0bd#XNYS]T15:00;1h", saturday, expectedMon1500);
            assertParsedAtEveryCheckLevel(driver, "[2025-01-27, $today..$today + 0bd#XNYS]T15:00", saturday, expectedMon1500NoDur);
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 2d#XNYS, $today..$today + 0bd#XNYS]T15:00;1h", saturday, expectedMon1500);
            assertParsedAtEveryCheckLevel(driver, "$today..$today + 2dT15:00#XNYS;1h", saturday, expectedMon1500);
            assertParsedAtEveryCheckLevel(driver, "$todayT15:00#XNYS;1h", monday, expectedMon1500);
            assertParsedAtEveryCheckLevel(driver, "$today..$today + 0bd#XNYS;1h", saturday, "[]");

            // Empty per-element calendar range skips pre-filter duration overflow, whereas an
            // empty non-calendar range (or element day-filter range) in the same list checks overflow.
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd#XNYS];2147483647y", saturday, "[]");
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd#Mon];2147483647y", saturday, overflowError);
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd#XNYS, $today..$today + 0bd];2147483647y", saturday, overflowError);
            assertParsedAtEveryCheckLevel(driver, "[2025-01-25#XNYS, $today..$today + 0bd];2147483647y", saturday, overflowError);

            // 2. Bracketed empty date list + global #XNYS validates stripped duration suffix.
            for (String[] c : new String[][]{
                    {"[$today..$today + 0bd]#XNYS;1x", "error: Invalid duration unit: x"},
                    {"[$today..$today + 0bd]#XNYS;1h;bad;1", "error: Expected number before unit ';'"}
            }) {
                for (long now : new long[]{saturday, sunday, monday}) {
                    assertParsedAtEveryCheckLevel(driver, c[0], now, c[1]);
                    Assert.assertEquals(c[0], c[1], evaluateCompiledTickExpr(driver, c[0], now));
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, c[0], 0, c[0].length(), 7)) {
                        try {
                            compiled.validate(now);
                            Assert.fail("validate should fail: " + c[0]);
                        } catch (SqlException e) {
                            Assert.assertEquals(c[1], "error: " + e.getFlyweightMessage());
                        }
                    }
                }
            }
            final String reversedGlobalCal = "[$tomorrow..$today]#XNYS;1x";
            Assert.assertEquals(rangeOrderError, parseTickExpr(driver, reversedGlobalCal, friday, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, reversedGlobalCal, friday, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT));
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, reversedGlobalCal, friday, 0));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, reversedGlobalCal, 0, reversedGlobalCal.length(), 7)) {
                try {
                    compiled.validate(friday);
                    Assert.fail("validate should fail: " + reversedGlobalCal);
                } catch (SqlException e) {
                    Assert.assertEquals("Invalid duration unit: x", e.getFlyweightMessage().toString());
                }
            }
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd]#XNYS", saturday, "[]");
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd]#XNYS;1h", saturday, "[]");
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd]T15:00#XNYS;1h", saturday, "[]");
            Assert.assertEquals("[]", evaluateCompiledTickExpr(driver, "[$today..$today + 0bd]T15:00#XNYS;1h", saturday));
            assertParsedAtEveryCheckLevel(driver, "[$today..$today + 0bd]#XNYS;2147483647y", saturday, "[]");
        }
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testExchangeFilterBinarySearchBoundaries() throws SqlException {
        // Tests microsecond-precision boundaries of the binary search in applyTickCalendarFilter.
        // XNYS Jan 24 2025 (Fri) schedule: open=14:30:00.000000, close=21:00:00.000000 (exclusive after -1).

        // (1) Query at exact open microsecond -> single-microsecond overlap
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T14:30:00.000000Z}]",
                "2025-01-24T14:30:00.000000#XNYS"
        );

        // (2) Query one microsecond before open -> no overlap (binary search upper bound)
        assertTickInterval(
                "[]",
                "2025-01-24T14:29:59.999999#XNYS"
        );

        // (3) Query at last trading microsecond (close - 1) -> single-microsecond overlap
        assertTickInterval(
                "[{lo=2025-01-24T20:59:59.999999Z, hi=2025-01-24T20:59:59.999999Z}]",
                "2025-01-24T20:59:59.999999#XNYS"
        );

        // (4) Query at exact close timestamp -> no overlap (close is exclusive)
        assertTickInterval(
                "[]",
                "2025-01-24T21:00:00.000000#XNYS"
        );

        // (5) Query in weekend gap between Friday close and Monday open -> empty
        assertTickInterval(
                "[]",
                "2025-01-25T14:30:00.000000#XNYS"
        );

        // (6) Query one microsecond after close -> no overlap (binary search lower bound)
        assertTickInterval(
                "[]",
                "2025-01-24T21:00:00.000001#XNYS"
        );
    }

    @Test
    public void testExchangeFilterWithDuration() throws SqlException {
        // Exchange filter with duration suffix
        // 2025-01-24#XNYS;1h extends each interval by 1 hour
        // XNYS trading hours: 14:30-21:00 UTC -> with ;1h becomes 14:30-22:00
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]",
                "2025-01-24#XNYS;1h"
        );
    }

    @Test
    public void testExchangeFilterWithNegativeDuration() throws SqlException {
        // XNYS Jan 24: 14:30-21:00 UTC (6.5h session)
        // ;-1h shrinks session by 1h from the end: 14:30-20:00
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T19:59:59.999999Z}]",
                "2025-01-24#XNYS;-1h"
        );
    }

    @Test
    public void testExchangeFilterWithNegativeDurationMultipleDays() throws SqlException {
        // XNYS ;-1h over Fri-Tue (Sat/Sun filtered out)
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T19:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T19:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T19:59:59.999999Z}]",
                "2025-01-[24..28]#XNYS;-1h"
        );
    }

    @Test
    public void testExchangeFilterWithDurationMultipleDays() throws SqlException {
        // Exchange filter with duration over multiple days
        // 2025-01-[24..28]#XNYS;1h
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T21:59:59.999999Z}]",
                "2025-01-[24..28]#XNYS;1h"
        );
    }

    @Test
    public void testFullMonthWithExchangeFilter() throws SqlException {
        // Full month with exchange filter
        // 2025-03#XNYS - March 2025, XNYS trading days only
        LongList out = new LongList();
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        IntervalUtils.parseTickExpr(driver, configuration, "2025-03#XNYS", 0, 12, 0, out, sink);

        // Should have an even number of elements (pairs)
        Assert.assertEquals("Should have interval pairs", 0, out.size() % 2);

        // Should have at least 15 trading days (20-21 expected)
        Assert.assertTrue("Should have at least 15 trading day intervals", out.size() >= 30);

        // First trading day should be Mar 3 (Mon) - Mar 1 is Sat, Mar 2 is Sun
        Assert.assertEquals("First day should be Mar 3 open",
                Micros.toMicros(2025, 3, 3, 14, 30), out.getQuick(0));
        Assert.assertEquals("First day should be Mar 3 close",
                Micros.toMicros(2025, 3, 3, 21, 0) - 1, out.getQuick(1));

        // Last trading day should be Mar 31 (Mon) - DST is in effect (started Mar 9)
        // NYSE hours during DST: 13:30-20:00 UTC
        int lastIdx = out.size() - 2;
        Assert.assertEquals("Last day should be Mar 31 open",
                Micros.toMicros(2025, 3, 31, 13, 30), out.getQuick(lastIdx));
        Assert.assertEquals("Last day should be Mar 31 close",
                Micros.toMicros(2025, 3, 31, 20, 0) - 1, out.getQuick(lastIdx + 1));
    }

    @Test
    public void testFullMonthWithExchangeFilterHongKong() throws SqlException {
        // Full month with XHKG (has lunch breaks, so 2 intervals per day)
        // 2025-03#XHKG
        LongList out = new LongList();
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        IntervalUtils.parseTickExpr(driver, configuration, "2025-03#XHKG", 0, 12, 0, out, sink);

        // Each trading day produces 2 intervals (morning + afternoon due to lunch break)
        Assert.assertEquals("Should have interval pairs", 0, out.size() % 2);

        // Should have at least 30 intervals (15+ trading days * 2 sessions)
        Assert.assertTrue("Should have at least 30 intervals for XHKG", out.size() >= 60);

        // First session should be Mar 3 morning (01:30-04:00 UTC) - Mar 1 is Sat, Mar 2 is Sun
        Assert.assertEquals("First session should be Mar 3 morning open",
                Micros.toMicros(2025, 3, 3, 1, 30), out.getQuick(0));
        Assert.assertEquals("First session should be Mar 3 morning close",
                Micros.toMicros(2025, 3, 3, 4, 0) - 1, out.getQuick(1));

        // Second interval should be Mar 3 afternoon (05:00-08:00 UTC)
        Assert.assertEquals("Second session should be Mar 3 afternoon open",
                Micros.toMicros(2025, 3, 3, 5, 0), out.getQuick(2));
        Assert.assertEquals("Second session should be Mar 3 afternoon close",
                Micros.toMicros(2025, 3, 3, 8, 0) - 1, out.getQuick(3));
    }

    @Test
    public void testFullYearWithExchangeFilter() throws SqlException {
        // Full year with exchange filter
        // 2025#XNYS - all trading days in 2025
        LongList out = new LongList();
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        IntervalUtils.parseTickExpr(driver, configuration, "2025#XNYS", 0, 9, 0, out, sink);

        // Should have interval pairs
        Assert.assertEquals("Should have interval pairs", 0, out.size() % 2);

        // NYSE has ~252 trading days per year
        int tradingDays = out.size() / 2;
        Assert.assertTrue("Should have at least 200 trading days", tradingDays >= 200);
        Assert.assertTrue("Should have at most 260 trading days", tradingDays <= 260);

        // First trading day should be Jan 2 (Thu) - Jan 1 is holiday
        long firstLo = out.getQuick(0);
        Assert.assertTrue("First trading day should be in early January 2025",
                firstLo >= Micros.toMicros(2025, 1, 1, 0, 0) &&
                        firstLo <= Micros.toMicros(2025, 1, 5, 0, 0));

        // Last trading day should be Dec 31 (Wed) or Dec 26 depending on holidays
        int lastIdx = out.size() - 2;
        long lastLo = out.getQuick(lastIdx);
        Assert.assertTrue("Last trading day should be in late December 2025",
                lastLo >= Micros.toMicros(2025, 12, 25, 0, 0) &&
                        lastLo <= Micros.toMicros(2025, 12, 31, 23, 59));
    }

    @Test
    public void testHongKongCaseInsensitive() throws SqlException {
        assertTickInterval(
                "[{lo=2025-01-24T01:30:00.000000Z, hi=2025-01-24T03:59:59.999999Z}," +
                        "{lo=2025-01-24T05:00:00.000000Z, hi=2025-01-24T07:59:59.999999Z}]",
                "2025-01-24#xhkg"
        );
    }

    @Test
    public void testHongKongChristmas() throws SqlException {
        // XHKG around Christmas 2025
        // Dec 23 (Tue) full trading, Dec 24 (Wed) morning only (Christmas Eve early close),
        // Dec 25 (Thu) Christmas, Dec 26 (Fri) Boxing Day, Dec 27-28 (weekend), Dec 29 (Mon) full
        assertTickInterval(
                "[{lo=2025-12-23T01:30:00.000000Z, hi=2025-12-23T03:59:59.999999Z}," +
                        "{lo=2025-12-23T05:00:00.000000Z, hi=2025-12-23T07:59:59.999999Z}," +
                        "{lo=2025-12-24T01:30:00.000000Z, hi=2025-12-24T03:59:59.999999Z}," +
                        "{lo=2025-12-29T01:30:00.000000Z, hi=2025-12-29T03:59:59.999999Z}," +
                        "{lo=2025-12-29T05:00:00.000000Z, hi=2025-12-29T07:59:59.999999Z}]",
                "2025-12-[23..29]#XHKG"
        );
    }

    @Test
    public void testHongKongDateRange() throws SqlException {
        // Date range with XHKG spanning Ching Ming Festival (Apr 4) and weekend
        // 2025-04-[03..07] - Thu to Mon; Apr 4 (Ching Ming) and Apr 5-6 (weekend) excluded
        assertTickInterval(
                "[{lo=2025-04-03T01:30:00.000000Z, hi=2025-04-03T03:59:59.999999Z}," +
                        "{lo=2025-04-03T05:00:00.000000Z, hi=2025-04-03T07:59:59.999999Z}," +
                        "{lo=2025-04-07T01:30:00.000000Z, hi=2025-04-07T03:59:59.999999Z}," +
                        "{lo=2025-04-07T05:00:00.000000Z, hi=2025-04-07T07:59:59.999999Z}]",
                "2025-04-[03..07]#XHKG"
        );
    }

    @Test
    public void testHongKongIsoWeek() throws SqlException {
        // ISO week with XHKG (has lunch break)
        // 2025-W06: Mon Feb 3 to Sun Feb 9
        // XHKG trading days with two sessions each (Mon-Fri)
        assertTickInterval(
                "[{lo=2025-02-03T01:30:00.000000Z, hi=2025-02-03T03:59:59.999999Z}," +
                        "{lo=2025-02-03T05:00:00.000000Z, hi=2025-02-03T07:59:59.999999Z}," +
                        "{lo=2025-02-04T01:30:00.000000Z, hi=2025-02-04T03:59:59.999999Z}," +
                        "{lo=2025-02-04T05:00:00.000000Z, hi=2025-02-04T07:59:59.999999Z}," +
                        "{lo=2025-02-05T01:30:00.000000Z, hi=2025-02-05T03:59:59.999999Z}," +
                        "{lo=2025-02-05T05:00:00.000000Z, hi=2025-02-05T07:59:59.999999Z}," +
                        "{lo=2025-02-06T01:30:00.000000Z, hi=2025-02-06T03:59:59.999999Z}," +
                        "{lo=2025-02-06T05:00:00.000000Z, hi=2025-02-06T07:59:59.999999Z}," +
                        "{lo=2025-02-07T01:30:00.000000Z, hi=2025-02-07T03:59:59.999999Z}," +
                        "{lo=2025-02-07T05:00:00.000000Z, hi=2025-02-07T07:59:59.999999Z}]",
                "2025-W06#XHKG"
        );
    }

    @Test
    public void testHongKongLunarNewYear() throws SqlException {
        // XHKG around Lunar New Year 2025
        // Jan 27 (Mon) full trading, Jan 28 (Tue) morning only (LNY Eve early close),
        // Jan 29-31 (Wed-Fri) Lunar New Year holidays
        assertTickInterval(
                "[{lo=2025-01-27T01:30:00.000000Z, hi=2025-01-27T03:59:59.999999Z}," +
                        "{lo=2025-01-27T05:00:00.000000Z, hi=2025-01-27T07:59:59.999999Z}," +
                        "{lo=2025-01-28T01:30:00.000000Z, hi=2025-01-28T03:59:59.999999Z}]",
                "2025-01-[27..31]#XHKG"
        );
    }

    @Test
    public void testHongKongMultipleDays() throws SqlException {
        // Two trading days with lunch breaks - Fri and Mon
        assertTickInterval(
                "[{lo=2025-02-07T01:30:00.000000Z, hi=2025-02-07T03:59:59.999999Z}," +
                        "{lo=2025-02-07T05:00:00.000000Z, hi=2025-02-07T07:59:59.999999Z}," +
                        "{lo=2025-02-10T01:30:00.000000Z, hi=2025-02-10T03:59:59.999999Z}," +
                        "{lo=2025-02-10T05:00:00.000000Z, hi=2025-02-10T07:59:59.999999Z}]",
                "[2025-02-07,2025-02-10]#XHKG"
        );
    }

    @Test
    public void testHongKongSingleDay() throws SqlException {
        // XHKG has lunch break: 01:30-04:00 UTC and 05:00-08:00 UTC
        // 2025-10-06 (Mon) is a trading day (the day before Chung Yeung Festival)
        assertTickInterval(
                "[{lo=2025-10-06T01:30:00.000000Z, hi=2025-10-06T03:59:59.999999Z}," +
                        "{lo=2025-10-06T05:00:00.000000Z, hi=2025-10-06T07:59:59.999999Z}]",
                "2025-10-06#XHKG"
        );
    }

    @Test
    public void testHongKongTimeSuffixAtAfternoonOpen() throws SqlException {
        // Time suffix at afternoon session open
        // 2025-01-24T05:00#XHKG - XHKG afternoon opens at 05:00
        assertTickInterval(
                "[{lo=2025-01-24T05:00:00.000000Z, hi=2025-01-24T05:00:59.999999Z}]",
                "2025-01-24T05:00#XHKG"
        );
    }

    @Test
    public void testHongKongTimeSuffixAtLunchBreakStart() throws SqlException {
        // Time suffix at lunch break start (exclusive)
        // 2025-01-24T04:00#XHKG - XHKG morning ends at 04:00 (exclusive)
        assertTickInterval(
                "[]",
                "2025-01-24T04:00#XHKG"
        );
    }

    @Test
    public void testHongKongTimeSuffixBeforeLunchBreak() throws SqlException {
        // Time suffix just before lunch break
        // 2025-01-24T03:59#XHKG - just before XHKG morning session ends
        assertTickInterval(
                "[{lo=2025-01-24T03:59:00.000000Z, hi=2025-01-24T03:59:59.999999Z}]",
                "2025-01-24T03:59#XHKG"
        );
    }

    @Test
    public void testHongKongWeekend() throws SqlException {
        // 2025-01-25 (Sat) and 2025-01-26 (Sun) are weekends - no trading
        assertTickInterval(
                "[]",
                "[2025-01-25,2025-01-26]#XHKG"
        );
    }

    @Test
    public void testHongKongWithDuration() throws SqlException {
        // XHKG (with lunch break) with duration
        // 2025-01-24#XHKG;1h - extends each session by 1 hour
        assertTickInterval(
                "[{lo=2025-01-24T01:30:00.000000Z, hi=2025-01-24T04:59:59.999999Z}," +
                        "{lo=2025-01-24T05:00:00.000000Z, hi=2025-01-24T08:59:59.999999Z}]",
                "2025-01-24#XHKG;1h"
        );
    }

    @Test
    public void testHongKongWithDurationLongerThanLunchBreak() throws SqlException {
        // 2025-01-24#XHKG;2h - the duration stretches the morning session (01:30-04:00 UTC)
        // past the afternoon open (05:00 UTC), so both sessions merge into one interval
        assertTickInterval(
                "[{lo=2025-01-24T01:30:00.000000Z, hi=2025-01-24T09:59:59.999999Z}]",
                "2025-01-24#XHKG;2h"
        );
    }

    @Test
    public void testLargeTimezoneOffsetWithExchangeFilter() throws SqlException {
        // Large positive timezone offset (+14:00)
        // [2025-01-24@+14:00]#XNYS
        // 2025-01-24 in +14:00 = [2025-01-23T10:00:00Z, 2025-01-24T09:59:59.999999Z]
        // XNYS Jan 23 (Thu): 14:30-21:00 UTC -> intersection: [14:30, 20:59:59.999999]
        // XNYS Jan 24 (Fri): 14:30-21:00 UTC -> no intersection (query ends at 09:59:59.999999)
        assertTickInterval(
                "[{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-23T20:59:59.999999Z}]",
                "[2025-01-24@+14:00]#XNYS"
        );
    }

    @Test
    public void testNanosecondTimestampBoundaries() throws SqlException {
        // Tests nanosecond-precision boundaries exercising the nanos-to-micros rounding
        // in applyTickCalendarFilter's binary search.
        // XNYS Jan 24 2025 (Fri) schedule in micros: open=14:30:00.000000, close=21:00:00.000000
        // After nanos conversion: open=14:30:00.000000000, last_trading_ns=20:59:59.999999999

        // (1) Full trading day with nanos driver - schedule hi is 20:59:59.999999999 (not .999999)
        assertTickIntervalNanos(
                "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-01-24T20:59:59.999999999Z}]",
                "2025-01-24#XNYS"
        );

        // (2) Point at exact open (nanos-aligned) -> single-nanosecond overlap
        assertTickIntervalNanos(
                "[{lo=2025-01-24T14:30:00.000000000Z, hi=2025-01-24T14:30:00.000000000Z}]",
                "2025-01-24T14:30:00.000000000#XNYS"
        );

        // (3) Point 1ns before open -> no overlap
        // queryHi = 14:29:59.999999999ns, ceil to micros = 14:30:00.000000 (included in binary search)
        // but intersectInPlace correctly finds no overlap since query < schedule open
        assertTickIntervalNanos(
                "[]",
                "2025-01-24T14:29:59.999999999#XNYS"
        );

        // (4) Point 1ns after open -> overlap
        assertTickIntervalNanos(
                "[{lo=2025-01-24T14:30:00.000000001Z, hi=2025-01-24T14:30:00.000000001Z}]",
                "2025-01-24T14:30:00.000000001#XNYS"
        );

        // (5) Point at last trading nanosecond -> single-nanosecond overlap
        // queryLo = 20:59:59.999999999ns, floor to micros = 20:59:59.999999 (within schedule)
        assertTickIntervalNanos(
                "[{lo=2025-01-24T20:59:59.999999999Z, hi=2025-01-24T20:59:59.999999999Z}]",
                "2025-01-24T20:59:59.999999999#XNYS"
        );

        // (6) Point at exact close (nanos-aligned) -> no overlap (close is exclusive)
        // queryLo = 21:00:00.000000000ns > schedule hi 20:59:59.999999999ns
        assertTickIntervalNanos(
                "[]",
                "2025-01-24T21:00:00.000000000#XNYS"
        );

        // (7) Point 1ns after close -> no overlap
        // queryLo floors to 21:00:00.000000 micros; binary search still includes schedule interval
        // (since schedule hi 21:00:00.000000 >= queryLoMicros 21:00:00.000000)
        // but intersectInPlace finds no overlap
        assertTickIntervalNanos(
                "[]",
                "2025-01-24T21:00:00.000000001#XNYS"
        );

        // (8) 6-digit fractional second with nanos driver: .999999 expands to [.999999000, .999999999]
        // Just before open: entire 1us range is before 14:30:00.000000000 -> no overlap
        assertTickIntervalNanos(
                "[]",
                "2025-01-24T14:29:59.999999#XNYS"
        );

        // (9) Sub-microsecond within last trading microsecond -> overlap with 999ns range
        assertTickIntervalNanos(
                "[{lo=2025-01-24T20:59:59.999999000Z, hi=2025-01-24T20:59:59.999999999Z}]",
                "2025-01-24T20:59:59.999999#XNYS"
        );

        // (10) 6-digit fractional at close: .000000 expands to [.000000000, .000000999]
        // All 1000 nanos are at or after close -> no overlap
        assertTickIntervalNanos(
                "[]",
                "2025-01-24T21:00:00.000000#XNYS"
        );
    }

    @Test
    public void testNestedTimeListsCountBeforeCalendar() throws SqlException {
        // The outer time list values merge whenever they have added 256 intervals since the last
        // merge, and they count the merged intervals against the cap (1,024) before the calendar
        // runs after the whole expansion, as the merges of numeric brackets do. Each outer value
        // adds 50 one-second intervals that never touch, so 24 hours hold 1,200 at the last merge
        // and fail, although the session of 2025-01-02, 14:30 to 21:00 UTC, keeps 300 of them.
        final long nowTimestamp = Micros.toMicros(2025, 1, 2, 12, 0);
        final String overCapError = "Bracket expansion produces too many intervals (max 1024)";
        final StringBuilder hours20 = new StringBuilder();
        final StringBuilder hours24 = new StringBuilder();
        for (int hour = 0; hour < 24; hour++) {
            if (hour < 20) {
                hours20.append(hour == 0 ? "" : ",").append(String.format("%02d:", hour));
            }
            hours24.append(hour == 0 ? "" : ",").append(String.format("%02d:", hour));
        }
        // the even seconds from 00:00 to 01:38, and second 00 of the minutes 00 to 49
        final StringBuilder evenSeconds = new StringBuilder();
        final StringBuilder minutes = new StringBuilder();
        for (int k = 0; k < 50; k++) {
            evenSeconds.append(k == 0 ? "" : ",").append(String.format("%02d:%02d", 2 * k / 60, 2 * k % 60));
            minutes.append(k == 0 ? "" : ",").append(String.format("%02d:00", k));
        }
        assertTickIntervalErrorWithNow("2025-01-02T[" + hours24 + "][" + evenSeconds + "]#XNYS", overCapError, nowTimestamp);
        // 20 hours hold 1,000 intervals, and the session keeps the 250 of hours 15 to 19: hour 14's
        // seconds end at 14:01:38, before the open
        final LongList evenSecondsInSession = new LongList();
        for (int hour = 15; hour < 20; hour++) {
            for (int k = 0; k < 50; k++) {
                final long lo = Micros.toMicros(2025, 1, 2, hour, 0) + 2 * k * Micros.SECOND_MICROS;
                evenSecondsInSession.add(lo, lo + Micros.SECOND_MICROS - 1);
            }
        }
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        assertTickIntervalWithNow(intervalToString(driver, evenSecondsInSession), "2025-01-02T[" + hours20 + "][" + evenSeconds + "]#XNYS", nowTimestamp);
        // The same intervals as nested time lists and as numeric brackets: second 00 of the minutes
        // 00 to 49 of each hour. With 20 hours the session keeps 14:30 to 14:49 and hours 15 to 19.
        assertTickIntervalErrorWithNow("2025-01-02T[" + hours24 + "][" + minutes + "]#XNYS", overCapError, nowTimestamp);
        assertTickIntervalErrorWithNow("2025-01-02T[00..23]:[00..49]:00#XNYS", overCapError, nowTimestamp);
        final LongList minutesInSession = new LongList();
        for (int hour = 14; hour < 20; hour++) {
            for (int minute = hour == 14 ? 30 : 0; minute < 50; minute++) {
                final long lo = Micros.toMicros(2025, 1, 2, hour, minute);
                minutesInSession.add(lo, lo + Micros.SECOND_MICROS - 1);
            }
        }
        Assert.assertEquals(2 * 270, minutesInSession.size());
        final String expected = intervalToString(driver, minutesInSession);
        assertTickIntervalWithNow(expected, "2025-01-02T[" + hours20 + "][" + minutes + "]#XNYS", nowTimestamp);
        assertTickIntervalWithNow(expected, "2025-01-02T[00..19]:[00..49]:00#XNYS", nowTimestamp);
    }

    @Test
    public void testNonTradingDayWithDuration() throws SqlException {
        // Non-trading day with duration - still empty
        // 2025-01-25#XNYS;1h - Saturday is not a trading day
        assertTickInterval(
                "[]",
                "2025-01-25#XNYS;1h"
        );
    }

    @Test
    public void testNyseDateList() throws SqlException {
        // Explicit date list with tick calendar - Mon and Wed
        assertTickInterval(
                "[{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-29T14:30:00.000000Z, hi=2025-01-29T20:59:59.999999Z}]",
                "[2025-01-27,2025-01-29]#XNYS"
        );
    }

    @Test
    public void testNyseDateListWithNonTradingDay() throws SqlException {
        // Date list where one date is a non-trading day (Saturday)
        // Only the trading day should appear in output
        assertTickInterval(
                "[{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}]",
                "[2025-01-25,2025-01-27]#XNYS"
        );
    }

    @Test
    public void testNyseGoodFriday() throws SqlException {
        // NYSE week ending on Good Friday (Apr 18), DST active: 13:30-20:00 UTC
        // Apr 14 (Mon) through Apr 18 (Fri); Apr 18 is Good Friday, closed
        assertTickInterval(
                "[{lo=2025-04-14T13:30:00.000000Z, hi=2025-04-14T19:59:59.999999Z}," +
                        "{lo=2025-04-15T13:30:00.000000Z, hi=2025-04-15T19:59:59.999999Z}," +
                        "{lo=2025-04-16T13:30:00.000000Z, hi=2025-04-16T19:59:59.999999Z}," +
                        "{lo=2025-04-17T13:30:00.000000Z, hi=2025-04-17T19:59:59.999999Z}]",
                "2025-04-[14..18]#XNYS"
        );
    }

    @Test
    public void testNyseIndependenceDayEarlyClose() throws SqlException {
        // NYSE around Independence Day 2025, DST active: normal hours 13:30-20:00 UTC
        // Jul 2 (Wed) normal, Jul 3 (Thu) early close at 17:00 UTC (1:00 PM ET),
        // Jul 4 (Fri) Independence Day, Jul 5-6 (weekend), Jul 7 (Mon) normal
        assertTickInterval(
                "[{lo=2025-07-02T13:30:00.000000Z, hi=2025-07-02T19:59:59.999999Z}," +
                        "{lo=2025-07-03T13:30:00.000000Z, hi=2025-07-03T16:59:59.999999Z}," +
                        "{lo=2025-07-07T13:30:00.000000Z, hi=2025-07-07T19:59:59.999999Z}]",
                "2025-07-[02..07]#XNYS"
        );
    }

    @Test
    public void testNyseIsoWeek() throws SqlException {
        // ISO week 2025-W05 is Mon Jan 27 to Sun Feb 2
        // NYSE trading days in that week: Mon, Tue, Wed, Thu, Fri (Jan 27-31)
        assertTickInterval(
                "[{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}," +
                        "{lo=2025-01-29T14:30:00.000000Z, hi=2025-01-29T20:59:59.999999Z}," +
                        "{lo=2025-01-30T14:30:00.000000Z, hi=2025-01-30T20:59:59.999999Z}," +
                        "{lo=2025-01-31T14:30:00.000000Z, hi=2025-01-31T20:59:59.999999Z}]",
                "2025-W05#XNYS"
        );
    }

    @Test
    public void testNyseMonthPartial() throws SqlException {
        // Test a few days within a month - verifies weekends are excluded
        // 2025-01-29 (Wed) through 2025-02-02 (Sun)
        // Trading days: Wed, Thu, Fri (Jan 29-31)
        assertTickInterval(
                "[{lo=2025-01-29T14:30:00.000000Z, hi=2025-01-29T20:59:59.999999Z}," +
                        "{lo=2025-01-30T14:30:00.000000Z, hi=2025-01-30T20:59:59.999999Z}," +
                        "{lo=2025-01-31T14:30:00.000000Z, hi=2025-01-31T20:59:59.999999Z}]",
                "2025-01-[29..31]#XNYS"
        );
    }

    @Test
    public void testNyseSingleDay() throws SqlException {
        // XNYS (NYSE) has no lunch break: 13:30-20:00 UTC (DST active in Sep)
        // 2025-09-15 is Monday
        assertTickInterval(
                "[{lo=2025-09-15T13:30:00.000000Z, hi=2025-09-15T19:59:59.999999Z}]",
                "2025-09-15#XNYS"
        );
    }

    @Test
    public void testNyseThanksgivingEarlyClose() throws SqlException {
        // NYSE around Thanksgiving 2025, post-DST: normal hours 14:30-21:00 UTC
        // Nov 26 (Wed) normal, Nov 27 (Thu) Thanksgiving (closed),
        // Nov 28 (Fri) Black Friday early close at 18:00 UTC (1:00 PM ET)
        assertTickInterval(
                "[{lo=2025-11-26T14:30:00.000000Z, hi=2025-11-26T20:59:59.999999Z}," +
                        "{lo=2025-11-28T14:30:00.000000Z, hi=2025-11-28T17:59:59.999999Z}]",
                "2025-11-[26..28]#XNYS"
        );
    }

    @Test
    public void testNyseWithDateRange() throws SqlException {
        // Date range with tick calendar
        // 2025-01-[24..28] spans Fri, Sat, Sun, Mon, Tue - trading days are Fri, Mon, Tue
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}]",
                "2025-01-[24..28]#XNYS"
        );
    }

    @Test
    public void testPerElementExchangeFilterWithDuration() throws SqlException {
        // Per-element exchange filter with global duration
        // [2025-01-24#XNYS,2025-02-03#XHKG];1h
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}," +
                        "{lo=2025-02-03T01:30:00.000000Z, hi=2025-02-03T08:59:59.999999Z}]",
                "[2025-01-24#XNYS,2025-02-03#XHKG];1h"
        );
    }

    @Test
    public void testPerElementTimezoneWithGlobalTimezoneAndExchangeFilter() throws SqlException {
        // Per-element timezone takes precedence over global timezone
        // [2025-01-24@-05:00,2025-01-27]@+08:00#XNYS
        // Jan 24 uses -05:00: [05:00 UTC, next day 04:59:59.999999 UTC]
        // Jan 27 uses global +08:00: [2025-01-26T16:00 UTC, 2025-01-27T15:59:59.999999 UTC]
        // XNYS hours: 14:30-21:00 UTC
        // Jan 24: intersection [14:30, 20:59:59.999999]
        // Jan 26 (Sun) no trading, Jan 27: intersection [14:30, 15:59:59.999999]
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T15:59:59.999999Z}]",
                "[2025-01-24@-05:00,2025-01-27]@+08:00#XNYS"
        );
    }

    @Test
    public void testPointInTimeRangeElementCalendar() throws SqlException {
        // A range between two points in time keeps the parts of its interval in the sessions of the
        // tick calendar of its element, and ends each later by the duration of the list, as the tick
        // calendar of the list does, at every check level. It ignores the time part of the list. On
        // Friday 2025-01-24 the XNYS session runs from 14:30 to 21:00Z, and the range from 13:30 to
        // 15:30Z.
        final String[][] durations = {
                // the duration, and the interval that it makes of the part of the range in the
                // session, by hand, or null where the list form gives it
                {"", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T15:30:00.000000Z}]"},
                {";1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]"},
                {";30m", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]"},
                {";0s", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T15:30:00.000000Z}]"},
                {";-30m", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T15:00:00.000000Z}]"},
                {";1d", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-25T15:30:00.000000Z}]"},
                {";1w", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-31T15:30:00.000000Z}]"},
                {";1M", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-02-24T15:30:00.000000Z}]"},
                {";1y", "[{lo=2025-01-24T14:30:00.000000Z, hi=2026-01-24T15:30:00.000000Z}]"},
                // an end before the start
                {";-2h", null}
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final long friday = driver.parseFloorLiteral("2025-01-24T15:30:00.000000Z");
            for (String[] duration : durations) {
                final String list = "[$now - 2h..$now]#XNYS" + duration[0];
                final String expected = parseTickExpr(driver, list, friday);
                if (duration[1] != null) {
                    Assert.assertEquals(list + context, forTimestampType(duration[1], timestampType), expected);
                }
                Assert.assertEquals(list + context, expected, evaluateCompiledTickExpr(driver, list, friday));
                assertParsedAtEveryCheckLevel(driver, "[$now - 2h..$now#XNYS]" + duration[0], friday, expected);
                assertCompiledParsesOnEvaluation(driver, "[$now - 2h..$now#XNYS]" + duration[0], friday, expected);
            }
            // a Saturday, and the Friday before the session opens
            assertParsedAtEveryCheckLevel(driver, "[$now - 2h..$now#XNYS]", driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z"), "[]");
            assertParsedAtEveryCheckLevel(driver, "[$now - 2h..$now#XNYS]", driver.parseFloorLiteral("2025-01-24T03:00:00.000000Z"), "[]");
            // 11:30 to 15:30 at -01:00 is 12:30 to 16:30Z
            final String atMinusOne = forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]", timestampType);
            Assert.assertEquals(context, atMinusOne, parseTickExpr(driver, "[$now - 4h..$now]@UTC-01#XNYS", friday));
            assertParsedAtEveryCheckLevel(driver, "[$now - 4h..$now@UTC-01#XNYS]", friday, atMinusOne);
            // XHKG trades from 01:30 to 04:00Z and from 05:00 to 08:00Z on Monday 2025-01-27, and the
            // range runs from 02:30 to 04:30Z
            final long monday = driver.parseFloorLiteral("2025-01-27T04:30:00.000000Z");
            final String morning = forTimestampType("[{lo=2025-01-27T02:30:00.000000Z, hi=2025-01-27T03:59:59.999999Z}]", timestampType);
            Assert.assertEquals(context, morning, parseTickExpr(driver, "[$now - 2h..$now]#XHKG", monday));
            assertParsedAtEveryCheckLevel(driver, "[$now - 2h..$now#XHKG]", monday, morning);
            final String morningAndHour = forTimestampType("[{lo=2025-01-27T02:30:00.000000Z, hi=2025-01-27T04:59:59.999999Z}]", timestampType);
            Assert.assertEquals(context, morningAndHour, parseTickExpr(driver, "[$now - 2h..$now]#XHKG;1h", monday));
            assertParsedAtEveryCheckLevel(driver, "[$now - 2h..$now#XHKG];1h", monday, morningAndHour);
            // the time part of the list
            final String withHour = forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]", timestampType);
            Assert.assertEquals(context, withHour, parseTickExpr(driver, "[$now - 2h..$now]T09:00#XNYS;1h", friday));
            assertParsedAtEveryCheckLevel(driver, "[$now - 2h..$now#XNYS]T09:00;1h", friday, withHour);
            assertCompiledParsesOnEvaluation(driver, "[$now - 2h..$now#XNYS]T09:00;1h", friday, withHour);
        }
    }

    @Test
    public void testPointInTimeRangeElementCalendarOverIntervalLimit() throws SqlException {
        // A range between two points in time under the tick calendar of its element becomes an
        // interval for each session, and the interval limit counts them, as it counts those of the
        // tick calendar of the list. From 2025-01-01T12:00 to 2025-01-31T12:00Z, XNYS has the 19
        // sessions from 01-02 to 01-30: the weekdays but the closures on 01-09 and 01-20, each from
        // 14:30 to 21:00Z.
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String limitError = "error: Bracket expansion produces too many intervals (max 16)";
        final String element = "[$now - 30d..$now#XNYS]";
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final String context = " [" + ColumnType.nameOf(timestampType) + ']';
            final LongList expected = new LongList();
            for (LocalDate day = LocalDate.of(2025, 1, 2); !day.isAfter(LocalDate.of(2025, 1, 30)); day = day.plusDays(1)) {
                if (day.getDayOfWeek() != DayOfWeek.SATURDAY && day.getDayOfWeek() != DayOfWeek.SUNDAY && day.getDayOfMonth() != 9 && day.getDayOfMonth() != 20) {
                    final long dayStart = driver.fromDays((int) day.toEpochDay());
                    expected.add(dayStart + driver.fromMinutes(14 * 60 + 30), dayStart + driver.fromHours(21) - 1);
                }
            }
            Assert.assertEquals(context, 2 * 19, expected.size());
            final String sessions = intervalToString(driver, expected);
            final long now = driver.parseFloorLiteral("2025-01-31T12:00:00.000000Z");
            for (int checks : new int[]{IntervalUtils.TICK_CHECK_ALL, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT}) {
                Assert.assertEquals(context, limitError, parseTickExpr(smallLimits, driver, "[$now - 30d..$now]#XNYS", now, checks));
                Assert.assertEquals(context, limitError, parseTickExpr(smallLimits, driver, element, now, checks));
            }
            Assert.assertEquals(context, sessions, parseTickExpr(smallLimits, driver, "[$now - 30d..$now]#XNYS", now, 0));
            Assert.assertEquals(context, sessions, parseTickExpr(smallLimits, driver, element, now, 0));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, element, 0, element.length(), 7)) {
                Assert.assertTrue(context, compiled.isParsedOnEvaluation());
                try {
                    compiled.validate(now);
                    Assert.fail("validate should fail: " + element + context);
                } catch (SqlException e) {
                    Assert.assertEquals(context, limitError, "error: " + e.getFlyweightMessage());
                    Assert.assertEquals(context, 7, e.getPosition());
                }
            }
            // the default limits
            Assert.assertEquals(context, sessions, parseTickExpr(driver, element, now));
            // a range of days after the range: the sessions do not merge into one interval of the
            // range, so the check of each day counts them, as for a range of days under the tick
            // calendar of its element
            final String rangeOfDays = "[$today - 30d..$today#XNYS, $today - 30d..$today]";
            Assert.assertEquals(context, "error: Date range expansion produces too many intervals (max 16)", parseTickExpr(smallLimits, driver, rangeOfDays, now, IntervalUtils.TICK_CHECK_ALL));
            Assert.assertEquals(
                    context,
                    parseTickExpr(smallLimits, driver, rangeOfDays, now, IntervalUtils.TICK_CHECK_ALL),
                    parseTickExpr(smallLimits, driver, "[$now - 30d..$now#XNYS, $today - 30d..$today]", now, IntervalUtils.TICK_CHECK_ALL)
            );
        }
    }

    @Test
    public void testPointInTimeRangeElementCalendarWithListFilters() throws SqlException {
        // The tick calendar of an element replaces the day filter of the list, as it does on a day
        // of a range of days; a day filter of the element runs before the tick calendar of the list;
        // and the tick calendar of the list runs after the one of the element, on what that keeps.
        // On Friday 2025-01-24, XNYS trades from 14:30 to 21:00Z, XHKG from 01:30 to 04:00Z and from
        // 05:00 to 08:00Z, and the range runs from 13:30 to 15:30Z.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral("2025-01-24T15:30:00.000000Z");
            final String kept = forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T15:30:00.000000Z}]", timestampType);
            // a range of days does the same
            Assert.assertEquals(kept, parseTickExpr(driver, "[$today..$now#XNYS]#Sun", friday));
            final String[][] cases = {
                    {"[$now - 2h..$now#XNYS]#Sun", kept},
                    {"[$now - 2h..$now#Fri]#XNYS", kept},
                    {"[$now - 2h..$now#Sun]#XNYS", "[]"},
                    {"[$now - 2h..$now#XNYS]#XHKG", "[]"}
            };
            for (String[] c : cases) {
                assertParsedAtEveryCheckLevel(driver, c[0], friday, c[1]);
                assertCompiledParsesOnEvaluation(driver, c[0], friday, c[1]);
            }
        }
    }

    @Test
    public void testPointInTimeRangeElementCalendarWithRepeatingDuration() throws SqlException {
        // A tick calendar rejects repeating interval suffixes (duration;period;count) even when no
        // session overlaps the range, matching the active-session error so a prepared statement
        // never passes validation off-hours and fails later during WAL apply.
        // The XNYS session of Friday 2025-01-24 runs from 14:30 to 21:00Z.
        final String element = "[$now - 1h..$now#XNYS];1h;1d;3";
        final String error = "error: Expected number before unit ';'";
        final String[] nows = {
                "2025-01-24T15:00:00.000000Z",
                "2025-01-24T03:00:00.000000Z",
                "2025-01-25T15:00:00.000000Z"
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String nowText : nows) {
                final long timestamp = driver.parseFloorLiteral(nowText);
                final String context = " at " + nowText + " [" + ColumnType.nameOf(timestampType) + ']';
                Assert.assertEquals(element + context, error, parseTickExpr(driver, "[$now - 1h..$now]#XNYS;1h;1d;3", timestamp));
                Assert.assertEquals(element + context, error, parseTickExpr(driver, "[$today..$now#XNYS];1h;1d;3", timestamp));
                Assert.assertEquals(element + context, error, parseTickExpr(driver, "$now - 1h..$now#XNYS;1h;1d;3", timestamp));
                assertParsedAtEveryCheckLevel(driver, element, timestamp, error);
            }
            // Compile-time validation rejects the literal at off-hours 03:00Z too.
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, element, 0, element.length(), 7)) {
                Assert.assertTrue(compiled.isParsedOnEvaluation());
                for (String nowText : nows) {
                    final long timestamp = driver.parseFloorLiteral(nowText);
                    try {
                        compiled.validate(timestamp);
                        Assert.fail("validate should fail: " + element + " at " + nowText);
                    } catch (SqlException e) {
                        Assert.assertEquals(error, "error: " + e.getFlyweightMessage());
                        Assert.assertEquals(7, e.getPosition());
                    }
                    try {
                        compiled.evaluate(new LongList(), timestamp);
                        Assert.fail("evaluation should fail: " + element + " at " + nowText);
                    } catch (CairoException e) {
                        Assert.assertEquals(error, "error: " + e.getFlyweightMessage());
                        Assert.assertEquals(7, e.getPosition());
                    }
                }
            }
        }
    }

    @Test
    public void testPointInTimeRangeSuffixUnderTickCalendar() {
        // A range between two points in time under a tick calendar: the parser checks the text after
        // the first ';' whether or not the session holds the range, and adds the duration to the end
        // of what the session keeps of it, as the compiled form does. The session of the trading
        // Friday 2025-01-24 runs from 14:30 to 21:00Z: at 15:00Z it holds the end of the range, at
        // 03:00Z nothing of it, and the Saturday has none.
        final String[] nows = {"2025-01-24T15:00:00.000000Z", "2025-01-24T03:00:00.000000Z", "2025-01-25T15:00:00.000000Z"};
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final boolean isNano = ColumnType.isTimestampNano(timestampType);
            for (String nowText : nows) {
                final long now = driver.parseFloorLiteral(nowText);
                final String context = " at " + nowText + " [" + ColumnType.nameOf(timestampType) + ']';
                // the compiled form parses an expression with a unit that the drivers do not add on
                // every evaluation
                final String unknownUnit = "$now - 1h..$now#XNYS;1x";
                Assert.assertEquals(unknownUnit + context, "error: Invalid duration unit: x", parseTickExpr(driver, unknownUnit, now));
                Assert.assertEquals(unknownUnit + context, "error: Invalid duration unit: x", evaluateCompiledTickExpr(driver, unknownUnit, now));
                // one ';' more parses on evaluation and fails with the exact parser error
                final String oneMore = "$now - 1h..$now#XNYS;1h;1d";
                Assert.assertEquals(oneMore + context, "error: Invalid interval format: ;1h;1d", parseTickExpr(driver, oneMore, now));
                Assert.assertEquals(oneMore + context, "error: Invalid interval format: ;1h;1d", evaluateCompiledTickExpr(driver, oneMore, now));
                // the session keeps 14:30 to 15:00 of the range at 15:00Z, and the duration takes its
                // end to 16:00
                final String wellFormed = "$now - 1h..$now#XNYS;1h";
                final String expected = nowText.equals(nows[0])
                        ? "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]"
                        : "[]";
                final String expectedForType = isNano ? expected.replace("00Z", "00000Z") : expected;
                Assert.assertEquals(wellFormed + context, expectedForType, parseTickExpr(driver, wellFormed, now));
                Assert.assertEquals(wellFormed + context, expectedForType, evaluateCompiledTickExpr(driver, wellFormed, now));
                // date list with unknown duration unit and bare repeating suffix also fail regardless
                // of whether a session holds the range
                final String listUnknownUnit = "[$now - 1h..$now]#XNYS;1x";
                Assert.assertEquals(listUnknownUnit + context, "error: Invalid duration unit: x", parseTickExpr(driver, listUnknownUnit, now));
                Assert.assertEquals(listUnknownUnit + context, "error: Invalid duration unit: x", evaluateCompiledTickExpr(driver, listUnknownUnit, now));
                final String repeating = "$now - 1h..$now#XNYS;1h;1d;3";
                Assert.assertEquals(repeating + context, "error: Expected number before unit ';'", parseTickExpr(driver, repeating, now));
                Assert.assertEquals(repeating + context, "error: Expected number before unit ';'", evaluateCompiledTickExpr(driver, repeating, now));
            }
        }
    }

    @Test
    public void testSameDateDifferentTimezonesWithExchangeFilter() throws SqlException {
        // Same date with different timezones
        // [2025-01-24@+12:00,2025-01-24@-12:00]#XNYS
        // 2025-01-24 in +12:00 = [2025-01-23T12:00:00Z, 2025-01-24T11:59:59.999999Z]
        //   -> XNYS Jan 23 (Thu): 14:30-21:00 UTC intersects -> [14:30, 20:59:59.999999]
        // 2025-01-24 in -12:00 = [2025-01-24T12:00:00Z, 2025-01-25T11:59:59.999999Z]
        //   -> XNYS Jan 24 (Fri): 14:30-21:00 UTC intersects -> [14:30, 20:59:59.999999]
        assertTickInterval(
                "[{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-23T20:59:59.999999Z}," +
                        "{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]",
                "[2025-01-24@+12:00,2025-01-24@-12:00]#XNYS"
        );
    }

    @Test
    public void testSingleElementWithExchangeFilterAndMultiDayDuration() throws SqlException {
        // Single element in brackets with exchange filter and multi-day duration
        // [2025-01-24#XNYS];1d - trading day extends by 1 day
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-25T20:59:59.999999Z}]",
                "[2025-01-24#XNYS];1d"
        );
    }

    @Test
    public void testSingleElementWithExchangeFilterAndMultiDayDurationFiltersOut() throws SqlException {
        // Single element with exchange filter and duration where base day is non-trading
        // [2025-01-25#XNYS];1d - Saturday, so empty even with duration
        assertTickInterval(
                "[]",
                "[2025-01-25#XNYS];1d"
        );
    }

    @Test
    public void testSingleNonTradingDay() throws SqlException {
        // Single non-trading day (Saturday)
        // 2025-01-25#XNYS - Saturday is not a trading day
        assertTickInterval(
                "[]",
                "2025-01-25#XNYS"
        );
    }

    @Test
    public void testThreeDatesWithGlobalFilter() throws SqlException {
        // Three dates with global exchange filter - Fri, Mon, Tue
        // [2025-01-24,2025-01-27,2025-01-28]#XNYS
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}," +
                        "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T20:59:59.999999Z}]",
                "[2025-01-24,2025-01-27,2025-01-28]#XNYS"
        );
    }

    @Test
    public void testThreeDatesWithGlobalFilterSomeFiltered() throws SqlException {
        // Three dates with global exchange filter where some are non-trading
        // [2025-01-24,2025-01-25,2025-01-27]#XNYS - Jan 25 is Saturday
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}," +
                        "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T20:59:59.999999Z}]",
                "[2025-01-24,2025-01-25,2025-01-27]#XNYS"
        );
    }

    @Test
    public void testTimeSuffixAndExchangeFilterWithDuration() throws SqlException {
        // Time suffix + exchange filter + duration
        // 2025-01-[24..28]T15:00#XNYS;1h
        // 15:00 UTC is within XNYS hours, so:
        // 1. take the minute at 15:00: [15:00, 15:01)
        // 2. extend it by an hour, getting [15:00, 16:01)
        assertTickInterval(
                "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}," +
                        "{lo=2025-01-27T15:00:00.000000Z, hi=2025-01-27T16:00:59.999999Z}," +
                        "{lo=2025-01-28T15:00:00.000000Z, hi=2025-01-28T16:00:59.999999Z}]",
                "2025-01-[24..28]T15:00#XNYS;1h"
        );
    }

    @Test
    public void testTimeSuffixAtMarketCloseBoundary() throws SqlException {
        // Time suffix at market close boundary
        // 2025-01-24T20:59#XNYS - just before XNYS closes at 21:00 UTC
        assertTickInterval(
                "[{lo=2025-01-24T20:59:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]",
                "2025-01-24T20:59#XNYS"
        );
    }

    @Test
    public void testTimeSuffixAtMarketCloseExact() throws SqlException {
        // Time suffix exactly at market close (exclusive)
        // 2025-01-24T21:00#XNYS - XNYS closes at 21:00, so this minute is outside
        assertTickInterval(
                "[]",
                "2025-01-24T21:00#XNYS"
        );
    }

    @Test
    public void testTimeSuffixAtMarketOpen() throws SqlException {
        // Time suffix exactly at market open
        // 2025-01-24T14:30#XNYS - XNYS opens at 14:30 UTC
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T14:30:59.999999Z}]",
                "2025-01-24T14:30#XNYS"
        );
    }

    @Test
    public void testTimeSuffixInsidePerElementBrackets() throws SqlException {
        // Time suffix inside per-element with exchange filter
        // [2025-01-24T15:00#XNYS] - 15:00 is within XNYS trading hours
        assertTickInterval(
                "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:59.999999Z}]",
                "[2025-01-24T15:00#XNYS]"
        );
    }

    @Test
    public void testTimeSuffixInsidePerElementBracketsOutsideHours() throws SqlException {
        // Time suffix inside per-element, outside trading hours
        // [2025-01-24T10:00#XNYS] - 10:00 UTC is before XNYS opens (14:30)
        assertTickInterval(
                "[]",
                "[2025-01-24T10:00#XNYS]"
        );
    }

    @Test
    public void testTimeSuffixOutsideTradingHours() throws SqlException {
        // Time suffix that falls outside all trading sessions
        // 2025-02-03T04:30#XHKG - 04:30 is in lunch break (04:00-05:00)
        assertTickInterval(
                "[]",
                "2025-02-03T04:30#XHKG"
        );
    }

    @Test
    public void testTimeSuffixTimezoneExchangeFilterDuration() throws SqlException {
        // Time suffix + timezone + exchange filter + duration
        // 2025-01-[24..28]T15:00@-05:00#XNYS;1h
        // 15:00 in -05:00 = 20:00 UTC (within XNYS 14:30-21:00)
        // After exchange filter intersection: [20:00, 20:00:59.999999]
        // After ;1h duration: [20:00, 21:00:59.999999]
        assertTickInterval(
                "[{lo=2025-01-24T20:00:00.000000Z, hi=2025-01-24T21:00:59.999999Z}," +
                        "{lo=2025-01-27T20:00:00.000000Z, hi=2025-01-27T21:00:59.999999Z}," +
                        "{lo=2025-01-28T20:00:00.000000Z, hi=2025-01-28T21:00:59.999999Z}]",
                "2025-01-[24..28]T15:00@-05:00#XNYS;1h"
        );
    }

    @Test
    public void testTimezoneWithExchangeFilter() throws SqlException {
        // NYSE timezone (EST = -05:00) applied first, then exchange filter intersects
        // 2025-01-24@-05:00#XNYS
        // 2025-01-24 (Fri) in -05:00 (EST) = [2025-01-24T05:00:00Z, 2025-01-25T04:59:59.999999Z]
        // XNYS Jan 24 (Fri): 14:30-21:00 UTC -> intersection: [14:30, 20:59:59.999999]
        // Jan 25 is Saturday - no trading
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]",
                "2025-01-24@-05:00#XNYS"
        );
    }

    @Test
    public void testTimezoneWithExchangeFilterAndDuration() throws SqlException {
        // NYSE timezone + exchange filter + duration
        // 2025-01-24@-05:00#XNYS;1h
        // 2025-01-24 in -05:00 = [2025-01-24T05:00:00Z, 2025-01-25T04:59:59.999999Z]
        // XNYS Jan 24: 14:30-21:00 UTC -> intersection: [14:30, 20:59:59.999999]
        // With ;1h duration: [14:30, 21:59:59.999999]
        assertTickInterval(
                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]",
                "2025-01-24@-05:00#XNYS;1h"
        );
    }

    @Test
    public void testTimezoneWithExchangeFilterWeekend() throws SqlException {
        // Weekend day in NYSE timezone
        // 2025-01-25@-05:00#XNYS - Saturday in EST
        // 2025-01-25 in -05:00 = [2025-01-25T05:00:00Z, 2025-01-26T04:59:59.999999Z]
        // Jan 25 (Sat) - no trading, Jan 26 (Sun) - no trading
        assertTickInterval(
                "[]",
                "2025-01-25@-05:00#XNYS"
        );
    }

    @Test
    public void testTimezoneWithHongKongExchange() throws SqlException {
        // Timezone with XHKG (which has lunch break)
        // 2025-02-03@+08:00#XHKG
        // 2025-02-03 (Mon) in +08:00 = [2025-02-02T16:00:00Z, 2025-02-03T15:59:59.999999Z]
        // XHKG Feb 3: 01:30-04:00, 05:00-08:00 UTC
        // Feb 2 (Sun) - no trading
        // Feb 3: intersection with [..., 15:59:59.999999] gives both sessions: [01:30-03:59:59.999999], [05:00-07:59:59.999999]
        assertTickInterval(
                "[{lo=2025-02-03T01:30:00.000000Z, hi=2025-02-03T03:59:59.999999Z}," +
                        "{lo=2025-02-03T05:00:00.000000Z, hi=2025-02-03T07:59:59.999999Z}]",
                "2025-02-03@+08:00#XHKG"
        );
    }

    @Test
    public void testUnknownDurationUnitWithTickCalendarAgreesWithBindVariable() throws SqlException {
        // A literal with a duration unit that the timestamp drivers do not add evaluates to what a
        // bind variable with the same expression parses to. On every day of the week (including the
        // 2025-01-20 holiday and the weekend), both fail with the unknown-unit error.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String expression : new String[]{"[$today]#XNYS;1x", "$today#XNYS;1x", "[$today]T15:00#XNYS;1x", "[$today#XNYS];1x"}) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
                    for (int day = 20; day <= 26; day++) {
                        final String context = expression + " at 2025-01-" + day + "T12:00Z";
                        final long now = driver.parseFloorLiteral("2025-01-" + day + "T12:00:00.000000Z");
                        final LongList out = new LongList();
                        String parsed;
                        try {
                            IntervalUtils.parseTickExpr(driver, configuration, expression, 0, expression.length(), 0, out, sink, now);
                            parsed = intervalToString(driver, out);
                        } catch (SqlException e) {
                            parsed = "error: " + e.getFlyweightMessage();
                        }
                        out.clear();
                        String evaluated;
                        try {
                            compiled.evaluate(out, now);
                            evaluated = intervalToString(driver, out);
                        } catch (CairoException e) {
                            evaluated = "error: " + e.getFlyweightMessage();
                        }
                        Assert.assertEquals(context, parsed, evaluated);
                        Assert.assertEquals(context, "error: Invalid duration unit: x", evaluated);
                    }
                }
            }
        }
        // A unit that the drivers add keeps the IR, which adds the duration to the end of the session
        // of the day, from 14:30 to 21:00, as the parser does
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO);
        final long now = driver.parseFloorLiteral("2025-01-24T12:00:00.000000Z");
        final String expected = "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]";
        final String expression = "[$today]#XNYS;1h";
        assertTickIntervalWithNow(expected, expression, now);
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            final LongList out = new LongList();
            compiled.evaluate(out, now);
            Assert.assertEquals(expected, intervalToString(driver, out));
            Assert.assertFalse(compiled.isParsedOnEvaluation());
        }
    }

    @Test
    public void testUnknownOffsetUnitWithTickCalendarAgreesWithBindVariable() throws SqlException {
        // A literal with a date variable offset unit that the timestamp drivers do not add evaluates to
        // what a bind variable with the same expression parses to: both fail with the error of the unit
        // on every day of the week, including holidays, weekends and own-extent calendar lists with a
        // fixed date.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String[] expression : new String[][]{
                    {"[$today + 1x]#XNYS;1h", "x"},
                    {"$now - 1H#XNYS;1h", "H"},
                    {"[$today..$today + 1x]T15:00#XNYS;1h", "x"},
                    {"[2025-01-24, $today + 1H]#XNYS;1h", "H"}
            }) {
                final String expr = expression[0];
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                        driver, configuration, expr, 0, expr.length(), 0
                )) {
                    Assert.assertTrue(expr, compiled.isParsedOnEvaluation());
                    for (int day = 20; day <= 26; day++) {
                        final String context = expr + " at 2025-01-" + day + "T12:00Z";
                        final long now = driver.parseFloorLiteral("2025-01-" + day + "T12:00:00.000000Z");
                        final LongList out = new LongList();
                        String parsed;
                        try {
                            IntervalUtils.parseTickExpr(
                                    driver, configuration, expr, 0, expr.length(), 0, out, sink, now
                            );
                            parsed = intervalToString(driver, out);
                        } catch (SqlException e) {
                            parsed = "error: " + e.getFlyweightMessage();
                        }
                        out.clear();
                        String evaluated;
                        try {
                            compiled.evaluate(out, now);
                            evaluated = intervalToString(driver, out);
                        } catch (CairoException e) {
                            evaluated = "error: " + e.getFlyweightMessage();
                        }
                        Assert.assertEquals(context, parsed, evaluated);
                        Assert.assertEquals(context, "error: Invalid time unit: " + expression[1], evaluated);
                    }
                }
            }
        }
        // D is a known day offset unit, so both bare and own-extent calendar list forms keep their IR:
        // on Thursday 2025-01-23, $today + 1D is Friday 2025-01-24, whose session extends by 1h
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO);
        final long now = driver.parseFloorLiteral("2025-01-23T12:00:00.000000Z");
        for (String[] known : new String[][]{
                {"$today + 1D#XNYS;1h", "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]"},
                {
                        "[2025-01-23, $today + 1D]#XNYS;1h",
                        "[{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-23T21:59:59.999999Z},"
                                + "{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]"
                }
        }) {
            assertTickIntervalWithNow(known[1], known[0], now);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                    driver, configuration, known[0], 0, known[0].length(), 0
            )) {
                final LongList out = new LongList();
                compiled.evaluate(out, now);
                Assert.assertEquals(known[1], intervalToString(driver, out));
                Assert.assertFalse(compiled.isParsedOnEvaluation());
            }
        }
    }

    @Test
    public void testWorkdayExpressionMatchesXnys() throws SqlException {
        // 09:30 America/New_York in January (EST, UTC-5) = 14:30 UTC
        // 6h30m duration from 09:30 = 16:00 ET = 21:00 UTC
        // This should produce the same intervals as the XNYS exchange calendar
        LongList out1 = new LongList();
        LongList out2 = new LongList();
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);

        String expr1 = "2025-01-[02..8,10..19,21..31]T09:30@America/New_York#workday;6h30m";
        String expr2 = "2025-01-[01..31]#XNYS";

        IntervalUtils.parseTickExpr(driver, configuration, expr1, 0, expr1.length(), 0, out1, sink);
        IntervalUtils.parseTickExpr(driver, configuration, expr2, 0, expr2.length(), 0, out2, sink);

        Assert.assertEquals(intervalToString(driver, out1), intervalToString(driver, out2));
    }

    @Test
    public void testCompiledStaticRunMergesAppendedDateVarsLocally() throws SqlException {
        // Range-free compiled lists with multiple static intervals emit the pre-merged static run
        // ahead of dynamic date variables and merge only the appended dynamic intervals via
        // unionAppendedIntervals() instead of quicksorting all S + D intervals on every evaluation.
        final String carried780 = "[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m";
        final String carried1020 = "[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1m";
        final String carried1020Desc = "[$today, 2025-01-24T[16,15,14,13,12,11,10,09,08,07,06,05,04,03,02,01,00]:[00..59]:00]#XNYS;1m";
        final String carried1020Ny = "[$today, 2025-01-24T[00..16]:[00..59]:00]@America/New_York#XNYS;1m";
        final String carried1020NoDur = "[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS";
        final String manyDays = "[$today, 2025-[01..03]-[01..28]]#XNYS;1h";
        final String twoUnsortedStatics = "[$today, 2025-01-24T[00..04]:[00..59]:00, 2025-01-22T[00..04]:[00..59]:00]#XNYS;1m";
        final String smallDesc = "[$today, 2025-01-24T[15,14,13,12]:[00..59]:00]#XNYS;1m";
        final String nestedStatic = "[$today, 2025-01-24, 2025-01-24T15:00]#XNYS";
        final String multiDynamic = "[$tomorrow, $today, $yesterday, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m";

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long wednesday = driver.parseFloorLiteral("2025-01-22T12:00:00.000000Z");
            final long holiday = driver.parseFloorLiteral("2025-01-20T12:00:00.000000Z");
            final LongList out = new LongList();

            // Range-free calendar lists pre-intersect their static run S with exchangeSchedule once
            // at compile time so evaluate() intersects only dynamic intervals D and computes
            // (S intersect E) union (D intersect E).
            // Columns: {expr, expectedElems, expectedPreMergedIntervals, expectedCalUnion, expectedFinalUnion}
            final Object[][] carriedCases = {
                    {carried780, 781, 0, 0L, 0L},
                    {carried1020, 1_021, 150, 3L, 151L},
                    {carried1020Desc, 1_021, 150, 3L, 151L},
                    {carried1020Ny, 1_021, 390, 3L, 391L},
                    {carried1020NoDur, 1_021, 150, 0L, 3L},
                    {twoUnsortedStatics, 601, 0, 0L, 0L},
                    {smallDesc, 241, 90, 3L, 91L},
                    {nestedStatic, 3, 1, 0L, 3L},
                    // 3 dynamic single vars ($tomorrow, $today, $yesterday = 2025-01-28, 27, 26)
                    // with empty pre-intersected static run: only the 3 dynamic vars enter
                    // applyTickCalendarFilter() -> calUnion = 3 (vs 783 unmerged / 5 before).
                    // Monday and Tuesday sessions survive XNYS and get extended by ;1m -> finalUnionCount = 2.
                    {multiDynamic, 783, 0, 3L, 2L}
            };
            final Interval probeBounds = new Interval();
            for (Object[] c : carriedCases) {
                final String expr = (String) c[0];
                final int expectedElems = (Integer) c[1];
                final int expectedPreMerged = (Integer) c[2];
                final long expectedCalUnion = (Long) c[3];
                final long expectedFinalUnion = (Long) c[4];
                final String ctx = expr + " [" + ColumnType.nameOf(timestampType) + ']';
                final String expected = parseTickExpr(driver, expr, monday);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 0)) {
                    Assert.assertFalse(ctx, compiled.isParsedOnEvaluation());
                    Assert.assertTrue(ctx + " preIntersected", compiled.hasPreIntersectedStaticForTesting());
                    Assert.assertEquals(ctx + " preMergedCount", expectedPreMerged, compiled.getPreMergedStaticIntervalCountForTesting());
                    Assert.assertEquals(ctx + " elemCount", expectedElems, compiled.getElementCount());
                    Assert.assertEquals(ctx + " maxIntervalCount", -1, compiled.getMaxIntervalCount(1_024));
                    Assert.assertTrue(ctx + " probeBounds", compiled.computeProbeBounds(monday, probeBounds));
                    for (int rep = 0; rep < 2; rep++) {
                        out.clear();
                        final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                        final long finalBefore = compiled.getFinalUnionIntervalCountForTesting();
                        compiled.evaluate(out, monday);
                        Assert.assertEquals(ctx, expected, intervalToString(driver, out));
                        Assert.assertEquals(ctx + " calendarUnionCount", expectedCalUnion, compiled.getCalendarUnionIntervalCountForTesting() - calBefore);
                        Assert.assertEquals(ctx + " finalUnionCount", expectedFinalUnion, compiled.getFinalUnionIntervalCountForTesting() - finalBefore);
                    }
                }
            }

            // Adjacent static days pre-merge into 2 runs ([Jan 1..28], [Feb 1..Mar 28]) and
            // pre-intersect once against XNYS into 56 sessions without changing IR elemCount (85).
            // evaluate() intersects only $today (2025-01-27, 1 session) and merges it into the
            // 56 pre-intersected sessions in O(log 56) = 10 ops (vs 85 full sort).
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, manyDays, 0, manyDays.length(), 0)) {
                Assert.assertEquals(85, compiled.getElementCount());
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(56, compiled.getPreMergedStaticIntervalCountForTesting());
                out.clear();
                final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                compiled.evaluate(out, monday);
                Assert.assertEquals(parseTickExpr(driver, manyDays, monday), intervalToString(driver, out));
                Assert.assertEquals(10L, compiled.getCalendarUnionIntervalCountForTesting() - calBefore);
            }

            // Parity across $today before static (holiday 2025-01-20 and trading day 2025-01-22)
            // and $today covering static (2025-01-24).
            for (String expr : new String[]{carried780, carried1020, twoUnsortedStatics, smallDesc, nestedStatic}) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 0)) {
                    for (long now : new long[]{holiday, wednesday, friday, monday}) {
                        out.clear();
                        compiled.evaluate(out, now);
                        Assert.assertEquals(expr + " at " + now, parseTickExpr(driver, expr, now), intervalToString(driver, out));
                    }
                }
            }
        }
    }

    @Test
    public void testCompiledStaticRunCalendarEdgeCases() throws SqlException {
        final String carried780 = "[$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m";
        final String carried1020NoDur = "[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS";

        // 1. Non-empty output list (outStart > 0) preserves prefix intervals and keeps local merge count.
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final Object[][] prefixCases = {
                    {carried780, 0L, 0L},
                    {carried1020NoDur, 0L, 3L}
            };
            for (Object[] c : prefixCases) {
                final String expr = (String) c[0];
                final long expectedCal = (Long) c[1];
                final long expectedFinal = (Long) c[2];
                final LongList expected = new LongList();
                expected.add(1L, 2L);
                expected.add(5L, 6L);
                final StringSink sink = new StringSink();
                IntervalUtils.parseTickExpr(driver, configuration, expr, 0, expr.length(), 0, expected, sink, monday);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 0)) {
                    Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                    final LongList out = new LongList();
                    out.add(1L, 2L);
                    out.add(5L, 6L);
                    final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                    final long finalBefore = compiled.getFinalUnionIntervalCountForTesting();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(intervalToString(driver, expected), intervalToString(driver, out));
                    Assert.assertEquals(expectedCal, compiled.getCalendarUnionIntervalCountForTesting() - calBefore);
                    Assert.assertEquals(expectedFinal, compiled.getFinalUnionIntervalCountForTesting() - finalBefore);
                }
            }
        }

        // 2. Empty exchange schedule still unions query intervals inside applyTickCalendarFilter()
        //    so trailing unionAndCheckLimit() only enforces maxIntervals (0 union count) without duration.
        final LongList emptySchedule = new LongList();
        final CairoConfiguration emptyCalCfg = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return new DefaultFactoryProvider() {
                    @Override
                    public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                        return () -> exchange -> Chars.equalsIgnoreCase("XEMPTY", exchange) ? emptySchedule : null;
                    }
                };
            }
        };
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final String emptyCalExpr = "[$today, 2025-01-24T[00..02]:[00..59]:00]#XEMPTY";
            final LongList parsed = new LongList();
            IntervalUtils.parseTickExpr(driver, emptyCalCfg, emptyCalExpr, 0, emptyCalExpr.length(), 0, parsed, new StringSink(), monday);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, emptyCalCfg, emptyCalExpr, 0, emptyCalExpr.length(), 0)) {
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                final LongList out = new LongList();
                final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                final long finalBefore = compiled.getFinalUnionIntervalCountForTesting();
                compiled.evaluate(out, monday);
                Assert.assertEquals(intervalToString(driver, parsed), intervalToString(driver, out));
                Assert.assertEquals(3L, compiled.getCalendarUnionIntervalCountForTesting() - calBefore);
                Assert.assertEquals(0L, compiled.getFinalUnionIntervalCountForTesting() - finalBefore);
            }
        }

        // 3. Calendar without duration still enforces maxIntervals when finalMergedEnd == out.size().
        final CairoConfiguration tinyLimit = calendarConfiguration(4, 4);
        final TimestampDriver microDriver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO);
        final long mondayMicro = microDriver.parseFloorLiteral(MONDAY_NOON);
        final String tooManySessions = "[$today, 2025-01-[02,03,06,07,08]]#XNYS";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(microDriver, tinyLimit, tooManySessions, 0, tooManySessions.length(), 7)) {
            final LongList out = new LongList();
            try {
                compiled.evaluate(out, mondayMicro);
                Assert.fail("Expected maxIntervals error");
            } catch (CairoException e) {
                TestUtils.assertEquals("Bracket expansion produces too many intervals (max 4)", e.getFlyweightMessage());
                Assert.assertEquals(7, e.getPosition());
                Assert.assertEquals(0, out.size());
            }
        }

        // 4. Static-only calendar lists (0 dynamic single vars): calendar union is O(1) no-op (0 count).
        for (String staticOnly : new String[]{
                "[2025-01-24, 2025-01-22]#XNYS",
                "[2025-01-24, 2025-01-22]#XNYS;1h",
                "[2025-01-24T[00..12]:[00..59]:00]#XNYS;1m"
        }) {
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(microDriver, configuration, staticOnly, 0, staticOnly.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                final LongList out = new LongList();
                final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                compiled.evaluate(out, mondayMicro);
                Assert.assertEquals(parseTickExpr(microDriver, staticOnly, mondayMicro), intervalToString(microDriver, out));
                Assert.assertEquals(0L, compiled.getCalendarUnionIntervalCountForTesting() - calBefore);
            }
        }

        // 5. Empty static intervals (lo > hi) fall back cleanly and satisfy assert isMaxHi.
        for (String emptyStatic : new String[]{
                "[$today, 2025-01-24T15:00;0s, 2025-01-24T16:00;0s]#XNYS",
                "[$today, 2025-01-24, 2025-01-28T00:00:00.000001;0s]#XNYS"
        }) {
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(microDriver, configuration, emptyStatic, 0, emptyStatic.length(), 0)) {
                final LongList out = new LongList();
                compiled.evaluate(out, mondayMicro);
                Assert.assertTrue(out.size() > 0);
            }
        }

        // 6. Single-var timestamp overflow rolls back already-emitted static prefix to outStart.
        final String overflowExpr = "[$today + 999999999d, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(microDriver, configuration, overflowExpr, 0, overflowExpr.length(), 11)) {
            final LongList out = new LongList();
            out.add(1L, 2L);
            try {
                compiled.evaluate(out, mondayMicro);
                Assert.fail("Expected timestamp overflow");
            } catch (CairoException e) {
                Assert.assertEquals(11, e.getPosition());
                Assert.assertEquals(2, out.size());
                Assert.assertEquals(1L, out.getQuick(0));
                Assert.assertEquals(2L, out.getQuick(1));
            }
        }

        // 7. TAG_RANGE + calendar propagates emitRange's mergedEnd into applyTickCalendarFilter.
        final String staticBeforeRange = "[2025-01-24T[00..12]:[00..59]:00, $today-2d..$today]#XNYS;1m";
        final String rangeBeforeStatic = "[$today-2d..$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m";
        for (String expr : new String[]{staticBeforeRange, rangeBeforeStatic}) {
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(microDriver, configuration, expr, 0, expr.length(), 0)) {
                final LongList out = new LongList();
                final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                compiled.evaluate(out, mondayMicro);
                Assert.assertEquals(parseTickExpr(microDriver, expr, mondayMicro), intervalToString(microDriver, out));
                if (expr.equals(staticBeforeRange)) {
                    // emitRange merged 780 static + day 1 (2025-01-25) and extended days 2-3 in place,
                    // leaving out.size() == mergedEnd -> applyTickCalendarFilter union is an O(1) no-op (0 vs 781).
                    Assert.assertEquals(0L, compiled.getCalendarUnionIntervalCountForTesting() - calBefore);
                }
            }
        }

        // 8. Negative and zero post-calendar durations over carried static slots match parseTickExpr,
        //    both when $today is disjoint (Monday) and when $today overlaps static slots in the same session (Friday).
        final long fridayMicro = microDriver.parseFloorLiteral(FRIDAY_NOON);
        for (String expr : new String[]{
                "[$today, 2025-01-24T[14..16]:[00..59]:00]#XNYS;-30m",
                "[$today, 2025-01-24T[14..16]:[00..59]:00]#XNYS;-2h",
                "[$today, 2025-01-24T[14..16]:[00..59]:00]#XNYS;-10h",
                "[$today, 2025-01-24T[14..16]:[00..59]:00]#XNYS;0h"
        }) {
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(microDriver, configuration, expr, 0, expr.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                for (long now : new long[]{mondayMicro, fridayMicro}) {
                    final LongList out = new LongList();
                    compiled.evaluate(out, now);
                    Assert.assertEquals(expr + " at " + now, parseTickExpr(microDriver, expr, now), intervalToString(microDriver, out));
                }
            }
        }
    }

    @Test
    public void testCompiledStaticRunPreIntersectionBoundsAndEdgeCases() throws SqlException {
        // Custom calendars:
        // - X5Y: 6 years of daily XNYS-like sessions (> 1,500 sessions, exceeds default 1,024 cap)
        // - XSPLIT: 3 sessions on 2025-01-24 straddling 10:30 and 15:30 so 2 static hours split into 4 pieces
        // - XPRE70: pre-1970 session ending at 1969-12-31T23:59:59.999999Z (microsecond -1)
        final LongList x5y = new LongList();
        for (LocalDate day = LocalDate.of(2020, 1, 1); day.isBefore(LocalDate.of(2026, 1, 1)); day = day.plusDays(1)) {
            if (day.getDayOfWeek() == DayOfWeek.SATURDAY || day.getDayOfWeek() == DayOfWeek.SUNDAY) {
                continue;
            }
            final long start = day.toEpochDay() * Micros.DAY_MICROS;
            x5y.add(start + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS, start + 21 * Micros.HOUR_MICROS - 1);
        }
        final LongList xsplit = new LongList();
        final long jan24 = LocalDate.of(2025, 1, 24).toEpochDay() * Micros.DAY_MICROS;
        xsplit.add(jan24, jan24 + 10 * Micros.HOUR_MICROS + 29 * Micros.MINUTE_MICROS + 59 * Micros.SECOND_MICROS + 999_999L);
        xsplit.add(jan24 + 10 * Micros.HOUR_MICROS + 31 * Micros.MINUTE_MICROS, jan24 + 15 * Micros.HOUR_MICROS + 29 * Micros.MINUTE_MICROS + 59 * Micros.SECOND_MICROS + 999_999L);
        xsplit.add(jan24 + 15 * Micros.HOUR_MICROS + 31 * Micros.MINUTE_MICROS, jan24 + Micros.DAY_MICROS - 1);

        final LongList xpre70 = new LongList();
        final long dec31 = LocalDate.of(1969, 12, 31).toEpochDay() * Micros.DAY_MICROS;
        xpre70.add(dec31 + 14 * Micros.HOUR_MICROS, dec31 + Micros.DAY_MICROS - 1);

        // Session near upper timestamp limit for both TIMESTAMP_NS (2261) and TIMESTAMP (294246)
        // so compile-time static validation on 2025-01-24 succeeds while evaluate() overflows on $today.
        final LongList xoverflow = new LongList();
        xoverflow.add(jan24 + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS, jan24 + 21 * Micros.HOUR_MICROS - 1);
        final long y2261 = LocalDate.of(2261, 1, 15).toEpochDay() * Micros.DAY_MICROS;
        xoverflow.add(y2261 + 14 * Micros.HOUR_MICROS, y2261 + 21 * Micros.HOUR_MICROS - 1);
        final long nearMaxMicros = Long.MAX_VALUE - Micros.DAY_MICROS;
        xoverflow.add(nearMaxMicros, nearMaxMicros + Micros.HOUR_MICROS);

        final FactoryProvider customFp = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> exchange -> {
                    if (Chars.equalsIgnoreCase("X5Y", exchange)) {
                        return x5y;
                    }
                    if (Chars.equalsIgnoreCase("XSPLIT", exchange)) {
                        return xsplit;
                    }
                    if (Chars.equalsIgnoreCase("XPRE70", exchange)) {
                        return xpre70;
                    }
                    if (Chars.equalsIgnoreCase("XOVERFLOW", exchange)) {
                        return xoverflow;
                    }
                    return TestTickCalendarService.INSTANCE.getSchedule(exchange);
                };
            }
        };
        final CairoConfiguration customCfg1024 = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return customFp;
            }
        };
        final CairoConfiguration customCfgCap3 = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return customFp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 2;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 3;
            }
        };
        final CairoConfiguration highCapCfg = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return customFp;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 4_096;
            }
        };

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final long holiday = driver.parseFloorLiteral("2025-01-20T12:00:00.000000Z");
            final long saturday = driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z");

            // 1. PRE_INTERSECT_SKIPPED (!staticMerged):
            //    (a) 6 adjacent years without duration span > 1,500 sessions (> cap 1,024) -> skips
            //        pre-intersection cleanly (1 merged span) and still fails at cap during evaluate().
            final String sixYearsNoDur = "[$today, 2020, 2021, 2022, 2023, 2024, 2025]#X5Y";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfg1024, sixYearsNoDur, 0, sixYearsNoDur.length(), 13)) {
                Assert.assertFalse(compiled.isParsedOnEvaluation());
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(1, compiled.getPreMergedStaticIntervalCountForTesting());
                final LongList out = new LongList();
                try {
                    compiled.evaluate(out, monday);
                    Assert.fail("Expected maxIntervals error");
                } catch (CairoException e) {
                    TestUtils.assertEquals("Bracket expansion produces too many intervals (max 1024)", e.getFlyweightMessage());
                    Assert.assertEquals(13, e.getPosition());
                    Assert.assertEquals(0, out.size());
                }
            }
            //    (b) Adjacent day-precision dates spanning > cap=3 sessions with ;10d duration:
            //        constructor skips pre-intersection (2 merged spans, !staticMerged) instead of
            //        rejecting at compile time, and ;10d merges the sessions into 2 valid intervals.
            final String skippedUnsortedDur = "[$today, 2025-01-02, 2025-01-03, 2025-01-10]#XNYS;10d";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgCap3, skippedUnsortedDur, 0, skippedUnsortedDur.length(), 0)) {
                Assert.assertFalse(compiled.isParsedOnEvaluation());
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(2, compiled.getPreMergedStaticIntervalCountForTesting());
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(driver, customCfgCap3, skippedUnsortedDur, 0, skippedUnsortedDur.length(), 0, parsed, new StringSink(), monday);
                final LongList out = new LongList();
                compiled.evaluate(out, monday);
                Assert.assertEquals(intervalToString(driver, parsed), intervalToString(driver, out));
                Assert.assertEquals(4, out.size());
            }

            // 2. PRE_INTERSECT_SKIPPED (staticMerged == true): disjoint dates spanning > cap=3 sessions ->
            //    falls back to direct IR read (preMergedStatic == null) with exact parity.
            final String skippedSorted = "[$today, 2025-01-02, 2025-01-10]#XNYS;10d";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgCap3, skippedSorted, 0, skippedSorted.length(), 0)) {
                Assert.assertFalse(compiled.isParsedOnEvaluation());
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(-1, compiled.getPreMergedStaticIntervalCountForTesting());
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(driver, customCfgCap3, skippedSorted, 0, skippedSorted.length(), 0, parsed, new StringSink(), monday);
                final LongList out = new LongList();
                compiled.evaluate(out, monday);
                Assert.assertEquals(intervalToString(driver, parsed), intervalToString(driver, out));
            }

            // 3. PRE_INTERSECT_OVERFLOW (both staticMerged == true and !staticMerged):
            //    schedCount=3 <= cap=3 and m=2 <= cap=3, yet S intersect E produces 4 pieces (> cap=3).
            //    With ;2h the 4 pieces merge back to <= 3 (succeeds); without duration it throws max 3.
            for (Object[] overflowCase : new Object[][]{
                    {"[$today, 2025-01-24T10, 2025-01-24T15]#XSPLIT;2h", -1, true},
                    {"[$today, 2025-01-24T15, 2025-01-24T10]#XSPLIT;2h", 2, true},
                    {"[$today, 2025-01-24T10, 2025-01-24T15]#XSPLIT", -1, false},
                    {"[$today, 2025-01-24T15, 2025-01-24T10]#XSPLIT", 2, false}
            }) {
                final String expr = (String) overflowCase[0];
                final int expectedPreMerged = (Integer) overflowCase[1];
                final boolean shouldSucceed = (Boolean) overflowCase[2];
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgCap3, expr, 0, expr.length(), 17)) {
                    Assert.assertFalse(expr, compiled.isParsedOnEvaluation());
                    Assert.assertFalse(expr, compiled.hasPreIntersectedStaticForTesting());
                    Assert.assertEquals(expr, expectedPreMerged, compiled.getPreMergedStaticIntervalCountForTesting());
                    final LongList out = new LongList();
                    if (shouldSucceed) {
                        final LongList parsed = new LongList();
                        IntervalUtils.parseTickExpr(driver, customCfgCap3, expr, 0, expr.length(), 17, parsed, new StringSink(), monday);
                        compiled.evaluate(out, monday);
                        Assert.assertEquals(expr, intervalToString(driver, parsed), intervalToString(driver, out));
                    } else {
                        try {
                            compiled.evaluate(out, monday);
                            Assert.fail("Expected maxIntervals error on " + expr);
                        } catch (CairoException e) {
                            TestUtils.assertEquals("Bracket expansion produces too many intervals (max 3)", e.getFlyweightMessage());
                            Assert.assertEquals(17, e.getPosition());
                            Assert.assertEquals(0, out.size());
                        }
                    }
                }
            }

            // 4. Empty S' + multiple dynamic vars without duration: mergedEnd == outStart -> skips redundant final union.
            final String multiDynNoDur = "[$tomorrow, $today, $yesterday, 2025-01-24T[00..12]:[00..59]:00]#XNYS";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, multiDynNoDur, 0, multiDynNoDur.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(0, compiled.getPreMergedStaticIntervalCountForTesting());
                final LongList out = new LongList();
                final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                final long finalBefore = compiled.getFinalUnionIntervalCountForTesting();
                compiled.evaluate(out, monday);
                Assert.assertEquals(parseTickExpr(driver, multiDynNoDur, monday), intervalToString(driver, out));
                Assert.assertEquals(3L, compiled.getCalendarUnionIntervalCountForTesting() - calBefore);
                Assert.assertEquals(0L, compiled.getFinalUnionIntervalCountForTesting() - finalBefore);
            }

            // 5. Non-empty S' + dynamic var dropped by calendar (holiday/weekend), both with and without duration.
            for (String expr : new String[]{
                    "[$today, 2025-01-24T[14..16]:[00..59]:00]#XNYS",
                    "[$today, 2025-01-24T[14..16]:[00..59]:00]#XNYS;1m"
            }) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 0)) {
                    Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                    Assert.assertEquals(150, compiled.getPreMergedStaticIntervalCountForTesting());
                    for (long now : new long[]{holiday, saturday}) {
                        final LongList out = new LongList();
                        compiled.evaluate(out, now);
                        Assert.assertEquals(expr + " at " + now, parseTickExpr(driver, expr, now), intervalToString(driver, out));
                    }
                }
            }

            // 6. Duration overflow after calendar on pre-intersected static run rolls back outStart > 0 prefix.
            final String durOverflow = "[$today, 2025-01-24T[14..16]:[00..59]:00]#XOVERFLOW;2y";
            final long overflowNow = timestampType == ColumnType.TIMESTAMP_NANO
                    ? driver.parseFloorLiteral("2261-01-15T12:00:00.000000Z")
                    : nearMaxMicros;
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfg1024, durOverflow, 0, durOverflow.length(), 19)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                final LongList out = new LongList();
                out.add(3L, 4L);
                try {
                    compiled.evaluate(out, overflowNow);
                    Assert.fail("Expected duration overflow");
                } catch (CairoException e) {
                    Assert.assertEquals(19, e.getPosition());
                    Assert.assertEquals(2, out.size());
                    Assert.assertEquals(3L, out.getQuick(0));
                    Assert.assertEquals(4L, out.getQuick(1));
                }
            }

            // 7. High maxIntervalsAfterMerge (> 2,048 intervals) exercises tlCompileTmp and
            //    tlCompileStaticIntervals capacity trim while keeping exact parity across 2,500+
            //    pre-intersected static sessions.
            final String largeHighCap = "[$today, 2020, 2021, 2022, 2023, 2024, 2025]#X5Y";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, highCapCfg, largeHighCap, 0, largeHighCap.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertTrue(compiled.getPreMergedStaticIntervalCountForTesting() > 1_500);
                Assert.assertTrue(IntervalUtils.getCompileTmpCapacityForTesting() <= 4_096);
                Assert.assertTrue(IntervalUtils.getCompileStaticIntervalsCapacityForTesting() <= 4_096);
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(driver, highCapCfg, largeHighCap, 0, largeHighCap.length(), 0, parsed, new StringSink(), monday);
                final LongList out = new LongList();
                compiled.evaluate(out, monday);
                Assert.assertEquals(intervalToString(driver, parsed), intervalToString(driver, out));
            }

            // 7b. Own-extent calendar list (Phase 4 -> Phase 6 sequential compileBracketListElements)
            //     with an oversized static time list trims both scratch buffers cleanly.
            final StringBuilder calStatic = new StringBuilder("[$today, 2025-01T[");
            for (int i = 0; i < 4_500; i++) {
                if (i > 0) {
                    calStatic.append(',');
                }
                calStatic.append(i == 0 ? "14:30" : "15:00");
            }
            calStatic.append("]]#XNYS;1m");
            final String calOwnExtentExpr = calStatic.toString();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, calOwnExtentExpr, 0, calOwnExtentExpr.length(), 0)) {
                Assert.assertTrue(IntervalUtils.getCompileTmpCapacityForTesting() <= 4_096);
                Assert.assertTrue(IntervalUtils.getCompileStaticIntervalsCapacityForTesting() <= 4_096);
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(driver, configuration, calOwnExtentExpr, 0, calOwnExtentExpr.length(), 0, parsed, new StringSink(), monday);
                final LongList out = new LongList();
                compiled.evaluate(out, monday);
                Assert.assertEquals(intervalToString(driver, parsed), intervalToString(driver, out));
            }
        }

        // 8. Pre-1970 sub-microsecond TIMESTAMP_NS timestamps (-1, -500, -1000 ns) must floor to
        //    microsecond -1 in both parseTickExpr() and pre-intersected CompiledTickExpression.
        final TimestampDriver nanoDriver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        final String pre1970Expr = "[$now, 1969-12-30T[00..12]:[00..59]:00]#XPRE70";
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanoDriver, customCfg1024, pre1970Expr, 0, pre1970Expr.length(), 0)) {
            Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
            Assert.assertEquals(0, compiled.getPreMergedStaticIntervalCountForTesting());
            for (long now : new long[]{-1_000L, -500L, -1L}) {
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(nanoDriver, customCfg1024, pre1970Expr, 0, pre1970Expr.length(), 0, parsed, new StringSink(), now);
                final LongList out = new LongList();
                compiled.evaluate(out, now);
                Assert.assertEquals(2, parsed.size());
                Assert.assertEquals(now, parsed.getQuick(0));
                Assert.assertEquals(now, parsed.getQuick(1));
                Assert.assertEquals(intervalToString(nanoDriver, parsed), intervalToString(nanoDriver, out));
            }
        }
    }

    @Test
    public void testEmptyExchangeScheduleWithDurationAndRanges() throws SqlException {
        // An empty exchange schedule (size == 0) must still union query intervals inside
        // applyTickCalendarFilter() before post-calendar duration application, and
        // CompiledTickExpression.evaluate() must re-merge from outStart when hasDurationWithExchange
        // is true. Otherwise post-duration overlaps stay unmerged and negative durations expose
        // internal incremental-merge thresholds or preMergedStatic boundaries.
        final LongList emptySchedule = new LongList();
        final FactoryProvider emptyFp = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> exchange -> Chars.equalsIgnoreCase("XEMPTY", exchange) ? emptySchedule : null;
            }
        };
        final CairoConfiguration cfgDefaultThresh = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return emptyFp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 256;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 1_024;
            }
        };
        final CairoConfiguration cfgSmallThresh = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return emptyFp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 2;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 1_024;
            }
        };
        final CairoConfiguration cfgSmallCap = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return emptyFp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 2;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 4;
            }
        };

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);

            // 1. Static + dynamic positive duration merges 180 overlapping post-duration slots into 1 run (+ $today).
            final String staticPosDur = "[$today, 2025-01-24T[00..02]:[00..59]:00]#XEMPTY;1m";
            final String expectedMon = forTimestampType(
                    "[{lo=2025-01-24T00:00:00.000000Z, hi=2025-01-24T03:00:00.999999Z},"
                            + "{lo=2025-01-27T00:00:00.000000Z, hi=2025-01-28T00:00:59.999999Z}]",
                    timestampType
            );
            final String expectedFri = forTimestampType(
                    "[{lo=2025-01-24T00:00:00.000000Z, hi=2025-01-25T00:00:59.999999Z}]",
                    timestampType
            );
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfgDefaultThresh, staticPosDur, 0, staticPosDur.length(), 0)) {
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                for (Object[] c : new Object[][]{{monday, expectedMon}, {friday, expectedFri}}) {
                    final long now = (Long) c[0];
                    final String expected = (String) c[1];
                    final LongList parsed = new LongList();
                    IntervalUtils.parseTickExpr(driver, cfgDefaultThresh, staticPosDur, 0, staticPosDur.length(), 0, parsed, new StringSink(), now);
                    final LongList out = new LongList();
                    compiled.evaluate(out, now);
                    Assert.assertEquals(expected, intervalToString(driver, parsed));
                    Assert.assertEquals(expected, intervalToString(driver, out));
                }
            }

            // 2. Static-only positive duration (mergedEnd == out.size() before final union) merges 180 slots into 1.
            final String staticOnlyPosDur = "[2025-01-24T[00..02]:[00..59]:00]#XEMPTY;1m";
            final String expectedStaticOnly = forTimestampType(
                    "[{lo=2025-01-24T00:00:00.000000Z, hi=2025-01-24T03:00:00.999999Z}]",
                    timestampType
            );
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfgDefaultThresh, staticOnlyPosDur, 0, staticOnlyPosDur.length(), 0)) {
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(driver, cfgDefaultThresh, staticOnlyPosDur, 0, staticOnlyPosDur.length(), 0, parsed, new StringSink(), monday);
                final LongList out = new LongList();
                compiled.evaluate(out, monday);
                Assert.assertEquals(expectedStaticOnly, intervalToString(driver, parsed));
                Assert.assertEquals(expectedStaticOnly, intervalToString(driver, out));
            }

            // 3. Adjacent static days + negative duration union before -2h in both parseTickExpr and CompiledTickExpression.
            final String adjNegDur = "[$today, 2025-01-24, 2025-01-25]#XEMPTY;-2h";
            final String expectedAdjNeg = forTimestampType(
                    "[{lo=2025-01-24T00:00:00.000000Z, hi=2025-01-25T21:59:59.999999Z},"
                            + "{lo=2025-01-27T00:00:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]",
                    timestampType
            );
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfgDefaultThresh, adjNegDur, 0, adjNegDur.length(), 0)) {
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(driver, cfgDefaultThresh, adjNegDur, 0, adjNegDur.length(), 0, parsed, new StringSink(), monday);
                final LongList out = new LongList();
                compiled.evaluate(out, monday);
                Assert.assertEquals(expectedAdjNeg, intervalToString(driver, parsed));
                Assert.assertEquals(expectedAdjNeg, intervalToString(driver, out));
            }

            // 4. Date ranges (list and bare) with negative duration must be independent of
            //    sqlIntervalIncrementalMergeThreshold (256 vs 2) and agree between parser and IR.
            final String[][] rangeNegCases = {
                    {
                            "[$today-5d..$today]#XEMPTY;-2h",
                            forTimestampType("[{lo=2025-01-22T00:00:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]", timestampType)
                    },
                    {
                            "[$today-300d..$today]#XEMPTY;-2h",
                            forTimestampType("[{lo=2024-04-02T00:00:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]", timestampType)
                    },
                    {
                            "$today-300d..$today#XEMPTY;-2h",
                            forTimestampType("[{lo=2024-04-02T00:00:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]", timestampType)
                    }
            };
            for (String[] rc : rangeNegCases) {
                final String expr = rc[0];
                final String expected = rc[1];
                for (CairoConfiguration cfg : new CairoConfiguration[]{cfgDefaultThresh, cfgSmallThresh}) {
                    final LongList parsed = new LongList();
                    IntervalUtils.parseTickExpr(driver, cfg, expr, 0, expr.length(), 0, parsed, new StringSink(), monday);
                    Assert.assertEquals(expr, expected, intervalToString(driver, parsed));
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, expr, 0, expr.length(), 0)) {
                        final LongList out = new LongList();
                        compiled.evaluate(out, monday);
                        Assert.assertEquals(expr, expected, intervalToString(driver, out));
                    }
                }
            }

            // 5. Single-interval empty schedule (queryIntervalCount == 1) with and without duration.
            for (String[] singleCase : new String[][]{
                    {"$today#XEMPTY", forTimestampType("[{lo=2025-01-27T00:00:00.000000Z, hi=2025-01-27T23:59:59.999999Z}]", timestampType)},
                    {"$today#XEMPTY;1h", forTimestampType("[{lo=2025-01-27T00:00:00.000000Z, hi=2025-01-28T00:59:59.999999Z}]", timestampType)}
            }) {
                final String expr = singleCase[0];
                final String expected = singleCase[1];
                final LongList parsed = new LongList();
                IntervalUtils.parseTickExpr(driver, cfgDefaultThresh, expr, 0, expr.length(), 0, parsed, new StringSink(), monday);
                Assert.assertEquals(expr, expected, intervalToString(driver, parsed));
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfgDefaultThresh, expr, 0, expr.length(), 0)) {
                    final LongList out = new LongList();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(expr, expected, intervalToString(driver, out));
                }
            }

            // 6. Empty static intervals (lo > hi from ;0s) on empty schedule without duration satisfy
            //    assertions and keep exact parity (lo > hi is not stripped when schedule is empty).
            final String emptySlotsExpr = "[$today, 2025-01-24T15:00;0s, 2025-01-24T16:00;0s]#XEMPTY";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfgDefaultThresh, emptySlotsExpr, 0, emptySlotsExpr.length(), 0)) {
                final LongList out = new LongList();
                compiled.evaluate(out, monday);
                Assert.assertEquals(6, out.size());
            }

            // 7. Empty schedule without duration still enforces maxIntervals via trailing unionAndCheckLimit().
            final String overCapEmpty = "[$today, 2025-01-02, 2025-01-04, 2025-01-06, 2025-01-08]#XEMPTY";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfgSmallCap, overCapEmpty, 0, overCapEmpty.length(), 23)) {
                final LongList out = new LongList();
                out.add(1L, 2L);
                try {
                    compiled.evaluate(out, monday);
                    Assert.fail("Expected maxIntervals error");
                } catch (CairoException e) {
                    TestUtils.assertEquals("Bracket expansion produces too many intervals (max 4)", e.getFlyweightMessage());
                    Assert.assertEquals(23, e.getPosition());
                    Assert.assertEquals(2, out.size());
                    Assert.assertEquals(1L, out.getQuick(0));
                    Assert.assertEquals(2L, out.getQuick(1));
                }
            }
        }
    }

    @Test
    public void testCompiledStaticSegmentsWithDateRangesCalendar() throws SqlException {
        final String carried780Before = "[2025-01-24T[00..12]:[00..59]:00, $today-1d..$today]#XNYS;1m";
        final String carried780After = "[$today-1d..$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m";
        final String carried780BeforeNoDur = "[2025-01-24T[00..12]:[00..59]:00, $today-1d..$today]#XNYS";
        final String carried780AfterNoDur = "[$today-1d..$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS";
        final String sat1020After = "[$today-1d..$today, 2025-01-25T[00..16]:[00..59]:00]#XNYS;1h";
        final String sat1024Before = "[2025-01-25T[00..15]:[00..15]:[00,15,30,45], $today-1d..$today]#XNYS;1h";
        final String carried1020Before = "[2025-01-24T[00..16]:[00..59]:00, $today-1d..$today]#XNYS;1m";
        final String carried1020After = "[$today-1d..$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1m";
        final String carried1020BeforeNoDur = "[2025-01-24T[00..16]:[00..59]:00, $today-1d..$today]#XNYS";
        final String carried1020AfterNoDur = "[$today-1d..$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS";
        final String manyDaysBefore = "[2025-[01..03]-[01..28], $today-1d..$today]#XNYS;1h";
        final String manyDaysAfter = "[$today-1d..$today, 2025-[01..03]-[01..28]]#XNYS;1h";
        final String pointRange780 = "[2025-01-24T[00..12]:[00..59]:00, $now-1h..$now]#XNYS;1m";
        final String pointRange1020 = "[2025-01-24T[00..16]:[00..59]:00, $now-1h..$now]#XNYS";

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final long sunday = driver.parseFloorLiteral("2025-01-26T12:00:00.000000Z");
            final long holiday = driver.parseFloorLiteral("2025-01-20T12:00:00.000000Z");
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final LongList out = new LongList();

            // Columns: {expr, expectedPreMerged, maxRangeMerge, maxCalUnion}
            final Object[][] cases = {
                    {carried780Before, 0, 0L, 2L},
                    {carried780After, 0, 0L, 2L},
                    {carried780BeforeNoDur, 0, 0L, 2L},
                    {carried780AfterNoDur, 0, 0L, 2L},
                    {sat1020After, 0, 0L, 2L},
                    {sat1024Before, 0, 2L, 2L},
                    {carried1020Before, 150, 0L, 16L},
                    {carried1020After, 150, 0L, 16L},
                    {carried1020BeforeNoDur, 150, 0L, 2L},
                    {carried1020AfterNoDur, 150, 0L, 2L},
                    {manyDaysBefore, 56, 0L, 16L},
                    {manyDaysAfter, 56, 0L, 16L},
                    {pointRange780, 0, 0L, 0L},
                    {pointRange1020, 150, 0L, 0L}
            };
            final Interval probeBounds = new Interval();
            for (Object[] c : cases) {
                final String expr = (String) c[0];
                final int expectedPreMerged = (Integer) c[1];
                final long maxRangeMerge = (Long) c[2];
                final long maxCalUnion = (Long) c[3];
                final String ctx = expr + " [" + ColumnType.nameOf(timestampType) + ']';
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 0)) {
                    Assert.assertFalse(ctx, compiled.isParsedOnEvaluation());
                    Assert.assertTrue(ctx + " preIntersected", compiled.hasPreIntersectedStaticForTesting());
                    Assert.assertEquals(ctx + " preMergedCount", expectedPreMerged, compiled.getPreMergedStaticIntervalCountForTesting());
                    Assert.assertTrue(ctx + " probeBounds", compiled.computeProbeBounds(monday, probeBounds));
                    for (long now : new long[]{monday, sunday, holiday, friday}) {
                        final String expected = parseTickExpr(driver, expr, now);
                        // outStart == 0
                        out.clear();
                        final long rmBefore = compiled.getRangeMergeIntervalCountForTesting();
                        final long calBefore = compiled.getCalendarUnionIntervalCountForTesting();
                        compiled.evaluate(out, now);
                        Assert.assertEquals(ctx + " at " + now, expected, intervalToString(driver, out));
                        if (now == monday) {
                            Assert.assertTrue(ctx + " rangeMerge=" + (compiled.getRangeMergeIntervalCountForTesting() - rmBefore),
                                    compiled.getRangeMergeIntervalCountForTesting() - rmBefore <= maxRangeMerge);
                            Assert.assertTrue(ctx + " calUnion=" + (compiled.getCalendarUnionIntervalCountForTesting() - calBefore),
                                    compiled.getCalendarUnionIntervalCountForTesting() - calBefore <= maxCalUnion);
                        }
                        // outStart > 0 preserves prefix
                        out.clear();
                        out.add(7L, 8L);
                        compiled.evaluate(out, now);
                        Assert.assertEquals(7L, out.getQuick(0));
                        Assert.assertEquals(8L, out.getQuick(1));
                        final LongList tail = new LongList();
                        for (int k = 2; k < out.size(); k++) {
                            tail.add(out.getQuick(k));
                        }
                        Assert.assertEquals(ctx + " outStart>0 at " + now, expected, intervalToString(driver, tail));
                    }
                }
            }

            // All post-calendar duration classes on mixed static + range (both orders):
            // zero, monotone compound, negative, non-monotone compound, and calendar-unit durations.
            for (String dur : new String[]{";0h", ";2h-1h", ";30d", ";-30m", ";-30d", ";-1h+2h", ";1M", ";1y"}) {
                for (String base : new String[]{
                        "[2025-01-24T[00..12]:[00..59]:00, $today-1d..$today]#XNYS",
                        "[$today-1d..$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS",
                        "[2025-01-24T[00..16]:[00..59]:00, $today-1d..$today]#XNYS",
                        "[$today-1d..$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS"
                }) {
                    final String expr = base + dur;
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expr, 0, expr.length(), 0)) {
                        Assert.assertTrue(expr, compiled.hasPreIntersectedStaticForTesting());
                        for (long now : new long[]{monday, friday, sunday}) {
                            out.clear();
                            compiled.evaluate(out, now);
                            Assert.assertEquals(expr + " at " + now, parseTickExpr(driver, expr, now), intervalToString(driver, out));
                        }
                    }
                }
            }

            // Point-in-time range error paths in pre-merged single-run mode (reversed & overflow).
            final String reversedPoint = "[2025-01-24T[00..12]:[00..59]:00, $now..$now-1h]#XNYS;1m";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, reversedPoint, 0, reversedPoint.length(), 11)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                out.clear();
                out.add(1L, 2L);
                try {
                    compiled.evaluate(out, monday);
                    Assert.fail("Expected reversed range error");
                } catch (CairoException e) {
                    TestUtils.assertEquals("Invalid date range: start is after end", e.getFlyweightMessage());
                    Assert.assertEquals(11, e.getPosition());
                    Assert.assertEquals(2, out.size());
                }
                // validate() skips range-order check and succeeds
                compiled.validate(monday);
            }
            final String overflowPoint = "[2025-01-24T[00..12]:[00..59]:00, $now+999999999d..$now]#XNYS;1m";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, overflowPoint, 0, overflowPoint.length(), 13)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                out.clear();
                out.add(1L, 2L);
                try {
                    compiled.evaluate(out, monday);
                    Assert.fail("Expected overflow error");
                } catch (CairoException e) {
                    Assert.assertEquals(13, e.getPosition());
                    Assert.assertEquals(2, out.size());
                }
            }
        }
    }

    @Test
    public void testCompiledStaticSegmentsWithDateRangesCalendarEdgeCases() throws SqlException {
        final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        final String dateRangeError16 = "error: Date range expansion produces too many intervals (max 16)";
        final String bracketError16 = "error: Bracket expansion produces too many intervals (max 16)";

        // Custom schedules for SKIPPED / OVERFLOW / XOVERFLOW / XEMPTY with ranges
        final LongList x5y = new LongList();
        for (LocalDate day = LocalDate.of(2020, 1, 1); day.isBefore(LocalDate.of(2026, 1, 1)); day = day.plusDays(1)) {
            if (day.getDayOfWeek() != DayOfWeek.SATURDAY && day.getDayOfWeek() != DayOfWeek.SUNDAY) {
                final long start = day.toEpochDay() * Micros.DAY_MICROS;
                x5y.add(start + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS, start + 21 * Micros.HOUR_MICROS - 1);
            }
        }
        final LongList xoverflowMicro = new LongList();
        final long jan24Start = LocalDate.of(2025, 1, 24).toEpochDay() * Micros.DAY_MICROS;
        xoverflowMicro.add(jan24Start + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS, jan24Start + 21 * Micros.HOUR_MICROS - 1);
        final long microOverflowSession = LocalDate.of(9999, 1, 15).toEpochDay() * Micros.DAY_MICROS + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS;
        xoverflowMicro.add(microOverflowSession, microOverflowSession + Micros.HOUR_MICROS);
        final LongList xoverflowNano = new LongList();
        xoverflowNano.add(jan24Start + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS, jan24Start + 21 * Micros.HOUR_MICROS - 1);
        final long nanoOverflowSession = LocalDate.of(2262, 1, 15).toEpochDay() * Micros.DAY_MICROS + 14 * Micros.HOUR_MICROS + 30 * Micros.MINUTE_MICROS;
        xoverflowNano.add(nanoOverflowSession, nanoOverflowSession + Micros.HOUR_MICROS);
        final LongList xsplit = new LongList();
        xsplit.add(jan24Start, jan24Start + 10 * Micros.HOUR_MICROS + 29 * Micros.MINUTE_MICROS + 59 * Micros.SECOND_MICROS + 999_999L);
        xsplit.add(jan24Start + 10 * Micros.HOUR_MICROS + 31 * Micros.MINUTE_MICROS, jan24Start + 15 * Micros.HOUR_MICROS + 29 * Micros.MINUTE_MICROS + 59 * Micros.SECOND_MICROS + 999_999L);
        xsplit.add(jan24Start + 15 * Micros.HOUR_MICROS + 31 * Micros.MINUTE_MICROS, jan24Start + Micros.DAY_MICROS - 1);
        final LongList xempty = new LongList();

        final FactoryProvider customFp = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> exchange -> {
                    if (Chars.equalsIgnoreCase("X5Y", exchange)) {
                        return x5y;
                    }
                    if (Chars.equalsIgnoreCase("XOVM", exchange)) {
                        return xoverflowMicro;
                    }
                    if (Chars.equalsIgnoreCase("XOVN", exchange)) {
                        return xoverflowNano;
                    }
                    if (Chars.equalsIgnoreCase("XSPLIT", exchange)) {
                        return xsplit;
                    }
                    if (Chars.equalsIgnoreCase("XEMPTY", exchange)) {
                        return xempty;
                    }
                    return TestTickCalendarService.INSTANCE.getSchedule(exchange);
                };
            }
        };
        final CairoConfiguration customCfgCap3 = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return customFp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 2;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 3;
            }
        };
        final CairoConfiguration customCfgSmall = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return customFp;
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return 8;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 16;
            }
        };
        final CairoConfiguration customCfgDefault = new DefaultCairoConfiguration(".") {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return customFp;
            }
        };

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final long mar10 = driver.parseFloorLiteral("2025-03-10T12:00:00.000000Z");
            final long jan27 = driver.parseFloorLiteral(MONDAY_NOON);
            final long jan31 = driver.parseFloorLiteral("2025-01-31T12:00:00.000000Z");
            final long yearEnd = driver.parseFloorLiteral("2025-12-31T12:00:00.000000Z");
            final LongList out = new LongList();

            // 1. Adversarial Case A (L3-a disjoint raw cap overflow): 16 out-of-session slots on
            //    2025-01-25 followed by $today-20d..$today (Mar 10 -> Feb 18..Mar 10, disjoint)
            //    under #XHKG with negative/calendar/no duration must match parseTickExpr() error.
            for (String suffix : new String[]{"", ";-30d", ";1M", ";1m"}) {
                final String expr = "[2025-01-25T[00..15]:00:00, $today-20d..$today]#XHKG" + suffix;
                final String parsed = parseTickExpr(smallLimits, driver, expr, mar10, IntervalUtils.TICK_CHECK_ALL);
                Assert.assertEquals(expr, dateRangeError16, parsed);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, expr, 0, expr.length(), 15)) {
                    Assert.assertTrue(expr, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    out.add(3L, 4L);
                    try {
                        compiled.evaluate(out, mar10);
                        Assert.fail("Expected date range cap error on " + expr);
                    } catch (CairoException e) {
                        Assert.assertEquals(expr, dateRangeError16, "error: " + e.getFlyweightMessage());
                        Assert.assertEquals(15, e.getPosition());
                        Assert.assertEquals(2, out.size());
                        Assert.assertEquals(3L, out.getQuick(0));
                        Assert.assertEquals(4L, out.getQuick(1));
                    }
                }
            }

            // 2. Adversarial Case B (L3-b overlapping raw cap overflow fallback): 16 slots on
            //    2025-01-27 absorbed by Day 1 of $today..$today+20d under #XHKG;1M (variable-length
            //    duration that cannot fold early, yet merges all sessions back to 1 interval at
            //    Phase 4 when raw count stays <= 16) must succeed just as parseTickExpr() does,
            //    preserving outStart > 0.
            final String overlapAbsorb = "[2025-01-27T[00..15]:00:00, $today..$today+20d]#XHKG;1M";
            final String expectedOverlapAbsorb = parseTickExpr(smallLimits, driver, overlapAbsorb, jan27, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertFalse(expectedOverlapAbsorb, expectedOverlapAbsorb.startsWith("error:"));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, overlapAbsorb, 0, overlapAbsorb.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                out.clear();
                compiled.evaluate(out, jan27);
                Assert.assertEquals(expectedOverlapAbsorb, intervalToString(driver, out));

                out.clear();
                out.add(9L, 10L);
                compiled.evaluate(out, jan27);
                Assert.assertEquals(9L, out.getQuick(0));
                Assert.assertEquals(10L, out.getQuick(1));
                final LongList tail = new LongList();
                for (int k = 2; k < out.size(); k++) {
                    tail.add(out.getQuick(k));
                }
                Assert.assertEquals(expectedOverlapAbsorb, intervalToString(driver, tail));
            }

            // 3. Adjacent-by-1-tick boundary in both directions (aHi == bLo - 1 and bHi == aLo - 1):
            //    static ends at 2025-01-26T23:59:59.999999 while range starts at 2025-01-27T00:00:00,
            //    and range ends at 2025-01-27T23:59:59.999999 while static starts at 2025-01-28T00:00:00.
            for (String touchingAtCap : new String[]{
                    "[2025-01-26T[00..14]:00:00, 2025-01-26T23:59:59, $today..$today+20d]#XHKG;1M",
                    "[2025-01-28T00:00:00, 2025-01-29T[00..14]:00:00, $today..$today]#XHKG;1M",
                    "[2025-01-28T00:00:00, 2025-01-29T[00..14]:00:00, $today-20d..$today]#XHKG;1M"
            }) {
                final String expectedTouching = parseTickExpr(smallLimits, driver, touchingAtCap, jan27, IntervalUtils.TICK_CHECK_ALL);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, touchingAtCap, 0, touchingAtCap.length(), 0)) {
                    Assert.assertTrue(touchingAtCap, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    String evaluated;
                    try {
                        compiled.evaluate(out, jan27);
                        evaluated = intervalToString(driver, out);
                    } catch (CairoException e) {
                        evaluated = "error: " + e.getFlyweightMessage();
                    }
                    Assert.assertEquals(touchingAtCap, expectedTouching, evaluated);
                }
            }

            // 4. L3-a with long range + both empty and non-empty pre-intersected static, across
            //    early-eligible (;1m) and non-early (;-30m, ;1M) durations, plus trailing after
            //    lazy calendar overflow.
            for (String expr : new String[]{
                    "[2025-01-24T[00..12]:[00..59]:00, $today-300d..$today]#XNYS;1m",
                    "[$today-300d..$today, 2025-01-24T[00..12]:[00..59]:00]#XNYS;1m",
                    "[2025-01-24T[00..16]:[00..59]:00, $today-300d..$today]#XNYS;1m",
                    "[$today-300d..$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1m",
                    "[2025-01-24T[00..16]:[00..59]:00, $today-300d..$today]#XNYS;-30m",
                    "[$today-300d..$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1M",
                    "[2025-01-[02..08], $today-20d..$today]T15:00#XNYS;1m",
                    "[$today-20d..$today, 2025-01-[02..08]]T15:00#XNYS;1m",
                    "[$today-20d..$today, 2025-01-[02..08]]T15:00#XNYS;-30m",
                    "[$today-20d..$today, 2025-01-[02..05]]T15:00#XNYS;1M",
                    "[$today-20d..$today, 2025-01-02, 2025-01-03, 2025-01-06, 2025-01-07, 2025-01-08]T15:00#XNYS;1M"
            }) {
                final CairoConfiguration cfg = expr.contains("T15:00") ? smallLimits : configuration;
                final long evalNow = expr.contains("T15:00") ? jan31 : yearEnd;
                final String parsed = parseTickExpr(cfg, driver, expr, evalNow, IntervalUtils.TICK_CHECK_ALL);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, expr, 0, expr.length(), 0)) {
                    Assert.assertTrue(expr, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    String evaluated;
                    try {
                        compiled.evaluate(out, evalNow);
                        evaluated = intervalToString(driver, out);
                    } catch (CairoException e) {
                        evaluated = "error: " + e.getFlyweightMessage();
                    }
                    Assert.assertEquals(expr, parsed, evaluated);
                }
            }

            // 5. Multi-segment calendar lists: [S1, R1, S2], [S1, R1, S2, R2, S3], including
            //    R1 overflowing into hasCalendarMergedPrefix followed by pre-intersected S2
            //    (both empty and non-empty), a single var before S2, and trailing S3.
            for (String expr : new String[]{
                    "[2025-01-24T[00..05]:[00..59]:00, $today-1d..$today, 2025-01-22T[00..05]:[00..59]:00]#XNYS;1m",
                    "[2025-01-24T[14..15]:[00..59]:00, $today-1d..$today, 2025-01-22T[14..15]:[00..59]:00]#XNYS;1m",
                    "[2025-01-24T[14..15]:[00..59]:00, $today-1d..$today, 2025-01-22T[14..15]:[00..59]:00]#XNYS",
                    "[2025-01-[02..03], $today-20d..$today, 2025-01-[04..05], $today-10d..$today-5d, 2025-01-[06..07]]T15:00#XNYS;1h",
                    "[2025-01-[02..03], $today-20d..$today, $yesterday, 2025-01-[04..05], $today-10d..$today-5d]T15:00#XNYS;1h",
                    "[2025-01-[02..03], $today-20d..$today, 2025-01-[04..05], $today-10d..$today-5d]T15:00#XNYS;-30m",
                    "[$today-20d..$today, 2025-01-[04..05], $today-10d..$today-5d]T09:00#XNYS;1h",
                    // Two overlapping leading static segments before a range overflowing smallLimits
                    "[2025-01-25T[00..07]:00:00, $today-2d..$today-1d, 2025-01-25T[04..11]:00:00, $today-20d..$today]#XHKG;-30d"
            }) {
                final CairoConfiguration cfg = expr.contains("T15:00") || expr.contains("T09:00") || expr.contains("#XHKG")
                        ? smallLimits : configuration;
                final long evalNow = expr.contains("#XHKG") ? mar10 : jan31;
                final String parsed = parseTickExpr(cfg, driver, expr, evalNow, IntervalUtils.TICK_CHECK_ALL);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, expr, 0, expr.length(), 0)) {
                    Assert.assertTrue(expr, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    String evaluated;
                    try {
                        compiled.evaluate(out, evalNow);
                        evaluated = intervalToString(driver, out);
                    } catch (CairoException e) {
                        evaluated = "error: " + e.getFlyweightMessage();
                    }
                    Assert.assertEquals(expr, parsed, evaluated);
                }
            }

            // 6. R1 overflows into hasCalendarMergedPrefix with EMPTY result (R1 intersect E = empty),
            //    followed by a PRE_INTERSECT_SKIPPED raw static segment S2 -> S2 must still be
            //    calendar-filtered (must drop Saturday 2020-01-04 and keep Monday 2020-02-10!).
            final long jun2019 = driver.parseFloorLiteral("2019-06-30T12:00:00.000000Z");
            final String emptyPrefixThenSkipped = "[$today-25d..$today-5d, 2020-01-04, 2020-02-10]T15:00#X5Y";
            final String expectedSkipped = parseTickExpr(customCfgSmall, driver, emptyPrefixThenSkipped, jun2019, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertEquals(
                    forTimestampType("[{lo=2020-02-10T15:00:00.000000Z, hi=2020-02-10T15:00:59.999999Z}]", timestampType),
                    expectedSkipped
            );
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgSmall, emptyPrefixThenSkipped, 0, emptyPrefixThenSkipped.length(), 19)) {
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(-1, compiled.getPreMergedStaticIntervalCountForTesting());
                out.clear();
                compiled.evaluate(out, jun2019);
                Assert.assertEquals(expectedSkipped, intervalToString(driver, out));
            }

            // 6b. PRE_INTERSECT_OVERFLOW on both sorted and unsorted static segments alongside a range.
            for (Object[] overflowCase : new Object[][]{
                    {"[2025-01-24T10, 2025-01-24T15, $today-1d..$today]#XSPLIT;2h", -1},
                    {"[2025-01-24T15, 2025-01-24T10, $today-1d..$today]#XSPLIT;2h", 2}
            }) {
                final String expr = (String) overflowCase[0];
                final int expectedPreCount = (Integer) overflowCase[1];
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgCap3, expr, 0, expr.length(), 0)) {
                    Assert.assertFalse(expr, compiled.hasPreIntersectedStaticForTesting());
                    Assert.assertEquals(expr, expectedPreCount, compiled.getPreMergedStaticIntervalCountForTesting());
                    out.clear();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(
                            expr,
                            parseTickExpr(customCfgCap3, driver, expr, monday, IntervalUtils.TICK_CHECK_ALL),
                            intervalToString(driver, out)
                    );
                }
            }

            // 6c. hasCalendarMergedPrefix with trailing in-session dynamic single-var + trailing
            //     pre-intersected static, plus no-duration trailing static, plus mid-list pending
            //     flushed by a clipped-empty trailing day range.
            for (String expr : new String[]{
                    "[$today-20d..$today, $today+3d, 2025-01-[03..05]]T15:00#XNYS;1m",
                    "[$today-20d..$today, 2025-01-[02..05]]T15:00#XNYS",
                    "[$today-20d..$today, 2025-01-[02..05], $today+23h..$today]T15:00#XNYS;1m"
            }) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, expr, 0, expr.length(), 0)) {
                    Assert.assertTrue(expr, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    compiled.evaluate(out, jan31);
                    Assert.assertEquals(
                            expr,
                            parseTickExpr(smallLimits, driver, expr, jan31, IntervalUtils.TICK_CHECK_ALL),
                            intervalToString(driver, out)
                    );
                }
            }

            // 6d. L3-a flushCalendarPrefixWithPendingStatic exceeding maxIntervals (16 pre-intersected
            //     sessions + 1 in-session range day = 17 > 16 -> Date range expansion error in strict
            //     mode, succeeds in lenient mode once batchSize 8 triggers L3-a flush).
            final String leadFull16ThenRange = "[2025-01-02, 2025-01-03, 2025-01-06, 2025-01-07, 2025-01-08, "
                    + "2025-01-10, 2025-01-13, 2025-01-14, 2025-01-15, 2025-01-16, 2025-01-17, "
                    + "2025-01-21, 2025-01-22, 2025-01-23, 2025-01-24, 2025-01-27, $today..$today+10d]T15:00#XNYS";
            final String expectedLeadFull16 = parseTickExpr(smallLimits, driver, leadFull16ThenRange, mar10, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertEquals(dateRangeError16, expectedLeadFull16);
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, leadFull16ThenRange, 0, leadFull16ThenRange.length(), 23)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(16, compiled.getPreMergedStaticIntervalCountForTesting());
                out.clear();
                try {
                    compiled.evaluate(out, mar10);
                    Assert.fail("Expected L3-a date range cap error");
                } catch (CairoException e) {
                    Assert.assertEquals(dateRangeError16, "error: " + e.getFlyweightMessage());
                    Assert.assertEquals(23, e.getPosition());
                }
                // Lenient mode skips the cap throw in flushCalendarPrefixWithPendingStatic
                out.clear();
                compiled.init(null, tickContext(mar10, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                compiled.evaluate(out);
                Assert.assertTrue(out.size() > 2 * 16);
            }

            // 6e. Mixed pre-intersected / PRE_INTERSECT_SKIPPED / pre-intersected (both non-empty and
            //     empty) segments in one IR, separated by distinct ranges so compileTickExpr() does not
            //     deduplicate the ranges.
            for (String expr : new String[]{
                    "[2025-01-02, 2025-01-03, $today-1d..$today, 2020-01-02, 2020-02-10, $today-2d..$today, 2025-01-06, 2025-01-07]T15:00#X5Y",
                    "[2025-01-02, 2025-01-03, $today-1d..$today, 2020-01-02, 2020-02-10, $today-2d..$today, 2025-01-04, 2025-01-05]T15:00#X5Y"
            }) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgSmall, expr, 0, expr.length(), 0)) {
                    Assert.assertTrue(expr, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(
                            expr,
                            parseTickExpr(customCfgSmall, driver, expr, monday, IntervalUtils.TICK_CHECK_ALL),
                            intervalToString(driver, out)
                    );
                }
            }

            // 6f. pendingRawStaticCount == maxIntervals across two segments with clipped Day 1 and
            //     empty dynamic out with pending pre-intersected static (reversed range).
            final String fullPendingClipped = "[2025-01-[02..09], $today+1d..$today, 2025-02-[02..09], $today+23h..$today+1d]T15:00#XNYS;1h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, fullPendingClipped, 0, fullPendingClipped.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                out.clear();
                compiled.validate(mar10, out);
                final LongList parsedFullPending = new LongList();
                IntervalUtils.parseTickExpr(driver, smallLimits, fullPendingClipped, 0, fullPendingClipped.length(), 0,
                        parsedFullPending, new StringSink(), mar10, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT);
                Assert.assertEquals(intervalToString(driver, parsedFullPending), intervalToString(driver, out));
            }
            final String reversedRangeOnlyPending = "[2025-01-[02..05], $today+1d..$today]T15:00#XNYS";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallLimits, reversedRangeOnlyPending, 0, reversedRangeOnlyPending.length(), 0)) {
                out.clear();
                compiled.validate(jan31, out);
                Assert.assertEquals(
                        forTimestampType("[{lo=2025-01-02T15:00:00.000000Z, hi=2025-01-02T15:00:59.999999Z},{lo=2025-01-03T15:00:00.000000Z, hi=2025-01-03T15:00:59.999999Z}]", timestampType),
                        intervalToString(driver, out)
                );
            }

            // 7. Early-folded fixed duration overflow in pending pre-intersected static segments across
            //    all four paths: non-empty trailing (Phase 4), empty-prefix trailing (Phase 4),
            //    mid-range batch flush (R2), and leading L3-a flush (flushCalendarPrefixWithPendingStatic).
            //    Use 36-day range (>= batchSize 32) so lenient mode also flips hasCalendarMergedPrefix.
            final String ovDate = timestampType == ColumnType.TIMESTAMP_NANO ? "2262-01-15" : "9999-01-15";
            final String ovDur = timestampType == ColumnType.TIMESTAMP_NANO ? "400d" : "104000000d";
            final String ovExch = timestampType == ColumnType.TIMESTAMP_NANO ? "XOVN" : "XOVM";
            final String trailOvExpr = "[$today-35d..$today, " + ovDate + ", " + ovDate + "]T15:00#" + ovExch + ";" + ovDur;
            final String midOvExpr = "[$today-35d..$today, " + ovDate + ", " + ovDate + ", $today-1d..$today]T15:00#" + ovExch + ";" + ovDur;
            final String leadOvExpr = "[" + ovDate + ", " + ovDate + ", $today-35d..$today]T15:00#" + ovExch + ";" + ovDur;
            for (Object[] ovCase : new Object[][]{
                    {trailOvExpr, jan31},
                    {trailOvExpr, mar10},
                    {midOvExpr, jan31},
                    {leadOvExpr, jan31}
            }) {
                final String expr = (String) ovCase[0];
                final long evalNow = (Long) ovCase[1];
                final String parsed = parseTickExpr(customCfgSmall, driver, expr, evalNow, IntervalUtils.TICK_CHECK_ALL);
                Assert.assertTrue(expr + " expected overflow error, got " + parsed, parsed.startsWith("error: "));
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgSmall, expr, 0, expr.length(), 21)) {
                    Assert.assertTrue(expr, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    out.add(5L, 6L);
                    try {
                        compiled.evaluate(out, evalNow);
                        Assert.fail(expr + " expected overflow");
                    } catch (CairoException e) {
                        Assert.assertEquals(21, e.getPosition());
                        Assert.assertEquals(2, out.size());
                        Assert.assertEquals(5L, out.getQuick(0));
                        Assert.assertEquals(6L, out.getQuick(1));
                        Assert.assertEquals(expr, parsed, "error: " + e.getFlyweightMessage());
                    }
                    // Lenient mode returns empty and preserves caller prefix
                    out.clear();
                    out.add(5L, 6L);
                    compiled.init(null, tickContext(evalNow, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                    compiled.evaluate(out);
                    Assert.assertEquals(2, out.size());
                    Assert.assertEquals(5L, out.getQuick(0));
                    Assert.assertEquals(6L, out.getQuick(1));
                }
            }
            // Non-overflowing trailing static after empty calendar-merged prefix (mergedEnd == outStart)
            final String emptyPrefixTrailOk = "[$today-20d..$today, 2025-01-24, 2025-01-24]T15:00#" + ovExch + ";1h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgSmall, emptyPrefixTrailOk, 0, emptyPrefixTrailOk.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                out.clear();
                compiled.evaluate(out, mar10);
                Assert.assertEquals(
                        parseTickExpr(customCfgSmall, driver, emptyPrefixTrailOk, mar10, IntervalUtils.TICK_CHECK_ALL),
                        intervalToString(driver, out)
                );
            }

            // 8. Empty schedule (#XEMPTY) with both Tier 1 (single-var) and Tier 3 (range) pre-merges
            //    without pre-intersecting.
            for (String emptyCalExpr : new String[]{
                    "[2025-01-24T[00..02]:[00..59]:00, $today-2d..$today]#XEMPTY;1m",
                    "[2025-01-24, 2025-01-25, $today]#XEMPTY;1m"
            }) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, customCfgDefault, emptyCalExpr, 0, emptyCalExpr.length(), 0)) {
                    Assert.assertFalse(emptyCalExpr, compiled.hasPreIntersectedStaticForTesting());
                    out.clear();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(
                            emptyCalExpr,
                            parseTickExpr(customCfgDefault, driver, emptyCalExpr, monday, IntervalUtils.TICK_CHECK_ALL),
                            intervalToString(driver, out)
                    );
                }
            }

            // 9. Multi-segment compile-time pre-intersection budget (> 64 distinct segments): stays
            //    bounded by MAX_PRE_INTERSECT_SEGMENTS and preserves exact evaluation parity.
            final StringBuilder manySegs = new StringBuilder("[");
            for (int seg = 0; seg < 66; seg++) {
                if (seg > 0) {
                    manySegs.append(", ");
                }
                final int d1 = 2 + (seg % 12) * 2;
                final int d2 = d1 + 1;
                manySegs.append(String.format("2025-01-%02d, 2025-01-%02d, $today-%dd..$today-%dd", d1, d2, seg + 1, seg));
            }
            manySegs.append("]#XNYS;1h");
            final String manySegsExpr = manySegs.toString();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, manySegsExpr, 0, manySegsExpr.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                out.clear();
                compiled.evaluate(out, jan31);
                Assert.assertEquals(parseTickExpr(driver, manySegsExpr, jan31), intervalToString(driver, out));
            }

            // 10. Tier 1 with both single-var and point-in-time range + no-IR constructor + lenient
            //     overflow unwinding on Tier 1, Tier 2, and Tier 3 + Tier 2 preMerged count == -1.
            final String tier1Both = "[2025-01-24T[00..12]:[00..59]:00, $today, $now-1h..$now]#XNYS;1m";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, tier1Both, 0, tier1Both.length(), 0)) {
                Assert.assertTrue(compiled.hasPreIntersectedStaticForTesting());
                out.clear();
                compiled.evaluate(out, monday);
                Assert.assertEquals(parseTickExpr(driver, tier1Both, monday), intervalToString(driver, out));
            }
            // No-IR fallback expression (invalid repeat count) exercises no-IR constructor
            final String noIrExpr = "$today#XNYS;1h;1d;0";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, noIrExpr, 0, noIrExpr.length(), 0)) {
                Assert.assertTrue(compiled.isParsedOnEvaluation());
                Assert.assertEquals(-1, compiled.getPreMergedStaticIntervalCountForTesting());
            }
            for (String lenientExpr : new String[]{
                    "[2025-01-24, 2025-01-25, $today+99999999y, $now-1h..$now]#XNYS",
                    "[2025-01-24, 2025-01-25, $now-99999999y..$now]#XNYS",
                    "[2025-01-24, 2025-01-25, $today+99999999y, $today-1d..$today]#XNYS",
                    "[2025-01-24, 2025-01-25, $today..$today+99999999y]#XNYS",
                    "[$today+99999999y, $today-1d..$today]#XNYS",
                    "[$today..$today+99999999y]#XNYS"
            }) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, lenientExpr, 0, lenientExpr.length(), 0)) {
                    out.clear();
                    out.add(1L, 2L);
                    compiled.init(null, tickContext(monday, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, true));
                    compiled.evaluate(out);
                    Assert.assertEquals(lenientExpr, 2, out.size());
                }
            }
            // Single static entry + single-var (dayRangeCount == 0, qualifyingStaticRuns == 0 -> Tier 2)
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, "[$today, 2025-01-24]#XNYS", 0, 25, 0)) {
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(-1, compiled.getPreMergedStaticIntervalCountForTesting());
            }
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, "$today-1d..$today#XNYS;1h", 0, 25, 0)) {
                Assert.assertFalse(compiled.hasPreIntersectedStaticForTesting());
                Assert.assertEquals(-1, compiled.getPreMergedStaticIntervalCountForTesting());
                out.clear();
                compiled.evaluate(out, monday);
                Assert.assertEquals(parseTickExpr(driver, "$today-1d..$today#XNYS;1h", monday), intervalToString(driver, out));
            }
        }
    }

    @Test
    public void testDurationOverflowAfterCalendarFailsActionably() throws SqlException {
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final boolean isNano = ColumnType.isTimestampNano(timestampType);
            final String expectedErr = isNano
                    ? "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]"
                    : "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
            final long friday = driver.parseFloorLiteral("2025-01-24T12:00:00.000000Z");
            final String expr = "$today#XNYS;2147483647y";
            Assert.assertEquals("error: " + expectedErr, parseTickExpr(driver, expr, friday));
            Assert.assertEquals("error: " + expectedErr, evaluateCompiledTickExpr(driver, expr, friday));
            // Non-overflowing post-calendar duration, invalid post-calendar duration on a date
            // variable, parseAnyFormat point-in-time with calendar, and calendar without duration.
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]", timestampType),
                    evaluateCompiledTickExpr(driver, "$today#XNYS;1h", friday)
            );
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$today#XNYS;1x", friday));
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]", timestampType),
                    parseTickExpr(driver, "$todayT15:00:00Z#XNYS;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]", timestampType),
                    evaluateCompiledTickExpr(driver, "$today#XNYS", friday)
            );
            // Static dates (both interval and point-in-time parseAnyFormat paths) with calendar and
            // valid, invalid, or overflowing durations.
            Assert.assertEquals("error: " + expectedErr, parseTickExpr(driver, "2025-01-24#XNYS;2147483647y", friday));
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "[2025-01-24]#XNYS;1x", friday));
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T00:00:00.000000Z, hi=2025-01-24T00:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]", timestampType),
                    parseTickExpr(driver, "[2025-01-24T15:00:00.000000Z]#XNYS;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24T15:00:00.000000Z;1h", friday)
            );
            Assert.assertEquals("error: " + expectedErr, parseTickExpr(driver, "2025-01-24T15:00:00.000000Z;2147483647y", friday));
        }
    }

    @Test
    public void testDurationAfterCalendarValidatesOncePerExpansion() throws SqlException {
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final LongList out = new LongList();
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long saturday = driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
            final long jan31 = driver.parseFloorLiteral("2025-01-31T12:00:00.000000Z");
            final String fridayExtended = forTimestampType(
                    "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T22:30:14.999999Z}]",
                    timestampType
            );

            // 1. parseFirst bridged 1,440-slot 3-part duration: Phase 6 hits cap with 0
            // validateDuration() calls (Phase 3c already validated), and evaluate() validates once.
            final String bridged1440 = "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1h30m15s";
            long callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, bridged1440, 0, bridged1440.length(), 0)) {
                Assert.assertTrue(bridged1440, compiled.isParsedOnEvaluation());
                Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

                callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                Assert.assertEquals(bridged1440, fridayExtended, intervalToString(driver, out));
            }

            // 2. parseFirst bridged 44,640-slot calendar duration: 1 validation across all 44,671 leaves.
            final String bridged44640 = "[$today-30d..$today, 2025-01-[01..31]T[00..23]:[00..59]:00]#XNYS;1h";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, bridged44640, 0, bridged44640.length(), 0)) {
                Assert.assertTrue(bridged44640, compiled.isParsedOnEvaluation());
                Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

                callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                out.clear();
                compiled.evaluate(out, jan31);
                Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                // XNYS has 20 regular trading days in January 2025 (23 weekdays minus Jan 1, Jan 9, Jan 20).
                Assert.assertEquals(20, out.size() / 2);
                Assert.assertEquals(driver.parseFloorLiteral("2025-01-02T14:30:00.000000Z"), out.getQuick(0));
                Assert.assertEquals(driver.parseFloorLiteral("2025-01-31T22:00:00.000000Z") - 1, out.getQuick(out.size() - 1));
            }

            // 3. compileTickExpr() Phase 6 own-extent calendar lists (bracketed and non-bracketed):
            // Phase 3c compileDurationParts() already validated the duration, so Phase 6 makes 0 calls.
            final String compileBracketed = "[2025-01-24T[00..23]:[00..59], $today]#XNYS;1h30m15s";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, compileBracketed, 0, compileBracketed.length(), 0)) {
                Assert.assertFalse(compileBracketed, compiled.isParsedOnEvaluation());
                Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(compileBracketed, fridayExtended, intervalToString(driver, out));
            }

            final String compileMultiStatic = "[2025-01-23, 2025-01-24, 2025-01-27, $today]#XNYS;1h30m15s";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, compileMultiStatic, 0, compileMultiStatic.length(), 0)) {
                Assert.assertFalse(compileMultiStatic, compiled.isParsedOnEvaluation());
                Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(
                        compileMultiStatic,
                        forTimestampType(
                                "[{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-23T22:30:14.999999Z},"
                                        + "{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T22:30:14.999999Z},"
                                        + "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T22:30:14.999999Z}]",
                                timestampType
                        ),
                        intervalToString(driver, out)
                );
            }

            // 4. Bare date-variable calendar parses: bracketed range, non-bracketed range, time list,
            // parseAnyFormat fallback time list, and empty duration each validate once.
            final String bareBracketRange = "$today..$today+3dT[00..23]:[00..59]#XNYS;1h30m15s";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType(
                            "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T22:30:14.999999Z},"
                                    + "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T22:30:14.999999Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, bareBracketRange, friday)
            );
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            final String bareDayRange = "$today..$today+4d#XNYS;1h";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType(
                            "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z},"
                                    + "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z},"
                                    + "{lo=2025-01-28T14:30:00.000000Z, hi=2025-01-28T21:59:59.999999Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, bareDayRange, friday)
            );
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            final String bareTimeList = "$todayT[09:00,10:00,15:00,16:00]#XNYS;1h";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:00:59.999999Z}]", timestampType),
                    parseTickExpr(driver, bareTimeList, friday)
            );
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            final String bareAnyFormatTimeList = "$todayT[15:00:00UTC,18:00:00+01:00,19:00:00Z]#XNYS;1h";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType(
                            "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z},"
                                    + "{lo=2025-01-24T17:00:00.000000Z, hi=2025-01-24T18:00:00.000000Z},"
                                    + "{lo=2025-01-24T19:00:00.000000Z, hi=2025-01-24T20:00:00.000000Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, bareAnyFormatTimeList, friday)
            );
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            final String bareEmptyDuration = "$todayT[14..20]:[00..59]#XNYS;";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T20:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, bareEmptyDuration, friday)
            );
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // 5. Multi-element parseFirst list combining non-bracketed and bracketed elements
            // validates duration once across all elements; non-calendar month-level bracket
            // expansion (expandImpreciseDateInBracket) keeps DURATION_APPLY (0 validateDuration calls).
            final String multiElemParseFirst = "[$today, 2025-01-24T[00..23]:[00..59]:00, 2025-01-27]#XNYS;1h30m15s";
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, multiElemParseFirst, 0, multiElemParseFirst.length(), 0)) {
                Assert.assertTrue(multiElemParseFirst, compiled.isParsedOnEvaluation());
                Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

                callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                Assert.assertEquals(
                        multiElemParseFirst,
                        forTimestampType(
                                "[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T22:30:14.999999Z},"
                                        + "{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T22:30:14.999999Z}]",
                                timestampType
                        ),
                        intervalToString(driver, out)
                );
            }

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            out.clear();
            IntervalUtils.parseTickExpr(driver, configuration, "2025-[01..02]T15:00;1h", 0, 22, 0, out, sink, friday, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
            Assert.assertEquals(59, out.size() / 2);
            Assert.assertEquals(driver.parseFloorLiteral("2025-01-01T15:00:00.000000Z"), out.getQuick(0));
            Assert.assertEquals(driver.parseFloorLiteral("2025-02-28T16:00:00.000000Z") - 1, out.getQuick(out.size() - 1));

            // 6. Error precedence: first leaf date/range/variable errors beat invalid duration;
            // valid first leaf fails on invalid duration before parsing the second leaf.
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid date: 2025-01-24T25:00", parseTickExpr(driver, "$todayT[25:00,15:00]#XNYS;1x", friday));
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$todayT[15:00,25:00]#XNYS;1x", friday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid date: 2025-01-24T25:00:00UTC", parseTickExpr(driver, "$todayT[25:00:00UTC,15:00:00UTC]#XNYS;1x", friday));
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$todayT[15:00:00UTC,25:00:00UTC]#XNYS;1x", friday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid date range: start is after end", parseTickExpr(driver, "$tomorrow..$today#XNYS;1x", friday));
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Unknown date variable: $tody", parseTickExpr(driver, "$tody#XNYS;1x", friday));
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // Empty day range on Saturday still validates the list duration suffix.
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$today..$today+0bd#XNYS;1x", saturday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // 7. Same-thread MergeRange reuse: a valid calendar parse must not suppress duration
            // validation on a subsequent invalid calendar parse or break non-calendar durations.
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$todayT[15:00,16:00]#XNYS;1x", friday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType(
                            "[{lo=2025-01-23T15:00:00.000000Z, hi=2025-01-23T15:59:59.999999Z},"
                                    + "{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, "2025-01-[23..24]T15:00;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType(
                            "[{lo=2025-01-23T15:00:00.000000Z, hi=2025-01-23T15:59:59.999999Z},"
                                    + "{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, "2025-01-[23..24]T15:00:00UTC;1h", friday)
            );
            // Non-bracketed parseIntervalSuffix(), repeating interval, compileImpreciseDateWithTime(),
            // and non-bracketed validateTimeSuffix() paths keep DURATION_APPLY semantics.
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24T15:00@UTC#XNYS;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24T15:00#XNYS;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24T15:00@UTC;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:00:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24T15:00@UTC", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24T15:00;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType(
                            "[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T15:59:59.999999Z},"
                                    + "{lo=2025-01-25T15:00:00.000000Z, hi=2025-01-25T15:59:59.999999Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, "2025-01-24T15:00;1h;1d;2", friday)
            );
            final String impreciseWithTime = "[2025-01, $today]T15:00;1h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, impreciseWithTime, 0, impreciseWithTime.length(), 0)) {
                Assert.assertFalse(impreciseWithTime, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(31, out.size() / 2);
                Assert.assertEquals(driver.parseFloorLiteral("2025-01-01T15:00:00.000000Z"), out.getQuick(0));
                Assert.assertEquals(driver.parseFloorLiteral("2025-01-31T16:00:00.000000Z") - 1, out.getQuick(out.size() - 1));
            }
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // Point-in-time bare variable with non-bracketed ignored time suffix (validateTimeSuffix
            // direct parseExpandedInterval path) still validates the calendar duration once.
            final long fridayTrading = driver.parseFloorLiteral("2025-01-24T15:30:00.000000Z");
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T15:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]", timestampType),
                    parseTickExpr(driver, "$nowT15:00#XNYS;1h", fridayTrading)
            );
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
        }
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testEmptyBareCalendarAndPointInTimeAnyFormatTimeSuffix() throws SqlException {
        // Bare global-calendar empty day ranges and point-in-time expressions keep ';duration' when
        // parsing their time suffix, so UTC/z spellings must succeed on empty days (weekends and
        // reversed ranges) identically to active days while preserving single duration validation and
        // the unmerged interval cap. Bracketed global-calendar and per-element calendar day ranges
        // strip ';duration' before parsing date+time and must stay rejected on empty days too.
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final LongList out = new LongList();
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long fridayTrading = driver.parseFloorLiteral("2025-01-24T15:30:00.000000Z");
            final long saturday = driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
            final String expectedFri15 = forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]", timestampType);
            final String expectedFri15To17 = forTimestampType("[{lo=2025-01-24T15:00:00.000000Z, hi=2025-01-24T17:00:00.000000Z}]", timestampType);
            final String expectedNow1530 = forTimestampType("[{lo=2025-01-24T15:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]", timestampType);
            final String expectedNowRange = forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:30:00.000000Z}]", timestampType);

            // 1. Bare global calendar empty weekend ranges accept UTC/z and match compiled evaluation.
            for (String[] c : new String[][]{
                    {"$today..$today + 0bdT15:00:00UTC#XNYS;1h", expectedFri15},
                    {"$today..$today + 0bdT15:00:00z#XNYS;1h", expectedFri15},
                    {"$today..$today + 0bdT[15:00:00UTC,16:00:00z]#XNYS;1h", expectedFri15To17}
            }) {
                Assert.assertEquals(c[0] + " (fri)", c[1], parseTickExpr(driver, c[0], friday));
                final long callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                Assert.assertEquals(c[0] + " (sat)", "[]", parseTickExpr(driver, c[0], saturday));
                Assert.assertEquals(c[0] + " (sat duration calls)", 1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, c[0], 0, c[0].length(), 0)) {
                    out.clear();
                    compiled.evaluate(out, friday);
                    Assert.assertEquals(c[0] + " compiled (fri)", c[1], intervalToString(driver, out));
                    out.clear();
                    compiled.evaluate(out, saturday);
                    Assert.assertEquals(c[0] + " compiled (sat)", "[]", intervalToString(driver, out));
                }
            }

            // Reversed bare global calendar range below TICK_CHECK_RANGE_ORDER.
            final String reversedBareCal = "$today + 1d..$todayT15:00:00UTC#XNYS;1h";
            Assert.assertEquals("[]", parseTickExpr(driver, reversedBareCal, friday, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT));
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, reversedBareCal, 0, reversedBareCal.length(), 0)) {
                compiled.validate(friday);
            }

            // 2. Bare point-in-time with global calendar keeps duration validation at 1 call.
            long callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(expectedNow1530, parseTickExpr(driver, "$nowT15:00:00UTC#XNYS;1h", fridayTrading));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
            Assert.assertEquals(expectedNow1530, parseTickExpr(driver, "$nowT15:00:00z#XNYS;1h", fridayTrading));
            Assert.assertEquals(expectedNowRange, parseTickExpr(driver, "$now - 1h..$nowT15:00:00UTC#XNYS;1h", fridayTrading));

            // 3. Unmerged 1,024-interval cap and malformed-duration error precedence still hold on Saturday.
            final String overCapBareCal = "$today..$today + 0bdT[00..23]:[00..59]:00#XNYS;1h";
            Assert.assertEquals("error: " + OVER_CAP_ERROR, parseTickExpr(driver, overCapBareCal, friday));
            Assert.assertEquals("error: " + OVER_CAP_ERROR, parseTickExpr(driver, overCapBareCal, saturday));

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid duration unit: x", parseTickExpr(driver, "$today..$today + 0bdT15:00:00UTC#XNYS;1x", saturday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("error: Invalid date: 2025-01-25T25:00:00UTC", parseTickExpr(driver, "$today..$today + 0bdT25:00:00UTC#XNYS;1x", saturday));
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // 4. Negative controls: bracketed global calendar and per-element calendar day ranges strip
            // ';duration' before parsing date+time and stay rejected on both Friday and Saturday.
            for (String expr : new String[]{
                    "[$now]T15:00:00UTC#XNYS;1h",
                    "[$today..$today + 0bd]T15:00:00UTC#XNYS;1h",
                    "[$today..$today + 0bd#XNYS]T15:00:00UTC;1h",
                    "[$today, $today..$today + 0bd#XNYS]T15:00:00UTC;1h",
                    "[$now, $today..$today + 0bd#XNYS]T15:00:00UTC;1h"
            }) {
                Assert.assertEquals(expr + " (fri)", "error: Invalid date: 2025-01-24T15:00:00UTC", parseTickExpr(driver, expr, friday));
                Assert.assertEquals(expr + " (sat)", "error: Invalid date: 2025-01-25T15:00:00UTC", parseTickExpr(driver, expr, saturday));
            }

            // 5. Point-in-time elements with per-element calendar stay order-independent.
            for (String expr : new String[]{
                    "[$now#XNYS]T15:00:00UTC;1h",
                    "[$now, $now#XNYS]T15:00:00UTC;1h",
                    "[$now#XNYS, $now]T15:00:00UTC;1h",
                    "[$today, $now#XNYS]T15:00:00UTC;1h",
                    "[$now#XNYS, $today]T15:00:00UTC;1h"
            }) {
                final String res = parseTickExpr(driver, expr, fridayTrading);
                Assert.assertFalse(expr + " failed: " + res, res.startsWith("error: "));
            }
        }
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testEmptyCalendarFilterValidatesDurationOnce() throws SqlException {
        // When a tick calendar filters out every interval, malformed and repeating durations still
        // fail across every parser shape (global date list, bare repeating, bare imprecise repeating,
        // static non-bracketed/bracketed, per-element single/range/point-in-time, mixed lists, and
        // disjoint double-calendar intersections) without overflowing on valid huge durations and
        // without calling validateDuration() on trading-day hot paths or inside per-day loops.
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final LongList out = new LongList();
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long friday0300 = driver.parseFloorLiteral("2025-01-24T03:00:00.000000Z");
            final long saturday = driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
            final long holiday = driver.parseFloorLiteral("2025-01-20T12:00:00.000000Z");
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final long dec31 = driver.parseFloorLiteral("2025-12-31T12:00:00.000000Z");

            // 1. Malformed and repeating durations fail on non-trading days and off-hours across all
            // dynamic shapes (both parseTickExpr and CompiledTickExpression.validate()).
            final String[][] dynamicFailureCases = {
                    // Per-element single date variable (expandDateList0)
                    {"[$today#XNYS];1h-", "error: Missing unit at end of duration"},
                    {"[$today#XNYS];1h#Tue", "error: Expected number before unit '#'"},
                    {"[$today#XNYS];1x", "error: Invalid duration unit: x"},
                    {"[$today#XNYS];1h;1d", "error: Expected number before unit ';'"},
                    {"[$today#XNYS];1h-;1d;2", "error: Duration not a number: -"},
                    {"[$today#XNYS];1h;1d;3", "error: Expected number before unit ';'"},
                    {"[$today#XNYS];99999999999h", "error: Duration not a number: 99999999999"},
                    {"[$now#XNYS];1h-", "error: Missing unit at end of duration"},
                    {"[2025-01-25#XNYS, $today#XNYS];1h-", "error: Missing unit at end of duration"},
                    // Mixed non-calendar + empty per-element calendar with repeating suffix
                    {"[2025-01-25, $today#XNYS];1h;1d;3", "error: Expected number before unit ';'"},
                    {"[$today#XNYS, 2025-01-25];1h;1d;3", "error: Expected number before unit ';'"},
                    // Per-element day range (expandDateVariableRange)
                    {"[$today..$today#XNYS];1h-", "error: Missing unit at end of duration"},
                    {"[$today..$today + 1d#XNYS];1h-", "error: Missing unit at end of duration"},
                    {"[$today..$today + 1d#XNYS];1h;1d;3", "error: Expected number before unit ';'"},
                    {"[$today..$today + 0bd#XNYS];1h;1d;3", "error: Expected number before unit ';'"},
                    // Global calendar date lists without IR (parseTickExpr)
                    {"[$today]T[08..09]:00#XNYS;1h-", "error: Missing unit at end of duration"},
                    {"[$today]T[15..16]:00#XNYS;1h-", "error: Missing unit at end of duration"},
                    {"[$today]T[15:00@UTC,16:00]#XNYS;1h-", "error: Missing unit at end of duration"},
                    {"[$today]#XNYS;1h-;1d;2", "error: Duration not a number: -"},
                    {"[$today]#XNYS;1h;1d;3", "error: Expected number before unit ';'"},
                    {"[$today]#XNYS;1x", "error: Invalid duration unit: x"},
                    // Bare date variable with repeating suffix under global calendar
                    {"$todayT15:00#XNYS;1h;1d;2", "error: Expected number before unit ';'"},
                    {"$today#XNYS;1h;1d;3", "error: Expected number before unit ';'"},
                    {"$today..$today + 0bd#XNYS;1h;1d;3", "error: Expected number before unit ';'"},
                    // Disjoint double-calendar intersection
                    {"[$today#XNYS]#XHKG;1h-", "error: Missing unit at end of duration"},
            };
            for (String[] c : dynamicFailureCases) {
                for (long now : new long[]{saturday, holiday}) {
                    assertParsedAtEveryCheckLevel(driver, c[0], now, c[1]);
                    try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, c[0], 0, c[0].length(), 11)) {
                        try {
                            compiled.validate(now);
                            Assert.fail("validate should fail: " + c[0]);
                        } catch (SqlException e) {
                            Assert.assertEquals(c[0], c[1], "error: " + e.getFlyweightMessage());
                            Assert.assertEquals(c[0], 11, e.getPosition());
                        }
                    }
                }
            }
            // Off-hours on a trading day (03:00Z before XNYS opens at 14:30Z) and disjoint calendars on Friday
            assertParsedAtEveryCheckLevel(driver, "[$now#XNYS];1h-", friday0300, "error: Missing unit at end of duration");
            assertParsedAtEveryCheckLevel(driver, "[$today]T[08..09]:00#XNYS;1h-", monday, "error: Missing unit at end of duration");
            assertParsedAtEveryCheckLevel(driver, "[$today#XNYS]#XHKG;1h-", friday, "error: Missing unit at end of duration");
            // Reversed point-in-time range with per-element calendar and repeating suffix
            final String reversedPit = "[$today + 570m..$now#XNYS];1h;1d;3";
            Assert.assertEquals(
                    "error: Expected number before unit ';'",
                    parseTickExpr(driver, reversedPit, friday0300, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT)
            );
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, reversedPit, 0, reversedPit.length(), 5)) {
                try {
                    compiled.validate(friday0300);
                    Assert.fail("validate should fail on reversed point-in-time calendar repeating suffix");
                } catch (SqlException e) {
                    Assert.assertEquals("Expected number before unit ';'", e.getFlyweightMessage().toString());
                    Assert.assertEquals(5, e.getPosition());
                }
            }

            // 2. Static non-bracketed, static bracketed, and bare imprecise calendar shapes
            final String[][] staticFailureCases = {
                    {"2025-01-25#XNYS;1h-", "error: Missing unit at end of duration"},
                    {"2025-01-25#XNYS;1x", "error: Invalid duration unit: x"},
                    {"2025-01-24T08:00#XNYS;1h-", "error: Missing unit at end of duration"},
                    {"2025-01-25#XNYS;1h;1d;2", "error: Expected number before unit ';'"},
                    {"2025-01-[25..26]#XNYS;1h-", "error: Missing unit at end of duration"},
                    {"2025-01-[25..26]#XNYS;1x", "error: Invalid duration unit: x"},
                    {"2025-01-[25..26]#XNYS;1h;1d;2", "error: Expected number before unit ';'"},
                    // Duration error beats shadowed invalid timezone on non-trading days, matching trading days
                    {"2025-01-[25..26]T[15:00@UTC]@Bogus#XNYS;1h-", "error: Missing unit at end of duration"},
                    {"2025-01-[23..24]T[15:00@UTC]@Bogus#XNYS;1h-", "error: Missing unit at end of duration"},
                    // Bare imprecise month outside schedule years with repeating suffix
                    {"2020-01T15:00#XNYS;1h;1d;2", "error: Expected number before unit ';'"},
            };
            for (String[] c : staticFailureCases) {
                assertParsedAtEveryCheckLevel(driver, c[0], saturday, c[1]);
            }

            // 3. Valid huge durations on non-trading days still return [] without timestamp overflow,
            // and valid empty/negative/compound/duration-less calendar expressions return exact results.
            for (String validEmpty : new String[]{
                    "[$today#XNYS];2147483647y",
                    "[$today..$today#XNYS];2147483647y",
                    "[$today]T[08..09]:00#XNYS;2147483647y",
                    "[$today]T[15..16]:00#XNYS;2147483647y",
                    "2025-01-25#XNYS;2147483647y",
                    "2025-01-[25..26]#XNYS;2147483647y",
                    "[$today#XNYS];",
                    "[$today#XNYS];-30m",
                    "2020-01T15:00#XNYS;1h",
                    // Without duration suffix across global, bare, imprecise, static, and per-element paths
                    "[$today]#XNYS",
                    "$today#XNYS",
                    "2020-01T15:00#XNYS",
                    "2025-01-25#XNYS",
                    "2025-01-[25..26]#XNYS",
                    "[$today..$today + 0bd#XNYS]",
                    "[$today..$today#XNYS]"
            }) {
                assertParsedAtEveryCheckLevel(driver, validEmpty, saturday, "[]");
            }
            // Reversed point-in-time range variants without TICK_CHECK_RANGE_ORDER
            for (String reversedEmpty : new String[]{
                    "[$today + 570m..$now#XNYS]T15:00;1h",
                    "[$today + 570m..$now#XNYS]",
                    "[$today + 570m..$now]"
            }) {
                Assert.assertEquals("[]", parseTickExpr(driver, reversedEmpty, friday0300, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT));
            }
            // Forward point-in-time range inside trading session (2025-01-24T15:00Z): with and without
            // duration, with global and element timezones, covering active calendar duration application.
            final long friday1500 = driver.parseFloorLiteral("2025-01-24T15:00:00.000000Z");
            final String pitWithDur = forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T16:00:00.000000Z}]", timestampType);
            final String pitNoDur = forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T15:00:00.000000Z}]", timestampType);
            assertParsedAtEveryCheckLevel(driver, "[$now - 1h..$now#XNYS];1h", friday1500, pitWithDur);
            assertParsedAtEveryCheckLevel(driver, "[$now - 1h..$now#XNYS]@+00:00;1h", friday1500, pitWithDur);
            assertParsedAtEveryCheckLevel(driver, "[$now - 1h..$now@UTC#XNYS]@+00:00;1h", friday1500, pitWithDur);
            assertParsedAtEveryCheckLevel(driver, "[$now - 1h..$now#XNYS]", friday1500, pitNoDur);

            // 4. Performance & call-count invariants:
            // (a) 366-day per-element calendar range with ~115 non-trading days: 0 validateDuration calls!
            final String fullYearRange = "[$today - 365d..$today#XNYS];1h30m15s";
            long callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            out.clear();
            IntervalUtils.parseTickExpr(driver, configuration, fullYearRange, 0, fullYearRange.length(), 0, out, sink, dec31, IntervalUtils.TICK_CHECK_ALL);
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
            Assert.assertTrue(out.size() > 0);

            // (b) 31-day per-element calendar range where every day falls outside trading hours: 1 call (not 31)!
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("[]", parseTickExpr(driver, "[$today - 30d..$today#XNYS]T08:00;1h30m15s", dec31));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // (c) Multi-element non-trading list: 1 call (not 2); mixed with trading/non-calendar single ';': 0 calls!
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("[]", parseTickExpr(driver, "[2025-01-25#XNYS, 2025-01-26#XNYS];1h", saturday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-27T14:30:00.000000Z, hi=2025-01-27T21:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "[2025-01-27#XNYS, $today#XNYS];1h", saturday)
            );
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-25T00:00:00.000000Z, hi=2025-01-25T00:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "[2025-01-25, $today#XNYS];1h", saturday)
            );
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // (d) Trading static non-bracketed/bracketed and bare imprecise single ';': 0 calls!
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24#XNYS;1h", friday)
            );
            Assert.assertEquals(
                    forTimestampType(
                            "[{lo=2025-01-23T14:30:00.000000Z, hi=2025-01-23T21:59:59.999999Z},"
                                    + "{lo=2025-01-24T14:30:00.000000Z, hi=2025-01-24T21:59:59.999999Z}]",
                            timestampType
                    ),
                    parseTickExpr(driver, "2025-01-[23..24]#XNYS;1h", friday)
            );
            Assert.assertEquals("[]", parseTickExpr(driver, "2020-01T15:00#XNYS;1h", saturday));
            Assert.assertEquals(0L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            // (e) Bare single ';', parseFirst bridged list, and point-in-time single ';' on empty output:
            // each validates exactly 1 time (never double-validated)!
            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("[]", parseTickExpr(driver, "$today#XNYS;1h", saturday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("[]", parseTickExpr(driver, "$todayT[08..09]:00#XNYS;1h", friday));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            Assert.assertEquals("[]", parseTickExpr(driver, "[$now - 1h..$now#XNYS];1h", friday0300));
            Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);

            final String bridgedSat = "[$today, 2025-01-25T[00..23]:[00..59]:00]#XNYS;1h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, bridgedSat, 0, bridgedSat.length(), 0)) {
                Assert.assertTrue(bridgedSat, compiled.isParsedOnEvaluation());
                callsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
                out.clear();
                compiled.evaluate(out, saturday);
                Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - callsBefore);
                Assert.assertEquals(0, out.size());
            }
        }
        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testOwnExtentCalendarListPhase4FallbackParity() throws SqlException {
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final long[] matchZoneCount = new long[1];
        final CairoConfiguration defaultCounting = countingCalendarConfiguration(256, 1024, matchZoneCount);
        final CairoConfiguration smallCounting = countingCalendarConfiguration(8, 16, matchZoneCount);
        final LongList out = new LongList();

        final String nonBracketMultiSeg = "[2025-01-01,2025-01-02,2025-01-03,2025-01-04,2025-01-05,"
                + "2025-01-06,2025-01-07,2025-01-08,2025-01-09,2025-01-10,$today..$today,"
                + "2025-02-01,2025-02-02,2025-02-03,2025-02-04,2025-02-05,"
                + "2025-02-06,2025-02-07,2025-02-08,2025-02-09,2025-02-10]#XNYS;1h";
        final String threeSegNonBracket = "[2025-01-01,2025-01-02,2025-01-03,2025-01-04,2025-01-05,"
                + "2025-01-06,2025-01-07,2025-01-08,2025-01-09,2025-01-10,$today..$today,"
                + "2025-02-01,2025-02-02,2025-02-03,2025-02-04,2025-02-05,"
                + "2025-02-06,2025-02-07,2025-02-08,2025-02-09,2025-02-10,$today..$today+1d,"
                + "2025-03-01]#XNYS;1h";

        final String microRangeError = "Date expression timestamp is outside valid TIMESTAMP range [-290308-12-21T19:59:05.224193Z, 294247-01-10T04:00:54.775807Z]";
        final String nanoRangeError = "Date expression timestamp is outside valid TIMESTAMP_NS range [1677-09-21T00:12:43.145224193Z, 2262-04-11T23:47:16.854775807Z]";

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final String rangeError = timestampType == ColumnType.TIMESTAMP_MICRO ? microRangeError : nanoRangeError;
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);
            final long saturday = driver.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);

            // 1. Duration shorter than leaf extent compiles static own-extents in one pass and matches
            // bind-variable parsing instead of failing on Phase-4 duration-window cap artifacts.
            for (Object[] c : new Object[][]{
                    {smallCounting, "[$today, 2025-01-[01..20]]#XNYS;1h"},
                    {defaultCounting, "[$today, [2022..2025]-[01..12]-[01..28]]#XNYS;1h"}
            }) {
                final CairoConfiguration cfg = (CairoConfiguration) c[0];
                final String expr = (String) c[1];
                final long staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, cfg, expr, 0, expr.length(), 0)) {
                    Assert.assertEquals(expr + " staticCompileCalls", 1L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                    Assert.assertFalse(expr, compiled.isParsedOnEvaluation());
                    out.clear();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(expr, parseTickExpr(cfg, driver, expr, monday, IntervalUtils.TICK_CHECK_ALL), intervalToString(driver, out));
                }
            }
            assertCompileError(smallCounting, driver, "[2025-01-[01..20,32], $today]#XNYS;1h", "Invalid date: 2025-01-32");
            assertCompileError(smallCounting, driver, "[2025-01-[01..25,32], $today]#XNYS;1h", "Invalid date: 2025-01-32");

            // 2. Bracketed static elements with zero/empty/negative or calendar-unit durations compile
            // static elements in one pass, reuse parsed timezone rules, and match parseTickExpr().
            for (String dur : new String[]{";0h", ";", ";-1h", ";1M", ";1y"}) {
                final String expr = "[$today, 2025-01-[23..24]]@America/New_York#XNYS" + dur;
                matchZoneCount[0] = 0;
                final long staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, defaultCounting, expr, 0, expr.length(), 0)) {
                    Assert.assertEquals(expr + " matchZone", 1L, matchZoneCount[0]);
                    Assert.assertEquals(expr + " staticCompileCalls", 1L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                    Assert.assertFalse(expr, compiled.isParsedOnEvaluation());
                    out.clear();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(expr, parseTickExpr(driver, expr, monday), intervalToString(driver, out));
                }
            }

            // 3. DST spring-forward gap, cross-DST transitions, and DST fall-back compile in one pass,
            // reuse parsed timezone rules, and match parseTickExpr().
            final String dstGapExpr = "[$today, 2025-03-09T02:[00..59]:00]@America/New_York#XNYS;10s";
            matchZoneCount[0] = 0;
            final long dstGapCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallCounting, dstGapExpr, 0, dstGapExpr.length(), 0)) {
                Assert.assertEquals("DST gap matchZone", 1L, matchZoneCount[0]);
                Assert.assertEquals("DST gap staticCompileCalls", 1L, IntervalUtils.getStaticElementCompileCallCountForTesting() - dstGapCallsBefore);
                Assert.assertFalse(dstGapExpr, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(dstGapExpr, parseTickExpr(smallCounting, driver, dstGapExpr, friday, IntervalUtils.TICK_CHECK_ALL), intervalToString(driver, out));
            }

            for (String[] dstCase : new String[][]{
                    {"[$today, 2025-03-09T[01,03]:00:00]@America/New_York#XNYS;1m", "1"},
                    {"[2025-03-09T01:00:00, 2025-03-09T03:00:00, $today]@America/New_York#XNYS;1m", "2"},
                    {"[$today, 2025-11-02T[00..03]:[00..59]:00]@America/New_York#XNYS;1m", "1"},
                    {"[$today, 2025-03-09T02:30:00]@America/New_York#XNYS;1M", "1"}
            }) {
                final String dstExpr = dstCase[0];
                final long expectedCalls = Long.parseLong(dstCase[1]);
                matchZoneCount[0] = 0;
                final long dstCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, defaultCounting, dstExpr, 0, dstExpr.length(), 0)) {
                    Assert.assertEquals(dstExpr + " matchZone", 1L, matchZoneCount[0]);
                    Assert.assertEquals(dstExpr + " staticCompileCalls", expectedCalls, IntervalUtils.getStaticElementCompileCallCountForTesting() - dstCallsBefore);
                    Assert.assertFalse(dstExpr, compiled.isParsedOnEvaluation());
                    out.clear();
                    compiled.evaluate(out, friday);
                    Assert.assertEquals(dstExpr, parseTickExpr(driver, dstExpr, friday), intervalToString(driver, out));
                }
            }

            // Cross-DST transition inside an overflowing incremental merge batch falls back to Phase 4.
            final String dstOverflowBatch = "[$today, 2025-03-09T[01,03]:[00..20]:00]@America/New_York#XNYS;1m";
            matchZoneCount[0] = 0;
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallCounting, dstOverflowBatch, 0, dstOverflowBatch.length(), 0)) {
                Assert.assertEquals(dstOverflowBatch + " matchZone", 1L, matchZoneCount[0]);
                Assert.assertTrue(dstOverflowBatch, compiled.isParsedOnEvaluation());
                Assert.assertEquals(
                        dstOverflowBatch,
                        "error: Bracket expansion produces too many intervals (max 16)",
                        parseTickExpr(smallCounting, driver, dstOverflowBatch, friday, IntervalUtils.TICK_CHECK_ALL)
                );
                try {
                    out.clear();
                    compiled.evaluate(out, friday);
                    Assert.fail(dstOverflowBatch + " should fail on evaluation");
                } catch (CairoException e) {
                    Assert.assertEquals("Bracket expansion produces too many intervals (max 16)", e.getFlyweightMessage().toString());
                }
            }

            // 4. Empty elements, malformed dates/variables, and unknown duration/offset unit precedence.
            assertCompileError(defaultCounting, driver, "[, $today]#XNYS;1m", "Empty element in date list");
            assertCompileError(defaultCounting, driver, "[$today, ]#XNYS;1m", "Empty element in date list");
            assertCompileError(defaultCounting, driver, "[ ]#XNYS;1m", "Empty element in date list");
            assertCompileError(defaultCounting, driver, "[, 2025-01-24]#XNYS;1x", "Empty element in date list");
            assertCompileError(defaultCounting, driver, "[$badvar, 2025-01-24]#XNYS;1x", "Unknown date variable: $badvar");
            assertCompileError(defaultCounting, driver, "[2025-99-99, $today]#XNYS;1x", "Invalid date: 2025-99-99");
            assertCompileError(defaultCounting, driver, "[$today, 2025-01-24T[15:00,25:00]]#XNYS;1x", "Invalid duration unit: x");
            assertCompileError(defaultCounting, driver, "[$today, 2025-01-24T[25:00,15:00]]#XNYS;1x", "Invalid date: 2025-01-24T25:00");
            assertCompileError(defaultCounting, driver, "[2025-01-24T[00..23]:[00..59]:00, 2025-99-99]#XNYS;1m", "Invalid date: 2025-99-99");
            assertCompileError(defaultCounting, driver, "[2025-01-24T[00..16]:[00..59]:00, 2025-99-99]@America/New_York#XNYS;1m", "Invalid date: 2025-99-99");
            final String badOffsetWithDays = "[$today+1z, 2025-01-[01..20]]#XNYS;1h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallCounting, badOffsetWithDays, 0, badOffsetWithDays.length(), 100)) {
                Assert.assertTrue(badOffsetWithDays, compiled.isParsedOnEvaluation());
                try {
                    compiled.validate(friday);
                    Assert.fail(badOffsetWithDays + " should fail to validate");
                } catch (SqlException e) {
                    Assert.assertEquals("Invalid time unit: z", e.getFlyweightMessage().toString());
                    Assert.assertEquals(108, e.getPosition());
                }
                Assert.assertEquals(
                        "error: Invalid time unit: z",
                        parseTickExpr(smallCounting, driver, badOffsetWithDays, friday, IntervalUtils.TICK_CHECK_ALL)
                );
            }
            assertCompiledStaticDateFails(defaultCounting, driver, "[$today, 2025-01-24]#XNYS;2147483647d", friday, false, "error: " + rangeError);
            assertCompiledStaticDateFails(defaultCounting, driver, "[$today, 2025-01-24]#XNYS;2147483647d", saturday, false, "error: " + rangeError);

            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                    driver, defaultCounting, "[$today+1z, 2025-01-24]#XNYS;1m", 0, "[$today+1z, 2025-01-24]#XNYS;1m".length(), 0
            )) {
                Assert.assertTrue(compiled.isParsedOnEvaluation());
            }

            // 5. Multi-segment static lists (bracketed and non-bracketed) split by a day range merge
            // adjacent days into own-extent IR within cap and match parseTickExpr().
            for (String multiSeg : new String[]{
                    "[2025-01-[01..10], $today..$today, 2025-02-[01..10]]#XNYS;1h",
                    nonBracketMultiSeg,
                    threeSegNonBracket
            }) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, smallCounting, multiSeg, 0, multiSeg.length(), 0)) {
                    Assert.assertFalse(multiSeg, compiled.isParsedOnEvaluation());
                    out.clear();
                    compiled.evaluate(out, friday);
                    Assert.assertEquals(multiSeg, parseTickExpr(smallCounting, driver, multiSeg, friday, IntervalUtils.TICK_CHECK_ALL), intervalToString(driver, out));
                }
            }

            // 6. Nested time lists (including imprecise date with nested time list), bare brackets,
            // dynamic-only calendar lists, and non-calendar lists match parseTickExpr().
            for (String timeListExpr : new String[]{
                    "[$today, 2025-01-24T[09:00,14:00]]@America/New_York#XNYS;1m",
                    "[$today, 2025-01-24T[09:00@UTC,14:00]]@America/New_York#XNYS;1m",
                    "[$today, 2025-01T[15:00@-05:00]]#XNYS;1m",
                    "[$today]T[09:00,14:00]@America/New_York#XNYS;1m",
                    "[$today]@America/New_York#XNYS;1m",
                    "[$today, 2025-01-24]@America/New_York;1m"
            }) {
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, defaultCounting, timeListExpr, 0, timeListExpr.length(), 0)) {
                    Assert.assertFalse(timeListExpr, compiled.isParsedOnEvaluation());
                    out.clear();
                    compiled.evaluate(out, friday);
                    Assert.assertEquals(timeListExpr, parseTickExpr(driver, timeListExpr, friday), intervalToString(driver, out));
                }
            }
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T00:00:00.000000Z, hi=2025-01-25T23:59:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-[24..25]", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T19:00:00.000000Z, hi=2025-01-24T19:01:59.999999Z}]", timestampType),
                    parseTickExpr(driver, "2025-01-24T[09:00,14:00]@America/New_York#XNYS;1m", friday)
            );
            Assert.assertEquals(
                    forTimestampType("[{lo=2025-01-24T20:00:00.000000Z, hi=2025-01-24T20:01:00.999999Z}]", timestampType),
                    parseTickExpr(driver, "[2025-01-24T15:00:00]T[09:00,14:00]@America/New_York#XNYS;1m", friday)
            );
        }

        // 7. Timestamp-range overflow parity (non-trading fixed dates accepted; trading dates fail at
        // evaluation matching bind variables) and extreme-boundary fixed-TZ clamping.
        final TimestampDriver micros = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO);
        final TimestampDriver nanos = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        final long fridayMicros = micros.parseFloorLiteral(FRIDAY_NOON);
        final long saturdayMicros = micros.parseFloorLiteral("2025-01-25T12:00:00.000000Z");
        final long fridayNanos = nanos.parseFloorLiteral(FRIDAY_NOON);
        final long saturdayNanos = nanos.parseFloorLiteral("2025-01-25T12:00:00.000000Z");

        assertCompiledStaticDate(defaultCounting, micros, "[$today, 2025-01-25]#XNYS;99999999y", saturdayMicros, "[]", true);
        assertCompiledStaticDateFails(defaultCounting, micros, "[$today, 2025-01-25]#XNYS;99999999y", fridayMicros, false, "error: " + microRangeError);
        assertCompiledStaticDate(defaultCounting, nanos, "[$today, 2025-01-25]#XNYS;500y", saturdayNanos, "[]", true);
        assertCompiledStaticDateFails(defaultCounting, nanos, "[$today, 2025-01-25]#XNYS;500y", fridayNanos, false, "error: " + nanoRangeError);
        assertCompileError(defaultCounting, nanos, "[2262-04-[10,32]T23:47:16, $today]#XNYS;48h", "Invalid date: 2262-04-32T23:47:16");
        assertCompileError(defaultCounting, nanos, "[2262-04-[09,10,32]T23:47:16, $today]#XNYS;48h", "Invalid date: 2262-04-32T23:47:16");
        assertCompileError(defaultCounting, nanos, "[2262-04-[08,11,32]T23:00:00, $today]@-05:00#XNYS;1m", "Invalid date: 2262-04-32T23:00:00");
        assertCompileError(defaultCounting, nanos, "[2262-04-10T23:47:16, $today]#XNYS;48h1x", "Invalid duration unit: x");
        assertCompiledStaticDateFails(defaultCounting, nanos, "[$today, 2025-01-24]#XNYS;200000d-200000d", fridayNanos, false, "error: " + nanoRangeError);
        assertCompiledStaticDateFails(defaultCounting, nanos, "[$today, 2025-01-24]#XNYS;200000d-200000d", saturdayNanos, false, "error: " + nanoRangeError);

        for (String boundaryExpr : new String[]{
                "[$today, 2262-04-11T23:00:00]@-05:00#XNYS;1m",
                "[$today, 1677-09-21T01:00:00]@+05:00#XNYS;1m"
        }) {
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(nanos, defaultCounting, boundaryExpr, 0, boundaryExpr.length(), 0)) {
                Assert.assertFalse(boundaryExpr, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, fridayNanos);
                Assert.assertEquals(boundaryExpr, parseTickExpr(nanos, boundaryExpr, fridayNanos), intervalToString(nanos, out));
            }
        }

        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        Assert.assertTrue(IntervalUtils.getCompileTmpCapacityForTesting() <= 4096);
        Assert.assertTrue(IntervalUtils.getCompileStaticIntervalsCapacityForTesting() <= 4096);
    }

    @Test
    public void testOwnExtentCalendarListSkipsPhase4AndReusesParsedTimezone() throws SqlException {
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final long[] matchZoneCount = new long[1];
        final CairoConfiguration countingCfg = countingCalendarConfiguration(256, 1024, matchZoneCount);
        final LongList out = new LongList();

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long monday = driver.parseFloorLiteral(MONDAY_NOON);
            final long friday = driver.parseFloorLiteral(FRIDAY_NOON);

            // 1. 1,020-slot fixed-date calendar list with named timezone compiles static elements once
            // (skipping Phase 4) and parses the zone once (not 6x).
            final String slots1020Ny = "[$today, 2025-01-24T[00..16]:[00..59]:00]@America/New_York#XNYS;1m";
            matchZoneCount[0] = 0;
            long staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
            long durCallsBefore = IntervalUtils.getDurationValidateCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, slots1020Ny, 0, slots1020Ny.length(), 0)) {
                Assert.assertEquals(slots1020Ny + " matchZone", 1L, matchZoneCount[0]);
                Assert.assertEquals(slots1020Ny + " staticCompileCalls", 1L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                Assert.assertEquals(slots1020Ny + " durationValidateCalls", 0L, IntervalUtils.getDurationValidateCallCountForTesting() - durCallsBefore);
                Assert.assertFalse(slots1020Ny, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, monday);
                Assert.assertEquals(slots1020Ny, parseTickExpr(driver, slots1020Ny, monday), intervalToString(driver, out));
            }

            // 2. Adjacent multi-batch expansion (10,800 leaves across 43 merge batches) also skips
            // Phase 4 and calls matchZone() once instead of 44x.
            final String adjacentNy = "[$today, 2025-01-24T[00..02]:[00..59]:[00..59]]@America/New_York#XNYS;1m";
            matchZoneCount[0] = 0;
            staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, adjacentNy, 0, adjacentNy.length(), 0)) {
                Assert.assertEquals(adjacentNy + " matchZone", 1L, matchZoneCount[0]);
                Assert.assertEquals(adjacentNy + " staticCompileCalls", 1L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                Assert.assertFalse(adjacentNy, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, monday);
                Assert.assertEquals(adjacentNy, parseTickExpr(driver, adjacentNy, monday), intervalToString(driver, out));
            }

            // 3. Sub-threshold bracket, fixed-offset zones (+05:00, -05:00, UTC), and no zone.
            final String[][] singlePassCases = {
                    {"[$today, 2025-01-24T[00..00]:[00..09]:00]@America/New_York#XNYS;1m", "1"},
                    {"[$today, 2025-01-24T[00..16]:[00..59]:00]@+05:00#XNYS;1m", "0"},
                    {"[$today, 2025-01-24T[00..16]:[00..59]:00]@-05:00#XNYS;1m", "0"},
                    {"[$today, 2025-01-24T[00..16]:[00..59]:00]@UTC#XNYS;1m", "1"},
                    {"[$today, 2025-01-24T[00..16]:[00..59]:00]#XNYS;1m", "0"},
                    {"[2025-01-24T[00..23]:[00..59], $today]#XNYS;1h30m15s", "0"},
                    {"[$today, 2025-01-24]#XNYS;1h", "0"},
                    {"[$today, 2025-01-24]@America/New_York#XNYS;1h", "1"},
                    {"[$today, 2025-01-24]@+05:00#XNYS;-1h", "0"},
                    {"[$today, 2025-01-24]@+01:00#XNYS;-2h", "0"},
                    {"[$today, 2025-01-24]#XNYS;0h", "0"},
                    {"[$today, 2025-01-24]#XNYS;", "0"},
                    {"[$today, 2025-01-24]#XNYS;2h-1h", "0"},
                    {"[$today, 2025-01-24]#XNYS;-1h+1h", "0"},
                    {"[$today, 2025-[01..02]T15:00:00-05]#XNYS;1h", "0"},
                    {"[2025-01-24, $today..$today]@America/New_York#XNYS;1h", "1"},
            };
            for (String[] c : singlePassCases) {
                final String expr = c[0];
                final long expectedMz = Long.parseLong(c[1]);
                matchZoneCount[0] = 0;
                staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
                try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, expr, 0, expr.length(), 0)) {
                    Assert.assertEquals(expr + " matchZone", expectedMz, matchZoneCount[0]);
                    Assert.assertEquals(expr + " staticCompileCalls", 1L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                    Assert.assertFalse(expr, compiled.isParsedOnEvaluation());
                    out.clear();
                    compiled.evaluate(out, monday);
                    Assert.assertEquals(expr, parseTickExpr(driver, expr, monday), intervalToString(driver, out));
                }
            }

            // 4. Multi-segment static lists where every leaf is covered by the duration skip Phase 4.
            final String coveredMultiSeg = "[2025-01-24T[14..15]:00:00, $today..$today, 2025-01-27T[14..15]:00:00]@America/New_York#XNYS;1m";
            matchZoneCount[0] = 0;
            staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, coveredMultiSeg, 0, coveredMultiSeg.length(), 0)) {
                Assert.assertEquals(coveredMultiSeg + " matchZone", 1L, matchZoneCount[0]);
                Assert.assertEquals(coveredMultiSeg + " staticCompileCalls", 2L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                Assert.assertFalse(coveredMultiSeg, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(coveredMultiSeg, parseTickExpr(driver, coveredMultiSeg, friday), intervalToString(driver, out));
            }

            final String coveredThreeSeg = "[2025-01-24T14:00:00, $today..$today, 2025-01-27T14:00:00, $today..$today+1d, 2025-01-28T14:00:00]@America/New_York#XNYS;1m";
            matchZoneCount[0] = 0;
            staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, coveredThreeSeg, 0, coveredThreeSeg.length(), 0)) {
                Assert.assertEquals(coveredThreeSeg + " matchZone", 1L, matchZoneCount[0]);
                Assert.assertEquals(coveredThreeSeg + " staticCompileCalls", 3L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                Assert.assertFalse(coveredThreeSeg, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(coveredThreeSeg, parseTickExpr(driver, coveredThreeSeg, friday), intervalToString(driver, out));
            }

            // 5. Own-extent overflow falls back lazily to Phase 4, sets HDR_PARSE_FIRST_BIT, and
            // still parses the named timezone once during compile (not 6x).
            final String overflow1440Ny = "[$today, 2025-01-24T[00..23]:[00..59]:00]@America/New_York#XNYS;1m";
            matchZoneCount[0] = 0;
            staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, overflow1440Ny, 0, overflow1440Ny.length(), 0)) {
                Assert.assertEquals(overflow1440Ny + " matchZone", 1L, matchZoneCount[0]);
                Assert.assertEquals(overflow1440Ny + " staticCompileCalls", 2L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                Assert.assertTrue(overflow1440Ny, compiled.isParsedOnEvaluation());
                Assert.assertEquals(
                        overflow1440Ny,
                        "error: Bracket expansion produces too many intervals (max 1024)",
                        parseTickExpr(driver, overflow1440Ny, friday)
                );
                try {
                    out.clear();
                    compiled.evaluate(out, friday);
                    Assert.fail(overflow1440Ny + " should fail on evaluation");
                } catch (CairoException e) {
                    Assert.assertEquals("Bracket expansion produces too many intervals (max 1024)", e.getFlyweightMessage().toString());
                }
            }

            final String overflow1440 = "[$today, 2025-01-24T[00..23]:[00..59]:00]#XNYS;1m";
            staticCallsBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, overflow1440, 0, overflow1440.length(), 0)) {
                Assert.assertEquals(overflow1440 + " staticCompileCalls", 2L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticCallsBefore);
                Assert.assertTrue(overflow1440, compiled.isParsedOnEvaluation());
                out.clear();
                compiled.evaluate(out, friday);
                Assert.assertEquals(overflow1440, parseTickExpr(driver, overflow1440, friday), intervalToString(driver, out));
                Assert.assertEquals(
                        overflow1440 + " on monday",
                        "error: Bracket expansion produces too many intervals (max 1024)",
                        parseTickExpr(driver, overflow1440, monday)
                );
                try {
                    out.clear();
                    compiled.evaluate(out, monday);
                    Assert.fail(overflow1440 + " should fail on monday evaluation");
                } catch (CairoException e) {
                    Assert.assertEquals("Bracket expansion produces too many intervals (max 1024)", e.getFlyweightMessage().toString());
                }
            }
        }

        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
        Assert.assertTrue(IntervalUtils.getCompileTmpCapacityForTesting() <= 4096);
        Assert.assertTrue(IntervalUtils.getCompileStaticIntervalsCapacityForTesting() <= 4096);
    }

    @Test
    public void testDstGapWithCalendarAndZoneResolutionCount() throws SqlException {
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final long[] matchZoneCount = new long[1];
        final CairoConfiguration countingCfg = countingCalendarConfiguration(256, 1024, matchZoneCount);
        final LongList out = new LongList();
        final String limitError = "Bracket expansion produces too many intervals (max 1024)";

        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final long springNow = driver.parseFloorLiteral("2030-03-10T12:00:00.000000Z");

            // 1. DST gap + tick calendar fails at the interval cap (both parseTickExpr and compileTickExpr).
            for (String expr : new String[]{
                    "2030-03-10T02:[00..59]:[00..59].[0..9]0@America/New_York#XNYS",
                    "[$today, 2030-03-10T02:[00..59]:[00..59].[0..9]0]@America/New_York#XNYS;1h"
            }) {
                out.clear();
                try {
                    IntervalUtils.parseTickExpr(driver, countingCfg, expr, 0, expr.length(), 0, out, new StringSink(), springNow);
                    Assert.fail("Expected cap error for: " + expr);
                } catch (SqlException e) {
                    Assert.assertEquals(expr, limitError, e.getFlyweightMessage().toString());
                    Assert.assertEquals(expr, 0, out.size());
                }
            }
            assertCompileError(
                    countingCfg,
                    driver,
                    "[$today, 2030-03-10T02:[00..59]:[00..59].[0..9]0]@America/New_York#XNYS",
                    limitError
            );
            final String dstCalDur = "[$today, 2030-03-10T02:[00..59]:[00..59].[0..9]0]@America/New_York#XNYS;1h";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, dstCalDur, 0, dstCalDur.length(), 0)) {
                Assert.assertTrue(dstCalDur, compiled.isParsedOnEvaluation());
                try {
                    compiled.validate(springNow);
                    Assert.fail(dstCalDur + " should fail validate()");
                } catch (SqlException e) {
                    Assert.assertEquals(limitError, e.getFlyweightMessage().toString());
                }
                try {
                    out.clear();
                    compiled.evaluate(out, springNow);
                    Assert.fail(dstCalDur + " should fail evaluate()");
                } catch (CairoException e) {
                    Assert.assertEquals(limitError, e.getFlyweightMessage().toString());
                }
            }

            // 2. Deterministic performance property: deferring timezone conversion resolves the
            // named zone once per expansion instead of once per incremental merge batch.
            final String denseZoned = "2025-01-24T[00..02]:[00..59]:[00..59]@America/New_York";
            matchZoneCount[0] = 0;
            out.clear();
            IntervalUtils.parseTickExpr(driver, countingCfg, denseZoned, 0, denseZoned.length(), 0, out, new StringSink(), springNow);
            Assert.assertEquals(denseZoned + " matchZone", 1L, matchZoneCount[0]);
            Assert.assertEquals(2, out.size());

            // Zoneless time list with enclosing named timezone also resolves the zone once.
            final String zonelessTimeList = "2025-01-24T[09:,10:][00..59]:[00..59]@America/New_York";
            matchZoneCount[0] = 0;
            out.clear();
            IntervalUtils.parseTickExpr(driver, countingCfg, zonelessTimeList, 0, zonelessTimeList.length(), 0, out, new StringSink(), springNow);
            Assert.assertEquals(zonelessTimeList + " matchZone", 1L, matchZoneCount[0]);
            Assert.assertEquals(2, out.size());

            // Fixed-offset named timezone (@UTC) and static own-extent calendar compile.
            out.clear();
            final String utcNamed = "2025-01-24T[00..01]:00@UTC";
            IntervalUtils.parseTickExpr(driver, countingCfg, utcNamed, 0, utcNamed.length(), 0, out, new StringSink(), springNow);
            Assert.assertEquals(2 * 2, out.size());
            final String ownExtentDense = "[$today, 2025-01-24T[00..02]:[00..59]:[00..59]]@America/New_York#XNYS;1m";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, countingCfg, ownExtentDense, 0, ownExtentDense.length(), 0)) {
                Assert.assertFalse(ownExtentDense, compiled.isParsedOnEvaluation());
            }
        }

        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    @Test
    public void testDirectTickCalendarIntersectionBoundsScratchAndMatchesOracle() throws SqlException {
        final int pooledBefore = IntervalUtils.getPooledObjectsInUseCountForTesting();
        final LongList xnys57y = new LongList();
        for (LocalDate d = LocalDate.of(1969, 1, 1); !d.isAfter(LocalDate.of(2026, 12, 31)); d = d.plusDays(1)) {
            final DayOfWeek dow = d.getDayOfWeek();
            if (dow != DayOfWeek.SATURDAY && dow != DayOfWeek.SUNDAY) {
                final long dayUs = d.atStartOfDay(ZoneOffset.UTC).toEpochSecond() * 1_000_000L;
                xnys57y.add(dayUs + 14L * 3_600_000_000L + 30L * 60_000_000L, dayUs + 21L * 3_600_000_000L - 1L);
            }
        }
        // Custom schedule exercising adjacent sessions, extending overlaps (hi > prevHi),
        // and contained overlaps (hi <= prevHi) in appendCoalescedInterval().
        final LongList overlapSchedule = new LongList();
        final long baseDay = LocalDate.of(2025, 1, 24).atStartOfDay(ZoneOffset.UTC).toEpochSecond() * 1_000_000L;
        final long hourUs = 3_600_000_000L;
        overlapSchedule.add(baseDay + 9 * hourUs, baseDay + 12 * hourUs - 1);
        overlapSchedule.add(baseDay + 10 * hourUs, baseDay + 11 * hourUs - 1); // contained overlap (hi <= prevHi)
        overlapSchedule.add(baseDay + 11 * hourUs, baseDay + 14 * hourUs - 1); // extending overlap (hi > prevHi)
        overlapSchedule.add(baseDay + 14 * hourUs, baseDay + 16 * hourUs - 1); // adjacent (lo == prevHi + 1)
        overlapSchedule.add(baseDay + 18 * hourUs, baseDay + 20 * hourUs - 1); // disjoint

        final TickCalendarService multiYearCalendars = exchange -> {
            if (Chars.equalsIgnoreCase("XNYS", exchange)) {
                return xnys57y;
            }
            if (Chars.equalsIgnoreCase("X24H", exchange)) {
                return X24H;
            }
            if (Chars.equalsIgnoreCase("XOVLP", exchange)) {
                return overlapSchedule;
            }
            return null;
        };
        final FactoryProvider multiYearProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> multiYearCalendars;
            }
        };
        final CairoConfiguration multiYearCfg = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return multiYearProvider;
            }
        };
        final CairoConfiguration highCapCfg = new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return multiYearProvider;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return 5_000;
            }
        };

        final TimestampDriver[] drivers = {
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO),
                ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO)
        };
        final String[] expressions = {
                // Single-interval fast path: 1 day, contiguous ~1000-session range, empty zero-duration
                "$today#XNYS",
                "[$today-1400d..$today]#XNYS",
                "2025-01-24T[15:00;0h]#XNYS",
                // Multi-interval sparse galloping across 10y, 55y (pre-1970 in micros & nanos), mixed 2-static
                "[$today-3650d, $today]#XNYS",
                "[1969-01-02, 1969-01-03, $today-20000d, $today]#XNYS",
                "[2016-01-04, 2016-01-05, $today-3650d, $today]#XNYS",
                // Galloping step boundaries: gap=1, gap=2 (exits gallop loop at 1st check), mid-slice gallop,
                // tail-slice (limit - lo <= step), and query slot landing after last overlapping session
                "[2025-01-02, 2025-01-06, 2025-01-09, 2025-01-24, 2025-06-02, 2025-12-30, 2025-12-31T22:00]#XNYS",
                "[2025-12-30T15:00, 2025-12-31T22:00]#XNYS",
                "[2025-01-02, 2025-01-03T22:00, 2025-01-06, 2025-01-07T01:00, 2025-01-09]#XNYS",
                // Multi-interval with empty zero-duration element alongside active session
                "2025-01-[24,27]T[15:00;0h,16:00]#XNYS",
                // Dense multi-interval range (~714 disjoint sessions)
                "[$today-1000d..$today]T15:00#XNYS",
                // Adjacent full-day sessions (X24H) and overlapping/contained sessions (XOVLP)
                "[2025-01-[01..05], $today]#X24H",
                "[2025-01-24]#XOVLP",
                "[2025-01-24, 2025-01-25]#XOVLP"
        };

        final StringSink localSink = new StringSink();
        final LongList raw = new LongList();
        final LongList oracle = new LongList();
        final LongList actual = new LongList();
        for (TimestampDriver driver : drivers) {
            final long now = driver.parseFloorLiteral("2026-01-05T12:00:00.000000Z");
            for (String expr : expressions) {
                final int hashIdx = expr.lastIndexOf('#');
                final String calName = expr.substring(hashIdx + 1);
                final String withoutCal = expr.substring(0, hashIdx);
                final LongList schedUs = multiYearCalendars.getSchedule(calName);
                Assert.assertNotNull(schedUs);

                // Compute independent plain-Java intersection oracle from schedule-free intervals.
                raw.clear();
                IntervalUtils.parseTickExpr(driver, multiYearCfg, withoutCal, 0, withoutCal.length(), 0, raw, localSink, now, IntervalUtils.TICK_CHECK_ALL);
                oracle.clear();
                final boolean isNanos = ColumnType.isTimestampNano(driver.getTimestampType());
                for (int i = 0; i < raw.size(); i += 2) {
                    final long aLo = raw.getQuick(i);
                    final long aHi = raw.getQuick(i + 1);
                    if (aLo > aHi) {
                        continue;
                    }
                    for (int j = 0; j < schedUs.size(); j += 2) {
                        final long bLo = isNanos ? schedUs.getQuick(j) * 1000L : schedUs.getQuick(j);
                        final long bHi = isNanos ? schedUs.getQuick(j + 1) * 1000L + 999L : schedUs.getQuick(j + 1);
                        final long lo = Math.max(aLo, bLo);
                        final long hi = Math.min(aHi, bHi);
                        if (lo <= hi) {
                            oracle.add(lo, hi);
                        }
                    }
                }
                final LongList expectedOracle = union(oracle);

                // Verify both CompiledTickExpression and parseTickExpr with startIndex == 0 and startIndex == 2.
                final boolean hasDateVar = expr.indexOf('$') >= 0;
                for (int prefill : new int[]{0, 2}) {
                    actual.clear();
                    for (int p = 0; p < prefill; p++) {
                        actual.add(1_000_000L * (p + 1), 1_000_000L * (p + 1) + 50);
                    }
                    IntervalUtils.parseTickExpr(driver, multiYearCfg, expr, 0, expr.length(), 0, actual, localSink, now, IntervalUtils.TICK_CHECK_ALL);
                    assertPrefixedIntervalsEqual(expr + " parse prefill=" + prefill + " nanos=" + isNanos, actual, prefill * 2, expectedOracle);
                    Assert.assertTrue(
                            "tlExchangeFilterTemp exceeded 4096 after " + expr,
                            IntervalUtils.getExchangeFilterTempCapacityForTesting() <= 4_096
                    );

                    if (hasDateVar) {
                        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, multiYearCfg, expr, 0, expr.length(), 0)) {
                            actual.clear();
                            for (int p = 0; p < prefill; p++) {
                                actual.add(1_000_000L * (p + 1), 1_000_000L * (p + 1) + 50);
                            }
                            compiled.evaluate(actual, now);
                            assertPrefixedIntervalsEqual(expr + " compiled prefill=" + prefill + " nanos=" + isNanos, actual, prefill * 2, expectedOracle);
                            Assert.assertTrue(
                                    "tlExchangeFilterTemp exceeded 4096 after compiled " + expr,
                                    IntervalUtils.getExchangeFilterTempCapacityForTesting() <= 4_096
                            );
                        }
                    }
                }
            }

            // Deterministic performance property: sparse 55y calendar query never copies schedule into out
            // even at startIndex == 0.
            final int[] peakCap = {0};
            final LongList peakOut = new LongList() {
                @Override
                public void checkCapacity(int capacity) {
                    peakCap[0] = Math.max(peakCap[0], capacity);
                    super.checkCapacity(capacity);
                }
            };
            final String sparse55y = "[1969-01-02, $today]#XNYS";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, multiYearCfg, sparse55y, 0, sparse55y.length(), 0)) {
                compiled.evaluate(peakOut, now);
            }
            Assert.assertEquals(4, peakOut.size());
            Assert.assertTrue(
                    "expected 55y schedule > 20_000 longs",
                    multiYearCalendars.getSchedule("XNYS").size() > 20_000
            );
            // LongGroupSort reserves a 128-long stack at the tail of out; copying the 55y schedule would exceed 20_000.
            Assert.assertTrue("out should not absorb 55y schedule slice, peak=" + peakCap[0], peakCap[0] <= 256);

            // Oversized multi-interval calendar output (> 4096 longs under high cap) still trims tlExchangeFilterTemp.
            final String highCapDense = "[$today-3500d..$today]T15:00#XNYS";
            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, highCapCfg, highCapDense, 0, highCapDense.length(), 0)) {
                actual.clear();
                actual.add(10L, 20L);
                compiled.evaluate(actual, now);
                Assert.assertTrue("expected > 2048 sessions", (actual.size() - 2) / 2 > 2_048);
                Assert.assertTrue(
                        "tlExchangeFilterTemp must trim <= 4096 after oversized output, was " + IntervalUtils.getExchangeFilterTempCapacityForTesting(),
                        IntervalUtils.getExchangeFilterTempCapacityForTesting() <= 4_096
                );
            }
        }

        Assert.assertEquals(pooledBefore, IntervalUtils.getPooledObjectsInUseCountForTesting());
    }

    private static void assertPrefixedIntervalsEqual(String context, LongList actual, int prefixLongs, LongList expected) {
        Assert.assertEquals(context + " size", prefixLongs + expected.size(), actual.size());
        for (int p = 0; p < prefixLongs; p += 2) {
            final long idx = (p / 2) + 1;
            Assert.assertEquals(context + " prefix lo", 1_000_000L * idx, actual.getQuick(p));
            Assert.assertEquals(context + " prefix hi", 1_000_000L * idx + 50, actual.getQuick(p + 1));
        }
        for (int i = 0; i < expected.size(); i++) {
            Assert.assertEquals(context + " idx=" + i, expected.getQuick(i), actual.getQuick(prefixLongs + i));
        }
    }

    /**
     * Adds the extent of the time slot on the day: its hour, minute or second, or the point in time
     * of a time with a zone, such as 15:00:00Z, 15:00:00UTC or 15:00:00+01:00. A slot with a
     * timezone of its own, such as 15:00@UTC or 16:30@+01:00, moves by its offset, and a slot
     * without one by the offset of the expression, which callers leave at zero for a point in time.
     */
    static void addSlotExtent(TimestampDriver driver, long day, String slot, long expressionOffset, LongList out) {
        String time = slot;
        long offset = expressionOffset;
        final int zone = slot.indexOf('@');
        if (zone >= 0) {
            offset = parseOffset(driver, slot.substring(zone + 1));
            time = slot.substring(0, zone);
        }
        boolean isPoint = true;
        if (time.endsWith("UTC")) {
            assert expressionOffset == 0;
            time = time.substring(0, time.length() - 3);
            offset = 0;
        } else if (time.endsWith("Z")) {
            assert expressionOffset == 0;
            time = time.substring(0, time.length() - 1);
            offset = 0;
        } else if (time.length() > 8) {
            assert expressionOffset == 0;
            // HH:MM:SS+hh:mm
            offset = parseOffset(driver, time.substring(8));
            time = time.substring(0, 8);
        } else {
            isPoint = false;
        }
        final String[] fields = time.split(":");
        long lo = day + driver.fromHours(Integer.parseInt(fields[0]));
        long width = driver.fromHours(1);
        if (fields.length > 1) {
            lo += driver.fromMinutes(Integer.parseInt(fields[1]));
            width = driver.fromMinutes(1);
        }
        if (fields.length > 2) {
            lo += driver.fromSeconds(Integer.parseInt(fields[2]));
            width = driver.fromSeconds(1);
        }
        lo -= offset;
        out.add(lo, isPoint ? lo : lo + width - 1);
    }

    /**
     * Returns the parts of the sorted, disjoint intervals a that the sorted, disjoint intervals b
     * hold.
     */
    static LongList intersect(LongList a, LongList b) {
        final LongList out = new LongList();
        int i = 0;
        int j = 0;
        while (i < a.size() && j < b.size()) {
            final long lo = Math.max(a.getQuick(i), b.getQuick(j));
            final long hi = Math.min(a.getQuick(i + 1), b.getQuick(j + 1));
            if (lo <= hi) {
                out.add(lo, hi);
            }
            if (a.getQuick(i + 1) < b.getQuick(j + 1)) {
                i += 2;
            } else {
                j += 2;
            }
        }
        return out;
    }

    /**
     * Returns the sessions of the test calendar at the precision of the driver.
     */
    static LongList sessions(TimestampDriver driver, String calendar) {
        final LongList schedule = CALENDARS.getSchedule(calendar);
        Assert.assertNotNull(calendar, schedule);
        final LongList out = new LongList(schedule.size());
        for (int i = 0, n = schedule.size(); i < n; i += 2) {
            out.add(driver.fromMicros(schedule.getQuick(i)), driver.fromMicros(schedule.getQuick(i + 1) + 1) - 1);
        }
        return out;
    }

    /**
     * Returns the intervals sorted by their starts, with those that overlap or touch merged, as
     * the parser merges its result.
     */
    static LongList union(LongList intervals) {
        final long[][] pairs = new long[intervals.size() / 2][];
        for (int i = 0; i < pairs.length; i++) {
            pairs[i] = new long[]{intervals.getQuick(2 * i), intervals.getQuick(2 * i + 1)};
        }
        Arrays.sort(pairs, (a, b) -> Long.compare(a[0], b[0]));
        final LongList out = new LongList();
        for (long[] pair : pairs) {
            final int last = out.size() - 1;
            if (last > 0 && pair[0] <= out.getQuick(last) + 1) {
                out.setQuick(last, Math.max(out.getQuick(last), pair[1]));
            } else {
                out.add(pair[0], pair[1]);
            }
        }
        return out;
    }

    /**
     * Asserts that the parser parses the bare date variable expression and its date list spelling
     * to the expected intervals, and that the compiled form of the expression evaluates it to them.
     */
    private static void assertBareDateVariableMatchesDateList(TimestampDriver driver, String expression, long now, String expected) {
        final String context = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + ']';
        Assert.assertEquals(context, expected, parseTickExpr(driver, expression, now));
        Assert.assertEquals(context + " as a date list", expected, parseTickExpr(driver, toDateList(expression), now));
        Assert.assertEquals(context + " compiled", expected, evaluateCompiledTickExpr(driver, expression, now));
    }

    /**
     * Asserts that compiling the expression fails with the error, at the position of the literal, 100.
     */
    private static void assertCompileError(CairoConfiguration configuration, TimestampDriver driver, String expression, String expected) {
        final String context = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + ']';
        try (CompiledTickExpression ignore = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 100)) {
            Assert.fail(context + " should fail to compile");
        } catch (SqlException e) {
            Assert.assertEquals(context, expected, e.getFlyweightMessage().toString());
            Assert.assertEquals(context, 100, e.getPosition());
        }
    }

    /**
     * Asserts that the compiled form of the expression, which parses it on every evaluation,
     * validates it and evaluates it to the expected intervals or error.
     */
    private static void assertCompiledParsesOnEvaluation(TimestampDriver driver, String expression, long now, String expected) throws SqlException {
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            Assert.assertTrue(expression, compiled.isParsedOnEvaluation());
            if (!expected.startsWith("error: ")) {
                compiled.validate(now);
            }
        }
        Assert.assertEquals(expression, expected, evaluateCompiledTickExpr(driver, expression, now));
    }

    /**
     * Asserts that the compiled form of a tick expression has an IR, which validates the expression at
     * "now" and evaluates it to the expected intervals, and, with isBindAlike, that the parser, which
     * a bind variable takes, parses the same text to them too.
     */
    private static void assertCompiledStaticDate(
            CairoConfiguration configuration,
            TimestampDriver driver,
            String expression,
            long now,
            String expected,
            boolean isBindAlike
    ) throws SqlException {
        assertCompiledStaticDate(configuration, driver, expression, now, expected, isBindAlike, false);
    }

    /**
     * Asserts that the compiled form of a tick expression evaluates its IR, or parses the expression
     * on evaluation as isParsedOnEvaluation tells, that it validates the expression at "now" and
     * evaluates it to the expected intervals, and, with isBindAlike, that the parser, which a bind
     * variable takes, parses the same text to them too.
     */
    private static void assertCompiledStaticDate(
            CairoConfiguration configuration,
            TimestampDriver driver,
            String expression,
            long now,
            String expected,
            boolean isBindAlike,
            boolean isParsedOnEvaluation
    ) throws SqlException {
        final String context = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + ']';
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            Assert.assertEquals(context, isParsedOnEvaluation, compiled.isParsedOnEvaluation());
            compiled.validate(now);
            final LongList out = new LongList();
            compiled.evaluate(out, now);
            Assert.assertEquals(context, expected, intervalToString(driver, out));
        }
        if (isBindAlike) {
            Assert.assertEquals(context + " as a bind variable", expected, parseTickExpr(configuration, driver, expression, now, IntervalUtils.TICK_CHECK_ALL));
        }
    }

    /**
     * Asserts that the expression compiles, with an IR or to parse it on evaluation as
     * isParsedOnEvaluation tells, and that validate() and an evaluation at "now" both fail with the
     * error, at the position of the literal, 100.
     */
    private static void assertCompiledStaticDateFails(
            CairoConfiguration configuration,
            TimestampDriver driver,
            String expression,
            long now,
            boolean isParsedOnEvaluation,
            String expected
    ) throws SqlException {
        final String context = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + ']';
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 100)) {
            Assert.assertEquals(context, isParsedOnEvaluation, compiled.isParsedOnEvaluation());
            try {
                compiled.validate(now);
                Assert.fail(context + " should fail to validate");
            } catch (SqlException e) {
                Assert.assertEquals(context, expected, "error: " + e.getFlyweightMessage());
                Assert.assertEquals(context, 100, e.getPosition());
            }
            try {
                compiled.evaluate(new LongList(), now);
                Assert.fail(context + " should fail to evaluate");
            } catch (CairoException e) {
                Assert.assertEquals(context, expected, "error: " + e.getFlyweightMessage());
                Assert.assertEquals(context, 100, e.getPosition());
            }
        }
    }

    // Adds the parts of the sessions of the schedule that the intervals, sorted and apart, cover
    private static void addSessionParts(LongList out, LongList intervals, LongList schedule) {
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            for (int s = 0, m = schedule.size(); s < m; s += 2) {
                final long lo = Math.max(intervals.getQuick(i), schedule.getQuick(s));
                final long hi = Math.min(intervals.getQuick(i + 1), schedule.getQuick(s + 1));
                if (lo <= hi) {
                    out.add(lo, hi);
                }
            }
        }
    }

    // Adds the sessions of the exchange on the days that isKept accepts
    private static void addSessions(LongList out, String exchange, Predicate<LocalDate> isKept) {
        final LongList schedule = TestTickCalendarService.INSTANCE.getSchedule(exchange);
        for (int i = 0, n = schedule.size(); i < n; i += 2) {
            if (isKept.test(toUtcDateTime(schedule.getQuick(i)).toLocalDate())) {
                out.add(schedule.getQuick(i), schedule.getQuick(i + 1));
            }
        }
    }

    /**
     * Asserts that the compiled form of the expression parses it on evaluation, as a bind variable,
     * and that validate() and an evaluation at "now" both give the expected intervals, or both fail
     * with the expected error, at the position of the literal, 100.
     */
    private static void assertCompiledStaticDateParsesFirst(CairoConfiguration configuration, TimestampDriver driver, String expression, long now, String expected) throws SqlException {
        if (expected.startsWith("error: ")) {
            assertCompiledStaticDateFails(configuration, driver, expression, now, true, expected);
            return;
        }
        final String context = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + ']';
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 100)) {
            Assert.assertTrue(context, compiled.isParsedOnEvaluation());
            compiled.validate(now);
            final LongList out = new LongList();
            compiled.evaluate(out, now);
            Assert.assertEquals(context, expected, intervalToString(driver, out));
        }
    }

    /**
     * Runs {@link #assertCompiledStaticDate} on each case with both timestamp types: the "now", the
     * expression, "bind" where the parser reads the text alike, then the bounds of the expected
     * intervals in pairs, see {@link #expectedIntervals(int, String[], int)}.
     */
    private static void assertCompiledStaticDates(CairoConfiguration configuration, String[][] cases) throws SqlException {
        for (int timestampType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO}) {
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            for (String[] c : cases) {
                assertCompiledStaticDate(configuration, driver, c[1], driver.parseFloorLiteral(c[0]), expectedIntervals(timestampType, c, 3), c[2].equals("bind"));
            }
        }
    }

    /**
     * Asserts that the parser parses the expression to the expected intervals, and that the IR of
     * an expression with a date variable evaluates it to them.
     */
    private static void assertParsedAndCompiledIr(TimestampDriver driver, String expression, long now, String expected) throws SqlException {
        final String context = expression + " [" + ColumnType.nameOf(driver.getTimestampType()) + ']';
        Assert.assertEquals(context, expected, parseTickExpr(driver, expression, now));
        if (expression.indexOf('$') < 0) {
            return;
        }
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            Assert.assertFalse(context, compiled.isParsedOnEvaluation());
            final LongList out = new LongList();
            compiled.evaluate(out, now);
            Assert.assertEquals(context + " compiled", expected, intervalToString(driver, out));
        }
    }

    /**
     * Asserts that the parser parses the expression to the expected intervals or error with every
     * combination of the checks that depend on "now".
     */
    private static void assertParsedAtEveryCheckLevel(TimestampDriver driver, String expression, long now, String expected) {
        for (int checks : new int[]{IntervalUtils.TICK_CHECK_ALL, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT, 0}) {
            Assert.assertEquals(expression + " [checks=" + checks + ']', expected, parseTickExpr(driver, expression, now, checks));
        }
    }

    private static LongList buildCalendarSlotOracle(
            TimestampDriver driver,
            String calendar,
            long rangeLo,
            long rangeHi,
            long[] slotOffsets,
            long slotWidth,
            long duration
    ) {
        final LongList xnysSessions = sessions(driver, calendar);
        final LongList out = new LongList();
        for (int i = 0, n = xnysSessions.size(); i < n; i += 2) {
            final long sLo = xnysSessions.getQuick(i);
            final long sHi = xnysSessions.getQuick(i + 1);
            if (sHi < rangeLo || sLo > rangeHi) {
                continue;
            }
            final long dayStart = driver.startOfDay(sLo, 0);
            for (long offset : slotOffsets) {
                final long lo = Math.max(dayStart + offset, Math.max(sLo, rangeLo));
                final long hi = Math.min(dayStart + offset + slotWidth, Math.min(sHi, rangeHi));
                if (lo <= hi) {
                    out.add(lo, hi + duration);
                }
            }
        }
        return union(out);
    }

    private static LongList buildX24h() {
        final long day = Micros.DAY_MICROS;
        final LongList sessions = new LongList();
        sessions.add(-day, -1L);
        sessions.add(0L, day - 1);
        final long start = LocalDate.of(2025, 1, 1).toEpochDay() * day;
        for (int d = 0; d < 365; d++) {
            sessions.add(start + d * day, start + (d + 1) * day - 1);
        }
        final long year2099 = LocalDate.of(2099, 1, 2).toEpochDay() * day;
        sessions.add(year2099, year2099 + day - 1);
        sessions.add(year2099 + day, year2099 + 2 * day - 1);
        return sessions;
    }

    /**
     * Returns a configuration with the test tick calendars, the given number of intervals after
     * which a date range merges the intervals of each day into the ones so far, and the given
     * limit on the merged intervals.
     */
    private static CairoConfiguration calendarConfiguration(int mergeThreshold, int maxIntervals) {
        return new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return configuration.getFactoryProvider();
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return mergeThreshold;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return maxIntervals;
            }
        };
    }

    private static CairoConfiguration countingCalendarConfiguration(int mergeThreshold, int maxIntervals, long[] matchZoneCount) {
        final DateLocale countingLocale = new DateLocale("en", new DateFormatSymbols(Locale.forLanguageTag("en")), TimeZoneRuleFactory.INSTANCE) {
            @Override
            public long matchZone(CharSequence content, int lo, int hi) throws NumericException {
                matchZoneCount[0]++;
                return super.matchZone(content, lo, hi);
            }
        };
        return new DefaultCairoConfiguration(System.getProperty("java.io.tmpdir")) {
            @Override
            public @NotNull DateLocale getDefaultDateLocale() {
                return countingLocale;
            }

            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return configuration.getFactoryProvider();
            }

            @Override
            public int getSqlIntervalIncrementalMergeThreshold() {
                return mergeThreshold;
            }

            @Override
            public int getSqlIntervalMaxIntervalsAfterMerge() {
                return maxIntervals;
            }
        };
    }

    /**
     * Returns the intervals that the compiled form evaluates the expression to, or its error.
     */
    private static String evaluateCompiledTickExpr(TimestampDriver driver, String expression, long now) {
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            final LongList out = new LongList();
            try {
                compiled.evaluate(out, now);
                return intervalToString(driver, out);
            } catch (CairoException e) {
                return "error: " + e.getFlyweightMessage();
            }
        } catch (SqlException e) {
            return "compile error: " + e.getFlyweightMessage();
        }
    }

    /**
     * Returns the intervals of the bounds from index lo on, in pairs, written as {@link #ts} takes them,
     * as intervalToString() prints them at the precision of the timestamp type.
     */
    private static String expectedIntervals(int timestampType, String[] bounds, int lo) {
        final StringBuilder sb = new StringBuilder("[");
        for (int i = lo; i < bounds.length; i += 2) {
            if (i > lo) {
                sb.append(',');
            }
            sb.append("{lo=").append(ts(bounds[i])).append(", hi=").append(ts(bounds[i + 1])).append('}');
        }
        return forTimestampType(sb.append(']').toString(), timestampType);
    }

    private static String expectedIntervals(int timestampType, String... bounds) {
        return expectedIntervals(timestampType, bounds, 0);
    }

    /**
     * Returns intervals given at microsecond precision at the precision of the timestamp type.
     */
    private static String forTimestampType(String expected, int timestampType) {
        return ColumnType.isTimestampNano(timestampType) ? expected.replace("00Z", "00000Z").replace("99Z", "99999Z") : expected;
    }

    // Appends $today, or $now - rangeHours h..$now when isRange is set, in a random spelling, which
    // the IR encodes as the date variable: names in a random case, spaces around the operators and
    // before the unit, and a leading zero
    private static void appendDateVariableSpelling(Rnd rnd, StringSink sink, boolean isRange, int rangeHours) {
        if (!isRange) {
            appendRandomCase(rnd, sink, "$today");
            return;
        }
        appendRandomCase(rnd, sink, "$now");
        appendRandomSpaces(rnd, sink);
        sink.put('-');
        appendRandomSpaces(rnd, sink);
        if (rnd.nextBoolean()) {
            sink.put('0');
        }
        sink.put(rangeHours);
        appendRandomSpaces(rnd, sink);
        sink.put('h');
        appendRandomSpaces(rnd, sink);
        sink.put("..");
        appendRandomSpaces(rnd, sink);
        appendRandomCase(rnd, sink, "$now");
    }

    // Appends the name with each letter in a random case
    private static void appendRandomCase(Rnd rnd, StringSink sink, String name) {
        for (int k = 0, n = name.length(); k < n; k++) {
            final char c = name.charAt(k);
            sink.put(rnd.nextBoolean() ? Character.toUpperCase(c) : c);
        }
    }

    // Appends 0 to 2 spaces
    private static void appendRandomSpaces(Rnd rnd, StringSink sink) {
        for (int k = rnd.nextInt(3); k > 0; k--) {
            sink.put(' ');
        }
    }

    // Whether an interval lies inside another one, which starts before it and ends after it, and
    // ends inside a session
    private static boolean hasNestedPairInSession(LongList intervals, LongList schedule) {
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            if (hasNestedPairInSession(intervals, intervals.getQuick(i), intervals.getQuick(i + 1), schedule)) {
                return true;
            }
        }
        return false;
    }

    // Whether [lo, hi] lies inside one of the intervals, which starts before it and ends after it, and
    // ends inside a session
    private static boolean hasNestedPairInSession(LongList intervals, long lo, long hi, LongList schedule) {
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            if (intervals.getQuick(i) < lo && hi < intervals.getQuick(i + 1)) {
                for (int s = 0, m = schedule.size(); s < m; s += 2) {
                    if (schedule.getQuick(s) <= hi && hi < schedule.getQuick(s + 1)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static String intervalToString(TimestampDriver driver, LongList intervals) {
        sink.clear();
        sink.put('[');
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            if (i > 0) {
                sink.put(',');
            }
            sink.put('{');
            sink.put("lo=");
            driver.append(sink, intervals.getQuick(i));
            sink.put(", ");
            sink.put("hi=");
            driver.append(sink, intervals.getQuick(i + 1));
            sink.put('}');
        }
        sink.put(']');
        return sink.toString();
    }

    /**
     * Returns whether the result of parseTickExpr() is the error of the interval limit.
     */
    private static boolean isIntervalLimitError(String parsed) {
        return parsed.startsWith("error: ") && parsed.contains(" produces too many intervals (max ");
    }

    /**
     * Returns the intervals of a bare date variable expression with a tick calendar and a duration
     * of a fixed length by its documented semantics: the extent of each time slot on each of the
     * days, or the whole day without time slots, see addSlotExtent(), united, cut by the sessions
     * of the calendar, each end extended by the duration, and merged. The expression offset moves
     * the days and the slots without a timezone or a zone of their own, as a timezone of the
     * expression such as @+08:00 does.
     */
    private static String modelBareDateVariable(
            TimestampDriver driver,
            LongList days,
            String[] slots,
            long expressionOffset,
            String calendar,
            long duration
    ) {
        final LongList extents = new LongList();
        for (int i = 0, n = days.size(); i < n; i++) {
            final long day = days.getQuick(i);
            if (slots.length == 0) {
                extents.add(day - expressionOffset, day - expressionOffset + driver.fromDays(1) - 1);
            } else {
                for (String slot : slots) {
                    addSlotExtent(driver, day, slot, expressionOffset, extents);
                }
            }
        }
        final LongList kept = intersect(union(extents), sessions(driver, calendar));
        for (int i = 1, n = kept.size(); i < n; i += 2) {
            kept.setQuick(i, kept.getQuick(i) + duration);
        }
        return intervalToString(driver, union(kept));
    }

    /**
     * Returns the offset from UTC of a timezone written as UTC, +hh:mm or -hh:mm.
     */
    private static long parseOffset(TimestampDriver driver, String zone) {
        if (zone.equals("UTC")) {
            return 0;
        }
        final long offset = driver.fromHours(Integer.parseInt(zone.substring(1, 3))) + driver.fromMinutes(Integer.parseInt(zone.substring(4, 6)));
        return zone.charAt(0) == '-' ? -offset : offset;
    }

    /**
     * Returns the intervals that the parser makes of the expression without its tick calendar, which
     * reads the duration of each fixed date, cut by the sessions of the calendar.
     */
    private static String parsedWithoutCalendarCutBySessions(TimestampDriver driver, String expression, String calendar, long now) throws SqlException {
        final String withoutCalendar = expression.replace('#' + calendar, "");
        final LongList out = new LongList();
        IntervalUtils.parseTickExpr(driver, configuration, withoutCalendar, 0, withoutCalendar.length(), 0, out, sink, now, IntervalUtils.TICK_CHECK_ALL);
        return intervalToString(driver, union(intersect(out, sessions(driver, calendar))));
    }

    /**
     * Returns the intervals that the parser parses the expression to, or its error.
     */
    private static String parseTickExpr(TimestampDriver driver, String expression, long now) {
        return parseTickExpr(driver, expression, now, IntervalUtils.TICK_CHECK_ALL);
    }

    /**
     * Returns the intervals that the parser parses the expression to with the checks, or its
     * error.
     */
    private static String parseTickExpr(TimestampDriver driver, String expression, long now, int checks) {
        return parseTickExpr(configuration, driver, expression, now, checks);
    }

    /**
     * Returns the intervals that the parser parses the expression to with the configuration and
     * the checks, or its error.
     */
    private static String parseTickExpr(CairoConfiguration configuration, TimestampDriver driver, String expression, long now, int checks) {
        final LongList out = new LongList();
        try {
            IntervalUtils.parseTickExpr(driver, configuration, expression, 0, expression.length(), 0, out, sink, now, checks);
            return intervalToString(driver, out);
        } catch (SqlException e) {
            return "error: " + e.getFlyweightMessage();
        }
    }

    /**
     * Returns the sessions of the test calendar that start from {@code from} to {@code to}, each
     * extended by the duration, and asserts that there are as many as expected.
     */
    private static String sessionsToString(TimestampDriver driver, String calendar, long from, long to, long duration, int expectedCount) {
        final LongList all = sessions(driver, calendar);
        final LongList out = new LongList();
        for (int i = 0, n = all.size(); i < n; i += 2) {
            if (all.getQuick(i) >= from && all.getQuick(i) <= to) {
                out.add(all.getQuick(i), all.getQuick(i + 1) + duration);
            }
        }
        final LongList merged = union(out);
        Assert.assertEquals(calendar, expectedCount, merged.size() / 2);
        return intervalToString(driver, merged);
    }

    /**
     * Returns the part of a slot that the session of each day holds, for the sessions of the calendar
     * that start from fromDay to before toDay, each extended by the duration, united with the extra
     * intervals, given as pairs of a start and an end that is not part of them, as the parser merges its
     * result. The slot starts slotOffset after the start of its day and lasts slotWidth.
     */
    private static String slotOnSessionDays(
            TimestampDriver driver,
            String calendar,
            String fromDay,
            String toDay,
            long slotOffset,
            long slotWidth,
            long duration,
            String... extra
    ) {
        final long from = driver.parseFloorLiteral(fromDay + "T00:00:00.000000Z");
        final long to = driver.parseFloorLiteral(toDay + "T00:00:00.000000Z");
        final LongList sessions = sessions(driver, calendar);
        final LongList out = new LongList();
        for (int i = 0, n = sessions.size(); i < n; i += 2) {
            final long sessionLo = sessions.getQuick(i);
            final long sessionHi = sessions.getQuick(i + 1);
            if (sessionLo >= from && sessionLo < to) {
                final long slotLo = driver.startOfDay(sessionLo, 0) + slotOffset;
                final long lo = Math.max(slotLo, sessionLo);
                final long hi = Math.min(slotLo + slotWidth - 1, sessionHi);
                if (lo <= hi) {
                    out.add(lo, hi + duration);
                }
            }
        }
        for (int i = 0; i < extra.length; i += 2) {
            out.add(driver.parseFloorLiteral(ts(extra[i])), driver.parseFloorLiteral(ts(extra[i + 1])) - 1);
        }
        return intervalToString(driver, union(out));
    }

    private static SqlExecutionContext tickContext(long now, SqlExecutionCircuitBreaker circuitBreaker, boolean isLenient) {
        return (SqlExecutionContext) Proxy.newProxyInstance(
                SqlExecutionContext.class.getClassLoader(),
                new Class<?>[]{SqlExecutionContext.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getNow" -> now;
                    case "getCircuitBreaker" -> circuitBreaker;
                    case "isBackgroundJob" -> isLenient;
                    case "getTickEvaluationMode" -> IntervalUtils.TICK_EVAL_DEFAULT;
                    default -> {
                        final Class<?> rt = method.getReturnType();
                        if (rt == boolean.class) {
                            yield false;
                        }
                        if (rt == byte.class) {
                            yield (byte) 0;
                        }
                        if (rt == int.class) {
                            yield 0;
                        }
                        if (rt == long.class) {
                            yield 0L;
                        }
                        yield null;
                    }
                }
        );
    }

    /**
     * Returns the date list spelling of a bare date variable expression: $exprT10:00#XNYS;1h as
     * [$expr]T10:00#XNYS;1h. The expression ends where the parser ends it, at '@', '#', ';', or a
     * 'T' before a digit or a '['.
     */
    private static String toDateList(String bare) {
        int end = bare.indexOf('$') + 1;
        while (end < bare.length()) {
            final char c = bare.charAt(end);
            if (c == '@' || c == '#' || c == ';' || (c == 'T' && end + 1 < bare.length() && (Character.isDigit(bare.charAt(end + 1)) || bare.charAt(end + 1) == '['))) {
                break;
            }
            end++;
        }
        return '[' + bare.substring(0, end) + ']' + bare.substring(end);
    }

    /**
     * Returns a timestamp written to the minute, the second or the microsecond as intervalToString()
     * prints it at microsecond precision.
     */
    private static String ts(String text) {
        return switch (text.length()) {
            case 16 -> text + ":00.000000Z";
            case 19 -> text + ".000000Z";
            case 26 -> text + 'Z';
            default -> throw new IllegalArgumentException(text);
        };
    }

    // n copies of the value, separated by commas
    private static String repeatedValues(String value, int n) {
        final StringBuilder values = new StringBuilder();
        for (int k = 0; k < n; k++) {
            values.append(k == 0 ? "" : ",").append(value);
        }
        return values.toString();
    }

    private static LocalDateTime toUtcDateTime(long micros) {
        return LocalDateTime.ofInstant(Instant.ofEpochSecond(0, micros * 1_000), ZoneOffset.UTC);
    }

    // The union of the intervals: sorted by lo, and joined where they overlap or touch
    private static LongList unionOf(LongList intervals) {
        final TreeMap<Long, Long> hiByLo = new TreeMap<>();
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            hiByLo.merge(intervals.getQuick(i), intervals.getQuick(i + 1), Math::max);
        }
        final LongList union = new LongList();
        for (Map.Entry<Long, Long> interval : hiByLo.entrySet()) {
            final int size = union.size();
            if (size > 0 && interval.getKey() <= union.getQuick(size - 1) + 1) {
                union.setQuick(size - 1, Math.max(union.getQuick(size - 1), interval.getValue()));
            } else {
                union.add(interval.getKey(), interval.getValue());
            }
        }
        return union;
    }

    // Expects compileTickExpr() to fail with the cap error at position 0
    private void assertCompiledOverMaxIntervals(String expression) {
        try {
            IntervalUtils.compileTickExpr(ColumnType.getTimestampDriver(ColumnType.TIMESTAMP), configuration, expression, 0, expression.length(), 0).close();
            Assert.fail("Expected the cap error for " + expression);
        } catch (SqlException e) {
            Assert.assertEquals(expression, 0, e.getPosition());
            TestUtils.assertEquals(OVER_CAP_ERROR, e.getFlyweightMessage());
        }
    }

    private void assertCompiledTickIntervalWithNow(String expected, String expression, long nowTimestamp) throws SqlException {
        final LongList out = new LongList();
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, configuration, expression, 0, expression.length(), 0)) {
            compiled.evaluate(out, nowTimestamp);
        }
        Assert.assertEquals(expected, intervalToString(driver, out));
    }

    private void assertTickInterval(String expected, String interval) throws SqlException {
        LongList out = new LongList();
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        IntervalUtils.parseTickExpr(driver, configuration, interval, 0, interval.length(), 0, out, sink);
        Assert.assertEquals(expected, intervalToString(driver, out));
    }

    private void assertTickIntervalNanos(String expected, String interval) throws SqlException {
        LongList out = new LongList();
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);
        IntervalUtils.parseTickExpr(driver, configuration, interval, 0, interval.length(), 0, out, sink);
        Assert.assertEquals(expected, intervalToString(driver, out));
    }

    private void assertTickIntervalErrorWithNow(String interval, String expectedError, long nowTimestamp) {
        final LongList out = new LongList();
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        try {
            IntervalUtils.parseTickExpr(driver, configuration, interval, 0, interval.length(), 0, out, sink, nowTimestamp);
            Assert.fail("Expected SqlException with message containing: " + expectedError + ", got " + intervalToString(driver, out));
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedError);
        }
        // parseTickExpr unwinds the list
        Assert.assertEquals(0, out.size());
    }

    private void assertTickIntervalWithNow(String expected, String interval, long nowTimestamp) throws SqlException {
        LongList out = new LongList();
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP);
        IntervalUtils.parseTickExpr(driver, configuration, interval, 0, interval.length(), 0, out, sink, nowTimestamp);
        Assert.assertEquals(expected, intervalToString(driver, out));
    }

    /**
     * Generates bare date variable expressions with a tick calendar and a duration, and checks what
     * the parser makes of each: what it makes of the date list spelling and what the IR evaluates,
     * the error of the same text without the tick calendar for a duration that does not parse or
     * a repeating interval, and, for days and time slots that modelBareDateVariable() models, the
     * intervals of the documented semantics. The date list differs only where only a duration lets
     * the parser read a time, such as 15:00:00UTC, which the date list fails on; time slots that
     * hold one another unite before the tick calendar cuts them in all three. It counts the shapes
     * it checks.
     */
    private static final class BareDateVariableFuzzer {
        private static final String[] CALENDARS = {"XNYS", "XHKG", "xnys"};
        private static final int[] CHECKS = {IntervalUtils.TICK_CHECK_ALL, IntervalUtils.TICK_CHECK_INTERVAL_LIMIT, 0};
        private static final String[] DURATIONS = {"1h", "30m", "1h30m", "1d", "4h", "30s", "", "0h", "2h-1h", "-30m", "-1h", "1M", "1y"};
        private static final String[] EXPRESSIONS = {
                "$today", "$TODAY", "$yesterday", "$tomorrow", "$today + 3d", "$today+1bd", "$now", "$now - 2h",
                "$today..$today+2d", "$today..$today+2bd", "$yesterday..$tomorrow", "$today..$now", "$now - 1h..$now",
                "$today + 870m..$now", "$today-10d..$today"
        };
        private static final String[] MALFORMED_DURATIONS = {"1x", "abc", "1", "1h@UTC", "-1x", "1h;1d;3", "1h;1d"};
        // the durations of the modelled shapes, and their lengths in seconds
        private static final String[] MODEL_DURATIONS = {"30s", "1m", "10m", "30m", "1h", "90m", "4h", "1d", "1h30m", "0h", "", "-30m", "-1h"};
        private static final long[] MODEL_DURATION_SECONDS = {30, 60, 600, 1_800, 3_600, 5_400, 14_400, 86_400, 5_400, 0, 0, -1_800, -3_600};
        private static final String[] MODEL_SLOTS = {
                "15", "16", "15:00", "15:30", "16:30", "20:30", "14:15", "09:00", "15:00:30", "15:00:00Z", "17:00:00Z",
                "15:00:00UTC", "15:00:00+01:00", "15:00:00-05:00", "15:00@UTC", "16:30@+01:00"
        };
        private static final String[] NOWS = {
                "2025-01-24T03:00:00.000000Z", // a Friday, before the XNYS session and in the morning XHKG one
                "2025-01-24T15:30:00.000000Z", // a Friday, in the XNYS session
                "2025-01-24T22:00:00.000000Z", // a Friday, after the XNYS session
                "2025-01-25T12:00:00.000000Z", // a Saturday
                "2025-01-20T12:00:00.000000Z", // a Monday that XNYS closes for
                "2025-07-03T12:00:00.000000Z", // a Thursday that XNYS closes early on
                "2025-03-10T12:00:00.000000Z" // the Monday after New York moves to summer time
        };
        // the hours of the day, out of order
        private static final String OUT_OF_ORDER_HOURS = "T[20,17,00..16,18,19,21..23]";
        private static final String[] TIME_PARTS = {
                "", "T15:00", "T15", "T15:00:30", "T20:30", "T[15:00,16:00]", "T[09:00,14:30,15:00]", "T[23:30,00:30]",
                "T[15:00@UTC]", "T[15:00@UTC,16:30@+01:00]", "T[15:00@America/New_York,16:00]", "T[15..16]:00",
                "T[14..20]:[00,30]", OUT_OF_ORDER_HOURS, "T[15:00@UTC,16:00]:[00,30]", "T[15:00,15:00:30]", "T[15,15:30]",
                "T15:00:00Z", "T15:00:00UTC", "T09:00:00UTC", "T15:00:00+01:00", "T15:00:00-05"
        };
        private static final String[] ZONES = {"", "@America/New_York", "@+08:00"};
        private final LongList days = new LongList();
        private final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        // the shapes that the fuzzer checked
        private int calendarUnitDurationCount;
        private int dayRangeCount;
        private int irCount;
        private int malformedDurationCount;
        private int modelCount;
        private int negativeDurationCount;
        private int nestedCount;
        private int numericBracketsCount;
        private int outOfOrderAtSmallLimitCount;
        private int pointInTimeCount;
        private int pointInTimeRangeCount;
        private int repeatingSuffixCount;
        private int slotZoneCount;
        private int timeListCount;

        void assertEveryShape() {
            Assert.assertTrue("a time list", timeListCount > 0);
            Assert.assertTrue("a time slot with a timezone of its own", slotZoneCount > 0);
            Assert.assertTrue("numeric brackets", numericBracketsCount > 0);
            Assert.assertTrue("time slots that hold one another", nestedCount > 0);
            Assert.assertTrue("hours out of order at a limit of 16 with a result", outOfOrderAtSmallLimitCount > 0);
            Assert.assertTrue("a range of days", dayRangeCount > 0);
            Assert.assertTrue("a range between two points in time", pointInTimeRangeCount > 0);
            Assert.assertTrue("a negative duration", negativeDurationCount > 0);
            Assert.assertTrue("a duration in months or years", calendarUnitDurationCount > 0);
            Assert.assertTrue("a duration that does not parse", malformedDurationCount > 0);
            Assert.assertTrue("a repeating interval", repeatingSuffixCount > 0);
            Assert.assertTrue("a time with a zone", pointInTimeCount > 0);
            Assert.assertTrue("an IR", irCount > 0);
            Assert.assertTrue("a modelled shape", modelCount > 0);
        }

        void check(Rnd rnd) throws SqlException {
            final TimestampDriver driver = ColumnType.getTimestampDriver(rnd.nextBoolean() ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO);
            final String nowText = NOWS[rnd.nextInt(NOWS.length)];
            final long now = driver.parseFloorLiteral(nowText);
            final int checks = CHECKS[rnd.nextInt(CHECKS.length)];
            final String calendar = CALENDARS[rnd.nextInt(CALENDARS.length)];
            if (rnd.nextBoolean()) {
                checkModelled(rnd, driver, nowText, now, checks, calendar);
            } else {
                checkGeneral(rnd, driver, nowText, now, checks, calendar);
            }
        }

        void log() {
            LOG.info().$("bare tick calendar fuzz [timeLists=").$(timeListCount)
                    .$(", slotZones=").$(slotZoneCount)
                    .$(", numericBrackets=").$(numericBracketsCount)
                    .$(", nested=").$(nestedCount)
                    .$(", outOfOrderAtSmallLimit=").$(outOfOrderAtSmallLimitCount)
                    .$(", dayRanges=").$(dayRangeCount)
                    .$(", pointInTimeRanges=").$(pointInTimeRangeCount)
                    .$(", negativeDurations=").$(negativeDurationCount)
                    .$(", calendarUnitDurations=").$(calendarUnitDurationCount)
                    .$(", malformedDurations=").$(malformedDurationCount)
                    .$(", repeatingSuffixes=").$(repeatingSuffixCount)
                    .$(", pointsInTime=").$(pointInTimeCount)
                    .$(", irs=").$(irCount)
                    .$(", modelled=").$(modelCount)
                    .I$();
        }

        private static String dayExpression(int day) {
            return switch (day) {
                case -1 -> "$yesterday";
                case 0 -> "$today";
                case 1 -> "$tomorrow";
                default -> day > 0 ? "$today + " + day + 'd' : "$today - " + -day + 'd';
            };
        }

        /**
         * Returns whether the extents of any two of the slots on the days overlap, as a minute and a
         * second in it do.
         */
        private static boolean hasOverlappingExtents(TimestampDriver driver, LongList days, String[] slots) {
            final LongList extents = new LongList();
            for (int i = 0, n = days.size(); i < n; i++) {
                for (String slot : slots) {
                    addSlotExtent(driver, days.getQuick(i), slot, 0, extents);
                }
            }
            final long[][] pairs = new long[extents.size() / 2][];
            for (int i = 0; i < pairs.length; i++) {
                pairs[i] = new long[]{extents.getQuick(2 * i), extents.getQuick(2 * i + 1)};
            }
            Arrays.sort(pairs, (a, b) -> Long.compare(a[0], b[0]));
            for (int i = 1; i < pairs.length; i++) {
                if (pairs[i][0] <= pairs[i - 1][1]) {
                    return true;
                }
            }
            return false;
        }

        private void checkDateListAndIr(
                TimestampDriver driver,
                CairoConfiguration limitConfiguration,
                String text,
                long now,
                int checks,
                boolean isSmallLimit,
                String context,
                String parsed,
                String withoutCalendar,
                boolean isReadOnlyWithDuration
        ) throws SqlException {
            if (isReadOnlyWithDuration) {
                // the date list fails on the time, which the same text without the tick calendar reads
                if (parsed.startsWith("error: ") || withoutCalendar.startsWith("error: ")) {
                    Assert.assertEquals(context, withoutCalendar, parsed);
                }
            } else {
                Assert.assertEquals(context + " as a date list", parseTickExpr(limitConfiguration, driver, toDateList(text), now, checks), parsed);
            }
            if (!isSmallLimit && checks == IntervalUtils.TICK_CHECK_ALL) {
                CompiledTickExpression compiled = null;
                try {
                    compiled = IntervalUtils.compileTickExpr(driver, configuration, text, 0, text.length(), 0);
                } catch (SqlException ignore) {
                    // the IR rejects the time, which the parser reads
                }
                try {
                    if (compiled != null && !compiled.isParsedOnEvaluation()) {
                        irCount++;
                        final LongList out = new LongList();
                        String evaluated;
                        try {
                            compiled.evaluate(out, now);
                            evaluated = intervalToString(driver, out);
                        } catch (CairoException e) {
                            evaluated = "error: " + e.getFlyweightMessage();
                        }
                        Assert.assertEquals(context + " as its IR evaluates it", evaluated, parsed);
                    }
                } finally {
                    Misc.free(compiled);
                }
            }
        }

        private void checkGeneral(Rnd rnd, TimestampDriver driver, String nowText, long now, int checks, String calendar) throws SqlException {
            final String expression = EXPRESSIONS[rnd.nextInt(EXPRESSIONS.length)];
            final String timePart = TIME_PARTS[rnd.nextInt(TIME_PARTS.length)];
            final String zone = ZONES[rnd.nextInt(ZONES.length)];
            final boolean isMalformed = rnd.nextInt(4) == 0;
            final String duration = isMalformed ? MALFORMED_DURATIONS[rnd.nextInt(MALFORMED_DURATIONS.length)] : DURATIONS[rnd.nextInt(DURATIONS.length)];
            // the hours out of order run at the small limits more often, see assertEveryShape()
            final boolean isSmallLimit = timePart.equals(OUT_OF_ORDER_HOURS) ? rnd.nextInt(4) != 0 : rnd.nextInt(4) == 0;
            final CairoConfiguration limitConfiguration = isSmallLimit ? smallLimits : configuration;
            final String text = expression + timePart + zone + '#' + calendar + ';' + duration;
            final String context = text + " at " + nowText + " [" + ColumnType.nameOf(driver.getTimestampType())
                    + ", checks=" + checks + (isSmallLimit ? ", limit 16]" : "]");
            final String parsed = parseTickExpr(limitConfiguration, driver, text, now, checks);
            final String withoutCalendar = parseTickExpr(limitConfiguration, driver, expression + timePart + zone + ';' + duration, now, checks);
            if (isMalformed) {
                if (duration.indexOf(';') >= 0) {
                    repeatingSuffixCount++;
                    // the parser reads a repeating interval with each date, as without the tick
                    // calendar, so it fails where that does
                    if (withoutCalendar.startsWith("error: ")) {
                        Assert.assertEquals(context, withoutCalendar, parsed);
                    }
                } else {
                    malformedDurationCount++;
                    // each date parses with the duration, which fails it as without the tick calendar
                    if (parsed.startsWith("error: ") || withoutCalendar.startsWith("error: ")) {
                        Assert.assertEquals(context, withoutCalendar, parsed);
                    }
                }
                return;
            }
            final boolean isNested = timePart.equals("T[15:00,15:00:30]") || timePart.equals("T[15,15:30]");
            final boolean isReadOnlyWithDuration = timePart.endsWith("UTC");
            checkDateListAndIr(driver, limitConfiguration, text, now, checks, isSmallLimit, context, parsed, withoutCalendar, isReadOnlyWithDuration);

            timeListCount += timePart.startsWith("T[") ? 1 : 0;
            slotZoneCount += timePart.indexOf('@') >= 0 ? 1 : 0;
            numericBracketsCount += timePart.contains("..") || timePart.contains(":[") ? 1 : 0;
            nestedCount += isNested ? 1 : 0;
            outOfOrderAtSmallLimitCount += timePart.equals(OUT_OF_ORDER_HOURS) && isSmallLimit && !parsed.startsWith("error: ") ? 1 : 0;
            final boolean isPointInTimeRange = expression.endsWith("..$now") && expression.startsWith("$now") || expression.startsWith("$today + 870m");
            pointInTimeRangeCount += isPointInTimeRange ? 1 : 0;
            dayRangeCount += expression.contains("..") && !isPointInTimeRange ? 1 : 0;
            negativeDurationCount += duration.startsWith("-") ? 1 : 0;
            calendarUnitDurationCount += duration.equals("1M") || duration.equals("1y") ? 1 : 0;
            pointInTimeCount += timePart.contains(":00:00") ? 1 : 0;
        }

        private void checkModelled(Rnd rnd, TimestampDriver driver, String nowText, long now, int checks, String calendar) throws SqlException {
            // a day, or a range of days, relative to today
            final int startDay = rnd.nextInt(5) - 2;
            final boolean isRange = rnd.nextBoolean();
            final int endDay = isRange ? startDay + rnd.nextInt(4) : startDay;
            final String expression = isRange ? dayExpression(startDay) + ".." + dayExpression(endDay) : dayExpression(startDay);
            // no time part, a single time, or a time list
            final String[] slots = new String[rnd.nextInt(4)];
            boolean hasSlotZone = false;
            boolean isReadOnlyWithDuration = false;
            boolean hasPointInTime = false;
            for (int i = 0; i < slots.length; i++) {
                slots[i] = MODEL_SLOTS[rnd.nextInt(MODEL_SLOTS.length)];
                final boolean isSlotZone = slots[i].indexOf('@') >= 0;
                hasSlotZone |= isSlotZone;
                isReadOnlyWithDuration |= !isSlotZone && slots[i].endsWith("UTC");
                hasPointInTime |= !isSlotZone && slots[i].length() > 8;
            }
            final String timePart;
            if (slots.length == 0) {
                timePart = "";
            } else if (slots.length == 1 && !hasSlotZone && rnd.nextBoolean()) {
                timePart = "T" + slots[0];
            } else {
                timePart = "T[" + String.join(",", slots) + ']';
            }
            final int durationIndex = rnd.nextInt(MODEL_DURATIONS.length);
            final long duration = driver.fromSeconds(MODEL_DURATION_SECONDS[durationIndex]);
            final boolean isSmallLimit = rnd.nextInt(4) == 0;
            final CairoConfiguration limitConfiguration = isSmallLimit ? smallLimits : configuration;
            final String text = expression + timePart + '#' + calendar + ';' + MODEL_DURATIONS[durationIndex];
            final String context = text + " at " + nowText + " [" + ColumnType.nameOf(driver.getTimestampType())
                    + ", checks=" + checks + (isSmallLimit ? ", limit 16]" : "]");

            final long today = driver.startOfDay(now, 0);
            days.clear();
            for (int day = startDay; day <= endDay; day++) {
                days.add(today + driver.fromDays(day));
            }
            final String parsed = parseTickExpr(limitConfiguration, driver, text, now, checks);
            if (isSmallLimit && parsed.startsWith("error: ")) {
                // the date list counts the same intervals, see checkDateListAndIr()
                Assert.assertTrue(context + ": " + parsed, isIntervalLimitError(parsed));
            } else {
                Assert.assertEquals(context, modelBareDateVariable(driver, days, slots, 0, calendar, duration), parsed);
            }
            modelCount++;
            final boolean isNested = hasOverlappingExtents(driver, days, slots);
            final String withoutCalendar = parseTickExpr(limitConfiguration, driver, expression + timePart + ';' + MODEL_DURATIONS[durationIndex], now, checks);
            checkDateListAndIr(driver, limitConfiguration, text, now, checks, isSmallLimit, context, parsed, withoutCalendar, isReadOnlyWithDuration);

            timeListCount += timePart.startsWith("T[") ? 1 : 0;
            slotZoneCount += hasSlotZone ? 1 : 0;
            nestedCount += isNested ? 1 : 0;
            dayRangeCount += isRange ? 1 : 0;
            negativeDurationCount += MODEL_DURATION_SECONDS[durationIndex] < 0 ? 1 : 0;
            pointInTimeCount += hasPointInTime ? 1 : 0;
        }
    }

    /**
     * Generates lists with a tick calendar and a duration whose fixed date alone has more own extents
     * than the interval limit, which the compiled form parses as their bind variable on each evaluation:
     * fixed dates whose slots overflow the limit or stay apart, on days that date variables hold or not,
     * ranges of days, elements in any order, numeric timezones and New York, which moves its clocks back
     * on 2025-11-02 and forward on 2025-03-09, at a limit of 16 or at the default limit. It checks what a
     * user's evaluation and validate() make of each against a model:
     * <ul>
     * <li>where a merge before the tick calendar leaves more intervals than the limit, see
     * {@link #runningLimitError}, the list fails with that error, at the position of the literal;</li>
     * <li>otherwise it evaluates to the documented semantics of the own extents of its elements, see
     * {@link #model}, or fails on the limit where those leave more intervals than it;</li>
     * <li>validate() runs the same parse with the limit, as a lenient evaluation does: it fails where
     * the evaluation fails, with the same error, and merges as much.</li>
     * </ul>
     * The parser, which a bind variable takes and whose merges unite the merge ranges of the list, checks
     * the model: it parses the list without its tick calendar and duration to the union of the own
     * extents, or fails where the model fails before the tick calendar, or where that union holds more
     * intervals than the limit, and fails the whole list where the model fails before the tick calendar.
     * It counts the shapes it checks.
     */
    private static final class OverflowParseFuzzer {
        private static final String[] CALENDARS = {"XNYS", "XHKG", "X24H"};
        // at the default limit: the slots of fixed dates that overflow it alone, and fewer, which stay apart
        private static final Slots[] DEFAULT_APART = {
                new Slots("T[00..13]:[00..59]:00", 0, 13, 1),
                new Slots("T[14..20]:[00..59]:00", 14, 20, 1),
                new Slots("T[01..03]:[00..59]:00", 1, 3, 1)
        };
        private static final Slots[] DEFAULT_OVERFLOW = {new Slots("T[00..23]:[00..59]:00", 0, 23, 1)};
        // durations, and their lengths in seconds; a list takes one at least as long as the time between
        // the slots of its fixed dates that overflow, so that their windows join in its IR
        private static final String[] DURATIONS = {"1m", "10m", "30m", "1h", "90m", "4h", "1d"};
        private static final int[] DURATION_SECONDS = {60, 600, 1_800, 3_600, 5_400, 14_400, 86_400};
        // New York moves its clocks back two days before 2025-11-04, and forward the day before 2025-03-10
        private static final String[] NOWS = {
                "2025-01-27T12:00:00.000000Z",
                "2025-01-24T03:00:00.000000Z",
                "2025-01-29T15:30:00.000000Z",
                "2025-11-04T12:00:00.000000Z",
                "2025-03-10T12:00:00.000000Z"
        };
        // at a limit of 16
        private static final Slots[] SMALL_APART = {
                new Slots("T[00..09]:00:00", 0, 9, 60),
                new Slots("T[14..20]:00:00", 14, 20, 60),
                new Slots("T[10..12]:[00,20,40]:00", 10, 12, 20)
        };
        private static final Slots[] SMALL_OVERFLOW = {
                new Slots("T[00..23]:00:00", 0, 23, 60),
                new Slots("T[06..21]:[00,30]:00", 6, 21, 30)
        };
        // date variables of whole days, and their first and last day after today
        private static final String[] VARIABLES = {"$today", "$yesterday", "$tomorrow", "$today-3d..$today", "$yesterday..$tomorrow"};
        private static final int[][] VARIABLE_DAYS = {{0, 0}, {-1, -1}, {1, 1}, {-3, 0}, {-1, 1}};
        // the timezones of the list, and their rules
        private static final String[] ZONES = {"", "@+08:00", "@-05:00", "@America/New_York"};
        private static final ZoneId[] ZONE_IDS = {ZoneOffset.UTC, ZoneOffset.ofHours(8), ZoneOffset.ofHours(-5), ZoneId.of("America/New_York")};
        private final ObjList<Element> elements = new ObjList<>();
        private final LongList extents = new LongList();
        // the minutes of the day of the slots of a fixed date that runningLimitError() has not converted yet
        private final IntList pendingSlots = new IntList();
        private final StringBuilder sb = new StringBuilder();
        private final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        // the shapes that the fuzzer checked
        private int defaultLimitFailureCount;
        private int defaultLimitFitCount;
        private int earlierAfterLaterCount;
        private int finalLimitCount;
        private int fitApartCount;
        private int fitCount;
        private int fixedDateAfterRangeCount;
        private int microCount;
        private int namedZoneCount;
        private int nanoCount;
        private int rangeLimitCount;
        private int repeatedHourCount;
        private int runningLimitCount;
        private int skippedHourCount;
        private int twoOverflowCount;
        private TimestampDriver driver;
        private boolean hasRepeatedHour;
        private boolean hasSkippedHour;

        void assertEveryShape() {
            Assert.assertTrue("a list that fits the limit", fitCount > 0);
            Assert.assertTrue("a list that fits with as many intervals apart as the merge threshold", fitApartCount > 0);
            Assert.assertTrue("a list that fits the default limit", defaultLimitFitCount > 0);
            Assert.assertTrue("a list that fails before the tick calendar", runningLimitCount > 0);
            Assert.assertTrue("a list that fails the default limit before the tick calendar", defaultLimitFailureCount > 0);
            Assert.assertTrue("a fixed date after a range", fixedDateAfterRangeCount > 0);
            Assert.assertTrue("two fixed dates that overflow the limit", twoOverflowCount > 0);
            Assert.assertTrue("an element whose days lie before those of an element before it", earlierAfterLaterCount > 0);
            Assert.assertTrue("a timezone of the list with clock changes", namedZoneCount > 0);
            Assert.assertTrue("slots in an hour that the clocks repeat", repeatedHourCount > 0);
            Assert.assertTrue("slots in an hour that the clocks skip", skippedHourCount > 0);
            Assert.assertTrue("a TIMESTAMP list", microCount > 0);
            Assert.assertTrue("a TIMESTAMP_NS list", nanoCount > 0);
        }

        void check(Rnd rnd) throws SqlException {
            driver = ColumnType.getTimestampDriver(rnd.nextBoolean() ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO);
            // a tenth of the lists in New York, two days after it moves its clocks back or the day after it
            // moves them forward, with a fixed date on the day of the change
            final boolean isClockChange = rnd.nextInt(10) == 0;
            final String nowText = isClockChange ? NOWS[3 + rnd.nextInt(2)] : NOWS[rnd.nextInt(NOWS.length)];
            final long now = driver.parseFloorLiteral(nowText);
            // a date variable takes the date of "now" in UTC, which the timezone of the list reads as a
            // local date
            final LocalDate today = LocalDate.parse(nowText.substring(0, 10));
            final String calendar = CALENDARS[rnd.nextInt(CALENDARS.length)];
            final boolean isDefaultLimit = rnd.nextInt(5) == 0;
            final int threshold = isDefaultLimit ? 256 : 8;
            final int maxIntervals = isDefaultLimit ? 1024 : 16;
            final int zoneIndex = isClockChange ? ZONES.length - 1 : rnd.nextInt(ZONES.length);
            final ZoneId zone = ZONE_IDS[zoneIndex];

            // one or two fixed dates whose slots alone overflow the limit, on days that a date variable can
            // hold, the longest time between their slots, fixed dates whose slots stay apart, and date
            // variables, in any order
            elements.clear();
            final int overflowCount = rnd.nextInt(4) == 0 ? 2 : 1;
            int overflowSpacingSeconds = 0;
            for (int i = 0; i < overflowCount; i++) {
                final Slots[] choices = isDefaultLimit ? DEFAULT_OVERFLOW : SMALL_OVERFLOW;
                // the slots of each hour on the day of a clock change
                final Slots slots = isClockChange && i == 0 ? choices[0] : choices[rnd.nextInt(choices.length)];
                final LocalDate day = isClockChange && i == 0 ? today.minusDays(today.getMonthValue() == 11 ? 2 : 1) : today.plusDays(rnd.nextInt(5) - 3);
                elements.add(new Element(day + slots.text(), day, day, slots, true));
                overflowSpacingSeconds = Math.max(overflowSpacingSeconds, slots.minuteStep() * 60);
            }
            for (int i = 0, n = rnd.nextInt(3); i < n; i++) {
                final Slots[] choices = isDefaultLimit ? DEFAULT_APART : SMALL_APART;
                final Slots slots = choices[rnd.nextInt(choices.length)];
                final LocalDate day = today.plusDays(rnd.nextInt(7) - 4);
                elements.add(new Element(day + slots.text(), day, day, slots, false));
            }
            for (int i = 0, n = rnd.nextInt(3); i < n; i++) {
                final int v = rnd.nextInt(VARIABLES.length);
                elements.add(new Element(VARIABLES[v], today.plusDays(VARIABLE_DAYS[v][0]), today.plusDays(VARIABLE_DAYS[v][1]), null, false));
            }
            for (int i = elements.size() - 1; i > 0; i--) {
                final int j = rnd.nextInt(i + 1);
                final Element element = elements.getQuick(i);
                elements.setQuick(i, elements.getQuick(j));
                elements.setQuick(j, element);
            }
            // half the time, a date variable that holds a fixed date that overflows comes before it, which
            // lets the parse fit the limit
            for (int i = 0; i < elements.size(); i++) {
                final Element element = elements.getQuick(i);
                if (element.isOverflow() && rnd.nextBoolean()) {
                    final long dayAfterToday = element.first().toEpochDay() - today.toEpochDay();
                    int v;
                    do {
                        v = rnd.nextInt(VARIABLES.length);
                    } while (dayAfterToday < VARIABLE_DAYS[v][0] || dayAfterToday > VARIABLE_DAYS[v][1]);
                    elements.insert(rnd.nextInt(i + 1), 1, new Element(VARIABLES[v], today.plusDays(VARIABLE_DAYS[v][0]), today.plusDays(VARIABLE_DAYS[v][1]), null, false));
                    i++;
                }
            }
            int durationIndex = 0;
            while (DURATION_SECONDS[durationIndex] < overflowSpacingSeconds) {
                durationIndex++;
            }
            durationIndex += rnd.nextInt(DURATIONS.length - durationIndex);

            sb.setLength(0);
            sb.append('[');
            extents.clear();
            hasRepeatedHour = false;
            hasSkippedHour = false;
            boolean hasRange = false;
            boolean isEarlierAfterLater = false;
            boolean isFixedDateAfterRange = false;
            for (int i = 0, n = elements.size(); i < n; i++) {
                final Element element = elements.getQuick(i);
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(element.text());
                if (element.slots() == null) {
                    for (LocalDate day = element.first(); !day.isAfter(element.last()); day = day.plusDays(1)) {
                        addDay(day, zone, extents);
                    }
                } else {
                    for (int hour = element.slots().firstHour(); hour <= element.slots().lastHour(); hour++) {
                        for (int minute = 0; minute < 60; minute += element.slots().minuteStep()) {
                            addSlot(element.first(), hour * 60 + minute, zone, extents);
                        }
                    }
                    isFixedDateAfterRange |= hasRange;
                }
                hasRange |= element.isRange();
                for (int j = 0; j < i; j++) {
                    isEarlierAfterLater |= element.first().isBefore(elements.getQuick(j).last());
                }
            }
            sb.append(']').append(ZONES[zoneIndex]);
            final String withoutCalendar = sb.toString();
            final String text = sb.append('#').append(calendar).append(';').append(DURATIONS[durationIndex]).toString();
            final String context = text + " at " + nowText + " [" + ColumnType.nameOf(driver.getTimestampType()) + (isDefaultLimit ? "]" : ", limit 16]");

            final String limitError = "error: Bracket expansion produces too many intervals (max " + maxIntervals + ") @100";
            final LongList united = union(extents);
            final long durationUnits = driver.fromSeconds(DURATION_SECONDS[durationIndex]);
            final String withoutCalendarError = runningLimitError(zone, zoneIndex > 0, threshold, maxIntervals, null, 0L);
            final String runningError = runningLimitError(zone, zoneIndex > 0, threshold, maxIntervals, calendar, durationUnits);
            final String expected = runningError != null ? runningError : model(united, calendar, durationUnits, maxIntervals, limitError);
            final CairoConfiguration limits = isDefaultLimit ? configuration : smallLimits;
            // the parser checks the model
            final String unitedOrError = united.size() / 2 > maxIntervals ? limitError : intervalToString(driver, united);
            Assert.assertEquals(context + " without its tick calendar and duration", withoutCalendarError != null ? withoutCalendarError : unitedOrError, parse(limits, withoutCalendar, now));
            if (runningError != null) {
                Assert.assertEquals(context + " as a bind variable", runningError, parse(limits, text, now));
            }

            try (CompiledTickExpression compiled = IntervalUtils.compileTickExpr(driver, limits, text, 0, text.length(), 100)) {
                Assert.assertTrue(context, compiled.isParsedOnEvaluation());
                final long before = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting();
                final LongList out = new LongList();
                String evaluated;
                try {
                    compiled.evaluate(out, now);
                    evaluated = intervalToString(driver, out);
                } catch (CairoException e) {
                    evaluated = "error: " + e.getFlyweightMessage() + " @" + e.getPosition();
                }
                final long evaluateMergeCount = IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() - before;
                String validated = null;
                try {
                    compiled.validate(now);
                } catch (SqlException e) {
                    validated = "error: " + e.getFlyweightMessage() + " @" + e.getPosition();
                }
                Assert.assertEquals(context + " merges of validate()", evaluateMergeCount, IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting() - before - evaluateMergeCount);
                Assert.assertEquals(context, expected, evaluated);
                Assert.assertEquals(context + " validate()", isError(evaluated) ? evaluated : null, validated);
            }

            if (runningError != null) {
                runningLimitCount++;
                rangeLimitCount += runningError.startsWith("error: Date range expansion") ? 1 : 0;
                defaultLimitFailureCount += isDefaultLimit ? 1 : 0;
            } else if (isError(expected)) {
                finalLimitCount++;
            } else {
                fitCount++;
                fitApartCount += united.size() / 2 >= threshold ? 1 : 0;
                defaultLimitFitCount += isDefaultLimit ? 1 : 0;
            }
            fixedDateAfterRangeCount += isFixedDateAfterRange ? 1 : 0;
            twoOverflowCount += overflowCount == 2 ? 1 : 0;
            earlierAfterLaterCount += isEarlierAfterLater ? 1 : 0;
            namedZoneCount += zone instanceof ZoneOffset ? 0 : 1;
            repeatedHourCount += hasRepeatedHour ? 1 : 0;
            skippedHourCount += hasSkippedHour ? 1 : 0;
            microCount += ColumnType.isTimestampNano(driver.getTimestampType()) ? 0 : 1;
            nanoCount += ColumnType.isTimestampNano(driver.getTimestampType()) ? 1 : 0;
        }

        void log() {
            LOG.info().$("compiled static date overflow parse fuzz [fit=").$(fitCount)
                    .$(", fitApart=").$(fitApartCount)
                    .$(", defaultLimitFit=").$(defaultLimitFitCount)
                    .$(", runningLimit=").$(runningLimitCount)
                    .$(", defaultLimitFailure=").$(defaultLimitFailureCount)
                    .$(", rangeLimit=").$(rangeLimitCount)
                    .$(", finalLimit=").$(finalLimitCount)
                    .$(", fixedDateAfterRange=").$(fixedDateAfterRangeCount)
                    .$(", twoOverflow=").$(twoOverflowCount)
                    .$(", earlierAfterLater=").$(earlierAfterLaterCount)
                    .$(", namedZone=").$(namedZoneCount)
                    .$(", repeatedHour=").$(repeatedHourCount)
                    .$(", skippedHour=").$(skippedHourCount)
                    .$(", micro=").$(microCount)
                    .$(", nano=").$(nanoCount)
                    .I$();
        }

        private static int findInterval(LongList list, int mergedCount, long targetLo) {
            int low = 0;
            int high = mergedCount - 1;
            while (low < high) {
                final int mid = (low + high + 1) >>> 1;
                if (list.getQuick(2 * mid) <= targetLo) {
                    low = mid;
                } else {
                    high = mid - 1;
                }
            }
            return low;
        }

        private static boolean isError(String result) {
            return result.startsWith("error: ");
        }

        private static boolean joinsInterval(LongList list, int targetInterval, int appendedInterval) {
            final long targetLo = list.getQuick(2 * targetInterval);
            final long targetHi = list.getQuick(2 * targetInterval + 1);
            final long lo = list.getQuick(2 * appendedInterval);
            return lo >= targetLo && (lo <= targetHi || lo == targetHi + 1);
        }

        private static int nextRangeMergeCount(int mergedCount, int threshold, int maxIntervals, boolean isLimitChecked) {
            final int batch = mergedCount + Math.max(threshold, mergedCount);
            return isLimitChecked ? Math.min(batch, maxIntervals + 1) : batch;
        }

        /**
         * Appends the own extent of a day of a date variable, which the timezone of the list reads as a
         * local date.
         */
        private void addDay(LocalDate day, ZoneId zone, LongList out) {
            out.add(
                    driver.fromSeconds(day.atStartOfDay(zone).toEpochSecond()),
                    driver.fromSeconds(day.plusDays(1).atStartOfDay(zone).toEpochSecond()) - 1
            );
        }

        /**
         * Appends the own extents of the slot at the minute of the day, at second 00: the second from each
         * instant whose local time it is, none where the clocks skip it, two where they repeat it, and
         * returns how many.
         */
        private int addSlot(LocalDate day, int minuteOfDay, ZoneId zone, LongList out) {
            final LocalDateTime local = day.atTime(minuteOfDay / 60, minuteOfDay % 60);
            final List<ZoneOffset> offsets = zone.getRules().getValidOffsets(local);
            hasRepeatedHour |= offsets.size() == 2;
            hasSkippedHour |= offsets.isEmpty();
            for (int i = 0, n = offsets.size(); i < n; i++) {
                final long lo = driver.fromSeconds(local.toEpochSecond(offsets.get(i)));
                out.add(lo, lo + driver.fromSeconds(1) - 1);
            }
            return offsets.size();
        }

        /**
         * Returns the documented semantics of a list whose own extents unite to the intervals: cut by the
         * sessions of the calendar into pieces as long as the sessions hold them, each piece's end extended
         * by the duration, and merged, or the error of the limit where that leaves more intervals than it.
         */
        private String model(LongList united, String calendar, long duration, int maxIntervals, String limitError) {
            final LongList kept = union(intersect(united, sessions(driver, calendar)));
            for (int i = 1, n = kept.size(); i < n; i += 2) {
                kept.setQuick(i, kept.getQuick(i) + duration);
            }
            final LongList merged = union(kept);
            return merged.size() / 2 > maxIntervals ? limitError : intervalToString(driver, merged);
        }

        /**
         * Returns the intervals that the parser parses the expression to, as it parses a bind variable at
         * position 100, or its error with its position.
         */
        private String parse(CairoConfiguration limits, String expression, long now) {
            final LongList out = new LongList();
            try {
                IntervalUtils.parseTickExpr(driver, limits, expression, 0, expression.length(), 100, out, sink, now, IntervalUtils.TICK_CHECK_ALL);
                return intervalToString(driver, out);
            } catch (SqlException e) {
                return "error: " + e.getFlyweightMessage() + " @" + e.getPosition();
            }
        }

        /**
         * Returns the error of the interval limit that the parse of the elements raises before the tick
         * calendar, with its position, or null. The parse unions a merge range once it grew by the merge
         * threshold since its last union, and fails where the range then holds more intervals than the
         * limit: the merge range of the list, or, with a timezone, one of each fixed date's own. A fixed
         * date counts a slot as one until a merge or the end of the date converts it to UTC, and its
         * outermost bracket merges once more after its last slot when its range holds the threshold or
         * more intervals. After each element other than a range of days, the list merges once it grew
         * by the threshold since its last union. A range of days batches merges with the adaptive
         * schedule ({@code min(merged + max(threshold, merged), maxIntervals + 1)}), coalesces
         * contiguous days at {@code maxIntervals - 1} and {@code maxIntervals}, flushes any deferred
         * coalesce at range exit, and converts each day at once.
         */
        private String runningLimitError(
                ZoneId zone,
                boolean isZoned,
                int threshold,
                int maxIntervals,
                String calendar,
                long duration
        ) {
            final String rangeError = "error: Date range expansion produces too many intervals (max " + maxIntervals + ") @100";
            final String bracketError = "error: Bracket expansion produces too many intervals (max " + maxIntervals + ") @100";
            final LongList list = new LongList();
            // the intervals of the list after its last union
            int listMergedLim = 0;
            int tailBase = -1;
            int tailMergedLim = 0;
            boolean hasCalendarMergedPrefix = false;
            for (int i = 0, n = elements.size(); i < n; i++) {
                final Element element = elements.getQuick(i);
                boolean isListMerged = false;
                if (element.slots() == null) {
                    if (element.isRange()) {
                        int coalesceInterval = -1;
                        boolean hasDeferredMerge = false;
                        boolean hasDeferredFlush = false;
                        for (LocalDate day = element.first(); !day.isAfter(element.last()); day = day.plusDays(1)) {
                            final int beforeDay = list.size() / 2;
                            addDay(day, zone, list);
                            boolean isMergeDeferred = false;
                            if (hasDeferredMerge) {
                                if (joinsInterval(list, listMergedLim, beforeDay)) {
                                    list.setQuick(2 * listMergedLim + 1, Math.max(list.getQuick(2 * listMergedLim + 1), list.getQuick(2 * beforeDay + 1)));
                                    list.setPos(2 * beforeDay);
                                    isMergeDeferred = true;
                                } else {
                                    hasDeferredMerge = false;
                                }
                            }
                            if (!isMergeDeferred && list.size() / 2 > listMergedLim && list.size() / 2 >= threshold) {
                                final int mergeCount = nextRangeMergeCount(listMergedLim, threshold, maxIntervals, !hasCalendarMergedPrefix);
                                if (list.size() / 2 >= mergeCount) {
                                    if (!hasCalendarMergedPrefix
                                            && listMergedLim > 0
                                            && beforeDay > listMergedLim
                                            && beforeDay < mergeCount
                                            && joinsInterval(list, beforeDay - 1, beforeDay)) {
                                        list.setQuick(2 * beforeDay - 1, Math.max(list.getQuick(2 * beforeDay - 1), list.getQuick(2 * beforeDay + 1)));
                                        list.setPos(2 * beforeDay);
                                        hasDeferredFlush = true;
                                    } else if (!hasCalendarMergedPrefix
                                            && mergeCount == listMergedLim + 1
                                            && list.size() / 2 == listMergedLim + 1
                                            && coalesceInterval >= 0
                                            && joinsInterval(list, coalesceInterval, listMergedLim)) {
                                        hasDeferredMerge = true;
                                        hasDeferredFlush = true;
                                    } else if (hasCalendarMergedPrefix) {
                                        hasDeferredFlush = false;
                                        flushCalendarTail(list, listMergedLim, calendar, duration);
                                        listMergedLim = list.size() / 2;
                                        if (listMergedLim > maxIntervals) {
                                            return rangeError;
                                        }
                                    } else {
                                        hasDeferredFlush = false;
                                        final long lastLo = list.getQuick(list.size() - 2);
                                        unionFrom(list, 0);
                                        listMergedLim = list.size() / 2;
                                        if (listMergedLim > maxIntervals) {
                                            if (calendar != null) {
                                                flushCalendarTail(list, 0, calendar, duration);
                                                hasCalendarMergedPrefix = true;
                                                coalesceInterval = -1;
                                                listMergedLim = list.size() / 2;
                                                if (listMergedLim > maxIntervals) {
                                                    return rangeError;
                                                }
                                            } else {
                                                return rangeError;
                                            }
                                        } else {
                                            final int nextMergeCount = nextRangeMergeCount(listMergedLim, threshold, maxIntervals, true);
                                            coalesceInterval = nextMergeCount == listMergedLim + 1
                                                    ? findInterval(list, listMergedLim, lastLo)
                                                    : -1;
                                        }
                                    }
                                }
                            }
                        }
                        if (hasDeferredFlush) {
                            unionFrom(list, 0);
                            listMergedLim = list.size() / 2;
                        } else if (hasCalendarMergedPrefix && list.size() / 2 > listMergedLim) {
                            flushCalendarTail(list, listMergedLim, calendar, duration);
                            listMergedLim = list.size() / 2;
                            if (listMergedLim > maxIntervals) {
                                return rangeError;
                            }
                        }
                        tailBase = list.size() / 2;
                        tailMergedLim = tailBase;
                        continue;
                    }
                    addDay(element.first(), zone, list);
                } else {
                    // the merge range of the fixed date: its own with a timezone, else the list's
                    final int rangeBase = isZoned ? list.size() / 2 : 0;
                    int rangeMergedLim = isZoned ? rangeBase : listMergedLim;
                    pendingSlots.clear();
                    for (int hour = element.slots().firstHour(); hour <= element.slots().lastHour(); hour++) {
                        for (int minute = 0; minute < 60; minute += element.slots().minuteStep()) {
                            pendingSlots.add(hour * 60 + minute);
                            if (list.size() / 2 + pendingSlots.size() - rangeMergedLim >= threshold) {
                                convertPendingSlots(element, zone, list);
                                if (!isZoned && hasCalendarMergedPrefix) {
                                    flushCalendarTail(list, rangeMergedLim, calendar, duration);
                                } else {
                                    unionFrom(list, rangeBase);
                                }
                                rangeMergedLim = list.size() / 2;
                                isListMerged |= !isZoned;
                                if (rangeMergedLim - rangeBase > maxIntervals) {
                                    return bracketError;
                                }
                            }
                        }
                    }
                    if (pendingSlots.size() > 0 && list.size() / 2 + pendingSlots.size() - rangeBase >= threshold) {
                        convertPendingSlots(element, zone, list);
                        if (!isZoned && hasCalendarMergedPrefix) {
                            flushCalendarTail(list, rangeMergedLim, calendar, duration);
                        } else {
                            unionFrom(list, rangeBase);
                        }
                        rangeMergedLim = list.size() / 2;
                        isListMerged |= !isZoned;
                        if (rangeMergedLim - rangeBase > maxIntervals) {
                            return bracketError;
                        }
                    }
                    // the end of the date converts the rest
                    convertPendingSlots(element, zone, list);
                    if (!isZoned) {
                        listMergedLim = rangeMergedLim;
                    }
                }
                if (tailBase >= 0 && isListMerged) {
                    tailBase = listMergedLim;
                    tailMergedLim = listMergedLim;
                }
                if (tailBase >= 0) {
                    if (list.size() / 2 - tailMergedLim >= threshold) {
                        unionFrom(list, tailBase);
                        tailMergedLim = list.size() / 2;
                        if (tailMergedLim - tailBase > maxIntervals) {
                            return bracketError;
                        }
                    }
                } else if (list.size() / 2 - listMergedLim >= threshold) {
                    if (hasCalendarMergedPrefix) {
                        flushCalendarTail(list, listMergedLim, calendar, duration);
                    } else {
                        unionFrom(list, 0);
                    }
                    listMergedLim = list.size() / 2;
                    if (listMergedLim > maxIntervals) {
                        return bracketError;
                    }
                }
            }
            return null;
        }

        // Appends the own extents of the slots that wait for their conversion to UTC, see addSlot().
        private void convertPendingSlots(Element element, ZoneId zone, LongList list) {
            for (int k = 0, m = pendingSlots.size(); k < m; k++) {
                addSlot(element.first(), pendingSlots.getQuick(k), zone, list);
            }
            pendingSlots.clear();
        }

        private void flushCalendarTail(LongList list, int mergedLim, String calendar, long duration) {
            final LongList tail = new LongList();
            tail.add(list, 2 * mergedLim, list.size());
            final LongList kept = union(intersect(union(tail), sessions(driver, calendar)));
            for (int i = 1, n = kept.size(); i < n; i += 2) {
                kept.setQuick(i, kept.getQuick(i) + duration);
            }
            list.setPos(2 * mergedLim);
            list.add(union(kept));
            unionFrom(list, 0);
        }

        // Unions the intervals of the list from interval index lo on, as the parser unions a merge range.
        private void unionFrom(LongList list, int lo) {
            final LongList range = new LongList();
            range.add(list, 2 * lo, list.size());
            final LongList united = union(range);
            list.setPos(2 * lo);
            list.add(united);
        }

        // an element of a list: a fixed date with its slots, which may overflow the limit alone, or a date
        // variable of whole days without them
        private record Element(String text, LocalDate first, LocalDate last, Slots slots, boolean isOverflow) {
            boolean isRange() {
                return slots == null && text.contains("..");
            }
        }

        // the slots of a fixed date, as its text writes them: second 00 of every minuteStep-th minute of
        // each hour from the first to the last
        private record Slots(String text, int firstHour, int lastHour, int minuteStep) {
        }
    }

    /**
     * Generates compiled lists of fixed dates and date variables with a tick calendar, mostly with a
     * duration, and checks what the compiled form makes of each as a user's query evaluates and
     * validates it:
     * <ul>
     * <li>a list that fails to compile fails as the same list with the day filter #Fri does, which
     * compiles its fixed dates the same way, unless the interval limit fails it;</li>
     * <li>a list with a fixed date whose only ';' starts its duration evaluates, where the model takes
     * its elements, to the documented semantics of their own extents, see {@link #model}, and, where the
     * parser reads it alike, to what the parser makes of it for a bind variable, which fails where it
     * fails, with the same error; a fixed date whose own extents alone exceed the limit makes it parse
     * as the bind variable;</li>
     * <li>a list without a duration of its own evaluates to what the parser makes of it without the
     * tick calendar, cut by the sessions, and a list of date variables to what the parser makes of
     * it;</li>
     * <li>validate() fails only where the evaluation fails, on the interval limit.</li>
     * </ul>
     * The parser differs where it fails on a time that it reads only with a duration, such as
     * 15:00:00UTC, and where it counts the own extents of a bracketed fixed date with the intervals of
     * the elements before it, which the compiled form counts apart. Dates that hold one another unite
     * before the tick calendar cuts them in both. It counts the shapes it checks.
     */
    private static final class StaticDateListFuzzer {
        private static final String[] CALENDARS = {"XNYS", "XHKG", "X24H"};
        // the date variable ranges of whole days, and their days relative to today
        private static final String[] DAY_RANGES = {"$today-3d..$today", "$yesterday..$tomorrow", "$today..$today+2d", "$today-20d..$today"};
        private static final int[][] DAY_RANGE_DAYS = {{-3, 0}, {-1, 1}, {0, 2}, {-20, 0}};
        // the date variables of a whole day, and their days relative to today
        private static final String[] DAY_VARIABLES = {"$today", "$yesterday", "$tomorrow", "$today - 3d", "$today + 1d"};
        private static final int[] DAY_VARIABLE_DAYS = {0, -1, 1, -3, 1};
        // the days of fixed dates; X24H trades on the last day of 1969, in 2099, and across the DST changes
        private static final String[] DAYS = {"2025-01-20", "2025-01-23", "2025-01-24", "2025-01-25", "2025-01-27", "2025-01-28"};
        // durations of a fixed length, and their lengths in seconds
        private static final String[] DURATIONS = {"30s", "1m", "10m", "30m", "1h", "90m", "4h", "1d", "25h", "1h30m", "2h-1h", "0h", "", "-30m", "-1h"};
        private static final long[] DURATION_SECONDS = {30, 60, 600, 1_800, 3_600, 5_400, 14_400, 86_400, 90_000, 5_400, 3_600, 0, 0, -1_800, -3_600};
        private static final String[] CALENDAR_UNIT_DURATIONS = {"1M", "1y"};
        private static final String[] MALFORMED_DURATIONS = {"1x", "h", "1h;1d;2", "1"};
        private static final String[] NOWS = {
                "2025-01-27T12:00:00.000000Z", // a Monday, before the XNYS session
                "2025-01-27T15:30:00.000000Z", // in the XNYS session
                "2025-01-24T03:00:00.000000Z", // a Friday, in the morning XHKG session
                "2025-01-25T12:00:00.000000Z", // a Saturday
                "2025-01-20T12:00:00.000000Z", // a Monday that XNYS closes for
                "2025-03-10T12:00:00.000000Z", // the Monday after New York moves to summer time
                "2025-11-04T12:00:00.000000Z" // two days after New York moves back
        };
        // fixed dates that the model does not take, which the parser reads alike only as whole days
        private static final String[] OTHER_FIXED_DATES = {
                "2025-W04-5", "2025-01-24T[09:30@America/New_York]", "2025-01T[15:00@-05:00]", "2025-[01..02]T15:00:00-05",
                "2025-01-24T[15:00@GMT]", "2025-01-24T15:00:00.1234Z", "2025-03-09T[02:30@America/New_York]", "2025-11-02T01:30"
        };
        private static final String[] OTHER_VARIABLES = {"$now", "$now - 1h..$now + 1h", "$today..$today+2bd", "$today + 870m..$now"};
        // fixed dates with a ';' of their own: the duration of the date in its text, a repeating interval,
        // a ';' in a bracket, which the parser does not read, and one in the timezone of a time slot
        private static final String[] OWN_SEMICOLON_DATES = {
                "2025-01-24T15:00;1h", "2025-01-23T14:00;2h", "2025-01-24;1d", "2025-01-24;30m;2d;2", "2025-01-24T[15:00;1h]",
                "2025-01-24T[15:00@-05:00;1h]"
        };
        // the windows of those dates in a list without a duration: the day, the start and the length in
        // seconds, and the days to a repetition of the first window, where the time slot with the zone
        // -05:00 starts at 20:00Z
        private static final String[] OWN_SEMICOLON_DAYS = {"2025-01-24", "2025-01-23", "2025-01-24", "2025-01-24", "2025-01-24", "2025-01-24"};
        private static final long[][] OWN_SEMICOLON_WINDOWS = {
                {15 * 3_600, 3_600, 0}, {14 * 3_600, 7_200, 0}, {0, 86_400, 0}, {0, 1_800, 2}, {15 * 3_600, 3_600, 0}, {20 * 3_600, 60, 0}
        };
        private static final String RANGE_ORDER_ERROR = "error: Invalid date range: start is after end";
        // points in time with a zone of their own, which the timezone of the list would move again
        private static final String[] POINTS = {"15:00:00Z", "17:00:00Z", "02:00:00Z", "15:00:00+01:00", "15:00:00-05:00", "15:00:00UTC"};
        private static final String[] SLOTS = {"15:00", "16:00", "15:30", "15:00:30", "20:30", "02:00", "15", "15:00@UTC", "16:30@+01:00", "10:00@-05:00", "15:00@+00:00"};
        private static final String[] TIMES = {"15", "15:00", "15:30", "15:00:30", "20:30", "14:15", "02:00", "23:30"};
        private static final String[] X24H_DAYS = {"1969-12-31", "2099-01-02", "2025-03-09", "2025-11-02"};
        // the timezones of the list, and their offsets in minutes; the model takes no named one
        private static final String[] ZONES = {"", "", "@+08:00", "@-05:00", "@America/New_York"};
        private static final int[] ZONE_MINUTES = {0, 0, 480, -300, 0};
        private final LongList extents = new LongList();
        private final StringBuilder sb = new StringBuilder();
        private final CairoConfiguration smallLimits = calendarConfiguration(8, 16);
        // the shapes that the fuzzer checked
        private int bindAlikeCount;
        private int calendarUnitDurationCount;
        private int compileErrorCount;
        private int dateRangeLimitCount;
        private int dateVariableOnlyCount;
        private int emptyDurationCount;
        private int finalLimitCount;
        private int irCount;
        private int malformedDurationCount;
        private int modelCount;
        private int negativeDurationCount;
        private int nestedCount;
        private int ownSemicolonCount;
        private int otherSemicolonCount;
        private int overflowBridgedCount;
        private int overflowErrorCount;
        private int pastOrFutureCount;
        private int rangeBetweenFixedDatesCount;
        private int rangeOrderErrorCount;
        private int separateCountCount;
        private int slotZoneCount;
        private int slotZoneUnderListZoneCount;
        private int withoutDurationCount;
        private int zeroDurationCount;
        private String calendar;
        private TimestampDriver driver;
        private long durationUnits;
        // the list has a bracketed fixed date after another element, which the parser counts with it
        private boolean hasBracketedFixedDateAfterElement;
        private boolean hasFixedDate;
        private boolean hasListDuration;
        private boolean hasOwnSemicolon;
        // a ';' of a fixed date in a bracket, which the parser does not read without a tick calendar either
        private boolean hasOwnSemicolonInBracket;
        // the list has a range of date variables after a fixed date
        private boolean hasRangeAfterFixedDate;
        // the list has a range of date variables after a fixed date and a fixed date after that range,
        // which the IR evaluates by flushing each static segment before the next distinct range
        private boolean hasRangeBetweenFixedDates;
        private boolean hasSlotZone;
        private boolean isBindAlike;
        private boolean isDurationModelled;
        private boolean isModelled;
        private boolean isSmallLimit;
        private long now;
        private String nowText;
        private String text;
        private String zone;
        private long zoneOffset;

        void assertEveryShape() {
            Assert.assertTrue("a list whose fixed dates keep their own extent in its IR", irCount > 0);
            Assert.assertTrue("a modelled list", modelCount > 0);
            Assert.assertTrue("a list that the parser reads alike", bindAlikeCount > 0);
            Assert.assertTrue("fixed dates that hold one another", nestedCount > 0);
            Assert.assertTrue("a fixed date that parses as the bind variable where an earlier element holds it", overflowBridgedCount > 0);
            Assert.assertTrue("a fixed date that parses as the bind variable and fails", overflowErrorCount > 0);
            Assert.assertTrue("a failure of the check after a day of a range", dateRangeLimitCount > 0);
            Assert.assertTrue("a failure of the check at the end", finalLimitCount > 0);
            // The parser counts a bracketed fixed date with the elements before it only where a merge
            // after the range grew by the merge threshold finds more intervals than the limit, which
            // random lists seldom reach. testCompiledStaticDateIntervalLimit pins that case.
            Assert.assertTrue("a range that starts after it ends", rangeOrderErrorCount > 0);
            Assert.assertTrue("a range of date variables between fixed dates", rangeBetweenFixedDatesCount > 0);
            Assert.assertTrue("a time slot with a timezone of its own", slotZoneCount > 0);
            Assert.assertTrue("a time slot with a timezone of its own under a timezone of the list", slotZoneUnderListZoneCount > 0);
            Assert.assertTrue("an empty duration", emptyDurationCount > 0);
            Assert.assertTrue("a zero duration", zeroDurationCount > 0);
            Assert.assertTrue("a negative duration", negativeDurationCount > 0);
            Assert.assertTrue("a duration in months or years", calendarUnitDurationCount > 0);
            Assert.assertTrue("a duration that does not parse", malformedDurationCount > 0);
            Assert.assertTrue("a list without a duration of its own", withoutDurationCount > 0);
            Assert.assertTrue("a fixed date with a ';' of its own in a list without a duration", ownSemicolonCount > 0);
            Assert.assertTrue("a fixed date with a ';' of its own beside the duration of the list", otherSemicolonCount > 0);
            Assert.assertTrue("a list of date variables only", dateVariableOnlyCount > 0);
            Assert.assertTrue("a fixed date before 1970 or in 2099", pastOrFutureCount > 0);
            Assert.assertTrue("a compile error", compileErrorCount > 0);
        }

        void check(Rnd rnd) throws SqlException {
            generate(rnd);
            final CairoConfiguration limitConfiguration = isSmallLimit ? smallLimits : configuration;
            final String context = text + " at " + nowText + " [" + ColumnType.nameOf(driver.getTimestampType()) + (isSmallLimit ? ", limit 16]" : "]");
            final CompiledTickExpression compiled;
            try {
                compiled = IntervalUtils.compileTickExpr(driver, limitConfiguration, text, 0, text.length(), 0);
            } catch (SqlException e) {
                compileErrorCount++;
                final String error = e.getFlyweightMessage().toString();
                // the static intervals of the list exceed the limit at the end of the list, which the
                // compiler checks
                finalLimitCount += error.contains(" produces too many intervals ") ? 1 : 0;
                if (!error.contains(" produces too many intervals ")) {
                    // the compiled form compiles the fixed dates of the same list with a day filter the same way
                    final String dayFilter = text.replace('#' + calendar, "#Fri");
                    try (CompiledTickExpression ignore = IntervalUtils.compileTickExpr(driver, limitConfiguration, dayFilter, 0, dayFilter.length(), 0)) {
                        Assert.fail(context + " compiles as " + dayFilter + " where it fails with " + error);
                    } catch (SqlException dayFilterError) {
                        Assert.assertEquals(context + " as " + dayFilter, error, dayFilterError.getFlyweightMessage().toString());
                    }
                }
                otherSemicolonCount += hasListDuration && hasOwnSemicolon ? 1 : 0;
                return;
            }
            try {
                if (hasRangeBetweenFixedDates && !compiled.isParsedOnEvaluation()) {
                    rangeBetweenFixedDatesCount++;
                }
                final LongList out = new LongList();
                String evaluated;
                try {
                    compiled.evaluate(out, now);
                    evaluated = intervalToString(driver, out);
                } catch (CairoException e) {
                    evaluated = "error: " + e.getFlyweightMessage();
                }
                String validated = null;
                try {
                    compiled.validate(now);
                } catch (SqlException e) {
                    validated = "error: " + e.getFlyweightMessage();
                }
                if (validated == null) {
                    // validate() runs the interval limit as the evaluation does, but not the range order check
                    Assert.assertFalse(context + ": " + evaluated, isIntervalLimitError(evaluated));
                } else {
                    Assert.assertTrue(context + ": " + evaluated + " where validate() fails with " + validated, evaluated.equals(validated) || evaluated.equals(RANGE_ORDER_ERROR));
                }
                rangeOrderErrorCount += evaluated.equals(RANGE_ORDER_ERROR) ? 1 : 0;
                final String bind = parseTickExpr(limitConfiguration, driver, text, now, IntervalUtils.TICK_CHECK_ALL);
                if (!hasListDuration) {
                    withoutDurationCount++;
                    checkWithoutDuration(context, evaluated);
                } else if (!hasFixedDate) {
                    dateVariableOnlyCount++;
                    // the compiled form keeps its code for a list without a fixed date
                    Assert.assertEquals(context + " as a bind variable", bind, evaluated);
                } else if (hasOwnSemicolon) {
                    // a ';' in the timezone of a time slot, which reads as the offset up to it
                    otherSemicolonCount++;
                } else {
                    checkOwnExtents(context, compiled.isParsedOnEvaluation(), evaluated, bind);
                }
            } finally {
                Misc.free(compiled);
            }
        }

        void log() {
            LOG.info().$("compiled static date fuzz [irs=").$(irCount)
                    .$(", modelled=").$(modelCount)
                    .$(", bindAlike=").$(bindAlikeCount)
                    .$(", nested=").$(nestedCount)
                    .$(", overflowBridged=").$(overflowBridgedCount)
                    .$(", overflowErrors=").$(overflowErrorCount)
                    .$(", dateRangeLimits=").$(dateRangeLimitCount)
                    .$(", finalLimits=").$(finalLimitCount)
                    .$(", separateCounts=").$(separateCountCount)
                    .$(", rangesBetweenFixedDates=").$(rangeBetweenFixedDatesCount)
                    .$(", rangeOrderErrors=").$(rangeOrderErrorCount)
                    .$(", slotZones=").$(slotZoneCount)
                    .$(", slotZonesUnderListZone=").$(slotZoneUnderListZoneCount)
                    .$(", emptyDurations=").$(emptyDurationCount)
                    .$(", zeroDurations=").$(zeroDurationCount)
                    .$(", negativeDurations=").$(negativeDurationCount)
                    .$(", calendarUnitDurations=").$(calendarUnitDurationCount)
                    .$(", malformedDurations=").$(malformedDurationCount)
                    .$(", withoutDuration=").$(withoutDurationCount)
                    .$(", ownSemicolons=").$(ownSemicolonCount)
                    .$(", otherSemicolons=").$(otherSemicolonCount)
                    .$(", dateVariablesOnly=").$(dateVariableOnlyCount)
                    .$(", pastOrFuture=").$(pastOrFutureCount)
                    .$(", compileErrors=").$(compileErrorCount)
                    .I$();
        }

        /**
         * Returns whether any two of the intervals overlap so that, sorted by their starts and ends, one
         * ends before one before it ends, which the tick calendar must unite before it cuts them.
         */
        private static boolean isNested(LongList intervals) {
            final long[][] pairs = new long[intervals.size() / 2][];
            for (int i = 0; i < pairs.length; i++) {
                pairs[i] = new long[]{intervals.getQuick(2 * i), intervals.getQuick(2 * i + 1)};
            }
            Arrays.sort(pairs, (a, b) -> a[0] != b[0] ? Long.compare(a[0], b[0]) : Long.compare(a[1], b[1]));
            long maxHi = Long.MIN_VALUE;
            for (long[] pair : pairs) {
                if (pair[1] < maxHi) {
                    return true;
                }
                maxHi = Math.max(maxHi, pair[1]);
            }
            return false;
        }

        private void addDays(long firstDay, int dayCount, String time) {
            for (int day = 0; day < dayCount; day++) {
                final long localDay = firstDay + driver.fromDays(day);
                if (time == null) {
                    extents.add(localDay - zoneOffset, localDay - zoneOffset + driver.fromDays(1) - 1);
                } else {
                    addSlotExtent(driver, localDay, time, zoneOffset, extents);
                }
            }
        }

        /**
         * Appends an element of the kind, or a random one where it is -1, to the list, and its own
         * extents to the model.
         */
        private void appendElement(Rnd rnd, String listTime, boolean isFirst, int forcedKind) {
            // a date variable takes the date of "now" in UTC, which the timezone of the list then reads
            // as a local date, in both forms
            final long localToday = driver.startOfDay(now, 0);
            final String[] days = calendar.equals("X24H") && rnd.nextBoolean() ? X24H_DAYS : DAYS;
            final String dayText = days[rnd.nextInt(days.length)];
            pastOrFutureCount += dayText.startsWith("1969") || dayText.startsWith("2099") ? 1 : 0;
            final long day = driver.parseFloorLiteral(dayText + "T00:00:00.000000Z");
            // with a time part of the list, only whole days, which take it
            final int kind = forcedKind >= 0 ? forcedKind : listTime.isEmpty() ? rnd.nextInt(12) : (rnd.nextInt(3) == 0 ? 1 : rnd.nextBoolean() ? 0 : 3);
            switch (kind) {
                case 0 -> {
                    final int i = rnd.nextInt(DAY_VARIABLES.length);
                    sb.append(DAY_VARIABLES[i]);
                    addDays(localToday + driver.fromDays(DAY_VARIABLE_DAYS[i]), 1, listTime.isEmpty() ? null : "15:00");
                }
                case 1 -> {
                    final int i = rnd.nextInt(DAY_RANGES.length);
                    sb.append(DAY_RANGES[i]);
                    hasRangeAfterFixedDate |= hasFixedDate;
                    addDays(localToday + driver.fromDays(DAY_RANGE_DAYS[i][0]), DAY_RANGE_DAYS[i][1] - DAY_RANGE_DAYS[i][0] + 1, listTime.isEmpty() ? null : "15:00");
                }
                case 2 -> {
                    final String variable = OTHER_VARIABLES[rnd.nextInt(OTHER_VARIABLES.length)];
                    sb.append(variable);
                    hasRangeAfterFixedDate |= hasFixedDate && variable.contains("..");
                    isModelled = false;
                }
                case 3 -> {
                    hasFixedDate = true;
                    sb.append(dayText);
                    addDays(day, 1, listTime.isEmpty() ? null : "15:00");
                }
                case 4 -> {
                    hasFixedDate = true;
                    final String time = TIMES[rnd.nextInt(TIMES.length)];
                    sb.append(dayText).append('T').append(time);
                    addSlotExtent(driver, day, time, zoneOffset, extents);
                }
                case 5 -> {
                    hasFixedDate = true;
                    if (zoneOffset == 0 && isModelled) {
                        final String point = POINTS[rnd.nextInt(POINTS.length)];
                        sb.append(dayText).append('T').append(point);
                        addSlotExtent(driver, day, point, 0, extents);
                        isBindAlike &= !point.endsWith("UTC");
                    } else {
                        sb.append(dayText).append("T15:00:00Z");
                        isModelled = false;
                    }
                }
                case 6 -> {
                    hasFixedDate = true;
                    hasBracketedFixedDateAfterElement |= !isFirst;
                    sb.append(dayText).append("T[");
                    for (int i = 0, n = 1 + rnd.nextInt(3); i < n; i++) {
                        final String slot = SLOTS[rnd.nextInt(SLOTS.length)];
                        if (i > 0) {
                            sb.append(',');
                        }
                        sb.append(slot);
                        addSlotExtent(driver, day, slot, zoneOffset, extents);
                        if (slot.indexOf('@') >= 0) {
                            hasSlotZone = true;
                        }
                    }
                    sb.append(']');
                }
                case 7 -> {
                    // two whole days, or their minute at 15:00
                    hasFixedDate = true;
                    hasBracketedFixedDateAfterElement |= !isFirst;
                    final boolean isTimed = rnd.nextBoolean();
                    sb.append("2025-01-[23..24]").append(isTimed ? "T15:00" : "");
                    addDays(driver.parseFloorLiteral("2025-01-23T00:00:00.000000Z"), 2, isTimed ? "15:00" : null);
                }
                case 8, 9 -> {
                    // the seconds at the hours of a day, or the minutes from 14:00 to 20:30 every half hour
                    hasFixedDate = true;
                    hasBracketedFixedDateAfterElement |= !isFirst;
                    if (kind == 8) {
                        sb.append(dayText).append("T[00..23]:00:00");
                        for (int hour = 0; hour < 24; hour++) {
                            addSlotExtent(driver, day, (hour < 10 ? "0" : "") + hour + ":00:00", zoneOffset, extents);
                        }
                    } else {
                        sb.append(dayText).append("T[14..20]:[00,30]");
                        for (int hour = 14; hour <= 20; hour++) {
                            addSlotExtent(driver, day, hour + ":00", zoneOffset, extents);
                            addSlotExtent(driver, day, hour + ":30", zoneOffset, extents);
                        }
                    }
                }
                case 10 -> {
                    hasFixedDate = true;
                    final String date = OTHER_FIXED_DATES[rnd.nextInt(OTHER_FIXED_DATES.length)];
                    sb.append(date);
                    isModelled = false;
                    // the parser reads 15:00:00.1234Z as 15:00:00.234 with a duration only, see
                    // bug-duration-date-parse-any-format-misreads
                    isBindAlike &= !date.endsWith(".1234Z");
                    hasBracketedFixedDateAfterElement |= !isFirst && date.indexOf('[') >= 0;
                    hasSlotZone |= date.indexOf('@') >= 0;
                }
                default -> {
                    // the extents are the windows of the date, which tell whether the date holds another
                    hasFixedDate = true;
                    hasOwnSemicolon = true;
                    final int i = rnd.nextInt(OWN_SEMICOLON_DATES.length);
                    sb.append(OWN_SEMICOLON_DATES[i]);
                    hasOwnSemicolonInBracket |= OWN_SEMICOLON_DATES[i].indexOf('[') >= 0;
                    hasSlotZone |= OWN_SEMICOLON_DATES[i].indexOf('@') >= 0;
                    final long windowDay = driver.parseFloorLiteral(OWN_SEMICOLON_DAYS[i] + "T00:00:00.000000Z");
                    final long[] window = OWN_SEMICOLON_WINDOWS[i];
                    for (long repeat = 0; repeat <= window[2]; repeat += Math.max(window[2], 1)) {
                        final long lo = windowDay + driver.fromDays((int) repeat) + driver.fromSeconds(window[0]) - (OWN_SEMICOLON_DATES[i].contains("@-05:00") ? 0 : zoneOffset);
                        extents.add(lo, lo + driver.fromSeconds(window[1]) - 1);
                    }
                }
            }
            // the kinds from 3 on append a fixed date
            hasRangeBetweenFixedDates |= kind >= 3 && hasRangeAfterFixedDate;
        }

        /**
         * Checks a list with a fixed date whose only ';' starts its duration, whose fixed dates keep
         * their own extent: the model, the parser where it reads the list alike, and the errors.
         */
        private void checkOwnExtents(String context, boolean isParsedOnEvaluation, String evaluated, String bind) {
            irCount += isParsedOnEvaluation ? 0 : 1;
            final boolean isNested = isModelled && isNested(extents);
            nestedCount += isNested ? 1 : 0;
            final boolean isAlike = isBindAlike;
            if (evaluated.startsWith("error: ")) {
                if (isParsedOnEvaluation) {
                    overflowErrorCount++;
                }
                dateRangeLimitCount += evaluated.startsWith("error: Date range expansion") ? 1 : 0;
                finalLimitCount += !isParsedOnEvaluation && evaluated.startsWith("error: Bracket expansion") ? 1 : 0;
                // the compiled form fails where the parser fails, with the same error, unless the parser
                // counted a bracketed fixed date with the elements before it, and failed first
                if (isAlike && (isParsedOnEvaluation || !hasBracketedFixedDateAfterElement)) {
                    Assert.assertEquals(context + " as a bind variable", evaluated, bind);
                }
                return;
            }
            if (isParsedOnEvaluation) {
                overflowBridgedCount++;
            }
            if (isModelled && isDurationModelled) {
                modelCount++;
                Assert.assertEquals(context + " by the model", model(), evaluated);
            }
            if (isAlike) {
                if (isIntervalLimitError(bind)) {
                    // the parser counts a bracketed fixed date with the elements before it
                    Assert.assertTrue(context + ": " + bind, hasBracketedFixedDateAfterElement && !isParsedOnEvaluation);
                    separateCountCount++;
                } else {
                    bindAlikeCount++;
                    Assert.assertEquals(context + " as a bind variable", bind, evaluated);
                }
            }
        }

        /**
         * Checks a list without a duration of its own, which compiles as it always has: where the fixed
         * dates have no ';' in a bracket, and no time slot with a timezone of its own has one of the
         * list too, it evaluates to what the parser makes of it without the tick calendar, cut by the
         * sessions.
         */
        private void checkWithoutDuration(String context, String evaluated) {
            ownSemicolonCount += hasOwnSemicolon ? 1 : 0;
            final boolean isS9 = isBindAlike
                    && !hasOwnSemicolonInBracket
                    && !(hasSlotZone && !zone.isEmpty());
            if (isS9 && !evaluated.startsWith("error: ")) {
                final String withoutCalendar = text.replace('#' + calendar, "");
                final LongList out = new LongList();
                try {
                    IntervalUtils.parseTickExpr(driver, configuration, withoutCalendar, 0, withoutCalendar.length(), 0, out, sink, now, IntervalUtils.TICK_CHECK_ALL);
                } catch (SqlException e) {
                    return;
                }
                Assert.assertEquals(context + " without its tick calendar, cut by the sessions", intervalToString(driver, union(intersect(out, sessions(driver, calendar)))), evaluated);
            }
        }

        private void generate(Rnd rnd) {
            driver = ColumnType.getTimestampDriver(rnd.nextBoolean() ? ColumnType.TIMESTAMP_MICRO : ColumnType.TIMESTAMP_NANO);
            nowText = NOWS[rnd.nextInt(NOWS.length)];
            now = driver.parseFloorLiteral(nowText);
            calendar = CALENDARS[rnd.nextInt(CALENDARS.length)];
            isSmallLimit = rnd.nextInt(3) == 0;
            final int zoneIndex = rnd.nextInt(ZONES.length);
            zone = ZONES[zoneIndex];
            zoneOffset = driver.fromMinutes(ZONE_MINUTES[zoneIndex]);
            isModelled = !zone.equals("@America/New_York");
            isBindAlike = true;
            hasFixedDate = false;
            hasOwnSemicolon = false;
            hasOwnSemicolonInBracket = false;
            hasSlotZone = false;
            hasBracketedFixedDateAfterElement = false;
            hasRangeAfterFixedDate = false;
            hasRangeBetweenFixedDates = false;
            extents.clear();
            sb.setLength(0);
            sb.append('[');
            // a duration of DURATIONS that a scenario takes, or -1
            int forcedDuration = -1;
            final String listTime;
            final int scenario = rnd.nextInt(20);
            if (scenario == 0) {
                // At a limit of 16, three minutes and the 14 of a bracketed fixed date after them: the
                // parser counts the 17 together, and the compiled form the 14 apart
                isSmallLimit = true;
                listTime = "";
                sb.append("2025-01-23T[15:00,16:00,20:30], ");
                addSlotExtent(driver, driver.parseFloorLiteral("2025-01-23T00:00:00.000000Z"), "15:00", zoneOffset, extents);
                addSlotExtent(driver, driver.parseFloorLiteral("2025-01-23T00:00:00.000000Z"), "16:00", zoneOffset, extents);
                addSlotExtent(driver, driver.parseFloorLiteral("2025-01-23T00:00:00.000000Z"), "20:30", zoneOffset, extents);
                appendElement(rnd, listTime, false, 9);
            } else if (scenario == 1) {
                // At a limit of 16, the 24 seconds at the hours of today, which today holds
                isSmallLimit = true;
                listTime = "";
                hasFixedDate = true;
                final String todayText = nowText.substring(0, 10);
                sb.append("$today, ").append(todayText).append("T[00..23]:00:00");
                final long today = driver.startOfDay(now, 0);
                addDays(today, 1, null);
                for (int hour = 0; hour < 24; hour++) {
                    addSlotExtent(driver, today, (hour < 10 ? "0" : "") + hour + ":00:00", zoneOffset, extents);
                }
                hasBracketedFixedDateAfterElement = true;
            } else if (scenario == 2) {
                // At a limit of 16, the minute at 15:00 of a fixed date and of the 21 days of a range,
                // which stay apart, past the limit after a day of the range
                isSmallLimit = true;
                listTime = "T15:00";
                hasFixedDate = true;
                sb.append("2025-01-24, $today-20d..$today");
                addDays(driver.parseFloorLiteral("2025-01-24T00:00:00.000000Z"), 1, "15:00");
                addDays(driver.startOfDay(now, 0) - driver.fromDays(20), 21, "15:00");
            } else if (scenario == 3) {
                // At a limit of 16, the minutes of three fixed dates, 18 that XNYS trades on, each 30
                // seconds longer, past the limit at the end
                isSmallLimit = true;
                listTime = "";
                calendar = "XNYS";
                zone = "";
                zoneOffset = 0;
                isModelled = true;
                hasFixedDate = true;
                forcedDuration = 0;
                sb.append("2025-01-24T[14..20]:[00,30], 2025-01-23T[15:00,16:00,20:30], 2025-01-27T[15:00,16:00]");
                final long january23 = driver.parseFloorLiteral("2025-01-23T00:00:00.000000Z");
                for (int hour = 14; hour <= 20; hour++) {
                    addSlotExtent(driver, january23 + driver.fromDays(1), hour + ":00", 0, extents);
                    addSlotExtent(driver, january23 + driver.fromDays(1), hour + ":30", 0, extents);
                }
                for (String slot : new String[]{"15:00", "16:00", "20:30"}) {
                    addSlotExtent(driver, january23, slot, 0, extents);
                }
                for (String slot : new String[]{"15:00", "16:00"}) {
                    addSlotExtent(driver, january23 + driver.fromDays(4), slot, 0, extents);
                }
                hasBracketedFixedDateAfterElement = true;
            } else {
                // the time part of the list, for whole days only
                listTime = rnd.nextInt(6) == 0 ? "T15:00" : "";
                for (int i = 0, n = 1 + rnd.nextInt(4); i < n; i++) {
                    if (i > 0) {
                        sb.append(", ");
                    }
                    appendElement(rnd, listTime, i == 0, -1);
                }
            }
            sb.append(']').append(listTime).append(zone).append('#').append(calendar);
            slotZoneCount += hasSlotZone ? 1 : 0;
            slotZoneUnderListZoneCount += hasSlotZone && !zone.isEmpty() ? 1 : 0;
            // the duration of the list, which a list with a fixed date with a ';' of its own mostly goes without
            final int durationKind = rnd.nextInt(12);
            isDurationModelled = false;
            durationUnits = 0;
            if (forcedDuration >= 0 || durationKind < 11 && !(hasOwnSemicolon && rnd.nextInt(4) != 0)) {
                final String duration;
                if (forcedDuration >= 0 || durationKind < 8) {
                    final int i = forcedDuration >= 0 ? forcedDuration : rnd.nextInt(DURATIONS.length);
                    duration = DURATIONS[i];
                    durationUnits = driver.fromSeconds(DURATION_SECONDS[i]);
                    isDurationModelled = true;
                    emptyDurationCount += duration.isEmpty() ? 1 : 0;
                    zeroDurationCount += !duration.isEmpty() && DURATION_SECONDS[i] == 0 ? 1 : 0;
                    negativeDurationCount += DURATION_SECONDS[i] < 0 ? 1 : 0;
                } else if (durationKind < 10) {
                    duration = CALENDAR_UNIT_DURATIONS[rnd.nextInt(CALENDAR_UNIT_DURATIONS.length)];
                    calendarUnitDurationCount++;
                } else {
                    duration = MALFORMED_DURATIONS[rnd.nextInt(MALFORMED_DURATIONS.length)];
                    malformedDurationCount++;
                }
                sb.append(';').append(duration);
                hasListDuration = true;
            } else {
                hasListDuration = false;
            }
            text = sb.toString();
        }

        /**
         * Returns the documented semantics of the list: the own extents of its elements, united, cut by
         * the sessions of the calendar into pieces as long as the sessions hold them, each piece's end
         * extended by the duration, and merged.
         */
        private String model() {
            final LongList kept = union(intersect(union(extents), sessions(driver, calendar)));
            for (int i = 1, n = kept.size(); i < n; i += 2) {
                kept.setQuick(i, kept.getQuick(i) + durationUnits);
            }
            return intervalToString(driver, union(kept));
        }
    }
}
