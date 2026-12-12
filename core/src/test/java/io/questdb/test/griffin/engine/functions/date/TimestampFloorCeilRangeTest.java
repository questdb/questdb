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

package io.questdb.test.griffin.engine.functions.date;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.Numbers;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigInteger;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.TextStyle;
import java.time.temporal.IsoFields;
import java.time.zone.ZoneRules;
import java.util.Locale;

/**
 * Checks every floor and ceiling function over the whole long range against an oracle built from
 * {@link BigInteger} arithmetic and {@code java.time}: a floor below the smallest non-NULL value is NULL, a
 * ceiling beyond the largest value saturates at it, and the results never decrease as the input grows.
 */
public class TimestampFloorCeilRangeTest extends AbstractCairoTest {
    private static final BigInteger BIG_MAX = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigInteger BIG_MIN = BigInteger.valueOf(Long.MIN_VALUE + 1);
    private static final long MAX = Long.MAX_VALUE;
    private static final long NULL = Numbers.LONG_NULL;
    private static final long ORIGIN_2020_SECONDS = 1_577_836_800L;
    // ascending
    private static final long[] PROBES = {
            NULL + 1,
            NULL + 2,
            NULL + 808,
            -9_223_372_036_000_000_000L,
            -9_223_000_000_000_000_000L,
            -1_000_000_000_000_007L,
            -1,
            0,
            1,
            1_579_083_630_123_456L,
            1_579_083_630_123_456_789L,
            9_223_000_000_000_000_000L,
            9_223_372_036_000_000_000L,
            MAX - 808,
            MAX - 1,
            MAX
    };
    private static final String[] TRUNC_UNITS = {
            "nanosecond", "microsecond", "millisecond", "second", "minute", "hour", "day",
            "week", "month", "quarter", "year", "decade", "century", "millennium"
    };
    private static final char[] UNITS = {'n', 'U', 'T', 's', 'm', 'h', 'd', 'w', 'M', 'y'};

    @Test
    public void testLinearFillRejectsBucketBelowTimestampRange() throws Exception {
        assertMemoryLeak(() -> {
            final long first = Long.MIN_VALUE + 1;
            final long last = Long.MIN_VALUE + 60 * 86_400_000_000_000L;
            execute("CREATE TABLE ends AS (SELECT (" + first + "L)::TIMESTAMP_NS ts, 0.0 v "
                    + "UNION ALL SELECT (" + last + "L)::TIMESTAMP_NS ts, 61.0 v)");
            // September 1, 1677 falls before the first representable nanosecond.
            final String query = """
                    SELECT ts, avg(v) FROM (SELECT * FROM ends ORDER BY ts) TIMESTAMP(ts)
                    SAMPLE BY 1M FILL(LINEAR) ALIGN TO CALENDAR""";
            final String error = "SAMPLE BY FILL bucket starts below the smallest timestamp";
            assertExceptionNoLeakCheck(query + " TIME ZONE '+01:00'", 0, error);
            assertExceptionNoLeakCheck(query, 0, error);
            assertQuery("SELECT count() FROM ends").noLeakCheck().expectSize().noRandomAccess().returns("count\n2\n");
        });
    }

    @Test
    public void testCeil() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isNano : new boolean[]{false, true}) {
                prepareProbes(isNano);
                for (char unit : new char[]{'n', 'U', 'T', 's', 'm', 'h', 'd', 'w', 'M', 'y'}) {
                    assertFunction("timestamp_ceil('" + unit + "', x)", isNano, x -> ceil(x, unit, isNano));
                }
            }
        });
    }

    @Test
    public void testDateTrunc() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isNano : new boolean[]{false, true}) {
                prepareProbes(isNano);
                for (String unit : TRUNC_UNITS) {
                    assertFunction("date_trunc('" + unit + "', x)", isNano, x -> trunc(x, unit, isNano));
                }
            }
        });
    }

    @Test
    public void testFirstYearDatePartsAndText() throws Exception {
        assertFirstYear("TIMESTAMP_NS", true, 1677, 102);
        assertFirstYear("TIMESTAMP", false, -290_308, 11);
    }

    @Test
    public void testFloor() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isNano : new boolean[]{false, true}) {
                prepareProbes(isNano);
                for (char unit : UNITS) {
                    for (int stride : new int[]{1, stride(unit)}) {
                        final String spelling = stride == 1 ? String.valueOf(unit) : stride + String.valueOf(unit);
                        assertFunction("timestamp_floor('" + spelling + "', x)", isNano, x -> floorFrom(x, unit, stride, isNano, 0, false));
                    }
                }
            }
        });
    }

    @Test
    public void testFloorFixedTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isNano : new boolean[]{false, true}) {
                prepareProbes(isNano);
                final long hour = 3_600 * perSecond(isNano);
                for (char unit : UNITS) {
                    for (int stride : new int[]{1, stride(unit)}) {
                        final String spelling = stride == 1 ? String.valueOf(unit) : stride + String.valueOf(unit);
                        for (String zone : new String[]{"+01:00", "-01:00"}) {
                            final long offset = zone.charAt(0) == '+' ? hour : -hour;
                            assertFunction(
                                    "timestamp_floor('" + spelling + "', x, null, '00:00', '" + zone + "')",
                                    isNano,
                                    x -> floorAtOffset(x, offset, unit, stride, isNano, false)
                            );
                            assertFunction(
                                    "timestamp_floor_utc('" + spelling + "', x, null, '00:00', '" + zone + "')",
                                    isNano,
                                    x -> floorAtOffset(x, offset, unit, stride, isNano, true)
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testFloorFromOrigin() throws Exception {
        assertMemoryLeak(() -> {
            for (boolean isNano : new boolean[]{false, true}) {
                prepareProbes(isNano);
                final long origin = ORIGIN_2020_SECONDS * perSecond(isNano);
                for (char unit : UNITS) {
                    for (int stride : new int[]{1, stride(unit)}) {
                        final String spelling = stride == 1 ? String.valueOf(unit) : stride + String.valueOf(unit);
                        assertFunction(
                                "timestamp_floor('" + spelling + "', x, '2020-01-01T00:00:00.000000Z')",
                                isNano,
                                x -> floorFrom(x, unit, stride, isNano, origin, true)
                        );
                        // an offset moves the origin of the grid, which then clamps the values below it
                        assertFunction(
                                "timestamp_floor('" + spelling + "', x, '2020-01-01T00:00:00.000000Z', '00:00', null)",
                                isNano,
                                x -> floorFrom(x, unit, stride, isNano, origin, true)
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testFloorNamedTimeZone() throws Exception {
        assertMemoryLeak(() -> {
            final ZoneRules berlin = ZoneId.of("Europe/Berlin").getRules();
            for (boolean isNano : new boolean[]{false, true}) {
                prepareProbes(isNano);
                final long perSecond = perSecond(isNano);
                for (char unit : new char[]{'n', 'U', 'T', 's', 'm', 'h'}) {
                    for (int stride : new int[]{1, stride(unit)}) {
                        final String spelling = stride == 1 ? String.valueOf(unit) : stride + String.valueOf(unit);
                        // no probe lies near a transition, so the local floor shifts by the offset at the value
                        assertFunction(
                                "timestamp_floor('" + spelling + "', x, null, '00:00', 'Europe/Berlin')",
                                isNano,
                                x -> floorAtOffset(x, zoneOffset(berlin, x, perSecond), unit, stride, isNano, false)
                        );
                    }
                }
                for (char unit : UNITS) {
                    for (int stride : new int[]{1, stride(unit)}) {
                        final String spelling = stride == 1 ? String.valueOf(unit) : stride + String.valueOf(unit);
                        assertMonotonic("timestamp_floor('" + spelling + "', x, null, '00:00', 'Europe/Berlin')", isNano);
                        assertMonotonic("timestamp_floor_utc('" + spelling + "', x, null, '00:00', 'Europe/Berlin')", isNano);
                    }
                }
            }
        });
    }

    @Test
    public void testSampleByCalendarAtRangeEnds() throws Exception {
        final long micro = 1_000_000L;
        final long nano = 1_000_000_000L;
        final long minMicros = Long.MIN_VALUE + 1;
        final long maxMicros = Long.MAX_VALUE;
        // the first year of the range ends 294247-01-10 for micros and 2262-04-11 for nanos, and starts
        // -290308-12-21 for micros and 1677-09-21 for nanos, so the bucket of the smallest value starts below it
        assertSampleBy("TIMESTAMP", new long[]{dayStart(294_246, 11, 15, micro), maxMicros}, "1M", new String[]{
                dayStart(294_246, 11, 1, micro) + "\t1",
                dayStart(294_246, 12, 1, micro) + "\tnull",
                dayStart(294_247, 1, 1, micro) + "\t2"
        });
        assertSampleBy("TIMESTAMP", new long[]{minMicros, dayStart(-290_307, 2, 15, micro)}, "1M", new String[]{
                "null\t1",
                dayStart(-290_307, 2, 1, micro) + "\t2"
        });
        assertSampleBy("TIMESTAMP_NS", new long[]{dayStart(2260, 6, 1, nano), Long.MAX_VALUE}, "1y", new String[]{
                dayStart(2260, 1, 1, nano) + "\t1",
                dayStart(2261, 1, 1, nano) + "\tnull",
                dayStart(2262, 1, 1, nano) + "\t2"
        });
        assertSampleBy("TIMESTAMP_NS", new long[]{Long.MIN_VALUE + 1, dayStart(1679, 6, 1, nano)}, "1y", new String[]{
                "null\t1",
                dayStart(1679, 1, 1, nano) + "\t2"
        });
        assertSampleBy("TIMESTAMP_NS", new long[]{Long.MIN_VALUE + 1, Long.MIN_VALUE + 2 * 86_400 * nano}, "1d", new String[]{
                "null\t1",
                dayStart(1677, 9, 23, nano) + "\t2"
        });
    }

    @Test
    public void testSampleByTimeZoneAtRangeEnds() throws Exception {
        final long hour = 3_600_000_000L;
        // +05:00 moves the local time of MAX - 3h past the range, so it joins the last local hour of the range,
        // 294247-01-10T04:00 local or 294247-01-09T23:00Z; MAX - 7h reads 02:00:54 local and floors to 21:00Z
        final long lastLocalHour = Long.MAX_VALUE - Long.MAX_VALUE % hour;
        assertSampleBy("TIMESTAMP", new long[]{Long.MAX_VALUE - 7 * hour, Long.MAX_VALUE - 3 * hour}, "1h ALIGN TO CALENDAR TIME ZONE '+05:00'",
                new String[]{
                        (lastLocalHour - 7 * hour) + "\t1",
                        (lastLocalHour - 6 * hour) + "\tnull",
                        (lastLocalHour - 5 * hour) + "\t2"
                });
        // -05:00 moves the local time of MIN + 1 below the range, so its bucket is NULL; MIN + 7h reads MIN + 2h
        // local, one hour after the first local hour of the range
        final long firstLocalHour = Long.MIN_VALUE + 1 - Math.floorMod(Long.MIN_VALUE + 1, hour) + hour;
        assertSampleBy("TIMESTAMP", new long[]{Long.MIN_VALUE + 1, Long.MIN_VALUE + 7 * hour}, "1h ALIGN TO CALENDAR TIME ZONE '-05:00'",
                new String[]{
                        "null\t1",
                        (firstLocalHour + 6 * hour) + "\t2"
                });
    }

    @Test
    public void testSampleByOverRangeEnds() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ends AS (
                        SELECT x::TIMESTAMP ts, v FROM (
                            SELECT (-9_223_372_036_854_775_807L) x, 1 v UNION ALL
                            SELECT (-9_223_372_036_854_775_000L) x, 2 v UNION ALL
                            SELECT (-9_223_372_036_000_000_000L) x, 4 v UNION ALL
                            SELECT 0L x, 8 v UNION ALL
                            SELECT 9_223_372_036_854_775_000L x, 16 v UNION ALL
                            SELECT 9_223_372_036_854_775_807L x, 32 v
                        )
                    )
                    """);
            // MIN + 1 = -9223372036854775807 lies 54.775807s below the first whole minute of the range,
            // -9223372036800000000, so the floors of the two lowest values fall below the range and group as
            // NULL; -9223372036000000000 floors to -153722867267 minutes and the two highest values to
            // 153722867280 minutes
            assertQuery("""
                    SELECT ts::LONG t, s FROM (
                        SELECT ts, sum(v) s FROM (SELECT * FROM ends ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 1m
                    )
                    """)
                    .noRandomAccess()
                    .returns("""
                            t\ts
                            null\t3
                            -9223372036020000000\t4
                            0\t8
                            9223372036800000000\t48
                            """);
        });
    }

    @Test
    public void testSampleByFillAtRangeEnds() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE ends AS (
                        SELECT x::TIMESTAMP ts, v FROM (
                            SELECT 9_223_372_036_674_775_807L x, 1 v UNION ALL
                            SELECT 9_223_372_036_854_775_000L x, 2 v
                        )
                    )
                    """);
            // MAX - 180s floors to minute 153722867277 and MAX - 807 to minute 153722867280, the last whole
            // minute of the range; the fill stops there instead of stepping past the range
            assertQuery("""
                    SELECT ts::LONG t, s FROM (
                        SELECT ts, sum(v) s FROM (SELECT * FROM ends ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 1m FILL(NULL)
                    )
                    """)
                    .noRandomAccess()
                    .returns("""
                            t\ts
                            9223372036620000000\t1
                            9223372036680000000\tnull
                            9223372036740000000\tnull
                            9223372036800000000\t2
                            """);
        });
    }

    private static BigInteger big(long value) {
        return BigInteger.valueOf(value);
    }

    private static long ceil(long x, char unit, boolean isNano) {
        final long perSecond = perSecond(isNano);
        if (unit == 'n' || unit == 'U' && !isNano) {
            return x;
        }
        if (unit == 'M' || unit == 'y') {
            final LocalDateTime t = toDateTime(x, perSecond);
            final LocalDate next = unit == 'M'
                    ? LocalDate.of(t.getYear(), t.getMonthValue(), 1).plusMonths(1)
                    : LocalDate.of(t.getYear() + 1, 1, 1);
            return saturate(dayStart(next, perSecond));
        }
        final BigInteger width = big(width(unit, perSecond));
        final BigInteger origin = big(unit == 'w' ? -3 * 86_400 * perSecond : 0);
        return saturate(gridFloor(big(x), origin, width).add(width));
    }

    private static long dayStart(int year, int month, int day, long perSecond) {
        return LocalDate.of(year, month, day).toEpochDay() * 86_400 * perSecond;
    }

    private static BigInteger dayStart(LocalDate date, long perSecond) {
        return big(date.toEpochDay()).multiply(big(86_400 * perSecond));
    }

    // the floor of the n-th unit grid for unit/stride on the epoch-aligned or origin-aligned grid, as a BigInteger
    private static BigInteger exactFloor(BigInteger x, char unit, int stride, boolean isNano, long origin, boolean hasOrigin) {
        final long perSecond = perSecond(isNano);
        switch (unit) {
            case 'M', 'y' -> {
                final LocalDateTime t = toDateTime(x.longValueExact(), perSecond);
                final LocalDate base = hasOrigin ? toDateTime(origin, perSecond).toLocalDate() : LocalDate.of(1970, 1, 1);
                final long months = unit == 'M'
                        ? 12L * (t.getYear() - base.getYear()) + t.getMonthValue() - base.getMonthValue()
                        : 12L * (t.getYear() - base.getYear());
                final long step = unit == 'M' ? stride : 12L * stride;
                return dayStart(base.plusMonths(Math.floorDiv(months, step) * step), perSecond);
            }
            case 'n' -> {
                if (isNano) {
                    return gridFloor(x, big(origin), big(stride));
                }
                // a nanosecond grid on a microsecond value: floor the nanoseconds, then divide toward zero
                final BigInteger nanos = x.multiply(big(1_000));
                final BigInteger floor = nanos.subtract(nanos.subtract(big(origin).multiply(big(1_000))).mod(big(stride)));
                return floor.divide(big(1_000));
            }
            default -> {
                final long gridOrigin = hasOrigin ? origin : unit == 'w' ? -3 * 86_400 * perSecond : 0;
                return gridFloor(x, big(gridOrigin), big(width(unit, perSecond)).multiply(big(stride)));
            }
        }
    }

    // a fixed time zone offset shifts the value to local time; a local time below the long range floors to NULL,
    // one above it floors as the largest value does, and the UTC result shifts back
    private static long floorAtOffset(long x, long offset, char unit, int stride, boolean isNano, boolean isUtc) {
        final BigInteger local = big(x).add(big(offset));
        if (local.compareTo(BIG_MIN) < 0) {
            return NULL;
        }
        final long localFloor = floorFrom(local.min(BIG_MAX).longValueExact(), unit, stride, isNano, 0, false);
        if (!isUtc || localFloor == NULL) {
            return localFloor;
        }
        return saturate(big(localFloor).subtract(big(offset)));
    }

    // a value below a grid origin floors to the origin
    private static long floorFrom(long x, char unit, int stride, boolean isNano, long origin, boolean hasOrigin) {
        if (hasOrigin && x < origin) {
            return origin;
        }
        if (!hasOrigin && stride == 1 && unit == 'n' && !isNano) {
            return x;
        }
        return saturate(exactFloor(big(x), unit, stride, isNano, origin, hasOrigin));
    }

    private static BigInteger gridFloor(BigInteger x, BigInteger origin, BigInteger width) {
        return x.subtract(x.subtract(origin).mod(width));
    }

    private static long perSecond(boolean isNano) {
        return isNano ? 1_000_000_000L : 1_000_000L;
    }

    private static long saturate(BigInteger value) {
        if (value.compareTo(BIG_MIN) < 0) {
            return NULL;
        }
        return value.min(BIG_MAX).longValueExact();
    }

    private static int stride(char unit) {
        return unit == 'w' ? 3 : 5;
    }

    private static String toLiteral(long value, boolean isNano) {
        return "(" + value + "L)::" + (isNano ? "TIMESTAMP_NS" : "TIMESTAMP");
    }

    private static LocalDateTime toDateTime(long x, long perSecond) {
        return LocalDateTime.ofEpochSecond(
                Math.floorDiv(x, perSecond),
                (int) (Math.floorMod(x, perSecond) * (1_000_000_000L / perSecond)),
                ZoneOffset.UTC
        );
    }

    private static long trunc(long x, String unit, boolean isNano) {
        final long perSecond = perSecond(isNano);
        final LocalDateTime t = toDateTime(x, perSecond);
        final int year = t.getYear();
        final LocalDate start = switch (unit) {
            case "nanosecond" -> null;
            case "microsecond" -> null;
            case "millisecond" -> null;
            case "second" -> null;
            case "minute" -> null;
            case "hour" -> null;
            case "day" -> t.toLocalDate();
            case "week" -> t.toLocalDate().with(DayOfWeek.MONDAY);
            case "month" -> LocalDate.of(year, t.getMonthValue(), 1);
            case "quarter" -> LocalDate.of(year, 3 * ((t.getMonthValue() - 1) / 3) + 1, 1);
            case "year" -> LocalDate.of(year, 1, 1);
            case "decade" -> LocalDate.of(Math.floorDiv(year, 10) * 10, 1, 1);
            case "century" -> LocalDate.of(Math.floorDiv(year - 1, 100) * 100 + 1, 1, 1);
            case "millennium" -> LocalDate.of(Math.floorDiv(year - 1, 1000) * 1000 + 1, 1, 1);
            default -> throw new AssertionError(unit);
        };
        if (start != null) {
            return saturate(dayStart(start, perSecond));
        }
        final long width = switch (unit) {
            case "nanosecond" -> isNano ? 1 : 0;
            case "microsecond" -> perSecond / 1_000_000;
            case "millisecond" -> perSecond / 1_000;
            case "second" -> perSecond;
            case "minute" -> 60 * perSecond;
            default -> 3_600 * perSecond;
        };
        return width == 0 ? x : saturate(gridFloor(big(x), BigInteger.ZERO, big(width)));
    }

    private static long width(char unit, long perSecond) {
        return switch (unit) {
            case 'n' -> perSecond / 1_000_000_000L;
            case 'U' -> perSecond / 1_000_000L;
            case 'T' -> perSecond / 1_000L;
            case 's' -> perSecond;
            case 'm' -> 60 * perSecond;
            case 'h' -> 3_600 * perSecond;
            case 'd' -> 86_400 * perSecond;
            case 'w' -> 604_800 * perSecond;
            default -> throw new AssertionError(unit);
        };
    }

    private static long zoneOffset(ZoneRules rules, long x, long perSecond) {
        final Instant instant = Instant.ofEpochSecond(Math.floorDiv(x, perSecond));
        return rules.getOffset(instant).getTotalSeconds() * perSecond;
    }

    private void assertFirstYear(String type, boolean isNano, int year, int days) throws Exception {
        final long perSecond = perSecond(isNano);
        final long dayWidth = 86_400 * perSecond;
        final String fraction = isNano ? "%09d" : "%06d";
        final StringBuilder expected = new StringBuilder("ts\ts\tm\td\tdow\tdoy\tw\tiy\n");
        for (int i = 0; i < days; i++) {
            final LocalDateTime t = toDateTime(Long.MIN_VALUE + 1 + i * dayWidth, perSecond);
            Assert.assertEquals(year, t.getYear());
            final String date = String.format("%d-%02d-%02d", t.getYear(), t.getMonthValue(), t.getDayOfMonth());
            final int isoWeek = t.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR);
            final int isoYear = t.get(IsoFields.WEEK_BASED_YEAR);
            expected.append(date)
                    .append(String.format("T%02d:%02d:%02d.", t.getHour(), t.getMinute(), t.getSecond()))
                    .append(String.format(fraction, t.getNano() / (1_000_000_000L / perSecond))).append("Z\t")
                    .append(date).append(' ').append(t.getDayOfWeek().getDisplayName(TextStyle.FULL, Locale.ENGLISH))
                    .append(' ').append(t.getDayOfYear()).append(String.format(" %02d ", isoWeek)).append(isoYear).append('\t')
                    .append(t.getMonthValue()).append('\t')
                    .append(t.getDayOfMonth()).append('\t')
                    .append(t.getDayOfWeek().getValue()).append('\t')
                    .append(t.getDayOfYear()).append('\t')
                    .append(isoWeek).append('\t')
                    .append(isoYear).append('\n');
        }
        assertQuery("SELECT ts, to_str(ts, 'yyyy-MM-dd EE D ww YYYY') s, month(ts) m, day(ts) d, day_of_week(ts) dow, "
                + "extract(doy FROM ts) doy, week_of_year(ts) w, extract(isoyear FROM ts) iy "
                + "FROM (SELECT (-9_223_372_036_854_775_807L + (x - 1) * " + dayWidth + "L)::" + type + " ts FROM long_sequence(" + days + "))")
                .expectSize()
                .returns(expected);
    }

    private void assertFunction(String expression, boolean isNano, Oracle oracle) throws Exception {
        final long[] expected = new long[PROBES.length];
        for (int i = 0; i < PROBES.length; i++) {
            expected[i] = oracle.apply(PROBES[i]);
            if (i > 0 && expected[i] != NULL && expected[i] < expected[i - 1]) {
                Assert.fail("the oracle of " + expression + " decreases at " + PROBES[i]);
            }
        }
        // column
        final long[] actual = readColumn("SELECT " + expression + " FROM probes");
        for (int i = 0; i < PROBES.length; i++) {
            Assert.assertEquals(expression + " of column value " + PROBES[i] + ", nano: " + isNano, expected[i], actual[i]);
        }
        // constant
        for (int i = 0; i < PROBES.length; i++) {
            final String sql = "SELECT " + expression.replace("x", toLiteral(PROBES[i], isNano));
            Assert.assertEquals(sql, expected[i], readColumn(sql)[0]);
        }
        // bind variable
        final String sql = "SELECT " + expression.replace("x", "$1");
        for (int i = 0; i < PROBES.length; i++) {
            bindVariableService.clear();
            if (isNano) {
                bindVariableService.setTimestampNano(0, PROBES[i]);
            } else {
                bindVariableService.setTimestamp(0, PROBES[i]);
            }
            Assert.assertEquals(sql + " bound to " + PROBES[i], expected[i], readColumn(sql)[0]);
        }
        bindVariableService.clear();
    }

    private void assertMonotonic(String expression, boolean isNano) throws Exception {
        final long[] actual = readColumn("SELECT " + expression + " FROM probes");
        for (int i = 1; i < actual.length; i++) {
            if (actual[i] < actual[i - 1]) {
                Assert.fail(expression + ", nano: " + isNano + " decreases from " + actual[i - 1] + " to " + actual[i] + " at " + PROBES[i]);
            }
        }
    }

    private void assertSampleBy(String type, long[] values, String sampleBy, String[] filledRows) throws Exception {
        assertMemoryLeak(() -> {
            execute("DROP TABLE IF EXISTS ends");
            execute("CREATE TABLE ends AS (SELECT (" + values[0] + "L)::" + type + " ts, 1 v UNION ALL SELECT (" + values[1] + "L)::" + type + " ts, 2 v)");
            final StringBuilder filled = new StringBuilder("t\ts\n");
            final StringBuilder unfilled = new StringBuilder("t\ts\n");
            for (String row : filledRows) {
                filled.append(row).append('\n');
                if (!row.endsWith("\tnull")) {
                    unfilled.append(row).append('\n');
                }
            }
            final String query = "SELECT ts::LONG t, s FROM (SELECT ts, sum(v) s FROM (SELECT * FROM ends ORDER BY ts) TIMESTAMP(ts) SAMPLE BY " + sampleBy;
            assertQuery(query + ")").noLeakCheck().noRandomAccess().returns(unfilled);
            final String fillQuery = query.replace(" ALIGN", " FILL(NULL) ALIGN") + (sampleBy.contains("ALIGN") ? ")" : " FILL(NULL))");
            if (filledRows[0].startsWith("null")) {
                // a filled grid has no place for a bucket that starts below the range
                assertExceptionNoLeakCheck(fillQuery, 0, "SAMPLE BY FILL bucket starts below the smallest timestamp");
            } else {
                assertQuery(fillQuery).noLeakCheck().noRandomAccess().returns(filled);
            }
        });
    }

    private void prepareProbes(boolean isNano) throws Exception {
        execute("DROP TABLE IF EXISTS probes");
        execute("CREATE TABLE probes (x " + (isNano ? "TIMESTAMP_NS" : "TIMESTAMP") + ")");
        final StringBuilder insert = new StringBuilder("INSERT INTO probes VALUES ");
        for (int i = 0; i < PROBES.length; i++) {
            insert.append(i > 0 ? ", (" : "(").append(toLiteral(PROBES[i], isNano)).append(')');
        }
        execute(insert);
    }

    private long[] readColumn(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final long[] values = new long[PROBES.length];
            final Record record = cursor.getRecord();
            int i = 0;
            while (cursor.hasNext()) {
                values[i++] = record.getTimestamp(0);
            }
            return values;
        }
    }

    @FunctionalInterface
    private interface Oracle {
        long apply(long x);
    }
}
