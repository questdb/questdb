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

package io.questdb.test.std.datetime.microtime;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.math.BigInteger;
import java.time.LocalDate;

import static io.questdb.cairo.PartitionBy.getPartitionDirFormatMethod;
import static io.questdb.std.datetime.DateLocaleFactory.EN_LOCALE;
import static io.questdb.std.datetime.TimeZoneRuleFactory.RESOLUTION_MICROS;
import static io.questdb.std.datetime.microtime.MicrosFormatUtils.parseHTTP;

public class MicrosTest {
    private final StringSink sink = new StringSink();

    @Before
    public void setUp() {
        sink.clear();
    }

    @Test
    public void testAddDaysPrevEpoch() {
        long micros = MicrosFormatUtils.parseTimestamp("1888-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addDays(micros, 24));
        TestUtils.assertEquals("1888-06-05T23:45:51.045045Z", sink);
    }

    @Test
    public void testAddMonths() {
        long micros = MicrosFormatUtils.parseTimestamp("2008-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addMonths(micros, -10));
        TestUtils.assertEquals("2007-07-12T23:45:51.045045Z", sink);
    }

    @Test
    public void testAddMonthsPrevEpoch() {
        long micros = MicrosFormatUtils.parseTimestamp("1888-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addMonths(micros, -10));
        TestUtils.assertEquals("1887-07-12T23:45:51.045045Z", sink);
    }

    @Test
    public void testAddYears() {
        long micros = MicrosFormatUtils.parseTimestamp("1988-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addYears(micros, 10));
        TestUtils.assertEquals("1998-05-12T23:45:51.045045Z", sink);
    }

    @Test
    public void testAddYears3() {
        long micros = MicrosFormatUtils.parseTimestamp("2014-01-01T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addYears(micros, 1));
        TestUtils.assertEquals("2015-01-01T00:00:00.000000Z", sink);
    }

    @Test
    public void testAddYearsLeapFeb29Forward() {
        // Feb 29 in leap year + 1y clamps to Feb 28 in non-leap year
        long micros = MicrosFormatUtils.parseTimestamp("2024-02-29T12:30:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addYears(micros, 1));
        TestUtils.assertEquals("2025-02-28T12:30:00.000000Z", sink);
    }

    @Test
    public void testAddYearsLeapFeb29Backward() {
        // Feb 29 in leap year - 1y clamps to Feb 28 in non-leap year
        long micros = MicrosFormatUtils.parseTimestamp("2024-02-29T12:30:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addYears(micros, -1));
        TestUtils.assertEquals("2023-02-28T12:30:00.000000Z", sink);
    }

    @Test
    public void testAddYearsNonLeapToLeap() {
        long micros = MicrosFormatUtils.parseTimestamp("2015-01-01T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addYears(micros, 1));
        TestUtils.assertEquals("2016-01-01T00:00:00.000000Z", sink);
    }

    @Test
    public void testAddYearsPrevEpoch() {
        long micros = MicrosFormatUtils.parseTimestamp("1888-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addYears(micros, 10));
        TestUtils.assertEquals("1898-05-12T23:45:51.045045Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1888-05-12T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.addYears(micros, 5));
        TestUtils.assertEquals("1893-05-12T00:00:00.000000Z", sink);
    }

    @Test
    public void testCeilDD() {
        long micros = MicrosFormatUtils.parseTimestamp("2008-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilDD(micros));
        TestUtils.assertEquals("2008-05-13T00:00:00.000000Z", sink);
    }

    @Test
    public void testCeilDDPrevEpoch() {
        long micros = MicrosFormatUtils.parseTimestamp("1888-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilDD(micros));
        TestUtils.assertEquals("1888-05-13T00:00:00.000000Z", sink);
    }

    @Test
    public void testCeilDDExtremeAndNegativeBoundaries() {
        final long firstBoundary = Math.floorDiv(Long.MIN_VALUE, Micros.DAY_MICROS) * Micros.DAY_MICROS + Micros.DAY_MICROS;
        final long topBucket = (Long.MAX_VALUE / Micros.DAY_MICROS) * Micros.DAY_MICROS;
        final long[] inputs = {
                Long.MIN_VALUE + 1,
                Long.MIN_VALUE + 2,
                firstBoundary - 1,
                firstBoundary,
                firstBoundary + 1,
                -9_223_371_259_704_000_000L, // -292277 * AVG_YEAR_MICROS
                -9_223_371_259_703_999_999L,
                -9_223_371_158_400_000_001L, // -290308-12-31T23:59:59.999999Z
                -9_223_371_158_400_000_000L, // -290307-01-01T00:00:00Z
                -157_766_400_000_001L,       // 1964-12-31T23:59:59.999999Z
                -Micros.DAY_MICROS - 1,
                -Micros.DAY_MICROS,
                -1,
                0,
                1,
                Micros.DAY_MICROS - 1,
                Micros.DAY_MICROS,
                Micros.YEAR_10000 - 1,
                topBucket - 1,
                topBucket,
                Long.MAX_VALUE
        };
        for (long x : inputs) {
            final long expected = (Math.floorDiv(x, Micros.DAY_MICROS) + 1) * Micros.DAY_MICROS;
            final long actual = Micros.ceilDD(x);
            Assert.assertEquals("ceilDD(" + x + ")", expected, actual);
            if (x < topBucket) {
                Assert.assertEquals("day boundary for " + x, 0, Math.floorMod(actual, Micros.DAY_MICROS));
            }
        }
    }

    @Test
    public void testGetYearExhaustiveBoundaries() {
        for (int y = -290_308; y <= 294_247; y++) {
            final long epochDay = LocalDate.of(y, 1, 1).toEpochDay();
            final long ys = epochDay * Micros.DAY_MICROS;
            if (y > -290_308) {
                Assert.assertEquals("end of " + (y - 1), y - 1, Micros.getYear(ys - 1));
                Assert.assertEquals("start of " + y, y, Micros.getYear(ys));
            }
            final long approx = (y - 1970L) * Micros.AVG_YEAR_MICROS;
            for (long delta : new long[]{-1, 0, 1}) {
                final long ts = approx + delta;
                if (ts <= Long.MIN_VALUE || ts == Long.MAX_VALUE) {
                    continue;
                }
                final int expected = LocalDate.ofEpochDay(Math.floorDiv(ts, Micros.DAY_MICROS)).getYear();
                Assert.assertEquals("approx " + ts, expected, Micros.getYear(ts));
            }
        }
        Assert.assertEquals(-290_308, Micros.getYear(Long.MIN_VALUE + 1));
        Assert.assertEquals(294_247, Micros.getYear(Long.MAX_VALUE));
    }

    @Test
    public void testMinYearCalendarAndFormat() throws NumericException {
        // Long.MIN_VALUE + 1 is -290308-12-21T19:59:05.224193Z (year -290308 is a leap year).
        final long minPlus1 = Long.MIN_VALUE + 1;
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, minPlus1);
        TestUtils.assertEquals("-290308-12-21T19:59:05.224193Z", sink);
        Assert.assertEquals(-290_308, Micros.getYear(minPlus1));
        Assert.assertEquals(12, Micros.getMonthOfYear(minPlus1));
        Assert.assertEquals(21, Micros.getDayOfMonth(minPlus1, -290_308, 12, true));
        Assert.assertEquals(356, Micros.getDayOfYear(minPlus1));
        Assert.assertEquals(356, Micros.getDoy(minPlus1));

        final long dec22 = LocalDate.of(-290_308, 12, 22).toEpochDay() * Micros.DAY_MICROS;
        final long nextJan22 = LocalDate.of(-290_307, 1, 22).toEpochDay() * Micros.DAY_MICROS;
        final long nextDec22 = LocalDate.of(-290_307, 12, 22).toEpochDay() * Micros.DAY_MICROS;
        Assert.assertEquals(dec22, Micros.toMicros(-290_308, 12, 22));
        Assert.assertEquals(dec22, Micros.toMicros(-290_308, true, 12, 22));
        Assert.assertEquals(dec22, Micros.toMicros(-290_308, true, 22, 12, 0, 0, 0, 0, 0));
        Assert.assertEquals(dec22, Micros.addYears(nextDec22, -1));
        Assert.assertEquals(nextDec22, Micros.addYears(dec22, 1));
        Assert.assertEquals(Long.MIN_VALUE, Micros.addYears(dec22, -1));
        Assert.assertEquals(Long.MIN_VALUE, Micros.addYears(LocalDate.of(-290_307, 12, 21).toEpochDay() * Micros.DAY_MICROS, -1));
        Assert.assertEquals(dec22, Micros.addMonths(nextJan22, -1));
        Assert.assertEquals(nextJan22, Micros.addMonths(dec22, 1));
        Assert.assertEquals(Long.MIN_VALUE, Micros.addMonths(dec22, -1));
        Assert.assertEquals(Long.MIN_VALUE, Micros.addMonths(dec22, -12));
        Assert.assertEquals(Long.MIN_VALUE, Micros.addMonths(dec22, Integer.MIN_VALUE));
        final long jun15 = MicrosFormatUtils.parseTimestamp("1970-06-15T12:00:00.000000Z");
        final long maxMonthTarget = Micros.toMicros(
                1970 + (int) Math.floorDiv(5L + Integer.MAX_VALUE, 12),
                Math.floorMod(5L + Integer.MAX_VALUE, 12) + 1,
                15
        ) + 12 * Micros.HOUR_MICROS;
        Assert.assertNotEquals(Long.MIN_VALUE, maxMonthTarget);
        Assert.assertEquals(maxMonthTarget, Micros.addMonths(jun15, Integer.MAX_VALUE));
        Assert.assertEquals(1, Micros.getMonthsBetween(dec22, nextJan22));

        final long nextYearStart = Micros.yearMicros(-290_307, false);
        Assert.assertEquals(nextYearStart, Micros.ceilMM(minPlus1));
        Assert.assertEquals(nextYearStart, Micros.ceilYYYY(minPlus1));
        // Dec 1 of -290308 is below Long.MIN_VALUE, so floorMM/floorQuarter/floorYYYY clamp to LONG_NULL;
        // representable negative and positive timestamps floor to exact starts.
        final long nextMay15 = LocalDate.of(-290_307, 5, 15).toEpochDay() * Micros.DAY_MICROS;
        final long nextMay01 = LocalDate.of(-290_307, 5, 1).toEpochDay() * Micros.DAY_MICROS;
        final long nextApr01 = LocalDate.of(-290_307, 4, 1).toEpochDay() * Micros.DAY_MICROS;
        final long nextFeb15 = LocalDate.of(-290_307, 2, 15).toEpochDay() * Micros.DAY_MICROS;
        final long pos2024 = MicrosFormatUtils.parseTimestamp("2024-05-15T12:00:00.000000Z");
        final long posMay01 = MicrosFormatUtils.parseTimestamp("2024-05-01T00:00:00.000000Z");
        final long posApr01 = MicrosFormatUtils.parseTimestamp("2024-04-01T00:00:00.000000Z");
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorMM(minPlus1));
        Assert.assertEquals(nextMay01, Micros.floorMM(nextMay15));
        Assert.assertEquals(posMay01, Micros.floorMM(pos2024));
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorMM(minPlus1, 3));
        Assert.assertEquals(nextYearStart, Micros.floorMM(nextFeb15, 3));
        Assert.assertEquals(nextApr01, Micros.floorMM(nextMay15, 3));
        Assert.assertEquals(posApr01, Micros.floorMM(pos2024, 3));
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorQuarter(minPlus1));
        Assert.assertEquals(nextApr01, Micros.floorQuarter(nextMay15));
        Assert.assertEquals(posApr01, Micros.floorQuarter(pos2024));
        Assert.assertEquals(dec22, Micros.floorMM(nextJan22 - 1, 1, dec22));
        Assert.assertEquals(nextJan22, Micros.floorMM(nextJan22, 1, dec22));
        Assert.assertEquals(dec22, Micros.floorYYYY(nextDec22 - 1, 1, dec22));
        Assert.assertEquals(nextDec22, Micros.floorYYYY(nextDec22 + Micros.DAY_MICROS, 1, dec22));
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorYYYY(minPlus1));
        Assert.assertEquals(Long.MIN_VALUE, Micros.yearMicros(-290_308, true));
        // Multi-wrap years (e.g. -600_000 wraps modulo 2^64 back to negative) must also clamp to Long.MIN_VALUE.
        Assert.assertEquals(Long.MIN_VALUE, Micros.yearMicros(-600_000, true));
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorYYYY(-1L, 600_000));
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorYYYY(-1L, Integer.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorMM(-1L, 7_200_000));
        Assert.assertEquals(Long.MIN_VALUE, Micros.floorMM(-1L, Integer.MAX_VALUE));

        // toMicrosClamped() saturates out-of-range dates and offsets while preserving representable boundary instants.
        Assert.assertEquals(Long.MIN_VALUE, Micros.toMicrosClamped(Long.MIN_VALUE, 1, 1, 0));
        Assert.assertEquals(Long.MIN_VALUE, Micros.toMicrosClamped(-290_309, 12, 31, Micros.HOUR_MICROS));
        Assert.assertEquals(Long.MIN_VALUE, Micros.toMicrosClamped(-290_308, 1, 1, 0));
        Assert.assertEquals(Long.MIN_VALUE, Micros.toMicrosClamped(-290_308, 12, 21, 19 * Micros.HOUR_MICROS));
        Assert.assertEquals(
                LocalDate.of(-290_308, 12, 21).toEpochDay() * Micros.DAY_MICROS + 20 * Micros.HOUR_MICROS,
                Micros.toMicrosClamped(-290_308, 12, 21, 20 * Micros.HOUR_MICROS)
        );
        Assert.assertEquals(dec22 - Micros.HOUR_MICROS, Micros.toMicrosClamped(-290_308, 12, 22, -Micros.HOUR_MICROS));
        Assert.assertEquals(Long.MIN_VALUE, Micros.toMicrosClamped(-290_308, 12, 22, -Micros.DAY_MICROS));
        Assert.assertEquals(
                MicrosFormatUtils.parseTimestamp("2023-02-28T01:00:00.000000Z"),
                Micros.toMicrosClamped(2023, 2, 29, Micros.HOUR_MICROS)
        );
        Assert.assertEquals(
                MicrosFormatUtils.parseTimestamp("2024-02-29T01:00:00.000000Z"),
                Micros.toMicrosClamped(2024, 2, 29, Micros.HOUR_MICROS)
        );
        final long maxJan10 = LocalDate.of(294_247, 1, 10).toEpochDay() * Micros.DAY_MICROS;
        Assert.assertEquals(maxJan10 + 4 * Micros.HOUR_MICROS, Micros.toMicrosClamped(294_247, 1, 10, 4 * Micros.HOUR_MICROS));
        Assert.assertEquals(maxJan10 + 3 * Micros.HOUR_MICROS, Micros.toMicrosClamped(294_247, 1, 11, -21 * Micros.HOUR_MICROS));
        Assert.assertEquals(Long.MAX_VALUE, Micros.toMicrosClamped(294_247, 1, 10, 5 * Micros.HOUR_MICROS));
        Assert.assertEquals(Long.MAX_VALUE, Micros.toMicrosClamped(294_247, 1, 11, 0));
        Assert.assertEquals(Long.MAX_VALUE, Micros.toMicrosClamped(294_248, 1, 1, -Micros.HOUR_MICROS));
        Assert.assertEquals(Long.MAX_VALUE, Micros.toMicrosClamped(Long.MAX_VALUE, 1, 1, 0));
    }

    @Test
    public void testCeilHH() {
        final long micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.789789Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilHH(micros));
        TestUtils.assertEquals("2021-09-09T23:00:00.000000Z", sink);
    }

    @Test
    public void testCeilMI() {
        final long micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.108872Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilMI(micros));
        TestUtils.assertEquals("2021-09-09T22:45:00.000000Z", sink);
    }

    @Test
    public void testCeilMM() {
        long micros = MicrosFormatUtils.parseTimestamp("2008-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilMM(micros));
        TestUtils.assertEquals("2008-06-01T00:00:00.000000Z", sink);
    }

    @Test
    public void testCeilMS() {
        final long micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.108872Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilMS(micros));
        TestUtils.assertEquals("2021-09-09T22:44:56.109000Z", sink);
    }

    @Test
    public void testCeilSS() {
        final long micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.789789Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilSS(micros));
        TestUtils.assertEquals("2021-09-09T22:44:57.000000Z", sink);
    }

    @Test
    public void testCeilWW() {
        long micros = MicrosFormatUtils.parseTimestamp("2024-01-02T23:59:59.999999Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilWW(micros));
        TestUtils.assertEquals("2024-01-08T00:00:00.000000Z", sink);
    }

    @Test
    public void testCeilYYYY() {
        long micros = MicrosFormatUtils.parseTimestamp("2008-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.ceilYYYY(micros));
        TestUtils.assertEquals("2009-01-01T00:00:00.000000Z", sink);
    }

    @Test
    public void testDayOfWeek() {
        long micros = MicrosFormatUtils.parseTimestamp("1893-03-19T17:16:30.192Z");
        Assert.assertEquals(7, Micros.getDayOfWeek(micros));
        Assert.assertEquals(1, Micros.getDayOfWeekSundayFirst(micros));
        micros = MicrosFormatUtils.parseTimestamp("2017-04-09T17:16:30.192Z");
        Assert.assertEquals(7, Micros.getDayOfWeek(micros));
        Assert.assertEquals(1, Micros.getDayOfWeekSundayFirst(micros));
    }

    @Test
    public void testDayOfYear() {
        long micros = MicrosFormatUtils.parseTimestamp("2020-01-01T17:16:30.192Z");
        Assert.assertEquals(1, Micros.getDayOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2019-03-10T07:16:30.192Z");
        Assert.assertEquals(69, Micros.getDayOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2020-03-10T07:16:30.192Z");
        Assert.assertEquals(70, Micros.getDayOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("1893-03-19T17:16:30.192Z");
        Assert.assertEquals(78, Micros.getDayOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2020-12-31T12:00:00.000Z");
        Assert.assertEquals(366, Micros.getDayOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2021-12-31T12:00:00.000Z");
        Assert.assertEquals(365, Micros.getDayOfYear(micros));
    }

    @Test
    public void testDaysBetween() {
        Assert.assertEquals(
                41168,
                Micros.getDaysBetween(
                        MicrosFormatUtils.parseTimestamp("1904-11-05T23:45:41.045Z"),
                        MicrosFormatUtils.parseTimestamp("2017-07-24T23:45:31.045Z")
                )
        );
        Assert.assertEquals(
                41169,
                Micros.getDaysBetween(
                        MicrosFormatUtils.parseTimestamp("1904-11-05T23:45:41.045Z"),
                        MicrosFormatUtils.parseTimestamp("2017-07-24T23:45:51.045Z")
                )
        );
    }

    @Test
    public void testFloorDD() {
        testFloorDD("1969-12-31T23:59:59.999999Z", "1969-12-31T00:00:00.000000Z");
        testFloorDD("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorDD("1969-01-01T12:13:14.567567Z", "1969-01-01T00:00:00.000000Z");
        testFloorDD("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorDD("2008-05-12T23:45:51.045045Z", "2008-05-12T00:00:00.000000Z");
        testFloorDD("2025-09-03T23:59:59.999999Z", "2025-09-03T00:00:00.000000Z");
    }

    @Test
    public void testFloorHH() {
        testFloorHH("1969-12-31T23:59:59.999999Z", "1969-12-31T23:00:00.000000Z");
        testFloorHH("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorHH("1969-01-01T12:13:14.567567Z", "1969-01-01T12:00:00.000000Z");
        testFloorHH("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorHH("2008-05-12T23:45:51.045045Z", "2008-05-12T23:00:00.000000Z");
        testFloorHH("2025-09-03T23:59:59.999999Z", "2025-09-03T23:00:00.000000Z");
    }

    @Test
    public void testFloorMC() {
        testFloorMC("1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:59.999999Z");
        testFloorMC("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorMC("1969-01-01T12:13:14.567567Z", "1969-01-01T12:13:14.567567Z");
        testFloorMC("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorMC("2008-05-12T23:45:51.045045Z", "2008-05-12T23:45:51.045045Z");
        testFloorMC("2025-09-03T23:59:59.999999Z", "2025-09-03T23:59:59.999999Z");
    }

    @Test
    public void testFloorMCEpoch() {
        long micros = MicrosFormatUtils.parseTimestamp("1969-12-31T23:59:59.999999Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMC(micros, 3));
        TestUtils.assertEquals("1969-12-31T23:59:59.999997Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("2001-12-31T23:59:59.999999Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMC(micros, 10));
        TestUtils.assertEquals("2001-12-31T23:59:59.999990Z", sink);
    }

    @Test
    public void testFloorMI() {
        testFloorMI("1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:00.000000Z");
        testFloorMI("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorMI("1969-01-01T12:13:14.567567Z", "1969-01-01T12:13:00.000000Z");
        testFloorMI("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorMI("2008-05-12T23:45:51.045045Z", "2008-05-12T23:45:00.000000Z");
        testFloorMI("2025-09-03T23:59:59.999999Z", "2025-09-03T23:59:00.000000Z");
    }

    @Test
    public void testFloorMM() {
        testFloorMM("1961-01-12T23:45:51.123123Z", "1961-01-01T00:00:00.000000Z");
        testFloorMM("1969-01-12T23:45:51.123123Z", "1969-01-01T00:00:00.000000Z");
        testFloorMM("1969-06-15T01:01:00.345345Z", "1969-06-01T00:00:00.000000Z");
        testFloorMM("1970-01-12T23:45:51.123123Z", "1970-01-01T00:00:00.000000Z");
        testFloorMM("1970-02-12T23:45:51.045045Z", "1970-02-01T00:00:00.000000Z");
        testFloorMM("1970-11-12T23:45:51.123123Z", "1970-11-01T00:00:00.000000Z");
        testFloorMM("2008-05-12T23:45:51.045045Z", "2008-05-01T00:00:00.000000Z");
        testFloorMM("2022-02-22T20:18:30.283283Z", "2022-02-01T00:00:00.000000Z");
    }

    @Test
    public void testFloorMMEpoch() {
        long micros = MicrosFormatUtils.parseTimestamp("1969-10-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 2));
        TestUtils.assertEquals("1969-09-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1969-11-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 3));
        TestUtils.assertEquals("1969-10-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1969-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 5));
        TestUtils.assertEquals("1969-03-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1970-10-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 3));
        TestUtils.assertEquals("1970-10-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1970-11-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 2));
        TestUtils.assertEquals("1970-11-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1970-02-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 3));
        TestUtils.assertEquals("1970-01-01T00:00:00.000000Z", sink);
    }

    @Test
    public void testFloorMMWithOffsetNearLongMax() {
        // Long.MAX_VALUE is 294247-01-10T04:00:54.775807Z. The bucket in the value's month would start after
        // Long.MAX_VALUE, and its start must not wrap around into the result.
        final long offset = MicrosFormatUtils.parseTimestamp("2024-01-15T00:00:00.000000Z");
        Assert.assertEquals(Micros.toMicros(294_246, 12, 15), Micros.floorMM(Long.MAX_VALUE, 1, offset));
        Assert.assertEquals(Micros.toMicros(294_246, 10, 15), Micros.floorMM(Long.MAX_VALUE, 3, offset));
    }

    @Test
    public void testFloorMMWithOffsetOnLastDayOfMonth() {
        // Regression test for #7798. Buckets start on the offset's day, or on the last day of shorter months. A value
        // after the start of such a bucket, but earlier in its month than the offset in its own, used to go into the
        // previous bucket.
        final long offset = MicrosFormatUtils.parseTimestamp("1969-12-31T23:00:00.000000Z");
        assertFloorMM("2024-04-30T23:00:00.000000Z", "2024-04-30T23:45:00.000000Z", 1, offset);
        assertFloorMM("2024-03-31T23:00:00.000000Z", "2024-04-30T22:59:59.999999Z", 1, offset);
        assertFloorMM("2024-02-29T23:00:00.000000Z", "2024-02-29T23:30:00.000000Z", 1, offset);
        assertFloorMM("2025-02-28T23:00:00.000000Z", "2025-03-01T00:00:00.000000Z", 1, offset);
        assertFloorMM("2024-03-31T23:00:00.000000Z", "2024-06-30T22:00:00.000000Z", 3, offset);
        assertFloorMM("2024-06-30T23:00:00.000000Z", "2024-06-30T23:00:00.000000Z", 3, offset);

        final long from = MicrosFormatUtils.parseTimestamp("2024-01-31T00:00:00.000000Z");
        assertFloorMM("2024-04-30T00:00:00.000000Z", "2024-04-30T12:00:00.000000Z", 1, from);
        assertFloorMM("2024-03-31T00:00:00.000000Z", "2024-04-29T23:59:59.999999Z", 1, from);
        assertFloorMM("2024-01-31T00:00:00.000000Z", "2024-01-31T00:00:00.000000Z", 1, from);
        // a value before the offset goes into the first bucket
        assertFloorMM("2024-01-31T00:00:00.000000Z", "2024-01-15T00:00:00.000000Z", 1, from);
    }

    @Test
    public void testFloorMMWithOffsetStaysOnGrid() {
        // The value's bucket must start at or before the value, on the grid that addMonths() steps from the offset,
        // and the next bucket on that grid must start after the value
        final String[] offsets = {
                "1969-12-31T23:00:00.000000Z",
                "1970-01-01T10:00:00.000000Z",
                "2000-01-29T00:00:00.000000Z",
                "2000-01-30T12:00:00.000000Z",
                "2000-03-31T23:59:59.999999Z",
                "2000-08-15T06:00:00.000000Z",
        };
        final int[] strides = {1, 2, 3, 5, 12};
        final long hi = MicrosFormatUtils.parseTimestamp("2010-01-01T00:00:00.000000Z");
        final long step = 3 * Micros.HOUR_MICROS + 17 * Micros.MINUTE_MICROS + 13;
        for (String offsetStr : offsets) {
            final long offset = MicrosFormatUtils.parseTimestamp(offsetStr);
            for (int stride : strides) {
                for (long value = offset; value < hi; value += step) {
                    final long floor = Micros.floorMM(value, stride, offset);
                    Assert.assertTrue(floor <= value);
                    final int months = (int) (monthIndex(floor) - monthIndex(offset));
                    Assert.assertEquals(0, months % stride);
                    Assert.assertEquals(Micros.addMonths(offset, months), floor);
                    Assert.assertTrue(value < Micros.addMonths(offset, months + stride));
                }
            }
        }
    }

    @Test
    public void testFloorFixedUnitsNegativeOffsetOverflow() {
        final long x2026 = 1_775_951_236_854_775L; // 2026-04-11T23:47:16.854775Z
        final long[] offsets = {x2026 - Long.MAX_VALUE, Long.MIN_VALUE + 1};
        final char[] units = {'d', 'h', 'm', 's', 'T', 'U'};
        final long[] unitMicros = {
                Micros.DAY_MICROS,
                Micros.HOUR_MICROS,
                Micros.MINUTE_MICROS,
                Micros.SECOND_MICROS,
                Micros.MILLI_MICROS,
                1L
        };
        final int[] strides = {1, 3, 10};

        for (long offset : offsets) {
            final long crossover = Long.MAX_VALUE + offset;
            final BigInteger bigOffset = BigInteger.valueOf(offset);
            for (int u = 0; u < units.length; u++) {
                final char unit = units[u];
                for (int stride : strides) {
                    final long width = stride * unitMicros[u];
                    final BigInteger bigWidth = BigInteger.valueOf(width);
                    final long[] probes = {
                            offset == Long.MIN_VALUE + 1 ? Long.MIN_VALUE + 1 : offset - 1,
                            offset,
                            offset + 1,
                            crossover - 1,
                            crossover,
                            crossover + 1,
                            crossover <= Long.MAX_VALUE - width ? crossover + width : Long.MAX_VALUE,
                            Long.MAX_VALUE
                    };
                    for (long ts : probes) {
                        final long expected = ts < offset
                                ? offset
                                : ts - BigInteger.valueOf(ts).subtract(bigOffset).mod(bigWidth).longValueExact();
                        final long actual = switch (unit) {
                            case 'd' -> Micros.floorDD(ts, stride, offset);
                            case 'h' -> Micros.floorHH(ts, stride, offset);
                            case 'm' -> Micros.floorMI(ts, stride, offset);
                            case 's' -> Micros.floorSS(ts, stride, offset);
                            case 'T' -> Micros.floorMS(ts, stride, offset);
                            case 'U' -> Micros.floorMC(ts, stride, offset);
                            default -> throw new AssertionError("unexpected unit: " + unit);
                        };
                        Assert.assertEquals(
                                "unit=" + stride + unit + ", offset=" + offset + ", ts=" + ts,
                                expected,
                                actual
                        );
                    }
                }
            }
        }
    }

    @Test
    public void testFloorMS() {
        testFloorMS("1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:59.999000Z");
        testFloorMS("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorMS("1969-01-01T12:13:14.567567Z", "1969-01-01T12:13:14.567000Z");
        testFloorMS("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorMS("2008-05-12T23:45:51.045045Z", "2008-05-12T23:45:51.045000Z");
        testFloorMS("2025-09-03T23:59:59.999999Z", "2025-09-03T23:59:59.999000Z");
    }

    @Test
    public void testFloorNS() {
        testFloorNS("1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:59.999999Z");
        testFloorNS("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorNS("1969-01-01T12:13:14.567567Z", "1969-01-01T12:13:14.567567Z");
        testFloorNS("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorNS("2008-05-12T23:45:51.045045Z", "2008-05-12T23:45:51.045045Z");
        testFloorNS("2025-09-03T23:59:59.999999Z", "2025-09-03T23:59:59.999999Z");
    }

    @Test
    public void testFloorNSEpoch() {
        long micros = MicrosFormatUtils.parseTimestamp("1969-12-31T23:59:59.999999Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorNS(micros, 3000));
        TestUtils.assertEquals("1969-12-31T23:59:59.999997Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("2001-12-31T23:59:59.999999Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorNS(micros, 10000));
        TestUtils.assertEquals("2001-12-31T23:59:59.999990Z", sink);
    }

    @Test
    public void testFloorNSWithOffset() {
        final long offset = 900_000_000L;
        // A whole-microsecond stride falls on the same grid as its microsecond form.
        for (long micros = offset; micros < offset + 100; micros++) {
            Assert.assertEquals(offset + (micros - offset) / 7 * 7, Micros.floorNS(micros, 7000, offset));
        }
        // Buckets of 2.5 microseconds that start at the offset of 3 microseconds: 3, 5.5, 8 and 10.5.
        Assert.assertEquals(3, Micros.floorNS(3, 2500, 3));
        Assert.assertEquals(3, Micros.floorNS(5, 2500, 3));
        Assert.assertEquals(5, Micros.floorNS(6, 2500, 3));
        Assert.assertEquals(8, Micros.floorNS(10, 2500, 3));
        Assert.assertEquals(10, Micros.floorNS(11, 2500, 3));
        // A timestamp below the offset floors to the offset.
        Assert.assertEquals(3, Micros.floorNS(2, 2500, 3));
        Assert.assertEquals(offset, Micros.floorNS(-1, 7000, offset));
    }

    @Test
    public void testFloorSS() {
        testFloorSS("1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:59.000000Z");
        testFloorSS("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorSS("1969-01-01T12:13:14.567567Z", "1969-01-01T12:13:14.000000Z");
        testFloorSS("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorSS("2008-05-12T23:45:51.045045Z", "2008-05-12T23:45:51.000000Z");
        testFloorSS("2025-09-03T23:59:59.999999Z", "2025-09-03T23:59:59.000000Z");
    }

    @Test
    public void testFloorWW() {
        testFloorWW("1969-01-01T00:00:00.000000Z", "1968-12-30T00:00:00.000000Z");
        testFloorWW("1970-01-01T00:00:00.000000Z", "1969-12-29T00:00:00.000000Z");
        testFloorWW("2025-01-02T23:59:59.999999Z", "2024-12-30T00:00:00.000000Z");
        testFloorWW("2025-09-01T00:00:00.000000Z", "2025-09-01T00:00:00.000000Z");
        testFloorWW("2025-09-02T13:59:59.999999Z", "2025-09-01T00:00:00.000000Z");
    }

    @Test
    public void testFloorWithStride() {
        //postgresql: SELECT date_bin('2 weeks', '2021-09-09 22:44:56.784123Z', '1970-01-01 00:00:00.000000');
        sink.clear();
        long micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.784123Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorWW(micros, 2));
        TestUtils.assertEquals("2021-08-30T00:00:00.000000Z", sink); // -3 days adjustment
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.784123Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorDD(micros, 12));
        TestUtils.assertEquals("2021-09-06T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.784123Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorHH(micros, 5));
        TestUtils.assertEquals("2021-09-09T19:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.784123Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMI(micros, 73));
        TestUtils.assertEquals("2021-09-09T22:18:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.789Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorSS(micros, 40));
        TestUtils.assertEquals("2021-09-09T22:44:40.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("2021-09-09T22:44:56.784123Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMS(micros, 225));
        TestUtils.assertEquals("2021-09-09T22:44:56.625000Z", sink);
    }

    @Test
    public void testFloorYYYY() {
        testFloorYYYY("1969-01-01T00:00:00.000000Z", "1969-01-01T00:00:00.000000Z");
        testFloorYYYY("1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testFloorYYYY("2008-05-12T23:45:51.045045Z", "2008-01-01T00:00:00.000000Z");
        testFloorYYYY("2025-12-31T23:59:59.999999Z", "2025-01-01T00:00:00.000000Z");
    }

    @Test
    public void testFloorYYYYEpoch() {
        long micros;
        micros = MicrosFormatUtils.parseTimestamp("1968-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros, 3));
        TestUtils.assertEquals("1967-01-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1975-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros, 3));
        TestUtils.assertEquals("1973-01-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1975-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros, 3));
        TestUtils.assertEquals("1973-01-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1970-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros, 3));
        TestUtils.assertEquals("1970-01-01T00:00:00.000000Z", sink);
        sink.clear();
        micros = MicrosFormatUtils.parseTimestamp("1967-05-12T23:45:51.045045Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros, 3));
        TestUtils.assertEquals("1967-01-01T00:00:00.000000Z", sink);
    }

    @Test
    public void testFloorYYYYWithOffsetNearLongMax() {
        // same as testFloorMMWithOffsetNearLongMax(), for years
        final long offset = MicrosFormatUtils.parseTimestamp("2024-06-01T00:00:00.000000Z");
        Assert.assertEquals(Micros.toMicros(294_246, 6, 1), Micros.floorYYYY(Long.MAX_VALUE, 1, offset));
        Assert.assertEquals(Micros.toMicros(294_245, 6, 1), Micros.floorYYYY(Long.MAX_VALUE, 3, offset));
    }

    @Test
    public void testFloorYYYYWithOffsetOnLeapDay() {
        // same as testFloorMMWithOffsetOnLastDayOfMonth(), for a Feb 29 offset and a non-leap year
        final long offset = MicrosFormatUtils.parseTimestamp("2024-02-29T00:00:00.000000Z");
        assertFloorYYYY("2025-02-28T00:00:00.000000Z", "2025-02-28T12:00:00.000000Z", 1, offset);
        assertFloorYYYY("2024-02-29T00:00:00.000000Z", "2025-02-27T23:59:59.999999Z", 1, offset);
        assertFloorYYYY("2028-02-29T00:00:00.000000Z", "2028-02-29T00:00:00.000000Z", 1, offset);
        assertFloorYYYY("2027-02-28T00:00:00.000000Z", "2028-02-28T23:59:59.999999Z", 1, offset);
        assertFloorYYYY("2026-02-28T00:00:00.000000Z", "2026-02-28T00:00:00.000000Z", 2, offset);
        assertFloorYYYY("2024-02-29T00:00:00.000000Z", "2026-02-27T00:00:00.000000Z", 2, offset);
    }

    @Test
    public void testFormatDateTime() {
        assertTrue("2014-11-30T12:34:55.332Z");
        assertTrue("2008-03-15T11:22:30.500Z");
        assertTrue("1917-10-01T11:22:30.500Z");
        assertTrue("0900-01-01T01:02:00.005Z");
    }

    @Test
    public void testFormatNanosTz() {
        final long micros = MicrosFormatUtils.parseDateTime("2008-05-10T12:31:02.008998991+01:00");
        MicrosFormatUtils.USEC_UTC_FORMAT.format(micros, DateLocaleFactory.INSTANCE.getLocale("en"), null, sink);
        TestUtils.assertEquals("2008-05-10T11:31:02.008998", sink);
    }

    @Test
    public void testFormatNanosZ() {
        final long micros = MicrosFormatUtils.parseDateTime("2008-05-10T12:31:02.008998991Z");
        MicrosFormatUtils.USEC_UTC_FORMAT.format(micros, DateLocaleFactory.INSTANCE.getLocale("en"), null, sink);
        TestUtils.assertEquals("2008-05-10T12:31:02.008998", sink);
    }

    @Test
    public void testGetDayOfTheWeekOfEndOfYear() {
        Assert.assertEquals(0, Micros.getDayOfTheWeekOfEndOfYear(2017));
        Assert.assertEquals(1, Micros.getDayOfTheWeekOfEndOfYear(1984));
        Assert.assertEquals(2, Micros.getDayOfTheWeekOfEndOfYear(2019));
        Assert.assertEquals(3, Micros.getDayOfTheWeekOfEndOfYear(2014));
        Assert.assertEquals(4, Micros.getDayOfTheWeekOfEndOfYear(2020));
        Assert.assertEquals(5, Micros.getDayOfTheWeekOfEndOfYear(2021));
        Assert.assertEquals(6, Micros.getDayOfTheWeekOfEndOfYear(1994));
    }

    @Test
    public void testGetIsoYearDayOffset() {
        Assert.assertEquals(-3, CommonUtils.getIsoYearDayOffset(2015));
        Assert.assertEquals(3, CommonUtils.getIsoYearDayOffset(2016));
        Assert.assertEquals(1, CommonUtils.getIsoYearDayOffset(2017));
        Assert.assertEquals(0, CommonUtils.getIsoYearDayOffset(2018));
        Assert.assertEquals(-1, CommonUtils.getIsoYearDayOffset(2019));
        Assert.assertEquals(-2, CommonUtils.getIsoYearDayOffset(2020));
        Assert.assertEquals(3, CommonUtils.getIsoYearDayOffset(2021));
        Assert.assertEquals(2, CommonUtils.getIsoYearDayOffset(2022));
    }

    @Test
    public void testGetWeek() {
        long micros = MicrosFormatUtils.parseTimestamp("2017-12-31T13:32:12.531Z");
        Assert.assertEquals(52, Micros.getWeek(micros));
        micros = MicrosFormatUtils.parseTimestamp("2018-01-01T03:32:12.531Z");
        Assert.assertEquals(1, Micros.getWeek(micros));
        micros = MicrosFormatUtils.parseTimestamp("2020-12-20T13:32:12.531Z");
        Assert.assertEquals(51, Micros.getWeek(micros));
        micros = MicrosFormatUtils.parseTimestamp("2020-12-23T13:32:12.531Z");
        Assert.assertEquals(52, Micros.getWeek(micros));
        micros = MicrosFormatUtils.parseTimestamp("2021-01-01T13:32:12.531Z");
        Assert.assertEquals(53, Micros.getWeek(micros));
        micros = MicrosFormatUtils.parseTimestamp("2021-01-04T13:32:12.531Z");
        Assert.assertEquals(1, Micros.getWeek(micros));
        micros = MicrosFormatUtils.parseTimestamp("2022-01-09T13:32:12.531Z");
        Assert.assertEquals(1, Micros.getWeek(micros));
        micros = MicrosFormatUtils.parseTimestamp("2022-01-10T13:32:12.531Z");
        Assert.assertEquals(2, Micros.getWeek(micros));
    }

    @Test
    public void testGetWeeks() {
        Assert.assertEquals(52, CommonUtils.getWeeks(2017));
        Assert.assertEquals(52, CommonUtils.getWeeks(2021));
        Assert.assertEquals(53, CommonUtils.getWeeks(2020));
    }

    @Test
    public void testMonthsBetween() {
        // a < b, same year
        Assert.assertEquals(
                2,
                Micros.getMonthsBetween(
                        MicrosFormatUtils.parseTimestamp("2014-05-12T23:45:51.045Z"),
                        MicrosFormatUtils.parseTimestamp("2014-07-15T23:45:51.045Z")
                )
        );

        // a > b, same year
        Assert.assertEquals(
                2,
                Micros.getMonthsBetween(
                        MicrosFormatUtils.parseTimestamp("2014-07-15T23:45:51.045Z"),
                        MicrosFormatUtils.parseTimestamp("2014-05-12T23:45:51.045Z")
                )
        );

        // a < b, different year
        Assert.assertEquals(
                26,
                Micros.getMonthsBetween(
                        MicrosFormatUtils.parseTimestamp("2014-05-12T23:45:51.045Z"),
                        MicrosFormatUtils.parseTimestamp("2016-07-15T23:45:51.045Z")
                )
        );

        // a < b, same year, a has higher residuals
        Assert.assertEquals(
                1,
                Micros.getMonthsBetween(
                        MicrosFormatUtils.parseTimestamp("2014-05-12T23:45:51.045Z"),
                        MicrosFormatUtils.parseTimestamp("2014-07-03T23:45:51.045Z")
                )
        );

        // a < b, a before epoch, a has higher residuals
        Assert.assertEquals(
                109 * 12 + 1,
                Micros.getMonthsBetween(
                        MicrosFormatUtils.parseTimestamp("1905-05-12T23:45:51.045Z"),
                        MicrosFormatUtils.parseTimestamp("2014-07-03T23:45:51.045Z")
                )
        );
    }

    @Test
    public void testNExtOrSameDow3() {
        // thursday
        long micros = MicrosFormatUtils.parseTimestamp("2017-04-06T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.nextOrSameDayOfWeek(micros, 4));
        TestUtils.assertEquals("2017-04-06T00:00:00.000000Z", sink);
    }

    @Test
    public void testNextDSTFixed() throws NumericException {
        String tz = "GMT";
        TimeZoneRules rules = EN_LOCALE.getZoneRules(
                Numbers.decodeLowInt(EN_LOCALE.matchZone(tz, 0, tz.length())),
                RESOLUTION_MICROS
        );

        final long ts = rules.getNextDST(MicrosFormatUtils.parseTimestamp("2021-02-10T01:00:00.000000Z"));
        Assert.assertEquals(Long.MAX_VALUE, ts);
    }

    @Test
    public void testNextDSTHistory() throws NumericException {
        String tz = "Europe/Berlin";
        TimeZoneRules rules = EN_LOCALE.getZoneRules(
                Numbers.decodeLowInt(EN_LOCALE.matchZone(tz, 0, tz.length())),
                RESOLUTION_MICROS
        );

        final long ts = rules.getNextDST(MicrosFormatUtils.parseTimestamp("1991-09-20T01:00:00.000000Z"));
        Assert.assertEquals("1991-09-29T01:00:00.000Z", Micros.toString(ts));
    }

    @Test
    public void testNextDSTHistoryLast() throws NumericException {
        String tz = "Europe/Berlin";
        TimeZoneRules rules = EN_LOCALE.getZoneRules(
                Numbers.decodeLowInt(EN_LOCALE.matchZone(tz, 0, tz.length())),
                RESOLUTION_MICROS
        );

        final long ts = rules.getNextDST(MicrosFormatUtils.parseTimestamp("1997-10-26T01:00:00.000000Z"));
        Assert.assertEquals("1998-03-29T01:00:00.000Z", Micros.toString(ts));
    }

    @Test
    public void testNextDSTRulesAfterFirst() throws NumericException {
        String tz = "Europe/Berlin";
        TimeZoneRules rules = EN_LOCALE.getZoneRules(
                Numbers.decodeLowInt(EN_LOCALE.matchZone(tz, 0, tz.length())),
                RESOLUTION_MICROS
        );

        final long ts = rules.getNextDST(MicrosFormatUtils.parseTimestamp("2021-07-03T01:00:00.000000Z"));
        Assert.assertEquals("2021-10-31T01:00:00.000Z", Micros.toString(ts));
    }

    @Test
    public void testNextDSTRulesAfterLast() throws NumericException {
        String tz = "Europe/Berlin";
        TimeZoneRules rules = EN_LOCALE.getZoneRules(
                Numbers.decodeLowInt(EN_LOCALE.matchZone(tz, 0, tz.length())),
                RESOLUTION_MICROS
        );

        final long ts = rules.getNextDST(MicrosFormatUtils.parseTimestamp("2021-10-31T01:00:00.000000Z"));
        Assert.assertEquals("2022-03-27T01:00:00.000Z", Micros.toString(ts));
    }

    @Test
    public void testNextDSTRulesBeforeFirst() throws NumericException {
        String tz = "Europe/Berlin";
        TimeZoneRules rules = EN_LOCALE.getZoneRules(
                Numbers.decodeLowInt(EN_LOCALE.matchZone(tz, 0, tz.length())),
                RESOLUTION_MICROS
        );

        final long ts = rules.getNextDST(MicrosFormatUtils.parseTimestamp("2021-02-10T01:00:00.000000Z"));
        Assert.assertEquals("2021-03-28T01:00:00.000Z", Micros.toString(ts));
    }

    @Test
    public void testNextOrSameDow1() {
        // thursday
        long micros = MicrosFormatUtils.parseTimestamp("2017-04-06T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.nextOrSameDayOfWeek(micros, 3));
        TestUtils.assertEquals("2017-04-12T00:00:00.000000Z", sink);
    }

    @Test
    public void testNextOrSameDow2() {
        // thursday
        long micros = MicrosFormatUtils.parseTimestamp("2017-04-06T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.nextOrSameDayOfWeek(micros, 6));
        TestUtils.assertEquals("2017-04-08T00:00:00.000000Z", sink);
    }

    @Test
    public void testOverflowDate() {
        Assert.assertEquals("6477-07-27T03:15:50.400Z", Micros.toString(142245170150400000L));
    }

    @Test
    public void testParseBadISODate() {
        expectExceptionDateTime("201");
        expectExceptionDateTime("2014-");
        expectExceptionDateTime("2014-0");
        expectExceptionDateTime("2014-03-");
        expectExceptionDateTime("2014-03-1");
        expectExceptionDateTime("2014-03-10T0");
        expectExceptionDateTime("2014-03-10T01-");
        expectExceptionDateTime("2014-03-10T01:1");
        expectExceptionDateTime("2014-03-10T01:19");
        expectExceptionDateTime("2014-03-10T01:19:");
        expectExceptionDateTime("2014-03-10T01:19:28.");
        expectExceptionDateTime("2014-03-10T01:19:28.2");
        expectExceptionDateTime("2014-03-10T01:19:28.255K");
    }

    @Test
    public void testParseDateTime() {
        String date = "2008-02-29T10:54:01.010Z";
        MicrosFormatUtils.appendDateTime(sink, MicrosFormatUtils.parseTimestamp(date));
        TestUtils.assertEquals(date, sink);
    }

    @Test
    public void testParseDateTimePrevEpoch() {
        String date = "1812-02-29T10:54:01.010Z";
        MicrosFormatUtils.appendDateTime(sink, MicrosFormatUtils.parseTimestamp(date));
        TestUtils.assertEquals(date, sink);
    }

    @Test
    public void testParseHttp() throws NumericException {
        Assert.assertEquals(1744545248000000L, parseHTTP("Sun, 13 Apr 2025 11:54:08 GMT"));
        Assert.assertEquals(1744545248000000L, parseHTTP("Sun, 13-Apr-2025 11:54:08 GMT"));
        Assert.assertEquals(1741375399000000L, parseHTTP("Fri, 07 Mar 2025 19:23:19 GMT"));
        Assert.assertEquals(1741375399000000L, parseHTTP("Fri, 07-Mar-2025 19:23:19 GMT"));
        Assert.assertEquals(1741375399000000L, parseHTTP("Fri, 7 Mar 2025 19:23:19 GMT"));
        Assert.assertEquals(1741375399000000L, parseHTTP("Fri, 7-Mar-2025 19:23:19 GMT"));
        // HTTP 1.0 format with 2-digit year
        Assert.assertEquals(1760975876000000L, parseHTTP("Mon, 20-Oct-25 15:57:56 GMT"));
        Assert.assertEquals(1744545248000000L, parseHTTP("Sun, 13-Apr-25 11:54:08 GMT"));
        // ANSI C asctime format
        Assert.assertEquals(1760975876000000L, parseHTTP("Mon Oct 20 15:57:56 2025"));
        Assert.assertEquals(1744545248000000L, parseHTTP("Sun Apr 13 11:54:08 2025"));
        Assert.assertEquals(784111777000000L, parseHTTP("Sun Nov  6 08:49:37 1994"));
    }

    @Test
    public void testParseTimestampNotNullLocale() {
        try {
            // we deliberately mangle timezone so that function begins to rely on locale to resolve text
            MicrosFormatUtils.parseTimestamp("2020-01-10T15:00:01.000143Zz");
            Assert.fail();
        } catch (NumericException ignored) {
        }
    }

    @Test
    public void testParseWW() throws NumericException {
        DateFormat byWeek = getPartitionDirFormatMethod(ColumnType.TIMESTAMP, PartitionBy.WEEK);
        try {
            byWeek.parse("2020-W00", EN_LOCALE);
            Assert.fail("ISO Week 00 is invalid");
        } catch (NumericException ignore) {
        }

        try {
            byWeek.parse("2020-W54", EN_LOCALE);
            Assert.fail();
        } catch (NumericException ignore) {
        }

        Assert.assertEquals("2019-12-30T00:00:00.000Z", Micros.toString(byWeek.parse("2020-W01", EN_LOCALE)));
        Assert.assertEquals("2020-12-28T00:00:00.000Z", Micros.toString(byWeek.parse("2020-W53", EN_LOCALE)));
        Assert.assertEquals("2021-01-04T00:00:00.000Z", Micros.toString(byWeek.parse("2021-W01", EN_LOCALE)));

        try {
            byWeek.parse("2019-W53", EN_LOCALE);
            Assert.fail("2019 has 52 ISO weeks");
        } catch (NumericException ignore) {
        }

        Assert.assertEquals("2019-12-30T00:00:00.000Z", Micros.toString(byWeek.parse("2020-W01", EN_LOCALE)));
        Assert.assertEquals("2014-12-22T00:00:00.000Z", Micros.toString(byWeek.parse("2014-W52", EN_LOCALE)));
        Assert.assertEquals("2015-12-28T00:00:00.000Z", Micros.toString(byWeek.parse("2015-W53", EN_LOCALE)));
    }

    @Test(expected = NumericException.class)
    public void testParseWrongDay() {
        MicrosFormatUtils.parseTimestamp("2013-09-31T00:00:00.000Z");
    }

    @Test(expected = NumericException.class)
    public void testParseWrongHour() {
        MicrosFormatUtils.parseTimestamp("2013-09-30T25:00:00.000Z");
    }

    @Test(expected = NumericException.class)
    public void testParseWrongMicros() {
        MicrosFormatUtils.parseTimestamp("2013-09-30T22:04:34.1024091Z");
    }

    @Test(expected = NumericException.class)
    public void testParseWrongMinute() {
        MicrosFormatUtils.parseTimestamp("2013-09-30T22:61:00.000Z");
    }

    @Test(expected = NumericException.class)
    public void testParseWrongMonth() {
        MicrosFormatUtils.parseTimestamp("2013-00-12T00:00:00.000Z");
    }

    @Test(expected = NumericException.class)
    public void testParseWrongSecond() {
        MicrosFormatUtils.parseTimestamp("2013-09-30T22:04:60.000Z");
    }

    @Test
    public void testPreviousOrSameDow1() {
        // thursday
        long micros = MicrosFormatUtils.parseTimestamp("2017-04-06T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.previousOrSameDayOfWeek(micros, 3));
        TestUtils.assertEquals("2017-04-05T00:00:00.000000Z", sink);
    }

    @Test
    public void testPreviousOrSameDow2() {
        // thursday
        long micros = MicrosFormatUtils.parseTimestamp("2017-04-06T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.previousOrSameDayOfWeek(micros, 6));
        TestUtils.assertEquals("2017-04-01T00:00:00.000000Z", sink);
    }

    @Test
    public void testPreviousOrSameDow3() {
        // thursday
        long micros = MicrosFormatUtils.parseTimestamp("2017-04-06T00:00:00.000000Z");
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.previousOrSameDayOfWeek(micros, 4));
        TestUtils.assertEquals("2017-04-06T00:00:00.000000Z", sink);
    }

    @Test(expected = NumericException.class)
    public void testToTimezoneInvalidTimezoneName() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        Micros.toTimezone(micros, locale, "Somewhere");
    }

    @Test
    public void testToTimezoneWithHours() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        long offsetMicros = Micros.toTimezone(micros, locale, "+03:45");
        TestUtils.assertEquals("2019-12-10T13:45:00.000Z", Micros.toString(offsetMicros));
    }

    @Test
    public void testToTimezoneWithHoursInString() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        long offsetMicros = Micros.toTimezone(micros, locale, "hello +03:45 there", 6, 12);
        TestUtils.assertEquals("2019-12-10T13:45:00.000Z", Micros.toString(offsetMicros));
    }

    @Test
    public void testToTimezoneWithTimezoneName() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        long offsetMicros = Micros.toTimezone(micros, locale, "Europe/Prague");
        TestUtils.assertEquals("2019-12-10T11:00:00.000Z", Micros.toString(offsetMicros));
    }

    @Test(expected = NumericException.class)
    public void testToUTCInvalidTimezoneName() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        Micros.toUTC(micros, locale, "Somewhere");
    }

    @Test
    public void testToUTCWithHours() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        long offsetMicros = Micros.toUTC(micros, locale, "+03:45");
        TestUtils.assertEquals("2019-12-10T06:15:00.000Z", Micros.toString(offsetMicros));
    }

    @Test
    public void testToUTCWithHoursInString() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        long offsetMicros = Micros.toUTC(micros, locale, "hello +03:45 there", 6, 12);
        TestUtils.assertEquals("2019-12-10T06:15:00.000Z", Micros.toString(offsetMicros));
    }

    @Test
    public void testToUTCWithTimezoneName() throws NumericException {
        DateLocale locale = DateLocaleFactory.INSTANCE.getLocale("en");
        long micros = MicrosFormatUtils.parseTimestamp("2019-12-10T10:00:00.000000Z");
        long offsetMicros = Micros.toUTC(micros, locale, "Europe/Prague");
        TestUtils.assertEquals("2019-12-10T09:00:00.000Z", Micros.toString(offsetMicros));
    }

    @Test
    public void testWeekOfMonth() {
        long micros = MicrosFormatUtils.parseTimestamp("2020-01-01T17:16:30.192Z");
        Assert.assertEquals(1, Micros.getWeekOfMonth(micros));
        micros = MicrosFormatUtils.parseTimestamp("2019-03-10T07:16:30.192Z");
        Assert.assertEquals(2, Micros.getWeekOfMonth(micros));
        micros = MicrosFormatUtils.parseTimestamp("2020-12-31T12:00:00.000Z");
        Assert.assertEquals(5, Micros.getWeekOfMonth(micros));
        micros = MicrosFormatUtils.parseTimestamp("2021-12-31T12:00:00.000Z");
        Assert.assertEquals(5, Micros.getWeekOfMonth(micros));
    }

    @Test
    public void testWeekOfYear() {
        long micros = MicrosFormatUtils.parseTimestamp("2020-01-01T17:16:30.192Z");
        Assert.assertEquals(1, Micros.getWeekOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2019-03-10T07:16:30.192Z");
        Assert.assertEquals(10, Micros.getWeekOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2020-03-10T07:16:30.192Z");
        Assert.assertEquals(11, Micros.getWeekOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("1893-03-19T17:16:30.192Z");
        Assert.assertEquals(12, Micros.getWeekOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2020-12-31T12:00:00.000Z");
        Assert.assertEquals(53, Micros.getWeekOfYear(micros));
        micros = MicrosFormatUtils.parseTimestamp("2021-12-31T12:00:00.000Z");
        Assert.assertEquals(53, Micros.getWeekOfYear(micros));
    }

    @Test
    public void testYearsBetween() {
        Assert.assertEquals(
                112,
                Micros.getYearsBetween(
                        MicrosFormatUtils.parseTimestamp("1904-11-05T23:45:41.045Z"),
                        MicrosFormatUtils.parseTimestamp("2017-07-24T23:45:31.045Z")
                )
        );

        Assert.assertEquals(
                113,
                Micros.getYearsBetween(
                        MicrosFormatUtils.parseTimestamp("1904-11-05T23:45:41.045Z"),
                        MicrosFormatUtils.parseTimestamp("2017-12-24T23:45:51.045Z")
                )
        );
    }

    @Test
    public void testYearsBetween2() throws NumericException {
        long micros1 = MicrosFormatUtils.parseTimestamp("2020-04-24T01:49:12.005Z");
        long micros2 = MicrosFormatUtils.parseTimestamp("2025-04-24T01:49:12.005Z");
        Assert.assertEquals(5, Micros.getYearsBetween(micros1, micros2));
        Assert.assertEquals(5, Micros.getYearsBetween(micros2, micros1));
    }

    @Test
    public void testYearsBetween3() throws NumericException {
        long micros1 = MicrosFormatUtils.parseTimestamp("2020-04-24T01:49:12.005Z");
        long micros2 = MicrosFormatUtils.parseTimestamp("2024-04-24T01:49:12.005Z");
        Assert.assertEquals(4, Micros.getYearsBetween(micros1, micros2));
        Assert.assertEquals(4, Micros.getYearsBetween(micros2, micros1));
    }

    private static void assertFloorMM(String expected, String value, int stride, long offset) {
        Assert.assertEquals(
                MicrosFormatUtils.parseTimestamp(expected),
                Micros.floorMM(MicrosFormatUtils.parseTimestamp(value), stride, offset)
        );
    }

    private static void assertFloorYYYY(String expected, String value, int stride, long offset) {
        Assert.assertEquals(
                MicrosFormatUtils.parseTimestamp(expected),
                Micros.floorYYYY(MicrosFormatUtils.parseTimestamp(value), stride, offset)
        );
    }

    private static long monthIndex(long micros) {
        final int y = Micros.getYear(micros);
        return 12L * y + Micros.getMonthOfYear(micros, y, CommonUtils.isLeapYear(y)) - 1;
    }

    private void assertTrue(String date) throws NumericException {
        MicrosFormatUtils.appendDateTime(sink, MicrosFormatUtils.parseTimestamp(date));
        TestUtils.assertEquals(date, sink);
        sink.clear();
    }

    private void expectExceptionDateTime(String s) {
        try {
            MicrosFormatUtils.parseTimestamp(s);
            Assert.fail("Expected exception");
        } catch (NumericException ignore) {
        }
    }

    private void testFloorDD(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorDD(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorDD(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorDD(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorHH(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorHH(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorHH(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorHH(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorMC(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMC(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMC(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMC(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorMI(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMI(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMI(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMI(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorMM(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMM(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorMS(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMS(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMS(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorMS(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorNS(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorNS(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorNS(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorNS(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorSS(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorSS(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorSS(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorSS(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorWW(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorWW(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorWW(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorWW(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }

    private void testFloorYYYY(String timestamp, String expected) {
        sink.clear();
        final long micros = MicrosFormatUtils.parseTimestamp(timestamp);
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros, 1));
        TestUtils.assertEquals(expected, sink);
        sink.clear();
        MicrosFormatUtils.appendDateTimeUSec(sink, Micros.floorYYYY(micros, 1, 0));
        TestUtils.assertEquals(expected, sink);
    }
}
