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

package io.questdb.test.cairo;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cutlass.line.tcp.LineTcpParser;
import io.questdb.griffin.model.IntervalOperation;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;

public class NanoTimestampDriverTest extends AbstractCairoTest {
    TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_NANO);

    @Test
    public void testFromChronosUnit() {
        Assert.assertEquals(1_000, driver.from(1000, ChronoUnit.NANOS));
        Assert.assertEquals(1_000, driver.from(1, ChronoUnit.MICROS));
        Assert.assertEquals(1000_000, driver.from(1, ChronoUnit.MILLIS));
        Assert.assertEquals(1_000_000_000, driver.from(1, ChronoUnit.SECONDS));

        Assert.assertEquals(60 * 1000 * 1000 * 1000L, driver.from(1, ChronoUnit.MINUTES));
        Assert.assertEquals(Long.MAX_VALUE, driver.from(Long.MAX_VALUE, ChronoUnit.NANOS));

        Assert.assertEquals(driver.from(1, ChronoUnit.HOURS), driver.from(60, ChronoUnit.MINUTES));
        Assert.assertEquals(0, driver.from(0, ChronoUnit.NANOS));
        Assert.assertEquals(0, driver.from(0, ChronoUnit.MICROS));
        Assert.assertEquals(0, driver.from(0, ChronoUnit.MILLIS));
        Assert.assertEquals(0, driver.from(0, ChronoUnit.SECONDS));
        Assert.assertEquals(0, driver.from(0, ChronoUnit.MINUTES));

        // nanos values remain unchanged
        Assert.assertEquals(123456789L, driver.from(123456789L, ChronoUnit.NANOS));
        Assert.assertEquals(123456789001L, driver.from(123456789001L, ChronoUnit.NANOS));
        try {
            driver.from(Long.MAX_VALUE, ChronoUnit.SECONDS);
            Assert.fail();
        } catch (ArithmeticException e) {
            Assert.assertTrue(e.getMessage().contains("long overflow"));
        }
    }

    @Test
    public void testFromTimestampUnit() {
        Assert.assertEquals(Numbers.LONG_NULL, driver.from(LineTcpParser.NULL_TIMESTAMP, CommonUtils.TIMESTAMP_UNIT_NANOS));
        Assert.assertEquals(56799L, driver.from(56799, CommonUtils.TIMESTAMP_UNIT_NANOS));
        Assert.assertEquals(56799_000L, driver.from(56799, CommonUtils.TIMESTAMP_UNIT_MICROS));
        Assert.assertEquals(56799_000_000L, driver.from(56799, CommonUtils.TIMESTAMP_UNIT_MILLIS));
        Assert.assertEquals(60_000_000_000L, driver.from(60, CommonUtils.TIMESTAMP_UNIT_SECONDS));
        Assert.assertEquals(3600_000_000_000L, driver.from(60, CommonUtils.TIMESTAMP_UNIT_MINUTES));
        Assert.assertEquals(86400_000_000_000L, driver.from(24, CommonUtils.TIMESTAMP_UNIT_HOURS));
        try {
            driver.from(123456, (byte) 100);
            Assert.fail("Expected UnsupportedOperationException");
        } catch (UnsupportedOperationException expected) {
        }
        try {
            driver.from(123456789000L, CommonUtils.TIMESTAMP_UNIT_MINUTES);
            Assert.fail("Expected ArithmeticException");
        } catch (ArithmeticException e) {
            TestUtils.assertContains(e.getMessage(), "long overflow");
        }
    }

    @Test
    public void testImplicitCast() {
        Assert.assertEquals(Numbers.LONG_NULL, driver.implicitCast(null));
        long expected2020_01_01 = 1577836800000000000L; // 2020-01-01T00:00:00Z in nanos
        Assert.assertEquals(expected2020_01_01, driver.implicitCast("2020-01-01T00:00:00Z"));
        Assert.assertEquals(expected2020_01_01, driver.implicitCast("2020-01-01T00:00:00Z", ColumnType.STRING));
        Assert.assertEquals(expected2020_01_01, driver.implicitCast("2020-01-01T00:00:00.000Z", ColumnType.STRING));
        Assert.assertEquals(1577836800123456000L, driver.implicitCast("2020-01-01T00:00:00.123456Z", ColumnType.STRING));
        Assert.assertEquals(1577836800123456789L, driver.implicitCast("2020-01-01T00:00:00.123456789Z", ColumnType.STRING));
        Assert.assertEquals(expected2020_01_01, driver.implicitCast("2020-01-01", ColumnType.STRING));
        try {
            driver.implicitCast("invalid-date", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
        }

        try {
            driver.implicitCast("not-a-timestamp", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
        }

        try {
            driver.implicitCast("abc123def", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
        }

        // Test partial numbers that are not valid timestamps
        try {
            driver.implicitCast("123abc", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
        }

        try {
            driver.implicitCast("12.34.56", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
        }

        // Test null values
        Assert.assertEquals(Numbers.LONG_NULL, driver.implicitCast(null, ColumnType.STRING));
        Assert.assertEquals(Numbers.LONG_NULL, driver.implicitCast(null, ColumnType.SYMBOL));

        try {
            driver.implicitCast("", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
            // Expected
        }

        try {
            driver.implicitCast("   ", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
            // Expected
        }

        Assert.assertEquals(Numbers.LONG_NULL, driver.implicitCast(null, ColumnType.STRING));
        Assert.assertEquals(Numbers.LONG_NULL, driver.implicitCast(null, ColumnType.SYMBOL));

        try {
            driver.implicitCast("", ColumnType.STRING);
            Assert.fail("Expected ImplicitCastException");
        } catch (ImplicitCastException expected) {
            // Expected
        }

        // Test numeric timestamp values as strings
        Assert.assertEquals(1234567890L, driver.implicitCast("1234567890", ColumnType.STRING));
        Assert.assertEquals(1234567890L, driver.implicitCast("1234567890", ColumnType.SYMBOL));
        Assert.assertEquals(0L, driver.implicitCast("0", ColumnType.STRING));
        Assert.assertEquals(-1234567890L, driver.implicitCast("-1234567890", ColumnType.STRING));

        Assert.assertEquals(1703462400000000000L, driver.implicitCast("2023-12-25 z", ColumnType.STRING));
        Assert.assertEquals(1703462400000000000L, driver.implicitCast("2023-12-25 00:00:00.0z", ColumnType.STRING));
        Assert.assertEquals(1703462400000000000L, driver.implicitCast("2023-12-25 00:00:00z", ColumnType.STRING));
        Assert.assertEquals(1577836800100000000L, driver.implicitCast("2020-01-01T00:00:00.1Z", ColumnType.STRING));
        Assert.assertEquals(1577836800120000000L, driver.implicitCast("2020-01-01T00:00:00.12Z", ColumnType.STRING));
        Assert.assertEquals(1577836800123000000L, driver.implicitCast("2020-01-01T00:00:00.123Z", ColumnType.STRING));
    }

    @Test
    public void testParseFloorAndIntervalBoundaries() throws Exception {
        final long sep21 = Instant.parse("1677-09-21T00:13:10Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long sep21Min = Instant.parse("1677-09-21T00:13:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long sep21Hour = Instant.parse("1677-09-21T01:00:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long sep21PlusMin = Instant.parse("1677-09-21T00:30:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long apr11BeforeMax = Instant.parse("2262-04-11T23:15:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long apr11Min = Instant.parse("2262-04-11T23:47:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long apr11Hour = Instant.parse("2262-04-11T23:00:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long oct01 = Instant.parse("1677-10-01T00:00:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long sep22 = Instant.parse("1677-09-22T00:00:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        final long w1677_39 = LocalDate.parse("1677-W39-1", DateTimeFormatter.ISO_WEEK_DATE)
                .atStartOfDay().toEpochSecond(ZoneOffset.UTC) * Nanos.SECOND_NANOS;
        final long w2262_01 = LocalDate.parse("2262-W01-1", DateTimeFormatter.ISO_WEEK_DATE)
                .atStartOfDay().toEpochSecond(ZoneOffset.UTC) * Nanos.SECOND_NANOS;
        final long w2262_14 = LocalDate.parse("2262-W14-1", DateTimeFormatter.ISO_WEEK_DATE)
                .atStartOfDay().toEpochSecond(ZoneOffset.UTC) * Nanos.SECOND_NANOS;
        final long w2262_15 = LocalDate.parse("2262-W15-1", DateTimeFormatter.ISO_WEEK_DATE)
                .atStartOfDay().toEpochSecond(ZoneOffset.UTC) * Nanos.SECOND_NANOS;

        // Valid floor literals (both CharSequence and Utf8Sequence) across 1677 and 2262 boundaries.
        final Object[][] validFloors = {
                {"1677-09-21T00:12:43.145224193Z", Long.MIN_VALUE + 1},
                {"1677-09-21T00:13:10Z", sep21},
                {"1677-09-21T00:13", sep21Min},
                {"1677-09-21T01", sep21Hour},
                {"1677-09-20T23:30:00-01:00", sep21PlusMin},
                {"1677-10", oct01},
                {"1677-10-01", oct01},
                {"1677-W38-2T00:12:43.145224193", Long.MIN_VALUE + 1},
                {"1677-W38-3", sep22},
                {"1677-W39", w1677_39},
                {"1677-W39-1", w1677_39},
                {"2262-W01", w2262_01},
                {"2262-04-11T23:47:16.854775807Z", Long.MAX_VALUE},
                {"2262-04-11T23:47", apr11Min},
                {"2262-04-11T23", apr11Hour},
                {"2262-04-12T00:15:00+01:00", apr11BeforeMax},
                {"2262-W14", w2262_14},
                {"2262-W15", w2262_15},
                {"2262-W15-5T23:47:16.854775807", Long.MAX_VALUE},
        };
        for (Object[] c : validFloors) {
            final String lit = (String) c[0];
            final long expected = (Long) c[1];
            Assert.assertEquals("CharSequence parseFloor(" + lit + ")", expected, driver.parseFloor(lit, 0, lit.length()));
            final Utf8String utf8 = new Utf8String(lit);
            Assert.assertEquals("Utf8Sequence parseFloor(" + lit + ")", expected, driver.parseFloor(utf8, 0, utf8.size()));
        }

        // Out-of-range floor literals must throw NumericException rather than clamp or wrap.
        final String[] invalidFloors = {
                "1676-12-31T23:59:59.999999999Z",
                "1677",
                "1677-01",
                "1677-01-01",
                "1677-01-01T09:18:59Z",
                "1677-09-21",
                "1677-09-21T00",
                "1677-09-21T00:12",
                "1677-09-21T00:12:43.145224192Z",
                "1677-09-21T00:12:43.145224193+01:00",
                "1677-W01",
                "1677-W38",
                "1677-W38-2T00:12:43.145224192",
                "2262-04-11T23:47:16.854775808Z",
                "2262-04-11T23:30:00-01:00",
                "2262-04-12",
                "2262-05",
                "2262-W15-5T23:47:16.854775808",
                "2262-W15-6",
                "2262-W16",
                "2263-01-01",
                "9999-01-01",
        };
        for (String lit : invalidFloors) {
            try {
                driver.parseFloor(lit, 0, lit.length());
                Assert.fail("Expected NumericException for CharSequence parseFloor(" + lit + ")");
            } catch (NumericException expected) {
            }
            final Utf8String utf8 = new Utf8String(lit);
            try {
                driver.parseFloor(utf8, 0, utf8.size());
                Assert.fail("Expected NumericException for Utf8Sequence parseFloor(" + lit + ")");
            } catch (NumericException expected) {
            }
        }

        // Valid intervals on 1677 / 2262 boundaries across every precision and ISO week form.
        final LongList out = new LongList();
        driver.parseInterval("1677-09-21T00:13:10", 0, 19, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep21, out.getQuick(0));
        Assert.assertEquals(sep21 + Nanos.SECOND_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-09-21T00:13", 0, 16, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep21Min, out.getQuick(0));
        Assert.assertEquals(sep21Min + Nanos.MINUTE_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-09-21T01", 0, 13, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep21Hour, out.getQuick(0));
        Assert.assertEquals(sep21Hour + Nanos.HOUR_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-09-22", 0, 10, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep22, out.getQuick(0));
        Assert.assertEquals(sep22 + Nanos.DAY_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-W38-2T00:13:10.5", 0, 21, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep21 + 500_000_000L, out.getQuick(0));
        Assert.assertEquals(sep21 + 599_999_999L, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-W38-2T00:13:10", 0, 19, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep21, out.getQuick(0));
        Assert.assertEquals(sep21 + Nanos.SECOND_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-W38-2T00:13", 0, 16, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep21Min, out.getQuick(0));
        Assert.assertEquals(sep21Min + Nanos.MINUTE_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-W38-2T01", 0, 13, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep21Hour, out.getQuick(0));
        Assert.assertEquals(sep21Hour + Nanos.HOUR_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-W38-3", 0, 10, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(sep22, out.getQuick(0));
        Assert.assertEquals(sep22 + Nanos.DAY_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("1677-W39", 0, 8, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(w1677_39, out.getQuick(0));
        Assert.assertEquals(w1677_39 + 7 * Nanos.DAY_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("2262-04-11T23:47:16.854775807", 0, 29, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(Long.MAX_VALUE, out.getQuick(0));
        Assert.assertEquals(Long.MAX_VALUE, out.getQuick(1));

        out.clear();
        driver.parseInterval("2262-04-10", 0, 10, IntervalOperation.INTERSECT, out);
        final long apr10 = Instant.parse("2262-04-10T00:00:00Z").getEpochSecond() * Nanos.SECOND_NANOS;
        Assert.assertEquals(apr10, out.getQuick(0));
        Assert.assertEquals(apr10 + Nanos.DAY_NANOS - 1, out.getQuick(1));

        out.clear();
        driver.parseInterval("2262-W14", 0, 8, IntervalOperation.INTERSECT, out);
        Assert.assertEquals(w2262_14, out.getQuick(0));
        Assert.assertEquals(w2262_14 + 7 * Nanos.DAY_NANOS - 1, out.getQuick(1));

        // Out-of-range intervals (lo or hi outside (Long.MIN_VALUE, Long.MAX_VALUE]) must throw.
        final String[] invalidIntervals = {
                "1677",
                "1677-09",
                "1677-09-21",
                "1677-09-21T00",
                "1677-09-21T00:12",
                "1677-09-21T00:12:43",
                "1677-09-21T00:12:43.145224192",
                "1677-W38",
                "1677-W38-2T00",
                "1677-W38-2T00:12",
                "1677-W38-2T00:12:43.145224192",
                "2262",
                "2262-04",
                "2262-04-11",
                "2262-04-11T23",
                "2262-04-11T23:47",
                "2262-04-11T23:47:16",
                "2262-04-11T23:47:16.854775808",
                "2262-W15",
                "2262-W15-5T23",
                "2262-W15-5T23:47",
                "2263",
        };
        for (String lit : invalidIntervals) {
            out.clear();
            try {
                driver.parseInterval(lit, 0, lit.length(), IntervalOperation.INTERSECT, out);
                Assert.fail("Expected NumericException for parseInterval(" + lit + ")");
            } catch (NumericException expected) {
            }
        }

        // SQL literal casts at 1677 and 2262 boundaries.
        assertQuery("""
                SELECT
                    '1677-09-21T00:13:10Z'::TIMESTAMP_NS AS ts,
                    '1677-09-21T00:13:10Z'::TIMESTAMP_NS::LONG AS raw,
                    '1677-01-01'::TIMESTAMP_NS AS underflow_ts,
                    '2262-04-12'::TIMESTAMP_NS AS overflow_ts,
                    '2262-04-11T23:47:16.854775807Z'::TIMESTAMP_NS::LONG AS max_raw
                """).expectSize().returns("""
                ts\traw\tunderflow_ts\toverflow_ts\tmax_raw
                1677-09-21T00:13:10.000000000Z\t-9223372010000000000\t\t\t9223372036854775807
                """);
    }
}
