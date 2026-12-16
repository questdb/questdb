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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.YearTimestampMicrosSampler;
import io.questdb.griffin.engine.groupby.YearTimestampNanosSampler;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.griffin.engine.groupby.TimestampSamplerTestUtils.assertRoundMatchesGridWalk;
import static io.questdb.test.griffin.engine.groupby.TimestampSamplerTestUtils.assertRoundOfLargestTimestamps;

public class YearTimestampSamplerTest {
    private static final String FIXED_PART = "-11-16T15:00:00.000000Z\n";

    @Test
    public void testMinYearAndExtremeStrideClamping() throws Exception {
        // Min-year bucket starts, multi-wrap strides, >292y stride differences, previousTimestamp() underflow,
        // and nextTimestamp() upper overflow must clamp instead of wrapping or stalling.
        final TimestampDriver nanosDriver = NanosTimestampDriver.INSTANCE;
        final long ns1677Oct01 = nanosDriver.parseFloorLiteral("1677-10-01T00:00:00.000000000Z");
        final long ns1677Dec31 = nanosDriver.parseFloorLiteral("1677-12-31T23:59:59.999999999Z");
        final long ns1678Jan01 = nanosDriver.parseFloorLiteral("1678-01-01T00:00:00.000000000Z");

        final TimestampSampler nsYear1 = nanosDriver.getTimestampSampler(1, 'y', 0);
        nsYear1.setOffset(0);
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.round(Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.round(Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.round(ns1677Oct01));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.round(ns1677Dec31));
        Assert.assertEquals(ns1678Jan01, nsYear1.nextTimestamp(Long.MIN_VALUE));
        Assert.assertEquals(ns1678Jan01, nsYear1.nextTimestamp(Long.MIN_VALUE, 1));
        Assert.assertEquals(nanosDriver.parseFloorLiteral("1679-01-01T00:00:00.000000000Z"), nsYear1.nextTimestamp(Long.MIN_VALUE, 2));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.previousTimestamp(ns1678Jan01));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.previousTimestamp(Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.nextTimestamp(Long.MIN_VALUE, -1));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.nextTimestamp(Long.MIN_VALUE, 0));
        Assert.assertEquals(Long.MAX_VALUE, nsYear1.nextTimestamp(Long.MIN_VALUE, Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, nsYear1.nextTimestamp(ns1678Jan01, Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.nextTimestamp(ns1678Jan01, Long.MIN_VALUE));
        // Upper boundary: nextTimestamp(2262-01-01) must advance to Long.MAX_VALUE instead of stalling at 2262-01-01.
        final long ns2262Jan01 = nanosDriver.parseFloorLiteral("2262-01-01T00:00:00.000000000Z");
        Assert.assertEquals(Long.MAX_VALUE, nsYear1.nextTimestamp(ns2262Jan01));
        Assert.assertEquals(Long.MAX_VALUE, nsYear1.nextTimestamp(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, nsYear1.nextTimestamp(Long.MAX_VALUE, 1));

        // Negative offset near Long.MAX_VALUE must not wrap timestamp - dayMod into 1677.
        nsYear1.setOffset(-Nanos.HOUR_NANOS);
        Assert.assertEquals(Long.MAX_VALUE, nsYear1.nextTimestamp(Long.MAX_VALUE));
        Assert.assertEquals(
                nanosDriver.parseFloorLiteral("2260-12-31T23:00:00.000000000Z"),
                nsYear1.previousTimestamp(Long.MAX_VALUE)
        );
        final long ns1677Dec31_23 = nanosDriver.parseFloorLiteral("1677-12-31T23:00:00.000000000Z");
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.round(ns1677Dec31_23 - 1));
        Assert.assertEquals(ns1677Dec31_23, nsYear1.round(ns1677Dec31_23));
        Assert.assertEquals(ns1677Dec31_23, nsYear1.nextTimestamp(Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.previousTimestamp(ns1677Dec31_23));

        // Mid-year anchor in 1677: representable dates round cleanly, earlier dates clamp, nextTimestamp snaps back to 1677-10-15.
        final long ns1677Oct15 = nanosDriver.parseFloorLiteral("1677-10-15T00:00:00.000000000Z");
        nsYear1.setStart(nanosDriver.parseFloorLiteral("2020-10-15T00:00:00.000000000Z"));
        Assert.assertEquals(ns1677Oct15, nsYear1.round(ns1677Oct15));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.round(ns1677Oct15 - 1));
        Assert.assertEquals(ns1677Oct15, nsYear1.nextTimestamp(Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, nsYear1.previousTimestamp(ns1677Oct15));
        // Mid-year anchor overflowing in 2262 clamps nextTimestamp to Long.MAX_VALUE instead of wrapping negative.
        Assert.assertEquals(Long.MAX_VALUE, nsYear1.nextTimestamp(nanosDriver.parseFloorLiteral("2261-10-15T00:00:00.000000000Z")));
        // MAX_YEAR representable candidate: value before candidate steps back, value at/after keeps candidate.
        nsYear1.setStart(nanosDriver.parseFloorLiteral("2020-04-11T00:00:00.000000000Z"));
        Assert.assertEquals(
                nanosDriver.parseFloorLiteral("2261-04-11T00:00:00.000000000Z"),
                nsYear1.round(nanosDriver.parseFloorLiteral("2262-04-10T00:00:00.000000000Z"))
        );
        Assert.assertEquals(
                nanosDriver.parseFloorLiteral("2262-04-11T00:00:00.000000000Z"),
                nsYear1.round(Long.MAX_VALUE)
        );

        // Multi-step multiplication overflow in nextTimestamp(ts, numSteps) saturates in both directions.
        final TimestampSampler nsYear2 = nanosDriver.getTimestampSampler(2, 'y', 0);
        Assert.assertEquals(Long.MAX_VALUE, nsYear2.nextTimestamp(0L, Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, nsYear2.nextTimestamp(0L, Long.MIN_VALUE));

        // Strides >= 293y (including 600y multi-wrap and Integer.MAX_VALUE) clamp underflow and snap nextTimestamp back onto the grid.
        final long ns1970Plus1h = Nanos.HOUR_NANOS;
        for (int stride : new int[]{293, 300, 600, Integer.MAX_VALUE}) {
            final TimestampSampler s = nanosDriver.getTimestampSampler(stride, 'y', 0);
            s.setOffset(Nanos.HOUR_NANOS);
            Assert.assertEquals(Long.MIN_VALUE, s.round(0L));
            Assert.assertEquals(Long.MIN_VALUE, s.round(ns1970Plus1h - 1));
            Assert.assertEquals(ns1970Plus1h, s.round(ns1970Plus1h));
            Assert.assertEquals(ns1970Plus1h, s.nextTimestamp(Long.MIN_VALUE));
            Assert.assertEquals(Long.MIN_VALUE, s.previousTimestamp(ns1970Plus1h));
            Assert.assertEquals(Long.MAX_VALUE, s.nextTimestamp(Long.MIN_VALUE, 2));

            s.setOffset(0);
            Assert.assertEquals(Long.MIN_VALUE, s.round(-5L * Nanos.HOUR_NANOS));
            Assert.assertEquals(0L, s.nextTimestamp(Long.MIN_VALUE));
            Assert.assertEquals(Long.MIN_VALUE, s.previousTimestamp(0L));
        }

        // Large stride where value - bucketStart > Long.MAX_VALUE must not overflow subtraction and step back.
        final TimestampSampler ns301 = nanosDriver.getTimestampSampler(301, 'y', 0);
        final long ns1900 = nanosDriver.parseFloorLiteral("1900-01-01T00:00:00.000000000Z");
        final long ns2200 = nanosDriver.parseFloorLiteral("2200-01-01T00:00:00.000000000Z");
        ns301.setStart(ns1900);
        Assert.assertEquals(ns1900, ns301.round(ns2200));

        // Large stride overflowing in 2262 whose step-back lands below MIN_YEAR must clamp to Long.MIN_VALUE.
        final TimestampSampler ns600 = nanosDriver.getTimestampSampler(600, 'y', 0);
        ns600.setStart(nanosDriver.parseFloorLiteral("2262-01-01T00:00:00.000000000Z"));
        Assert.assertEquals(Long.MIN_VALUE, ns600.round(ns2262Jan01 - 1));
        ns600.setStart(nanosDriver.parseFloorLiteral("2020-06-01T00:00:00.000000000Z"));
        Assert.assertEquals(nanosDriver.parseFloorLiteral("2020-06-01T00:00:00.000000000Z"), ns600.round(Long.MAX_VALUE));
        final TimestampSampler ns600From2262 = nanosDriver.getTimestampSampler(600, 'y', 0);
        ns600From2262.setStart(nanosDriver.parseFloorLiteral("2262-04-01T00:00:00.000000000Z"));
        Assert.assertEquals(Long.MIN_VALUE, ns600From2262.round(nanosDriver.parseFloorLiteral("2262-03-01T00:00:00.000000000Z")));

        // Micros mirror across MIN_YEAR (-290308), MAX_YEAR (294247), multi-wrap, and large strides.
        final TimestampDriver microsDriver = MicrosTimestampDriver.INSTANCE;
        final long usMinDec25 = Long.MIN_VALUE + 4L * Micros.DAY_MICROS;
        final long usNextYear = Micros.toMicros(-290_307, 1, 1);
        final TimestampSampler usYear1 = microsDriver.getTimestampSampler(1, 'y', 0);
        usYear1.setOffset(0);
        Assert.assertEquals(Long.MIN_VALUE, usYear1.round(Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.round(Long.MIN_VALUE + 1));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.round(usMinDec25));
        Assert.assertEquals(usNextYear, usYear1.nextTimestamp(Long.MIN_VALUE));
        Assert.assertEquals(Micros.toMicros(-290_306, 1, 1), usYear1.nextTimestamp(Long.MIN_VALUE, 2));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.previousTimestamp(usNextYear));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.previousTimestamp(Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.nextTimestamp(Long.MIN_VALUE, -1));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.nextTimestamp(Long.MIN_VALUE, 0));
        Assert.assertEquals(Long.MAX_VALUE, usYear1.nextTimestamp(Long.MIN_VALUE, Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, usYear1.nextTimestamp(Micros.toMicros(294_247, 1, 1)));
        Assert.assertEquals(Long.MAX_VALUE, usYear1.nextTimestamp(Long.MAX_VALUE));
        Assert.assertEquals(Long.MAX_VALUE, usYear1.nextTimestamp(usNextYear, Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.nextTimestamp(usNextYear, Long.MIN_VALUE));

        usYear1.setOffset(-Micros.HOUR_MICROS);
        Assert.assertEquals(Long.MAX_VALUE, usYear1.nextTimestamp(Long.MAX_VALUE));
        Assert.assertEquals(Micros.toMicros(294_246, 1, 1) - Micros.HOUR_MICROS, usYear1.previousTimestamp(Long.MAX_VALUE));
        Assert.assertEquals(usNextYear - Micros.HOUR_MICROS, usYear1.nextTimestamp(Long.MIN_VALUE));

        final long usMinDec25Midnight = Micros.toMicros(-290_308, 12, 25);
        usYear1.setStart(Micros.toMicros(2020, 12, 25));
        Assert.assertEquals(usMinDec25Midnight, usYear1.round(usMinDec25Midnight));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.round(usMinDec25Midnight - 1));
        Assert.assertEquals(usMinDec25Midnight, usYear1.nextTimestamp(Long.MIN_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, usYear1.previousTimestamp(usMinDec25Midnight));
        Assert.assertEquals(Long.MAX_VALUE, usYear1.nextTimestamp(Micros.toMicros(294_246, 12, 25)));
        usYear1.setStart(Micros.toMicros(2020, 1, 9));
        Assert.assertEquals(Micros.toMicros(294_246, 1, 9), usYear1.round(Micros.toMicros(294_247, 1, 5)));
        Assert.assertEquals(Micros.toMicros(294_247, 1, 9), usYear1.round(Long.MAX_VALUE));

        final TimestampSampler usYear2 = microsDriver.getTimestampSampler(2, 'y', 0);
        Assert.assertEquals(Long.MAX_VALUE, usYear2.nextTimestamp(0L, Long.MAX_VALUE));
        Assert.assertEquals(Long.MIN_VALUE, usYear2.nextTimestamp(0L, Long.MIN_VALUE));

        for (int stride : new int[]{300_000, 600_000, Integer.MAX_VALUE}) {
            final TimestampSampler s = microsDriver.getTimestampSampler(stride, 'y', 0);
            s.setOffset(Micros.HOUR_MICROS);
            Assert.assertEquals(Long.MIN_VALUE, s.round(0L));
            Assert.assertEquals(Micros.HOUR_MICROS, s.nextTimestamp(Long.MIN_VALUE));
            Assert.assertEquals(Long.MIN_VALUE, s.previousTimestamp(Micros.HOUR_MICROS));
            Assert.assertEquals(Long.MAX_VALUE, s.nextTimestamp(Long.MIN_VALUE, 2));
        }

        final TimestampSampler us300k = microsDriver.getTimestampSampler(300_000, 'y', 0);
        final long usNeg200k = Micros.toMicros(-200_000, 1, 1);
        final long usPos100k = Micros.toMicros(100_000, 1, 1);
        us300k.setStart(usNeg200k);
        Assert.assertEquals(usNeg200k, us300k.round(usPos100k - 1));
    }

    @Test
    public void testNegativeOffset() throws Exception {
        // GitHub issue #7760. A negative offset places each bucket start before its calendar year, on the last
        // day of the previous year. nextTimestamp() returned the bucket start itself, and round() floored a value
        // from the last minutes of a year to the bucket a year early.
        testNegativeOffset(MicrosTimestampDriver.INSTANCE);
        testNegativeOffset(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testNegativeOffsetMatchesShiftedCalendarFloor() throws Exception {
        // With a negative offset, round() returns the calendar floor of the value shifted by the offset, shifted
        // back, and nextTimestamp() and previousTimestamp() step by whole calendar years on the shifted grid.
        testNegativeOffsetMatchesShiftedCalendarFloor(MicrosTimestampDriver.INSTANCE);
        testNegativeOffsetMatchesShiftedCalendarFloor(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testNegativeOffsetResetsStart() throws Exception {
        // setOffset() anchors the grid at the calendar year start, also when setStart() anchored the same sampler
        // at another day of the year before
        testNegativeOffsetResetsStart(MicrosTimestampDriver.INSTANCE);
        testNegativeOffsetResetsStart(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testOffsetMatchesFloorWithOffset() throws Exception {
        // Regression test for #7769. round() after setOffset() must return the same bucket as timestamp_floor_utc()
        // on the GROUP BY path.
        testOffsetMatchesFloorWithOffset(MicrosTimestampDriver.INSTANCE);
        testOffsetMatchesFloorWithOffset(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testPositiveOffset() throws Exception {
        // Regression test for #7769. A positive offset moves bucket starts past the start of their calendar year,
        // and round() used to return that bucket start even for values before it.
        testPositiveOffset(MicrosTimestampDriver.INSTANCE);
        testPositiveOffset(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testRound() throws NumericException {
        testRound(1, "2023-01-01T00:00:00.000000Z", "2023-01-01T00:00:00.000000Z");
        testRound(1, "2023-01-01T00:00:00.000001Z", "2023-01-01T00:00:00.000000Z");
        testRound(1, "2024-08-08T12:57:07.388314Z", "2024-01-01T00:00:00.000000Z");

        testRound(2, "2024-01-01T00:00:00.000000Z", "2024-01-01T00:00:00.000000Z");
        testRound(2, "2025-08-08T12:57:07.388314Z", "2024-01-01T00:00:00.000000Z");
        testRound(2, "2025-12-31T23:59:59.999999Z", "2024-01-01T00:00:00.000000Z");

        testRound(10, "2020-01-01T00:00:00.000000Z", "2020-01-01T00:00:00.000000Z");
        testRound(10, "2024-01-01T00:00:00.000000Z", "2020-01-01T00:00:00.000000Z");
        testRound(10, "2025-12-31T23:59:59.999999Z", "2020-01-01T00:00:00.000000Z");

        testRound(50, "1970-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testRound(50, "2051-01-01T00:00:00.000000Z", "2020-01-01T00:00:00.000000Z");
        testRound(100, "2024-01-01T00:00:00.000000Z", "1970-01-01T00:00:00.000000Z");
        testRound(1000, "2025-12-31T23:59:59.999999Z", "1970-01-01T00:00:00.000000Z");
    }

    @Test
    public void testRoundMatchesFloorMicros() throws Exception {
        testRoundMatchesFloor(MicrosTimestampDriver.INSTANCE);
    }

    @Test
    public void testRoundMatchesFloorNanos() throws Exception {
        testRoundMatchesFloor(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testRoundMatchesGridWalk() throws Exception {
        // round() must return the last bucket start, as reached by nextTimestamp(), at or before the value, for every
        // state that setStart() and setOffset() can leave: anchors at the start, middle and end of a year, before
        // and after the values, with a time of day, and offsets of either sign up to 23:59 (the WITH OFFSET limit)
        // and 47:58 (what a mat view refresh passes for WITH OFFSET in a fixed-offset time zone)
        testRoundMatchesGridWalk(MicrosTimestampDriver.INSTANCE);
        testRoundMatchesGridWalk(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testRoundNearEndOfTimestampRange() throws Exception {
        // The candidate bucket in the value's calendar year may start after the largest timestamp, overflowing a
        // long. round() must return the previous bucket.
        final TimestampSampler microsSampler = MicrosTimestampDriver.INSTANCE.getTimestampSampler(1, 'y', 0);
        microsSampler.setStart(MicrosTimestampDriver.INSTANCE.parseFloorLiteral("2021-08-31T00:00:00.000000Z"));
        final long expectedMicros = Micros.toMicros(294_246, 8, 31);
        Assert.assertEquals(expectedMicros, microsSampler.round(Long.MAX_VALUE));
        Assert.assertEquals(expectedMicros, microsSampler.round(expectedMicros + 1));

        final TimestampSampler nanosSampler = NanosTimestampDriver.INSTANCE.getTimestampSampler(1, 'y', 0);
        nanosSampler.setStart(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2021-08-31T00:00:00.000000Z"));
        final long expectedNanos = NanosTimestampDriver.INSTANCE.parseFloorLiteral("2261-08-31T00:00:00.000000Z");
        Assert.assertEquals(expectedNanos, nanosSampler.round(Long.MAX_VALUE));
        Assert.assertEquals(expectedNanos, nanosSampler.round(NanosTimestampDriver.INSTANCE.parseFloorLiteral("2262-01-01T10:00:00.000000Z")));
    }

    @Test
    public void testRoundNearEndOfTimestampRangeWithNegativeOffset() throws Exception {
        // round() shifts the value by a negative offset to find the calendar year of its bucket. Near the largest
        // timestamp, the shift overflows a long, so round() uses the value as is, which belongs to the bucket of the
        // last calendar year: 294247 for TIMESTAMP and 2262 for TIMESTAMP_NS.
        final TimestampDriver microsDriver = MicrosTimestampDriver.INSTANCE;
        final long oneHourMicros = microsDriver.fromMinutes(60);
        final long almostTwoDaysMicros = microsDriver.fromMinutes(47 * 60 + 58);
        // 294246-12-31T23:00, 294246-12-30T00:02 and, for 2 years counted from 1970, 294245-12-31T23:00
        final long expectedOneHourMicros = 9_223_371_241_200_000_000L;
        final long expectedAlmostTwoDaysMicros = 9_223_371_072_120_000_000L;
        final long expectedStrideMicros = 9_223_339_705_200_000_000L;
        Assert.assertEquals(expectedOneHourMicros, Micros.toMicros(294_247, 1, 1) - oneHourMicros);
        Assert.assertEquals(expectedAlmostTwoDaysMicros, Micros.toMicros(294_247, 1, 1) - almostTwoDaysMicros);
        Assert.assertEquals(expectedStrideMicros, Micros.toMicros(294_246, 1, 1) - oneHourMicros);

        final TimestampSampler microsSampler = microsDriver.getTimestampSampler(1, 'y', 0);
        microsSampler.setOffset(-oneHourMicros);
        assertRoundOfLargestTimestamps(microsSampler, expectedOneHourMicros);
        microsSampler.setOffset(-almostTwoDaysMicros);
        assertRoundOfLargestTimestamps(microsSampler, expectedAlmostTwoDaysMicros);
        final TimestampSampler microsStrideSampler = microsDriver.getTimestampSampler(2, 'y', 0);
        microsStrideSampler.setOffset(-oneHourMicros);
        assertRoundOfLargestTimestamps(microsStrideSampler, expectedStrideMicros);

        final TimestampDriver nanosDriver = NanosTimestampDriver.INSTANCE;
        final TimestampSampler nanosSampler = nanosDriver.getTimestampSampler(1, 'y', 0);
        nanosSampler.setOffset(-nanosDriver.fromMinutes(60));
        assertRoundOfLargestTimestamps(nanosSampler, nanosDriver.parseFloorLiteral("2261-12-31T23:00:00.000000Z"));
        nanosSampler.setOffset(-nanosDriver.fromMinutes(47 * 60 + 58));
        assertRoundOfLargestTimestamps(nanosSampler, nanosDriver.parseFloorLiteral("2261-12-30T00:02:00.000000Z"));
    }

    @Test
    public void testSingleStep() throws NumericException {
        testSampler(
                1,
                "2022" + FIXED_PART +
                        "2026" + FIXED_PART +
                        "2030" + FIXED_PART +
                        "2034" + FIXED_PART +
                        "2038" + FIXED_PART +
                        "2042" + FIXED_PART +
                        "2046" + FIXED_PART +
                        "2050" + FIXED_PART +
                        "2054" + FIXED_PART +
                        "2058" + FIXED_PART +
                        "2062" + FIXED_PART +
                        "2066" + FIXED_PART +
                        "2070" + FIXED_PART +
                        "2074" + FIXED_PART +
                        "2078" + FIXED_PART +
                        "2082" + FIXED_PART +
                        "2086" + FIXED_PART +
                        "2090" + FIXED_PART +
                        "2094" + FIXED_PART +
                        "2098" + FIXED_PART
        );
    }

    @Test
    public void testStartMatchesFloorWithOffset() throws Exception {
        // Regression test for #7769. round() after setStart() must return the last bucket start at or before the
        // value. It used to return the bucket start in the value's calendar year, which lies after values that come
        // earlier in their year than the anchor, and it counted multi-year strides from 1970. timestamp_floor_utc()
        // on the GROUP BY path counts years from the anchor that FROM sets.
        testStartMatchesFloorWithOffset(MicrosTimestampDriver.INSTANCE);
        testStartMatchesFloorWithOffset(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testStartMidYear() throws Exception {
        // GitHub issue #7769
        testStartMidYear(MicrosTimestampDriver.INSTANCE);
        testStartMidYear(NanosTimestampDriver.INSTANCE);
    }

    @Test
    public void testTripleStep() throws NumericException {
        testSampler(
                3,
                "2030" + FIXED_PART +
                        "2042" + FIXED_PART +
                        "2054" + FIXED_PART +
                        "2066" + FIXED_PART +
                        "2078" + FIXED_PART +
                        "2090" + FIXED_PART +
                        "2102" + FIXED_PART +
                        "2114" + FIXED_PART +
                        "2126" + FIXED_PART +
                        "2138" + FIXED_PART +
                        "2150" + FIXED_PART +
                        "2162" + FIXED_PART +
                        "2174" + FIXED_PART +
                        "2186" + FIXED_PART +
                        "2198" + FIXED_PART +
                        "2210" + FIXED_PART +
                        "2222" + FIXED_PART +
                        "2234" + FIXED_PART +
                        "2246" + FIXED_PART +
                        "2258" + FIXED_PART
        );
    }

    // Walks the grid from a bucket start: nextTimestamp() returns each next bucket start, round() returns each
    // bucket start for itself and the previous one for the instant before it, and previousTimestamp() and
    // nextTimestamp(ts, n) agree with the walk.
    private static void assertGrid(TimestampDriver driver, TimestampSampler sampler, String first, String expected) throws NumericException {
        final String expectedGrid = AbstractCairoTest.replaceTimestampSuffix(expected, ColumnType.nameOf(driver.getTimestampType()));
        final StringSink sink = new StringSink();
        final long firstTs = driver.parseFloorLiteral(first);
        long ts = firstTs;
        int steps = 0;
        while (sink.length() < expectedGrid.length()) {
            final long next = sampler.nextTimestamp(ts);
            Assert.assertTrue(next > ts);
            Assert.assertEquals(ts, sampler.previousTimestamp(next));
            Assert.assertEquals(next, sampler.round(next));
            Assert.assertEquals(ts, sampler.round(next - 1));
            Assert.assertEquals(next, sampler.nextTimestamp(firstTs, ++steps));
            sink.putISODate(driver, next).put('\n');
            ts = next;
        }
        TestUtils.assertEquals(expectedGrid, sink);
    }

    private static void assertRound(TimestampDriver driver, TimestampSampler sampler, String value, String expected) throws NumericException {
        Assert.assertEquals(driver.parseFloorLiteral(expected), sampler.round(driver.parseFloorLiteral(value)));
    }

    private static void testNegativeOffset(TimestampDriver driver) throws NumericException, SqlException {
        final TimestampSampler sampler = driver.getTimestampSampler(1, 'y', 0);
        sampler.setOffset(driver.fromMinutes(-10));
        assertRound(driver, sampler, "2024-06-01T00:00:00.000000Z", "2023-12-31T23:50:00.000000Z");
        assertRound(driver, sampler, "2023-12-31T23:50:00.000000Z", "2023-12-31T23:50:00.000000Z");
        assertRound(driver, sampler, "2023-12-31T23:49:59.999999Z", "2022-12-31T23:50:00.000000Z");
        assertRound(driver, sampler, "2024-12-31T23:49:59.999999Z", "2023-12-31T23:50:00.000000Z");
        assertRound(driver, sampler, "2024-12-31T23:55:00.000000Z", "2024-12-31T23:50:00.000000Z");
        assertGrid(
                driver,
                sampler,
                "2023-12-31T23:50:00.000000Z",
                """
                        2024-12-31T23:50:00.000000Z
                        2025-12-31T23:50:00.000000Z
                        2026-12-31T23:50:00.000000Z
                        """
        );

        final TimestampSampler twoYearSampler = driver.getTimestampSampler(2, 'y', 0);
        twoYearSampler.setOffset(driver.fromMinutes(-10));
        assertRound(driver, twoYearSampler, "2025-12-31T23:49:59.999999Z", "2023-12-31T23:50:00.000000Z");
        assertRound(driver, twoYearSampler, "2025-12-31T23:55:00.000000Z", "2025-12-31T23:50:00.000000Z");
        assertGrid(
                driver,
                twoYearSampler,
                "2023-12-31T23:50:00.000000Z",
                """
                        2025-12-31T23:50:00.000000Z
                        2027-12-31T23:50:00.000000Z
                        2029-12-31T23:50:00.000000Z
                        """
        );
    }

    private static void testNegativeOffsetMatchesShiftedCalendarFloor(TimestampDriver driver) throws NumericException, SqlException {
        final TimestampDriver.TimestampFloorWithStrideMethod floorMethod = driver.getTimestampFloorWithStrideMethod("year");
        final long[] offsets = {
                -1,
                driver.fromMinutes(-10),
                driver.fromMinutes(-(12 * 60 + 5)),
                driver.fromMinutes(-(23 * 60 + 59)),
        };
        final int[] strides = {1, 2, 3, 5, 10};
        final long lo = driver.parseFloorLiteral("1971-01-01T00:00:00.000000Z");
        final long hi = driver.parseFloorLiteral("2100-01-01T00:00:00.000000Z");
        final long step = driver.fromMinutes(3 * 24 * 60 + 7 * 60 + 13) + 17;
        for (int stride : strides) {
            final TimestampSampler sampler = driver.getTimestampSampler(stride, 'y', 0);
            for (long offset : offsets) {
                sampler.setOffset(offset);
                for (long value = lo; value < hi; value += step) {
                    final long expected = floorMethod.floor(value - offset, stride) + offset;
                    final long rounded = sampler.round(value);
                    Assert.assertEquals(expected, rounded);
                    final long next = sampler.nextTimestamp(rounded);
                    Assert.assertEquals(driver.addYears(expected - offset, stride) + offset, next);
                    Assert.assertTrue(value < next);
                    Assert.assertEquals(driver.addYears(expected - offset, 3 * stride) + offset, sampler.nextTimestamp(rounded, 3));
                    Assert.assertEquals(rounded, sampler.previousTimestamp(next));
                    Assert.assertEquals(rounded, sampler.round(next - 1));
                    Assert.assertEquals(next, sampler.round(next));
                }
            }
        }
    }

    private static void testNegativeOffsetResetsStart(TimestampDriver driver) throws NumericException, SqlException {
        final TimestampSampler sampler = driver.getTimestampSampler(1, 'y', 0);
        sampler.setStart(driver.parseFloorLiteral("2018-11-16T15:00:00.000000Z"));
        sampler.setOffset(driver.fromMinutes(-10));
        assertRound(driver, sampler, "2024-06-01T00:00:00.000000Z", "2023-12-31T23:50:00.000000Z");
        assertGrid(
                driver,
                sampler,
                "2023-12-31T23:50:00.000000Z",
                """
                        2024-12-31T23:50:00.000000Z
                        2025-12-31T23:50:00.000000Z
                        """
        );

        sampler.setStart(driver.parseFloorLiteral("2018-11-16T15:00:00.000000Z"));
        sampler.setOffset(driver.fromMinutes(10));
        assertRound(driver, sampler, "2024-06-01T00:00:00.000000Z", "2024-01-01T00:10:00.000000Z");
        Assert.assertEquals(
                driver.parseFloorLiteral("2025-01-01T00:10:00.000000Z"),
                sampler.nextTimestamp(driver.parseFloorLiteral("2024-01-01T00:10:00.000000Z"))
        );
    }

    private static void testOffsetMatchesFloorWithOffset(TimestampDriver driver) throws NumericException, SqlException {
        final TimestampDriver.TimestampFloorWithOffsetMethod floorMethod = driver.getTimestampFloorWithOffsetMethod('y');
        final long[] offsets = {
                driver.fromMinutes(-(23 * 60 + 59)),
                driver.fromMinutes(-60),
                -1,
                1,
                driver.fromMinutes(10 * 60),
                driver.fromMinutes(23 * 60 + 59),
        };
        final int[] strides = {1, 2, 3, 5};
        final long lo = driver.parseFloorLiteral("1971-01-01T00:00:00.000000Z");
        final long hi = driver.parseFloorLiteral("2100-01-01T00:00:00.000000Z");
        final long step = driver.fromMinutes(3 * 24 * 60 + 7 * 60 + 13) + 17;
        for (int stride : strides) {
            final TimestampSampler sampler = driver.getTimestampSampler(stride, 'y', 0);
            for (long offset : offsets) {
                sampler.setOffset(offset);
                for (long value = lo; value < hi; value += step) {
                    final long rounded = sampler.round(value);
                    Assert.assertEquals(floorMethod.floor(value, stride, offset), rounded);
                    Assert.assertTrue(rounded <= value);
                    Assert.assertTrue(value < sampler.nextTimestamp(rounded));
                }
            }
        }
    }

    private static void testPositiveOffset(TimestampDriver driver) throws NumericException, SqlException {
        final TimestampSampler sampler = driver.getTimestampSampler(1, 'y', 0);
        sampler.setOffset(driver.fromMinutes(10 * 60));
        assertRound(driver, sampler, "2025-01-01T06:00:00.000000Z", "2024-01-01T10:00:00.000000Z");
        assertRound(driver, sampler, "2025-01-01T09:59:59.999999Z", "2024-01-01T10:00:00.000000Z");
        assertRound(driver, sampler, "2025-01-01T10:00:00.000000Z", "2025-01-01T10:00:00.000000Z");
        assertRound(driver, sampler, "2025-12-31T23:59:59.999999Z", "2025-01-01T10:00:00.000000Z");
        assertGrid(
                driver,
                sampler,
                "2023-01-01T10:00:00.000000Z",
                """
                        2024-01-01T10:00:00.000000Z
                        2025-01-01T10:00:00.000000Z
                        2026-01-01T10:00:00.000000Z
                        """
        );
    }

    private static void testRoundMatchesGridWalk(TimestampDriver driver) throws NumericException, SqlException {
        final String[] anchors = {
                "1945-01-01T00:00:00.000000Z",
                "1999-01-15T10:30:15.123456Z",
                "2018-03-15T08:00:00.000000Z",
                "2019-02-28T00:00:00.000000Z",
                "2020-02-29T12:00:00.000000Z",
                "2021-08-31T00:00:00.000001Z",
                "2018-12-31T10:00:00.000000Z",
                "2059-07-01T00:00:00.000000Z",
        };
        final long[] offsets = {
                driver.fromMinutes(-(47 * 60 + 58)),
                driver.fromMinutes(-(23 * 60 + 59)),
                driver.fromMinutes(-60),
                -1,
                0,
                1,
                driver.fromMinutes(10 * 60),
                driver.fromMinutes(23 * 60 + 59),
                driver.fromMinutes(47 * 60 + 58),
        };
        final int[] strides = {1, 2, 3, 5, 7, 12, 13};
        final long lo = driver.parseFloorLiteral("1940-01-01T00:00:00.000000Z");
        final long hi = driver.parseFloorLiteral("2060-01-01T00:00:00.000000Z");
        final long step = driver.fromMinutes(3 * 24 * 60 + 7 * 60 + 13) + 17;
        for (int stride : strides) {
            // an unconfigured sampler (no setStart() or setOffset() call) anchors its grid at 1970
            assertRoundMatchesGridWalk(driver.getTimestampSampler(stride, 'y', 0), 0, lo, hi, step);
            final TimestampSampler sampler = driver.getTimestampSampler(stride, 'y', 0);
            for (String anchor : anchors) {
                final long anchorTs = driver.parseFloorLiteral(anchor);
                sampler.setStart(anchorTs);
                assertRoundMatchesGridWalk(sampler, anchorTs, lo, hi, step);
            }
            for (long offset : offsets) {
                sampler.setOffset(offset);
                // the offset grid starts at 1970 plus the offset
                assertRoundMatchesGridWalk(sampler, offset, lo, hi, step);
            }
        }
    }

    private static void testStartMatchesFloorWithOffset(TimestampDriver driver) throws NumericException, SqlException {
        final TimestampDriver.TimestampFloorWithOffsetMethod floorMethod = driver.getTimestampFloorWithOffsetMethod('y');
        final String[] anchors = {
                "2018-03-15T08:00:00.000000Z",
                "2019-01-01T00:00:00.000001Z",
                "2018-12-31T23:59:59.999999Z",
                "2020-02-29T12:00:00.000000Z",
                "2019-02-28T00:00:00.000000Z",
        };
        final int[] strides = {1, 2, 3, 5};
        final long hi = driver.parseFloorLiteral("2100-01-01T00:00:00.000000Z");
        final long step = driver.fromMinutes(3 * 24 * 60 + 7 * 60 + 13) + 17;
        for (int stride : strides) {
            final TimestampSampler sampler = driver.getTimestampSampler(stride, 'y', 0);
            for (String anchor : anchors) {
                final long anchorTs = driver.parseFloorLiteral(anchor);
                sampler.setStart(anchorTs);
                Assert.assertEquals(anchorTs, sampler.round(anchorTs));
                for (long value = anchorTs; value < hi; value += step) {
                    final long rounded = sampler.round(value);
                    Assert.assertEquals(floorMethod.floor(value, stride, anchorTs), rounded);
                    Assert.assertTrue(rounded <= value);
                    Assert.assertTrue(value < sampler.nextTimestamp(rounded));
                }
            }
        }
    }

    private static void testStartMidYear(TimestampDriver driver) throws NumericException, SqlException {
        final TimestampSampler sampler = driver.getTimestampSampler(1, 'y', 0);
        sampler.setStart(driver.parseFloorLiteral("2024-03-15T08:00:00.000000Z"));
        assertRound(driver, sampler, "2025-02-10T00:00:00.000000Z", "2024-03-15T08:00:00.000000Z");
        assertRound(driver, sampler, "2025-03-15T07:59:59.999999Z", "2024-03-15T08:00:00.000000Z");
        assertRound(driver, sampler, "2025-03-15T08:00:00.000000Z", "2025-03-15T08:00:00.000000Z");

        // the grid of a multi-year stride starts in the year of the anchor, not in 1970
        final TimestampSampler twoYearSampler = driver.getTimestampSampler(2, 'y', 0);
        twoYearSampler.setStart(driver.parseFloorLiteral("2025-03-15T08:00:00.000000Z"));
        assertRound(driver, twoYearSampler, "2025-03-15T08:00:00.000000Z", "2025-03-15T08:00:00.000000Z");
        assertRound(driver, twoYearSampler, "2026-12-31T00:00:00.000000Z", "2025-03-15T08:00:00.000000Z");
        assertRound(driver, twoYearSampler, "2027-03-15T08:00:00.000000Z", "2027-03-15T08:00:00.000000Z");
        assertRound(driver, twoYearSampler, "2025-03-01T00:00:00.000000Z", "2023-03-15T08:00:00.000000Z");

        // an anchor on Feb 29 clamps to Feb 28 in non-leap years
        sampler.setStart(driver.parseFloorLiteral("2024-02-29T00:00:00.000000Z"));
        assertRound(driver, sampler, "2025-02-28T12:00:00.000000Z", "2025-02-28T00:00:00.000000Z");
        assertRound(driver, sampler, "2025-02-27T23:59:59.999999Z", "2024-02-29T00:00:00.000000Z");
        assertRound(driver, sampler, "2028-02-29T00:00:00.000000Z", "2028-02-29T00:00:00.000000Z");
        assertRound(driver, sampler, "2028-02-28T23:59:59.999999Z", "2027-02-28T00:00:00.000000Z");
    }

    private void testRound(int stepYears, String timestamp, String expectedRounded) throws NumericException {
        final YearTimestampMicrosSampler samplerUs = new YearTimestampMicrosSampler(stepYears);
        samplerUs.setStart(0);
        final long tsUs = MicrosFormatUtils.parseUTCTimestamp(timestamp);
        final long expectedUs = MicrosFormatUtils.parseUTCTimestamp(expectedRounded);
        Assert.assertEquals(expectedUs, samplerUs.round(tsUs));

        final YearTimestampNanosSampler samplerNs = new YearTimestampNanosSampler(stepYears);
        samplerNs.setStart(0);
        final long tsNs = tsUs * Nanos.MICRO_NANOS;
        Assert.assertEquals(expectedUs * Nanos.MICRO_NANOS, samplerNs.round(tsNs));
    }

    private void testRoundMatchesFloor(TimestampDriver timestampDriver) throws NumericException, SqlException {
        final String[] src = new String[]{
                "1967-12-31T01:11:42.123456789Z",
                "1970-01-01T00:00:00.000000000Z",
                "1970-01-05T00:00:00.000000000Z",
                "2013-12-31T00:00:00.000000000Z",
                "2014-01-01T01:12:12.000000001Z",
                "2014-02-12T12:12:12.123456789Z",
                "2025-09-04T10:45:01.987654321Z",
        };

        final TimestampSampler sampler = timestampDriver.getTimestampSampler(1, 'y', 0);
        sampler.setStart(0);

        final TimestampDriver.TimestampFloorMethod floorMethod = timestampDriver.getTimestampFloorMethod("year");
        final TimestampDriver.TimestampFloorWithStrideMethod floorWithStrideMethod = timestampDriver.getTimestampFloorWithStrideMethod("year");
        final TimestampDriver.TimestampFloorWithOffsetMethod floorWithOffsetMethod = timestampDriver.getTimestampFloorWithOffsetMethod('y');
        for (int i = 0; i < src.length; i++) {
            final long ts = timestampDriver.parseFloorLiteral(src[i]);
            final long roundedTs = sampler.round(ts);
            Assert.assertEquals(floorMethod.floor(ts), roundedTs);
            Assert.assertEquals(floorWithStrideMethod.floor(ts, 1), roundedTs);
            Assert.assertEquals(floorWithOffsetMethod.floor(ts, 1, 0), roundedTs);
        }
    }

    private void testSampler(int stepYears, String expected) throws NumericException {
        testSampler(stepYears, expected, ColumnType.TIMESTAMP_MICRO);
        testSampler(stepYears, expected, ColumnType.TIMESTAMP_NANO);
    }

    private void testSampler(int stepYears, String expected, int timestampType) throws NumericException {
        StringSink sink = new StringSink();
        TimestampSampler sampler = ColumnType.isTimestampMicro(timestampType)
                ? new YearTimestampMicrosSampler(4)
                : new YearTimestampNanosSampler(4);
        TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        long timestamp = driver.parseFloorLiteral("2018-11-16T15:00:00.000000Z");
        sampler.setStart(timestamp);
        for (int i = 0; i < 20; i++) {
            long ts = sampler.nextTimestamp(timestamp, stepYears);
            sink.putISODate(driver, ts).put('\n');
            if (stepYears == 1) {
                Assert.assertEquals(timestamp, sampler.previousTimestamp(ts));
            }
            timestamp = ts;
        }
        TestUtils.assertEquals(AbstractCairoTest.replaceTimestampSuffix(expected, ColumnType.nameOf(timestampType)), sink);
    }
}
