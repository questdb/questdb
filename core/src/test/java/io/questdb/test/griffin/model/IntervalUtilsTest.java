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

import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.LongList;
import io.questdb.std.NumericException;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.microtime.TimeZoneRulesMicros;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.datetime.nanotime.TimeZoneRulesNanos;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Random;

public class IntervalUtilsTest {
    private static final Log LOG = LogFactory.getLog(IntervalUtilsTest.class);
    private final StringSink sink = new StringSink();

    @Test
    public void testIntersectEmpty() {
        LongList intervals = new LongList();
        // A

        // B
        add(intervals, -20, -2);
        add(intervals, 1, 2);

        runTestIntersectInplace(intervals, 0, "");
    }

    @Test
    public void testIntersectInplace() {
        LongList intervals = new LongList();
        // A
        add(intervals, -1, 10);

        // B
        add(intervals, 1, 2);
        add(intervals, 3, 4);

        runTestIntersectInplace(intervals, 2, "[1,4]");
    }

    @Test
    public void testIntersectInplace2() {
        LongList intervals = new LongList();
        // A
        add(intervals, -1, 10);

        // B
        add(intervals, 1, 2);
        add(intervals, 4, 5);

        runTestIntersectInplace(intervals, 2, "[1,2], [4,5]");
    }

    @Test
    public void testIntersectInplace3() {
        LongList intervals = new LongList();
        // A
        add(intervals, -5, -3);
        add(intervals, -1, 10);
        add(intervals, 12, 13);

        // B
        add(intervals, -20, -10);
        add(intervals, 1, 2);
        add(intervals, 4, 5);
        add(intervals, 7, 7);
        add(intervals, 9, 12);

        runTestIntersectInplace(intervals, 6, "[1,2], [4,5], [7,7], [9,10], [12,12]");
    }

    @Test
    public void testIntersectInplace4() {
        LongList intervals = new LongList();
        // A
        add(intervals, -5, -3);
        add(intervals, -1, 10);
        add(intervals, 12, 13);

        // B
        add(intervals, -20, -2);
        add(intervals, 1, 2);
        add(intervals, 4, 5);
        add(intervals, 7, 7);
        add(intervals, 9, 12);

        runTestIntersectInplace(intervals, 6, "[-5,-3], [1,2], [4,5], [7,7], [9,10], [12,12]");
    }

    @Test
    public void testIntersectInplaceLong() {
        LongList intervals = new LongList();
        // A
        add(intervals, -1, 10);
        add(intervals, 12, 13);

        // B
        add(intervals, 1, 2);
        add(intervals, 4, 5);
        add(intervals, 7, 7);
        add(intervals, 9, 12);

        runTestIntersectInplace(intervals, 4, "[1,2], [4,5], [7,7], [9,10], [12,12]");
    }

    @Test
    public void testIntersectInplaceCopiedIntervalAboveNextB() {
        // This test covers line 328 in intersectInPlace:
        // When an A interval is copied to the end (because it would be overwritten),
        // and the copied interval is then compared with a later B interval
        // where aHi < bLo (a fully above b), we increment aUpper.
        LongList intervals = new LongList();
        // A
        add(intervals, 0, 5);
        add(intervals, 10, 15);

        // B
        add(intervals, 0, 2);  // intersects with A[0]
        add(intervals, 20, 25);  // no intersection with A[1] or copied A[0]

        // When A[0] intersects B[0], A[0] is copied to end since writePoint==aLower.
        // Then the copied interval [0,5] is compared with B[1]=[20,25].
        // Since 5 < 20, aHi < bLo triggers the aUpper++ branch.
        runTestIntersectInplace(intervals, 4, "[0,2]");
    }

    @Test
    public void testIntersectInplaceCopiedIntervalPartialOverlap() {
        // This test covers line 341 in intersectInPlace:
        // When a copied A interval intersects a B interval where aHi < bHi
        // (b hanging lower than a), we increment aUpper.
        LongList intervals = new LongList();
        // A
        add(intervals, 0, 5);
        add(intervals, 100, 110);

        // B
        add(intervals, 0, 2);  // intersects A[0], aHi(5) >= bHi(2), so intervalB++, A[0] copied
        add(intervals, 4, 20); // intersects copied A[0]=[0,5] where aHi(5) < bHi(20)

        // Iteration 1: A[0]=[0,5] intersects B[0]=[0,2]. Since aHi >= bHi, intervalB++.
        //              A[0] is copied to end, aUpperSize increases.
        // Iteration 2: Copied interval [0,5] intersects B[1]=[4,20].
        //              aHi(5) < bHi(20), so aUpper++ is triggered (line 341).
        // Note: gap between [0,2] and [4,5] prevents merging by append().
        runTestIntersectInplace(intervals, 4, "[0,2], [4,5]");
    }

    @Test
    public void testIntersectInplaceDropsInvertedIntervals() {
        // Inverted pair inside a valid interval in the other list must not survive intersection.
        LongList intervals = new LongList();
        add(intervals, 100, 99);
        add(intervals, 0, 200);
        runTestIntersectInplace(intervals, 2, "");

        // Inverted pair adjacent to a valid interval must not shrink the valid interval via append().
        intervals.clear();
        add(intervals, 0, 100);
        add(intervals, 100, 99);
        add(intervals, 105, 110);
        add(intervals, 0, 200);
        runTestIntersectInplace(intervals, 6, "[0,100], [105,110]");

        // Wide inverted pair between valid intervals.
        intervals.clear();
        add(intervals, 0, 10);
        add(intervals, 50, 20);
        add(intervals, 60, 70);
        add(intervals, 0, 100);
        runTestIntersectInplace(intervals, 6, "[0,10], [60,70]");

        // Both lists contain inverted pairs alongside valid overlapping intervals.
        intervals.clear();
        add(intervals, 10, 8);
        add(intervals, 10, 12);
        add(intervals, 9, 8);
        add(intervals, 9, 15);
        runTestIntersectInplace(intervals, 4, "[10,12]");

        // Both lists contain only inverted pairs.
        intervals.clear();
        add(intervals, 100, 99);
        add(intervals, 100, 99);
        runTestIntersectInplace(intervals, 2, "");
    }

    @Test
    public void testIntersectRandomInplaceVsNonInplace() {
        long seed = System.currentTimeMillis();
        Random r = new Random(seed);
        LongList intervals = new LongList();
        int aSize = r.nextInt(100) + 10;
        int bSize = r.nextInt(100);

        long aPos = r.nextInt(1000) - r.nextInt(1000);
        long bPos = r.nextInt(1000) - r.nextInt(1000);

        // A
        for (int i = 0; i < aSize; i++) {
            add(intervals, aPos, aPos += r.nextInt(100));
            aPos += r.nextInt(100);
        }

        // B
        LongList bIntervals = new LongList();
        for (int i = 0; i < bSize; i++) {
            add(bIntervals, bPos, bPos += r.nextInt(100));
            bPos += r.nextInt(100);
        }

        LongList expected = new LongList();
        // non-in place algo, supposed to be correct
        intersect(intervals, bIntervals, expected);
        String expectedStr = toIntervalString(expected, 0);

        intervals.add(bIntervals);
        runTestIntersectInplace(intervals, aSize * 2, expectedStr);
    }

    @Test
    public void testInvertEmpty() {
        // the complement of no interval at all is every timestamp, see testInvertFullRange() for back
        runTestInvertInplace(new LongList(), 0, "[null,9223372036854775807]");

        LongList intervals = new LongList();
        // A
        add(intervals, 1, 2);

        // B is empty
        runTestInvertInplace(intervals, 2, "[null,9223372036854775807]");
    }

    @Test
    public void testInvertFullRange() {
        LongList intervals = new LongList();
        // B
        add(intervals, Long.MIN_VALUE, Long.MAX_VALUE);

        IntervalUtils.invert(intervals, 0);
        Assert.assertEquals(0, intervals.size());
    }

    @Test
    public void testInvertSimple() {
        LongList intervals = new LongList();
        // A
        add(intervals, -20, -2);

        // B
        add(intervals, 1, 2);

        runTestInvertInplace(intervals, 2, "[null,0], [3,9223372036854775807]");
    }

    @Test
    public void testInvertWithNegativeInfinity() {
        LongList intervals = new LongList();
        // A
        intervals.add(1);

        // B
        add(intervals, 2, 100);
        add(intervals, 200, Long.MAX_VALUE);

        runTestInvertInplace(intervals, 1, "[null,1], [101,199]");
    }

    @Test
    public void testInvertWithPositiveInfinity() {
        LongList intervals = new LongList();
        // A

        // B
        add(intervals, Long.MIN_VALUE, 2);
        add(intervals, 100, 200);

        runTestInvertInplace(intervals, 0, "[3,99], [201,9223372036854775807]");
    }

    @Test
    public void testIsInEmptyIntervalList() {
        LongList intervals = new LongList();
        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 123));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 123));
    }

    @Test
    public void testIsInListWithEvenNumberOfIntervals() {
        LongList intervals = new LongList();
        add(intervals, 100, 102);
        add(intervals, 122, 124);

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 99));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 99));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 101));
        Assert.assertEquals(0, IntervalUtils.findInterval(intervals, 101));

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 103));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 103));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 122));
        Assert.assertEquals(1, IntervalUtils.findInterval(intervals, 122));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 123));
        Assert.assertEquals(1, IntervalUtils.findInterval(intervals, 123));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 124));
        Assert.assertEquals(1, IntervalUtils.findInterval(intervals, 124));

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 125));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 125));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 100));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 102));
    }

    @Test
    public void testIsInListWithOddNumberOfIntervals() {
        LongList intervals = new LongList();
        add(intervals, 100, 102);
        add(intervals, 122, 124);
        add(intervals, 150, 155);

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 99));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 99));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 101));
        Assert.assertEquals(0, IntervalUtils.findInterval(intervals, 101));

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 103));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 103));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 123));
        Assert.assertEquals(1, IntervalUtils.findInterval(intervals, 123));

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 125));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 125));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 151));
        Assert.assertEquals(2, IntervalUtils.findInterval(intervals, 151));

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 156));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 156));
    }

    @Test
    public void testIsInListWithOneInterval() {
        LongList intervals = new LongList();
        add(intervals, 100, 102);

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 99));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 99));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 100));
        Assert.assertEquals(0, IntervalUtils.findInterval(intervals, 100));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 101));
        Assert.assertEquals(0, IntervalUtils.findInterval(intervals, 101));

        Assert.assertTrue(IntervalUtils.isInIntervals(intervals, 102));
        Assert.assertEquals(0, IntervalUtils.findInterval(intervals, 102));

        Assert.assertFalse(IntervalUtils.isInIntervals(intervals, 103));
        Assert.assertEquals(-1, IntervalUtils.findInterval(intervals, 103));
    }

    @Test
    public void testLastAContainsWhoelBUnionAllAfterB() {
        LongList intervals = new LongList();
        // A
        add(intervals, 1, 2);
        add(intervals, 3, 4);
        add(intervals, 50, 250);

        // B
        add(intervals, 100, 101);
        add(intervals, 200, 201);
        add(intervals, 205, 206);

        runTestUnionInPlace(intervals, 6, "[1,2], [3,4], [50,250]");
    }

    @Test
    public void testLocalIntervalsToUtcCachedTransitions() throws NumericException {
        final long hour = Micros.HOUR_MICROS;

        // Europe/Berlin (positive UTC offsets: +1h winter, +2h summer).
        // Spring forward 2024-03-31 02:00 -> 03:00 (01:00Z); fall back 2024-10-27 03:00 -> 02:00 (01:00Z).
        final TimeZoneRules berlin = new TimeZoneRulesMicros(ZoneId.of("Europe/Berlin").getRules());
        final long berlinWinterDay1 = MicrosTimestampDriver.floor("2024-01-10T09:00:00.000000Z");
        final long berlinWinterDay2 = MicrosTimestampDriver.floor("2024-01-11T09:00:00.000000Z");
        final long berlinSummerPreFall = MicrosTimestampDriver.floor("2024-10-26T09:00:00.000000Z");
        final long berlinFallDay = MicrosTimestampDriver.floor("2024-10-27T00:00:00.000000Z");
        final long berlinSpringDay = MicrosTimestampDriver.floor("2024-03-31T00:00:00.000000Z");

        final LongList intervals = new LongList();
        // Prefix outside startIndex stays untouched.
        add(intervals, 1, 2);
        // 1. Cold miss in winter -> caches [start, 2024-03-31T01:00Z) with +1h.
        intervals.add(berlinWinterDay1, berlinWinterDay1 + hour - 1);
        // 2. Cache hit for both lo and hi in winter.
        intervals.add(berlinWinterDay2, berlinWinterDay2 + hour - 1);
        // 3. Spring-forward gap [02:15, 02:45] falls completely inside the skipped hour -> dropped.
        intervals.add(berlinSpringDay + 2 * hour + 15 * Micros.MINUTE_MICROS, berlinSpringDay + 2 * hour + 45 * Micros.MINUTE_MICROS);
        // 4. Cold miss in summer -> caches [start, 2024-10-27T01:00Z) with +2h, offsetAfter = +1h.
        intervals.add(berlinSummerPreFall, berlinSummerPreFall + hour - 1);
        // 5. Cache hit for both lo and hi across fall-back repeat: [02:30, 02:45] repeats at 00:30Z..00:45Z and 01:30Z..01:45Z.
        intervals.add(berlinFallDay + 2 * hour + 30 * Micros.MINUTE_MICROS, berlinFallDay + 2 * hour + 45 * Micros.MINUTE_MICROS);
        // 6. Cache hit where hi repeats right on transition boundary: [00:00, 02:00] -> [22:00Z, 00:00Z] and [01:00Z, 01:00Z].
        intervals.add(berlinFallDay, berlinFallDay + 2 * hour);
        // 7. Jump backward before cached nextTransitionFrom -> cache miss, resolves with +1h.
        intervals.add(berlinWinterDay1 - 24 * hour, berlinWinterDay1 - 23 * hour - 1);
        // 8. Unbounded endpoints stay unbounded.
        intervals.add(Long.MIN_VALUE, berlinWinterDay1 - 48 * hour);
        intervals.add(berlinFallDay + 48 * hour, Long.MAX_VALUE);

        IntervalUtils.localIntervalsToUtc(berlin, intervals, 2);
        // Expected intervals from startIndex=2 onward, sorted & merged because fall-back splits ran unionBracketExpandedIntervals.
        final LongList expected = new LongList();
        add(expected, 1, 2);
        expected.add(Long.MIN_VALUE, berlinWinterDay1 - 48 * hour - hour);
        expected.add(berlinWinterDay1 - 25 * hour, berlinWinterDay1 - 24 * hour - 1);
        expected.add(berlinWinterDay1 - hour, berlinWinterDay1 - 1);
        expected.add(berlinWinterDay2 - hour, berlinWinterDay2 - 1);
        expected.add(berlinSummerPreFall - 2 * hour, berlinSummerPreFall - hour - 1);
        // [2024-10-27 00:00, 02:00] -> [2024-10-26T22:00Z, 2024-10-27T00:00Z] + [01:00Z, 01:00Z]
        expected.add(berlinFallDay - 2 * hour, berlinFallDay);
        // [2024-10-27 02:30, 02:45] -> [00:30Z, 00:45Z] + [01:30Z, 01:45Z]
        expected.add(berlinFallDay + 30 * Micros.MINUTE_MICROS, berlinFallDay + 45 * Micros.MINUTE_MICROS);
        expected.add(berlinFallDay + hour, berlinFallDay + hour);
        expected.add(berlinFallDay + hour + 30 * Micros.MINUTE_MICROS, berlinFallDay + hour + 45 * Micros.MINUTE_MICROS);
        expected.add(berlinFallDay + 47 * hour, Long.MAX_VALUE);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        // Near-underflow with positive cached offset (canSubtractOffset false branch for offset >= 0):
        // cached multi-interval conversion must match an uncached single-interval conversion.
        final LongList uncached = new LongList();
        uncached.add(Long.MIN_VALUE + 1, Long.MIN_VALUE + 10);
        IntervalUtils.localIntervalsToUtc(berlin, uncached, 0);
        intervals.clear();
        intervals.add(berlinWinterDay1, berlinWinterDay1 + hour);
        intervals.add(Long.MIN_VALUE + 1, Long.MIN_VALUE + 10);
        IntervalUtils.localIntervalsToUtc(berlin, intervals, 0);
        Assert.assertEquals(2 + uncached.size(), intervals.size());
        Assert.assertEquals(berlinWinterDay1 - hour, intervals.getQuick(0));
        Assert.assertEquals(berlinWinterDay1, intervals.getQuick(1));
        for (int i = 0; i < uncached.size(); i++) {
            Assert.assertEquals(uncached.getQuick(i), intervals.getQuick(2 + i));
        }

        // America/New_York (negative UTC offsets: -5h winter, -4h summer) + near-overflow (canSubtractOffset false branch for offset < 0).
        final TimeZoneRules newYork = new TimeZoneRulesMicros(ZoneId.of("America/New_York").getRules());
        final long nyWinterDay1 = MicrosTimestampDriver.floor("2024-01-10T09:00:00.000000Z");
        final long nyWinterDay2 = MicrosTimestampDriver.floor("2024-01-11T09:00:00.000000Z");
        uncached.clear();
        uncached.add(Long.MAX_VALUE - 10, Long.MAX_VALUE - 1);
        IntervalUtils.localIntervalsToUtc(newYork, uncached, 0);
        intervals.clear();
        intervals.add(nyWinterDay1, nyWinterDay1 + hour - 1);
        intervals.add(nyWinterDay2, nyWinterDay2 + hour - 1);
        intervals.add(Long.MAX_VALUE - 10, Long.MAX_VALUE - 1);
        IntervalUtils.localIntervalsToUtc(newYork, intervals, 0);
        Assert.assertEquals(4 + uncached.size(), intervals.size());
        Assert.assertEquals(nyWinterDay1 + 5 * hour, intervals.getQuick(0));
        Assert.assertEquals(nyWinterDay1 + 6 * hour - 1, intervals.getQuick(1));
        Assert.assertEquals(nyWinterDay2 + 5 * hour, intervals.getQuick(2));
        Assert.assertEquals(nyWinterDay2 + 6 * hour - 1, intervals.getQuick(3));
        for (int i = 0; i < uncached.size(); i++) {
            Assert.assertEquals(uncached.getQuick(i), intervals.getQuick(4 + i));
        }

        // Asia/Tokyo (non-fixed historic transitions, no future DST -> nextTransition == Long.MAX_VALUE).
        final TimeZoneRules tokyo = new TimeZoneRulesMicros(ZoneId.of("Asia/Tokyo").getRules());
        final long tokyoDay1 = MicrosTimestampDriver.floor("2025-01-10T09:00:00.000000Z");
        final long tokyoDay2 = MicrosTimestampDriver.floor("2025-01-11T09:00:00.000000Z");
        intervals.clear();
        intervals.add(tokyoDay1, tokyoDay1 + hour - 1);
        intervals.add(tokyoDay2, tokyoDay2 + hour - 1);
        IntervalUtils.localIntervalsToUtc(tokyo, intervals, 0);
        Assert.assertEquals(4, intervals.size());
        Assert.assertEquals(tokyoDay1 - 9 * hour, intervals.getQuick(0));
        Assert.assertEquals(tokyoDay1 - 8 * hour - 1, intervals.getQuick(1));
        Assert.assertEquals(tokyoDay2 - 9 * hour, intervals.getQuick(2));
        Assert.assertEquals(tokyoDay2 - 8 * hour - 1, intervals.getQuick(3));
    }

    @Test
    public void testLocalIntervalsToUtcDescendingDstTransitions() throws NumericException {
        final long hour = Micros.HOUR_MICROS;
        final long minute = Micros.MINUTE_MICROS;

        // 1. Fall-back descending regression: an interval after the fall-back repeat followed by
        // an earlier interval inside the repeat must NOT cache-hit onto the second occurrence and
        // drop the first occurrence.
        final TimeZoneRules berlin = new TimeZoneRulesMicros(ZoneId.of("Europe/Berlin").getRules());
        final long berlinFall = MicrosTimestampDriver.floor("2024-10-27T00:00:00.000000Z");
        final LongList intervals = new LongList();
        intervals.add(berlinFall + 4 * hour, berlinFall + 4 * hour + 30 * minute);
        intervals.add(berlinFall + 3 * hour, berlinFall + 3 * hour + 15 * minute);
        intervals.add(berlinFall + 2 * hour + 30 * minute, berlinFall + 2 * hour + 45 * minute);
        intervals.add(berlinFall + 2 * hour, berlinFall + 2 * hour);
        intervals.add(berlinFall + hour, berlinFall + hour + 30 * minute);
        assertLocalIntervalsToUtcMatchesUncached(berlin, intervals, 0);
        // Verify exact intervals for [02:30, 02:45] both occurrences are present: [00:30Z, 00:45Z] & [01:30Z, 01:45Z].
        final LongList berlinCheck = new LongList();
        berlinCheck.add(berlinFall + 4 * hour, berlinFall + 4 * hour + 30 * minute);
        berlinCheck.add(berlinFall + 2 * hour + 30 * minute, berlinFall + 2 * hour + 45 * minute);
        IntervalUtils.localIntervalsToUtc(berlin, berlinCheck, 0);
        final LongList expected = new LongList();
        expected.add(berlinFall + 30 * minute, berlinFall + 45 * minute); // 00:30Z..00:45Z (first occurrence, CEST +2h)
        expected.add(berlinFall + hour + 30 * minute, berlinFall + hour + 45 * minute); // 01:30Z..01:45Z (second occurrence, CET +1h)
        expected.add(berlinFall + 3 * hour, berlinFall + 3 * hour + 30 * minute); // 03:00Z..03:30Z (CET +1h)
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(berlinCheck, 0));

        // America/New_York fall-back (negative offsets: -4h -> -5h) & spring-forward gap descending.
        final TimeZoneRules newYork = new TimeZoneRulesMicros(ZoneId.of("America/New_York").getRules());
        final long nyFall = MicrosTimestampDriver.floor("2024-11-03T00:00:00.000000Z");
        intervals.clear();
        intervals.add(nyFall + 3 * hour, nyFall + 3 * hour + 30 * minute);
        intervals.add(nyFall + hour + 15 * minute, nyFall + hour + 45 * minute);
        intervals.add(nyFall + 30 * minute, nyFall + 45 * minute);
        assertLocalIntervalsToUtcMatchesUncached(newYork, intervals, 0);

        final long nySpring = MicrosTimestampDriver.floor("2024-03-10T00:00:00.000000Z");
        intervals.clear();
        intervals.add(nySpring + 4 * hour, nySpring + 4 * hour + 30 * minute);
        intervals.add(nySpring + 2 * hour + 15 * minute, nySpring + 2 * hour + 45 * minute); // entirely in gap -> dropped
        intervals.add(nySpring + 2 * hour + 30 * minute, nySpring + 3 * hour + 30 * minute); // lo in gap
        intervals.add(nySpring + hour + 30 * minute, nySpring + 2 * hour + 30 * minute); // hi in gap
        intervals.add(nySpring + hour, nySpring + hour + 30 * minute);
        assertLocalIntervalsToUtcMatchesUncached(newYork, intervals, 0);

        // Southern Hemisphere fall-back (Australia/Sydney) and nanosecond Europe/London fall-back descending.
        final TimeZoneRules sydney = new TimeZoneRulesMicros(ZoneId.of("Australia/Sydney").getRules());
        final long sydFall = MicrosTimestampDriver.floor("2024-04-07T00:00:00.000000Z");
        intervals.clear();
        intervals.add(sydFall + 4 * hour, sydFall + 4 * hour + 30 * minute);
        intervals.add(sydFall + 2 * hour + 15 * minute, sydFall + 2 * hour + 45 * minute);
        assertLocalIntervalsToUtcMatchesUncached(sydney, intervals, 0);

        final TimeZoneRules londonNanos = new TimeZoneRulesNanos(ZoneId.of("Europe/London").getRules());
        final long lonFallNanos = Nanos.toNanos(2024, true, 10, 27, 0, 0);
        intervals.clear();
        intervals.add(lonFallNanos + 3 * Nanos.HOUR_NANOS, lonFallNanos + 3 * Nanos.HOUR_NANOS + 10 * Nanos.MINUTE_NANOS);
        intervals.add(lonFallNanos + Nanos.HOUR_NANOS + 15 * Nanos.MINUTE_NANOS, lonFallNanos + Nanos.HOUR_NANOS + 30 * Nanos.MINUTE_NANOS);
        assertLocalIntervalsToUtcMatchesUncached(londonNanos, intervals, 0);

        // 2. Cross-timezone FiberLocal isolation: warming the scratch buffer with America/New_York
        // must never leak into a subsequent Europe/London call on the same thread (including when
        // London starts with a gap/repeat or open-ended interval).
        final TimeZoneRules london = new TimeZoneRulesMicros(ZoneId.of("Europe/London").getRules());
        final long jan15 = MicrosTimestampDriver.floor("2025-01-15T10:00:00.000000Z");
        intervals.clear();
        intervals.add(jan15 + hour, jan15 + 2 * hour);
        intervals.add(jan15, jan15 + 30 * minute);
        IntervalUtils.localIntervalsToUtc(newYork, intervals, 0);

        intervals.clear();
        intervals.add(Long.MIN_VALUE, jan15 + hour);
        intervals.add(Long.MIN_VALUE, jan15);
        intervals.add(jan15 + 2 * hour, Long.MAX_VALUE);
        intervals.add(jan15 + 3 * hour, Long.MAX_VALUE);
        assertLocalIntervalsToUtcMatchesUncached(london, intervals, 0);

        // 3. Single-interval (N=1) uncached paths: normal, inverted, gap, fall-back split, wide
        // DST-straddling, open-ended, and non-zero startIndex prefix preservation.
        final long jul15 = MicrosTimestampDriver.floor("2025-07-15T10:00:00.000000Z");
        intervals.clear();
        add(intervals, 7, 9);
        intervals.add(jan15 + hour, jan15); // inverted single interval -> dropped, prefix kept
        IntervalUtils.localIntervalsToUtc(newYork, intervals, 2);
        TestUtils.assertEquals("[7,9]", toIntervalString(intervals, 0));

        intervals.clear();
        add(intervals, 7, 9);
        intervals.add(nySpring + 2 * hour + 15 * minute, nySpring + 2 * hour + 45 * minute); // gap -> dropped
        IntervalUtils.localIntervalsToUtc(newYork, intervals, 2);
        TestUtils.assertEquals("[7,9]", toIntervalString(intervals, 0));

        intervals.clear();
        add(intervals, 7, 9);
        intervals.add(nyFall + hour + 15 * minute, nyFall + hour + 45 * minute); // split -> 2 UTC intervals + prefix
        assertLocalIntervalsToUtcMatchesUncached(newYork, intervals, 2);

        intervals.clear();
        intervals.add(jan15, jul15); // wide straddling spring DST
        assertLocalIntervalsToUtcMatchesUncached(newYork, intervals, 0);

        // Single interval whose transition-free lo resolves from cachedOffset (-5h) while
        // hi overflows hi - offset and clamps end to Long.MAX_VALUE.
        intervals.clear();
        intervals.add(jan15, Long.MAX_VALUE - 10);
        IntervalUtils.localIntervalsToUtc(newYork, intervals, 0);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(jan15 + 5 * hour, intervals.getQuick(0));
        Assert.assertEquals(Long.MAX_VALUE, intervals.getQuick(1));

        // Single interval with lo-only fall-back hole: [2024-10-27 02:30, 04:00] in Europe/Berlin
        // splits into [00:30Z, 00:59:59.999999Z] and [01:30Z, 03:00Z].
        intervals.clear();
        intervals.add(berlinFall + 2 * hour + 30 * minute, berlinFall + 4 * hour);
        IntervalUtils.localIntervalsToUtc(berlin, intervals, 0);
        expected.clear();
        expected.add(berlinFall + 30 * minute, berlinFall + hour - 1);
        expected.add(berlinFall + hour + 30 * minute, berlinFall + 3 * hour);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        // Single interval spanning two distinct fall-back transitions (two holes -> three UTC pieces):
        // [2024-10-27 02:30, 2025-10-26 02:30] in Europe/Berlin.
        final long berlinFall2025 = MicrosTimestampDriver.floor("2025-10-26T00:00:00.000000Z");
        intervals.clear();
        intervals.add(berlinFall + 2 * hour + 30 * minute, berlinFall2025 + 2 * hour + 30 * minute);
        IntervalUtils.localIntervalsToUtc(berlin, intervals, 0);
        expected.clear();
        expected.add(berlinFall + 30 * minute, berlinFall + hour - 1);
        expected.add(berlinFall + hour + 30 * minute, berlinFall2025 + 30 * minute);
        expected.add(berlinFall2025 + hour, berlinFall2025 + hour + 30 * minute);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        intervals.clear();
        intervals.add(Long.MIN_VALUE, Long.MAX_VALUE);
        IntervalUtils.localIntervalsToUtc(newYork, intervals, 0);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(Long.MIN_VALUE, intervals.getQuick(0));
        Assert.assertEquals(Long.MAX_VALUE, intervals.getQuick(1));

        // 4. Custom TimeZoneRules inheriting default getLocalTransitionFreeRange (returns false)
        // must still produce exact UTC intervals on ascending, descending, gap, and repeat batches.
        final TimeZoneRules noRangeSupport = new SlowOnlyTimeZoneRules(berlin);
        intervals.clear();
        intervals.add(berlinFall + 4 * hour, berlinFall + 4 * hour + 30 * minute);
        intervals.add(berlinFall + 2 * hour + 30 * minute, berlinFall + 2 * hour + 45 * minute);
        intervals.add(berlinFall - 2 * hour, berlinFall - hour);
        final LongList actualCustom = new LongList();
        actualCustom.add(intervals);
        IntervalUtils.localIntervalsToUtc(noRangeSupport, actualCustom, 0);
        final LongList expectedCustom = new LongList();
        expectedCustom.add(intervals);
        IntervalUtils.localIntervalsToUtc(berlin, expectedCustom, 0);
        TestUtils.assertEquals(toIntervalString(expectedCustom, 0), toIntervalString(actualCustom, 0));
    }

    @Test
    public void testLocalIntervalsToUtcDescendingUsesTransitionFreeCache() throws NumericException {
        final long minute = Micros.MINUTE_MICROS;
        final long second = Micros.SECOND_MICROS;
        final long hour = Micros.HOUR_MICROS;
        final long day = Micros.DAY_MICROS;

        // 1. 1,000 descending, ascending, and random-order slots within one DST season (NY Jan/Jul/Dec).
        final CountingTimeZoneRules ny = new CountingTimeZoneRules(new TimeZoneRulesMicros(ZoneId.of("America/New_York").getRules()));
        final long[] seasons = {
                MicrosTimestampDriver.floor("2025-01-15T00:00:00.000000Z"),
                MicrosTimestampDriver.floor("2025-07-15T00:00:00.000000Z"),
                MicrosTimestampDriver.floor("2025-12-15T00:00:00.000000Z")
        };
        final Rnd rnd = TestUtils.generateRandom(LOG);
        for (long seasonStart : seasons) {
            final LongList desc = new LongList(2_000);
            final LongList asc = new LongList(2_000);
            for (int i = 0; i < 1_000; i++) {
                final long loAsc = seasonStart + i * minute;
                asc.add(loAsc, loAsc + 30 * second);
                final long loDesc = seasonStart + (999 - i) * minute;
                desc.add(loDesc, loDesc + 30 * second);
            }
            ny.reset();
            IntervalUtils.localIntervalsToUtc(ny, desc, 0);
            Assert.assertEquals("descending 1,000 slots in one season must hit cache after 1 lookup", 1, ny.totalCalls);

            ny.reset();
            IntervalUtils.localIntervalsToUtc(ny, asc, 0);
            Assert.assertEquals("ascending 1,000 slots in one season must hit cache after 1 lookup", 1, ny.totalCalls);

            // Reversing the descending result must match ascending exactly.
            Assert.assertEquals(asc.size(), desc.size());
            for (int i = 0; i < 1_000; i++) {
                Assert.assertEquals(asc.getQuick(2 * i), desc.getQuick(2 * (999 - i)));
                Assert.assertEquals(asc.getQuick(2 * i + 1), desc.getQuick(2 * (999 - i) + 1));
            }

            // Random permutation within the same DST season also uses a single range lookup.
            final int[] perm = new int[1_000];
            for (int i = 0; i < 1_000; i++) {
                perm[i] = i;
            }
            for (int i = 999; i > 0; i--) {
                final int j = rnd.nextInt(i + 1);
                final int tmp = perm[i];
                perm[i] = perm[j];
                perm[j] = tmp;
            }
            final LongList shuffled = new LongList(2_000);
            for (int idx : perm) {
                final long lo = seasonStart + idx * minute;
                shuffled.add(lo, lo + 30 * second);
            }
            ny.reset();
            IntervalUtils.localIntervalsToUtc(ny, shuffled, 0);
            Assert.assertEquals("shuffled 1,000 slots in one season must hit cache after 1 lookup", 1, ny.totalCalls);
            for (int i = 0; i < 1_000; i++) {
                final int orig = perm[i];
                Assert.assertEquals(asc.getQuick(2 * orig), shuffled.getQuick(2 * i));
                Assert.assertEquals(asc.getQuick(2 * orig + 1), shuffled.getQuick(2 * i + 1));
            }
        }

        // 2. 336 descending days across 2025 in Europe/London (spanning spring-forward and fall-back).
        final CountingTimeZoneRules london = new CountingTimeZoneRules(new TimeZoneRulesMicros(ZoneId.of("Europe/London").getRules()));
        final LongList londonDesc = new LongList(336 * 2);
        for (int m = 12; m >= 1; m--) {
            for (int d = 28; d >= 1; d--) {
                final long lo = Micros.toMicros(2025, false, m, d, 0, 0);
                londonDesc.add(lo, lo + day - 1);
            }
        }
        final LongList londonExpected = new LongList(londonDesc.size());
        londonExpected.add(londonDesc);
        london.reset();
        IntervalUtils.localIntervalsToUtc(london, londonDesc, 0);
        Assert.assertTrue("336 descending London days should make O(transitions) lookups, got " + london.totalCalls, london.totalCalls <= 8);
        assertLocalIntervalsToUtcMatchesUncached(london.delegate, londonExpected, 0);

        // 3. 1,000 descending days spanning 3 years (6 DST seasons) in America/New_York.
        final long start2023 = MicrosTimestampDriver.floor("2023-01-01T09:00:00.000000Z");
        final LongList ny3yrDesc = new LongList(2_000);
        for (int i = 999; i >= 0; i--) {
            final long lo = start2023 + i * day;
            ny3yrDesc.add(lo, lo + hour);
        }
        ny.reset();
        IntervalUtils.localIntervalsToUtc(ny, ny3yrDesc, 0);
        Assert.assertEquals("1,000 descending days across 6 NY DST seasons should make 6 lookups", 6, ny.totalCalls);

        // 4. Asia/Tokyo (no future DST transitions) descending 1,000 slots.
        final CountingTimeZoneRules tokyo = new CountingTimeZoneRules(new TimeZoneRulesMicros(ZoneId.of("Asia/Tokyo").getRules()));
        final LongList tokyoDesc = new LongList(2_000);
        for (int i = 999; i >= 0; i--) {
            final long lo = seasons[0] + i * minute;
            tokyoDesc.add(lo, lo + 30 * second);
        }
        tokyo.reset();
        IntervalUtils.localIntervalsToUtc(tokyo, tokyoDesc, 0);
        Assert.assertEquals("Asia/Tokyo descending 1,000 slots must make 1 lookup", 1, tokyo.totalCalls);

        // 5. Nanosecond resolution: 1,000 descending slots in America/New_York.
        final CountingTimeZoneRules nyNanos = new CountingTimeZoneRules(new TimeZoneRulesNanos(ZoneId.of("America/New_York").getRules()));
        final long jan15Nanos = Nanos.toNanos(2025, false, 1, 15, 0, 0);
        final LongList nanosDesc = new LongList(2_000);
        for (int i = 999; i >= 0; i--) {
            final long lo = jan15Nanos + i * Nanos.MINUTE_NANOS;
            nanosDesc.add(lo, lo + 30 * Nanos.SECOND_NANOS);
        }
        nyNanos.reset();
        IntervalUtils.localIntervalsToUtc(nyNanos, nanosDesc, 0);
        Assert.assertEquals("nanos descending 1,000 slots must make 1 lookup", 1, nyNanos.totalCalls);
    }

    @Test
    public void testLocalIntervalsToUtcDropsInvertedIntervals() throws NumericException {
        final long hour = Micros.HOUR_MICROS;
        final TimeZoneRules london = new TimeZoneRulesMicros(ZoneId.of("Europe/London").getRules());
        final long fallBackDay = MicrosTimestampDriver.floor("2024-10-27T00:00:00.000000Z");

        // Inverted intervals strictly inside London's fall-back repeat [01:00, 02:00) must be dropped,
        // not split into two inverted UTC intervals.
        final LongList intervals = new LongList();
        final long oneThirty = fallBackDay + hour + 30 * Micros.MINUTE_MICROS;
        intervals.add(oneThirty, oneThirty - 1);
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals(0, intervals.size());

        // Exact microsecond boundaries inside the repeat and wide inversion spanning the repeat.
        intervals.clear();
        intervals.add(fallBackDay + hour + 1, fallBackDay + hour);
        intervals.add(fallBackDay + 2 * hour - 1, fallBackDay + 2 * hour - 2);
        intervals.add(fallBackDay + hour + 45 * Micros.MINUTE_MICROS, fallBackDay + hour + 15 * Micros.MINUTE_MICROS);
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals(0, intervals.size());

        // Other DST zones during their respective fall-back hours.
        final TimeZoneRules newYork = new TimeZoneRulesMicros(ZoneId.of("America/New_York").getRules());
        final long nyFallBack = MicrosTimestampDriver.floor("2024-11-03T01:30:00.000000Z");
        intervals.clear();
        intervals.add(nyFallBack, nyFallBack - 1);
        IntervalUtils.localIntervalsToUtc(newYork, intervals, 0);
        Assert.assertEquals(0, intervals.size());

        final TimeZoneRules sydney = new TimeZoneRulesMicros(ZoneId.of("Australia/Sydney").getRules());
        final long sydFallBack = MicrosTimestampDriver.floor("2024-04-07T02:30:00.000000Z");
        intervals.clear();
        intervals.add(sydFallBack, sydFallBack - 1);
        IntervalUtils.localIntervalsToUtc(sydney, intervals, 0);
        Assert.assertEquals(0, intervals.size());

        // Nanosecond resolution during London's fall-back hour.
        final TimeZoneRules londonNanos = new TimeZoneRulesNanos(ZoneId.of("Europe/London").getRules());
        final long oneThirtyNanos = Nanos.toNanos(2024, true, 10, 27, 1, 30);
        intervals.clear();
        intervals.add(oneThirtyNanos, oneThirtyNanos - 1);
        IntervalUtils.localIntervalsToUtc(londonNanos, intervals, 0);
        Assert.assertEquals(0, intervals.size());

        // Mixed batch with non-zero startIndex, warm transition cache, inverted interval, and a valid
        // splitting interval inside the same fall-back repeat: prefix stays untouched, inverted drops,
        // and the valid intervals compact and merge accurately.
        final long preFall = MicrosTimestampDriver.floor("2024-10-26T12:00:00.000000Z");
        final long postFall = MicrosTimestampDriver.floor("2024-10-27T03:00:00.000000Z");
        intervals.clear();
        add(intervals, 1, 2); // prefix below startIndex=2
        intervals.add(preFall, preFall + hour - 1); // warms cache for BST (+1h) -> GMT (0h)
        intervals.add(oneThirty, oneThirty - 1); // inverted inside repeat -> dropped
        intervals.add(oneThirty, oneThirty + 15 * Micros.MINUTE_MICROS - 1); // valid inside repeat -> splits in 2
        intervals.add(postFall, postFall + hour - 1);
        IntervalUtils.localIntervalsToUtc(london, intervals, 2);

        final LongList expected = new LongList();
        add(expected, 1, 2);
        expected.add(preFall - hour, preFall - 1);
        expected.add(oneThirty - hour, oneThirty - hour + 15 * Micros.MINUTE_MICROS - 1);
        expected.add(oneThirty, oneThirty + 15 * Micros.MINUTE_MICROS - 1);
        expected.add(postFall, postFall + hour - 1);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        // Fixed-offset inverted pairs straddling signed long underflow/overflow boundaries must drop
        // instead of wrapping into [Long.MIN_VALUE, Long.MAX_VALUE].
        final TimeZoneRules plusTwo = new FixedTimeZoneRule(2 * hour);
        intervals.clear();
        intervals.add(Long.MIN_VALUE + 2 * hour, Long.MIN_VALUE + 2 * hour - 1);
        IntervalUtils.localIntervalsToUtc(plusTwo, intervals, 0);
        Assert.assertEquals(0, intervals.size());

        final TimeZoneRules minusTwo = new FixedTimeZoneRule(-2 * hour);
        intervals.clear();
        intervals.add(Long.MAX_VALUE - 2 * hour + 1, Long.MAX_VALUE - 2 * hour);
        IntervalUtils.localIntervalsToUtc(minusTwo, intervals, 0);
        Assert.assertEquals(0, intervals.size());
    }

    @Test
    public void testLocalIntervalsToUtcFixedOffset() throws NumericException {
        final long hour = Micros.HOUR_MICROS;
        final long day = MicrosTimestampDriver.floor("2025-01-15T10:00:00.000000Z");

        // Positive fixed offset: empty tail is a no-op, prefix stays untouched, empty (start > end) drops and compacts.
        final TimeZoneRules plusTwo = new FixedTimeZoneRule(2 * hour);
        final LongList intervals = new LongList();
        add(intervals, 10, 20);
        IntervalUtils.localIntervalsToUtc(plusTwo, intervals, 2);
        TestUtils.assertEquals("[10,20]", toIntervalString(intervals, 0));

        intervals.add(day, day + hour - 1);
        intervals.add(day + 2 * hour, day + hour); // inverted / empty -> dropped
        intervals.add(Long.MIN_VALUE, day - 1);
        intervals.add(day + 3 * hour, Long.MAX_VALUE);
        IntervalUtils.localIntervalsToUtc(plusTwo, intervals, 2);

        final LongList expected = new LongList();
        add(expected, 10, 20);
        expected.add(day - 2 * hour, day - hour - 1);
        expected.add(Long.MIN_VALUE, day - 2 * hour - 1);
        expected.add(day + hour, Long.MAX_VALUE);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        // Negative fixed offset via IANA named zone (Etc/GMT+5 is UTC-5), including unbounded
        // sentinels and upper-boundary clamping/dropping.
        final TimeZoneRules minusFive = new TimeZoneRulesMicros(ZoneId.of("Etc/GMT+5").getRules());
        Assert.assertTrue(minusFive.hasFixedOffset());
        intervals.clear();
        intervals.add(day, day + hour - 1);
        intervals.add(Long.MIN_VALUE, day - 1);
        intervals.add(day + 3 * hour, Long.MAX_VALUE);
        intervals.add(Long.MAX_VALUE - 6 * hour, Long.MAX_VALUE - hour); // clamps end to Long.MAX_VALUE
        intervals.add(Long.MAX_VALUE - 4 * hour, Long.MAX_VALUE - hour); // fully past Long.MAX_VALUE -> dropped
        IntervalUtils.localIntervalsToUtc(minusFive, intervals, 0);
        expected.clear();
        expected.add(day + 5 * hour, day + 6 * hour - 1);
        expected.add(Long.MIN_VALUE, day + 5 * hour - 1);
        expected.add(day + 8 * hour, Long.MAX_VALUE);
        expected.add(Long.MAX_VALUE - hour, Long.MAX_VALUE);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        // Positive fixed offset lower-boundary clamping and dropping.
        intervals.clear();
        intervals.add(Long.MIN_VALUE + hour, Long.MIN_VALUE + 3 * hour); // clamps start to Long.MIN_VALUE + 1
        intervals.add(Long.MIN_VALUE + 1, Long.MIN_VALUE + hour); // fully before Long.MIN_VALUE + 1 -> dropped
        IntervalUtils.localIntervalsToUtc(plusTwo, intervals, 0);
        expected.clear();
        expected.add(Long.MIN_VALUE + 1, Long.MIN_VALUE + hour);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        // Pure fast path (all intervals inside [safeLo, safeHi]) for positive, negative, and zero fixed offset.
        intervals.clear();
        intervals.add(day, day + hour - 1);
        intervals.add(day + 2 * hour, day + 3 * hour - 1);
        IntervalUtils.localIntervalsToUtc(plusTwo, intervals, 0);
        expected.clear();
        expected.add(day - 2 * hour, day - hour - 1);
        expected.add(day, day + hour - 1);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        final TimeZoneRules zeroTz = new FixedTimeZoneRule(0L);
        intervals.clear();
        intervals.add(day, day + hour - 1);
        intervals.add(day + 2 * hour, day + hour); // empty dropped on slow-path transition after fast-path prefix
        intervals.add(day + 3 * hour, day + 4 * hour - 1);
        IntervalUtils.localIntervalsToUtc(zeroTz, intervals, 0);
        expected.clear();
        expected.add(day, day + hour - 1);
        expected.add(day + 3 * hour, day + 4 * hour - 1);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        // Extreme offsets Long.MAX_VALUE and Long.MIN_VALUE + 1 (-Long.MAX_VALUE) without safeLo/safeHi overflow.
        final TimeZoneRules maxPosTz = new FixedTimeZoneRule(Long.MAX_VALUE);
        intervals.clear();
        intervals.add(0L, Long.MAX_VALUE - 1L); // fast path: exact lower bound safeLo == 0
        intervals.add(-10L, -1L); // fully below safeLo == 0 -> dropped on slow path
        intervals.add(-5L, 5L); // clamps start to Long.MIN_VALUE + 1
        IntervalUtils.localIntervalsToUtc(maxPosTz, intervals, 0);
        expected.clear();
        expected.add(Long.MIN_VALUE + 1L, -1L);
        expected.add(Long.MIN_VALUE + 1L, 5L - Long.MAX_VALUE);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

        final TimeZoneRules maxNegTz = new FixedTimeZoneRule(Long.MIN_VALUE + 1L);
        intervals.clear();
        intervals.add(Long.MIN_VALUE + 1L, 0L); // fast path: exact upper bound safeHi == 0
        intervals.add(1L, 10L); // fully above safeHi == 0 -> dropped on slow path
        intervals.add(-5L, 5L); // clamps end to Long.MAX_VALUE
        IntervalUtils.localIntervalsToUtc(maxNegTz, intervals, 0);
        expected.clear();
        expected.add(0L, Long.MAX_VALUE);
        expected.add(Long.MAX_VALUE - 5L, Long.MAX_VALUE);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));
    }

    @Test
    public void testLocalIntervalsToUtcMaxYearNanos() {
        final LongList intervals = new LongList();

        // Every IANA zone across 2262-03-09..2262-04-10 must yield non-empty, non-inverted intervals.
        final long bandStart = Nanos.toNanos(2262, false, 3, 9, 0, 0);
        for (String tz : ZoneId.getAvailableZoneIds()) {
            final TimeZoneRules rules = new TimeZoneRulesNanos(ZoneId.of(tz).getRules());
            if (rules.hasFixedOffset()) {
                continue;
            }
            for (int d = 0; d < 33; d++) {
                final long lo = bandStart + d * Nanos.DAY_NANOS;
                final long hi = lo + Nanos.DAY_NANOS - 1;
                intervals.clear();
                intervals.add(lo, hi);
                IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
                Assert.assertTrue(tz + " day " + d, intervals.size() >= 2);
                for (int i = 0, n = intervals.size(); i < n; i += 2) {
                    Assert.assertTrue(
                            tz + " inverted on day " + d + ": [" + intervals.getQuick(i) + ", " + intervals.getQuick(i + 1) + "]",
                            intervals.getQuick(i) <= intervals.getQuick(i + 1)
                    );
                }
            }
        }

        // Europe/London 2262-04-06 is in BST (+1h): single UTC interval [2262-04-05T23:00Z, 2262-04-06T22:59:59.999999999Z].
        final TimeZoneRules london = new TimeZoneRulesNanos(ZoneId.of("Europe/London").getRules());
        intervals.clear();
        intervals.add(Nanos.toNanos(2262, false, 4, 6, 0, 0), Nanos.toNanos(2262, false, 4, 6, 23, 59) + 59_999_999_999L);
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 5, 23, 0), intervals.getQuick(0));
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 6, 22, 59) + 59_999_999_999L, intervals.getQuick(1));

        // Europe/London 2262-03-30T01:30..01:45 falls entirely inside the spring-forward gap -> dropped.
        intervals.clear();
        intervals.add(Nanos.toNanos(2262, false, 3, 30, 1, 30), Nanos.toNanos(2262, false, 3, 30, 1, 45));
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals(0, intervals.size());

        // Africa/Ceuta 2262-04-06 is in CEST (+2h): single UTC interval [2262-04-05T22:00Z, 2262-04-06T21:59:59.999999999Z].
        final TimeZoneRules ceuta = new TimeZoneRulesNanos(ZoneId.of("Africa/Ceuta").getRules());
        intervals.clear();
        intervals.add(Nanos.toNanos(2262, false, 4, 6, 0, 0), Nanos.toNanos(2262, false, 4, 6, 23, 59) + 59_999_999_999L);
        IntervalUtils.localIntervalsToUtc(ceuta, intervals, 0);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 5, 22, 0), intervals.getQuick(0));
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 6, 21, 59) + 59_999_999_999L, intervals.getQuick(1));

        // Australia/Sydney 2262-04-06T02:30..02:45 repeats across the fall-back (AEDT +11h -> AEST +10h).
        final TimeZoneRules sydney = new TimeZoneRulesNanos(ZoneId.of("Australia/Sydney").getRules());
        intervals.clear();
        intervals.add(Nanos.toNanos(2262, false, 4, 6, 2, 30), Nanos.toNanos(2262, false, 4, 6, 2, 45));
        IntervalUtils.localIntervalsToUtc(sydney, intervals, 0);
        Assert.assertEquals(4, intervals.size());
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 5, 15, 30), intervals.getQuick(0));
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 5, 15, 45), intervals.getQuick(1));
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 5, 16, 30), intervals.getQuick(2));
        Assert.assertEquals(Nanos.toNanos(2262, false, 4, 5, 16, 45), intervals.getQuick(3));

        // utcIntervalsToLocal must terminate cleanly (no wrap-around loop) in 2262 and 2261.
        final long margin = 48 * Nanos.HOUR_NANOS;
        final long apr6Lo = Nanos.toNanos(2262, false, 4, 6, 0, 0);
        final long apr6Hi = apr6Lo + Nanos.DAY_NANOS - 1;
        intervals.clear();
        intervals.add(apr6Lo, apr6Hi);
        IntervalUtils.utcIntervalsToLocal(london, intervals, 0, margin);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(apr6Lo + Nanos.HOUR_NANOS, intervals.getQuick(0));
        Assert.assertEquals(apr6Hi + Nanos.HOUR_NANOS, intervals.getQuick(1));

        final TimeZoneRules cairo = new TimeZoneRulesNanos(ZoneId.of("Africa/Cairo").getRules());
        final long dec1Lo = Nanos.toNanos(2261, false, 12, 1, 0, 0);
        final long dec1Hi = dec1Lo + Nanos.DAY_NANOS - 1;
        intervals.clear();
        intervals.add(dec1Lo, dec1Hi);
        IntervalUtils.utcIntervalsToLocal(cairo, intervals, 0, margin);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(dec1Lo + 2 * Nanos.HOUR_NANOS, intervals.getQuick(0));
        Assert.assertEquals(dec1Hi + 2 * Nanos.HOUR_NANOS, intervals.getQuick(1));
    }

    @Test
    public void testLocalIntervalsToUtcNamedZoneBoundaryClamping() throws NumericException {
        // Non-fixed-offset named zones must clamp to [Long.MIN_VALUE + 1, Long.MAX_VALUE] and drop
        // out-of-range intervals, matching applyFixedOffsetToUtc() and never emitting Long.MIN_VALUE
        // (Numbers.LONG_NULL) or wrapping across signed 64-bit limits.
        final long tokyoLmtSec = 9 * 3_600L + 18 * 60L + 59L; // +09:18:59 pre-1888 LMT
        final TimeZoneRules tokyoNs = new TimeZoneRulesNanos(ZoneId.of("Asia/Tokyo").getRules());
        final TimeZoneRules tokyoUs = new TimeZoneRulesMicros(ZoneId.of("Asia/Tokyo").getRules());
        final TimeZoneRules nyNs = new TimeZoneRulesNanos(ZoneId.of("America/New_York").getRules());
        final TimeZoneRules nyUs = new TimeZoneRulesMicros(ZoneId.of("America/New_York").getRules());
        Assert.assertFalse(tokyoNs.hasFixedOffset());
        Assert.assertFalse(nyNs.hasFixedOffset());

        final LongList intervals = new LongList();
        final LongList expected = new LongList();

        // 1. Positive-offset named zone (Asia/Tokyo) at lower boundary in nanos and micros.
        final long[][] posSpecs = {
                {tokyoLmtSec * Nanos.SECOND_NANOS, Nanos.SECOND_NANOS, Nanos.HOUR_NANOS, Nanos.toNanos(2025, false, 1, 10, 9, 0)},
                {tokyoLmtSec * Micros.SECOND_MICROS, Micros.SECOND_MICROS, Micros.HOUR_MICROS, MicrosTimestampDriver.floor("2025-01-10T09:00:00.000000Z")}
        };
        final TimeZoneRules[] posRules = {tokyoNs, tokyoUs};
        for (int k = 0; k < posRules.length; k++) {
            final TimeZoneRules rules = posRules[k];
            final long offset = posSpecs[k][0];
            final long sec = posSpecs[k][1];
            final long hour = posSpecs[k][2];
            final long day2025 = posSpecs[k][3];
            final long minValidLocal = Long.MIN_VALUE + 1L + offset;
            Assert.assertEquals(offset, rules.getLocalOffset(minValidLocal));

            // Single-interval uncached: exact Long.MIN_VALUE + offset clamps start to Long.MIN_VALUE + 1.
            intervals.clear();
            intervals.add(Long.MIN_VALUE + offset, Long.MIN_VALUE + offset + 10L * sec - 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MIN_VALUE + 1L, Long.MIN_VALUE + 10L * sec - 1L);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Exact 1-tick point at Long.MIN_VALUE + offset drops (no valid UTC instant).
            intervals.clear();
            intervals.add(Long.MIN_VALUE + offset, Long.MIN_VALUE + offset);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            Assert.assertEquals(0, intervals.size());

            // One tick inside minimum valid local converts without clamping.
            intervals.clear();
            intervals.add(minValidLocal, minValidLocal + 10L * sec - 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MIN_VALUE + 1L, Long.MIN_VALUE + 10L * sec);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Wholly below minValidLocal drops instead of underflowing to max year.
            intervals.clear();
            intervals.add(Long.MIN_VALUE + 100L * sec, Long.MIN_VALUE + 110L * sec - 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            Assert.assertEquals(0, intervals.size());

            // Straddling minValidLocal clamps start to Long.MIN_VALUE + 1 instead of dropping.
            intervals.clear();
            intervals.add(Long.MIN_VALUE + 100L * sec, Long.MIN_VALUE + 10L * hour - 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MIN_VALUE + 1L, Long.MIN_VALUE + 10L * hour - 1L - offset);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Open-lower with hi wholly below minValidLocal drops.
            intervals.clear();
            intervals.add(Long.MIN_VALUE, Long.MIN_VALUE + offset);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            Assert.assertEquals(0, intervals.size());

            // Open-lower with hi at or above minValidLocal preserves Long.MIN_VALUE sentinel.
            intervals.clear();
            intervals.add(Long.MIN_VALUE, minValidLocal + 10L * sec);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MIN_VALUE, Long.MIN_VALUE + 1L + 10L * sec);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Open-upper with lo clamped preserves Long.MAX_VALUE sentinel.
            intervals.clear();
            intervals.add(Long.MIN_VALUE + offset, Long.MAX_VALUE);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MIN_VALUE + 1L, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Multi-interval cached loop: warmed 2025 cache stays intact across dropped and clamped intervals.
            intervals.clear();
            intervals.add(day2025, day2025 + hour - 1L);
            intervals.add(Long.MIN_VALUE + 100L * sec, Long.MIN_VALUE + 110L * sec - 1L); // dropped
            intervals.add(Long.MIN_VALUE + offset, Long.MIN_VALUE + offset + 10L * sec - 1L); // clamped
            intervals.add(day2025 + 2L * hour, day2025 + 3L * hour - 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(day2025 - 9L * hour, day2025 - 8L * hour - 1L);
            expected.add(Long.MIN_VALUE + 1L, Long.MIN_VALUE + 10L * sec - 1L);
            expected.add(day2025 - 7L * hour, day2025 - 6L * hour - 1L);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));
        }

        // 2. Negative-offset named zone (America/New_York) at upper boundary in nanos and micros.
        final long nyOffsetNs = nyNs.getLocalOffset(Long.MAX_VALUE - Nanos.HOUR_NANOS);
        final long nyOffsetUs = nyUs.getLocalOffset(Long.MAX_VALUE - Micros.HOUR_MICROS);
        Assert.assertTrue(nyOffsetNs < 0);
        Assert.assertTrue(nyOffsetUs < 0);
        final long[][] negSpecs = {
                {
                        nyOffsetNs,
                        Nanos.SECOND_NANOS,
                        Nanos.MINUTE_NANOS,
                        Nanos.HOUR_NANOS,
                        Nanos.toNanos(2024, true, 1, 10, 9, 0),
                        Nanos.toNanos(2024, true, 11, 3, 0, 0)
                },
                {
                        nyOffsetUs,
                        Micros.SECOND_MICROS,
                        Micros.MINUTE_MICROS,
                        Micros.HOUR_MICROS,
                        MicrosTimestampDriver.floor("2024-01-10T09:00:00.000000Z"),
                        MicrosTimestampDriver.floor("2024-11-03T00:00:00.000000Z")
                }
        };
        final TimeZoneRules[] negRules = {nyNs, nyUs};
        final long[] rangeBuf = new long[3];
        for (int k = 0; k < negRules.length; k++) {
            final TimeZoneRules rules = negRules[k];
            final long offset = negSpecs[k][0];
            final long sec = negSpecs[k][1];
            final long minute = negSpecs[k][2];
            final long hour = negSpecs[k][3];
            final long winter2024 = negSpecs[k][4];
            final long fall2024 = negSpecs[k][5];
            final long maxValidLocal = Long.MAX_VALUE + offset;

            // Exact maxValidLocal converts without clamping.
            intervals.clear();
            intervals.add(maxValidLocal - 10L * sec, maxValidLocal);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MAX_VALUE - 10L * sec, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Straddling maxValidLocal clamps end to Long.MAX_VALUE.
            intervals.clear();
            intervals.add(maxValidLocal - 10L * sec, maxValidLocal + 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MAX_VALUE - 10L * sec, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Fall-back lo (2024-11-03T01:30@America/New_York) bypasses getLocalTransitionFreeRange()
            // and enters convertLocalIntervalToUtcSlow() with hasLoTransition=true and slowOffset=-4h.
            // When hi > Long.MAX_VALUE + slowOffset, the guard skips hi - slowOffset so it does not
            // wrap below nextTransition, and the fallback clamps end to Long.MAX_VALUE.
            final long fallBackLo = fall2024 + hour + 30L * minute;
            final long fallBackSlowOffset = -4L * hour;
            Assert.assertFalse(rules.getLocalTransitionFreeRange(fallBackLo, rangeBuf));
            Assert.assertEquals(fallBackSlowOffset, rules.getLocalOffset(fallBackLo));
            final long fallFirstLo = fall2024 + 5L * hour + 30L * minute;
            final long fallFirstHi = fall2024 + 6L * hour - 1L;
            final long fallSecondLo = fall2024 + 6L * hour + 30L * minute;

            for (long hi : new long[]{
                    Long.MAX_VALUE + fallBackSlowOffset + 1L,
                    Long.MAX_VALUE - 1L,
                    Long.MAX_VALUE + fallBackSlowOffset
            }) {
                intervals.clear();
                intervals.add(fallBackLo, hi);
                IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
                expected.clear();
                expected.add(fallFirstLo, fallFirstHi);
                expected.add(fallSecondLo, Long.MAX_VALUE);
                TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));
            }

            // Fall-back lo with hi below maxValidLocal preserves the exact non-clamped upper bound.
            intervals.clear();
            intervals.add(fallBackLo, maxValidLocal - 10L * sec);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(fallFirstLo, fallFirstHi);
            expected.add(fallSecondLo, Long.MAX_VALUE - 10L * sec);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Multi-interval batch: pre-warmed winter cache before a fall-back lo with overflowing hi.
            intervals.clear();
            intervals.add(winter2024, winter2024 + hour - 1L);
            intervals.add(fallBackLo, Long.MAX_VALUE + fallBackSlowOffset + 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(winter2024 + 5L * hour, winter2024 + 6L * hour - 1L);
            expected.add(fallFirstLo, fallFirstHi);
            expected.add(fallSecondLo, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Exact maxValidLocal as lo also bypasses getLocalTransitionFreeRange() (safeHi is exclusive)
            // and enters convertLocalIntervalToUtcSlow() with nextTransition == Long.MAX_VALUE;
            // hi = maxValidLocal + 1L triggers the hi <= Long.MAX_VALUE + slowOffset overflow guard.
            Assert.assertFalse(rules.getLocalTransitionFreeRange(maxValidLocal, rangeBuf));
            intervals.clear();
            intervals.add(maxValidLocal, maxValidLocal + 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MAX_VALUE, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            intervals.clear();
            intervals.add(Long.MAX_VALUE - 6L * hour, Long.MAX_VALUE - hour);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MAX_VALUE - 6L * hour - offset, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Wholly above maxValidLocal drops instead of overflowing into min year.
            intervals.clear();
            intervals.add(maxValidLocal + 1L, Long.MAX_VALUE - 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            Assert.assertEquals(0, intervals.size());

            // Open-upper with lo wholly above maxValidLocal drops.
            intervals.clear();
            intervals.add(maxValidLocal + 1L, Long.MAX_VALUE);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            Assert.assertEquals(0, intervals.size());

            // Open-upper with lo at or below maxValidLocal preserves Long.MAX_VALUE sentinel.
            intervals.clear();
            intervals.add(maxValidLocal - 10L * sec, Long.MAX_VALUE);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MAX_VALUE - 10L * sec, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Open-lower with hi clamped preserves Long.MIN_VALUE sentinel.
            intervals.clear();
            intervals.add(Long.MIN_VALUE, Long.MAX_VALUE - hour);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(Long.MIN_VALUE, Long.MAX_VALUE);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));

            // Multi-interval cached loop: warmed winter cache stays intact across dropped and clamped intervals.
            intervals.clear();
            intervals.add(winter2024, winter2024 + hour - 1L);
            intervals.add(maxValidLocal + 1L, Long.MAX_VALUE - 1L); // dropped
            intervals.add(Long.MAX_VALUE - 6L * hour, Long.MAX_VALUE - hour); // clamped
            intervals.add(winter2024 + 2L * hour, winter2024 + 3L * hour - 1L);
            IntervalUtils.localIntervalsToUtc(rules, intervals, 0);
            expected.clear();
            expected.add(winter2024 + 5L * hour, winter2024 + 6L * hour - 1L);
            expected.add(Long.MAX_VALUE - 6L * hour - offset, Long.MAX_VALUE);
            expected.add(winter2024 + 7L * hour, winter2024 + 8L * hour - 1L);
            TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));
        }

        // SlowOnlyTimeZoneRules with winter EST lo (-5h) and April 2262 EDT hi (-4h) where
        // hi > Long.MAX_VALUE + slowOffset (-5h) overflows hi - slowOffset even though hi itself
        // converts cleanly below Long.MAX_VALUE without clamping.
        final TimeZoneRules slowNyNs = new SlowOnlyTimeZoneRules(nyNs);
        final long winterNs = Nanos.toNanos(2024, true, 1, 10, 9, 0);
        final long nonClampingOverflowHi = Long.MAX_VALUE - 4L * Nanos.HOUR_NANOS - 10L * Nanos.SECOND_NANOS;
        Assert.assertTrue(nonClampingOverflowHi > Long.MAX_VALUE - 5L * Nanos.HOUR_NANOS);
        intervals.clear();
        intervals.add(winterNs, nonClampingOverflowHi);
        IntervalUtils.localIntervalsToUtc(slowNyNs, intervals, 0);
        expected.clear();
        expected.add(winterNs + 5L * Nanos.HOUR_NANOS, Long.MAX_VALUE - 10L * Nanos.SECOND_NANOS);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(intervals, 0));
    }

    @Test
    public void testLocalIntervalsToUtcSingleIntervalUsesTransitionFreeRange() throws NumericException {
        final long hour = Micros.HOUR_MICROS;
        final CountingTimeZoneRules ny = new CountingTimeZoneRules(new TimeZoneRulesMicros(ZoneId.of("America/New_York").getRules()));
        final CountingTimeZoneRules london = new CountingTimeZoneRules(new TimeZoneRulesMicros(ZoneId.of("Europe/London").getRules()));
        final LongList intervals = new LongList();

        // 1. Pre-cutoff historic DST-spanning single interval (1980@America/New_York): 2 range lookups instead of 8.
        final long ny1980Lo = MicrosTimestampDriver.floor("1980-01-01T00:00:00.000000Z");
        final long ny1980Hi = MicrosTimestampDriver.floor("1980-12-31T23:59:59.999999Z");
        intervals.add(ny1980Lo, ny1980Hi);
        ny.reset();
        IntervalUtils.localIntervalsToUtc(ny, intervals, 0);
        Assert.assertEquals("historic DST-spanning single interval must make 2 lookups", 2, ny.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(ny1980Lo + 5 * hour, intervals.getQuick(0));
        Assert.assertEquals(ny1980Hi + 5 * hour, intervals.getQuick(1));

        // 2. Pre-cutoff historic single-day interval (1980-01-15@America/New_York): 1 range lookup instead of 4.
        final long ny1980DayLo = MicrosTimestampDriver.floor("1980-01-15T00:00:00.000000Z");
        final long ny1980DayHi = MicrosTimestampDriver.floor("1980-01-15T23:59:59.999999Z");
        intervals.clear();
        intervals.add(ny1980DayLo, ny1980DayHi);
        ny.reset();
        IntervalUtils.localIntervalsToUtc(ny, intervals, 0);
        Assert.assertEquals("historic single-day interval must make 1 lookup", 1, ny.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(ny1980DayLo + 5 * hour, intervals.getQuick(0));
        Assert.assertEquals(ny1980DayHi + 5 * hour, intervals.getQuick(1));

        // 3. Modern DST-spanning single interval with distinct endpoint offsets (Jul..Dec 2024@Europe/London): 2 lookups.
        final long lonJulLo = MicrosTimestampDriver.floor("2024-07-01T00:00:00.000000Z");
        final long lonDecHi = MicrosTimestampDriver.floor("2024-12-31T23:59:59.999999Z");
        intervals.clear();
        intervals.add(lonJulLo, lonDecHi);
        london.reset();
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals("modern DST-spanning single interval must make 2 lookups", 2, london.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(lonJulLo - hour, intervals.getQuick(0));
        Assert.assertEquals(lonDecHi, intervals.getQuick(1));

        // 4. Modern single-day interval (2024-07-15@Europe/London): 1 range lookup instead of 4.
        final long lonJulDayLo = MicrosTimestampDriver.floor("2024-07-15T00:00:00.000000Z");
        final long lonJulDayHi = MicrosTimestampDriver.floor("2024-07-15T23:59:59.999999Z");
        intervals.clear();
        intervals.add(lonJulDayLo, lonJulDayHi);
        london.reset();
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals("modern single-day interval must make 1 lookup", 1, london.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(lonJulDayLo - hour, intervals.getQuick(0));
        Assert.assertEquals(lonJulDayHi - hour, intervals.getQuick(1));

        // 5. Open-lower and open-upper single intervals (modern and historic): 1 lookup each instead of 4.
        intervals.clear();
        intervals.add(Long.MIN_VALUE, lonJulDayHi);
        london.reset();
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals("open-lower modern single interval must make 1 lookup", 1, london.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(Long.MIN_VALUE, intervals.getQuick(0));
        Assert.assertEquals(lonJulDayHi - hour, intervals.getQuick(1));

        intervals.clear();
        intervals.add(lonJulDayLo, Long.MAX_VALUE);
        london.reset();
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals("open-upper modern single interval must make 1 lookup", 1, london.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(lonJulDayLo - hour, intervals.getQuick(0));
        Assert.assertEquals(Long.MAX_VALUE, intervals.getQuick(1));

        intervals.clear();
        intervals.add(ny1980DayLo, Long.MAX_VALUE);
        ny.reset();
        IntervalUtils.localIntervalsToUtc(ny, intervals, 0);
        Assert.assertEquals("open-upper historic single interval must make 1 lookup", 1, ny.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(ny1980DayLo + 5 * hour, intervals.getQuick(0));
        Assert.assertEquals(Long.MAX_VALUE, intervals.getQuick(1));

        // 6. Open-upper interval in a multi-interval batch warms the range cache for subsequent intervals.
        final long lonJulNextLo = MicrosTimestampDriver.floor("2024-07-20T00:00:00.000000Z");
        final long lonJulNextHi = MicrosTimestampDriver.floor("2024-07-20T23:59:59.999999Z");
        intervals.clear();
        intervals.add(lonJulDayLo, Long.MAX_VALUE);
        intervals.add(lonJulNextLo, lonJulNextHi);
        london.reset();
        IntervalUtils.localIntervalsToUtc(london, intervals, 0);
        Assert.assertEquals("open-upper interval must warm cache for same-season sibling", 1, london.totalCalls);
        Assert.assertEquals(4, intervals.size());
        Assert.assertEquals(lonJulDayLo - hour, intervals.getQuick(0));
        Assert.assertEquals(Long.MAX_VALUE, intervals.getQuick(1));
        Assert.assertEquals(lonJulNextLo - hour, intervals.getQuick(2));
        Assert.assertEquals(lonJulNextHi - hour, intervals.getQuick(3));

        // 7. Nanosecond resolution historic DST-spanning single interval (1980@America/New_York): 2 lookups.
        final CountingTimeZoneRules nyNanos = new CountingTimeZoneRules(new TimeZoneRulesNanos(ZoneId.of("America/New_York").getRules()));
        final long ny1980NanosLo = Nanos.toNanos(1980, true, 1, 1, 0, 0);
        final long ny1980NanosHi = Nanos.toNanos(1980, true, 12, 31, 23, 59);
        intervals.clear();
        intervals.add(ny1980NanosLo, ny1980NanosHi);
        nyNanos.reset();
        IntervalUtils.localIntervalsToUtc(nyNanos, intervals, 0);
        Assert.assertEquals("nanos historic DST-spanning single interval must make 2 lookups", 2, nyNanos.totalCalls);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(ny1980NanosLo + 5 * Nanos.HOUR_NANOS, intervals.getQuick(0));
        Assert.assertEquals(ny1980NanosHi + 5 * Nanos.HOUR_NANOS, intervals.getQuick(1));
    }

    @Test
    public void testParseFloorPartialTimestamp_truncateNanos() throws NumericException {
        long expected = MicrosTimestampDriver.floor("2019-01-01T00:00:00.123456Z");
        assertParseFloorPartialTimestampEquals(expected, "2019-01-01T00:00:00.123456789Z");
        assertParseFloorPartialTimestampEquals(expected, "2019-01-01T00:00:00.12345678Z");
        assertParseFloorPartialTimestampEquals(expected, "2019-01-01T00:00:00.1234567Z");

        // with offset
        expected = MicrosTimestampDriver.floor("2019-01-01T00:00:00.123456+01:00");
        assertParseFloorPartialTimestampEquals(expected, "2019-01-01T00:00:00.123456789+01:00");
        assertParseFloorPartialTimestampEquals(expected, "2019-01-01T00:00:00.12345678+01:00");
        assertParseFloorPartialTimestampEquals(expected, "2019-01-01T00:00:00.1234567+01:00");
    }

    @Test
    public void testSortAndUnionInPlaceEmptyAndSingleBatch() {
        LongList intervals = new LongList();
        IntervalUtils.sortAndUnionInPlace(intervals, 0);
        Assert.assertEquals(0, intervals.size());

        add(intervals, 5, 6);
        IntervalUtils.sortAndUnionInPlace(intervals, 0);
        TestUtils.assertEquals("[5,6]", toIntervalString(intervals, 0));

        // a prefix with an empty batch is a no-op
        IntervalUtils.sortAndUnionInPlace(intervals, 2);
        TestUtils.assertEquals("[5,6]", toIntervalString(intervals, 0));
    }

    @Test(timeout = 300_000)
    public void testSortAndUnionInPlaceLargeAscendingBatch() {
        // complexity canary for the ascending IN-list / OR-ed disjunct shape: before
        // LongGroupSort switched to introsort with a sorted-input fast-path, this
        // already-sorted batch cost O(D^2) comparisons - minutes of CPU at this size.
        // The generous timeout, orders of magnitude above the healthy sub-second
        // runtime, turns such a regression into a prompt red failure instead of a
        // CI hang.
        final int count = 200_000;

        // disjoint ascending intervals stay untouched
        LongList intervals = new LongList(2 * count);
        for (int i = 0; i < count; i++) {
            intervals.add(10L * i, 10L * i + 5);
        }
        IntervalUtils.sortAndUnionInPlace(intervals, 0);
        Assert.assertEquals(2 * count, intervals.size());
        for (int i = 0; i < count; i++) {
            Assert.assertEquals(10L * i, intervals.getQuick(2 * i));
            Assert.assertEquals(10L * i + 5, intervals.getQuick(2 * i + 1));
        }

        // overlapping ascending intervals collapse into a single one
        intervals.clear();
        for (int i = 0; i < count; i++) {
            intervals.add(2L * i, 2L * i + 3);
        }
        IntervalUtils.sortAndUnionInPlace(intervals, 0);
        Assert.assertEquals(2, intervals.size());
        Assert.assertEquals(0, intervals.getQuick(0));
        Assert.assertEquals(2L * (count - 1) + 3, intervals.getQuick(1));
    }

    @Test
    public void testSortAndUnionInPlaceMatchesIncrementalUnionRandomized() {
        Random rnd = new Random(42);
        for (int iter = 0; iter < 500; iter++) {
            LongList prefix = randomMergedRegion(rnd, 4);
            int batchIntervals = rnd.nextInt(12);
            LongList batch = new LongList();
            for (int i = 0; i < batchIntervals; i++) {
                long lo = rnd.nextInt(120);
                // unordered, overlapping, touching and duplicated intervals
                batch.add(lo, lo + rnd.nextInt(8));
            }

            // reference: pre-batching evaluation merged every interval incrementally
            LongList incremental = new LongList();
            incremental.add(prefix, 0, prefix.size());
            for (int i = 0; i < batch.size(); i += 2) {
                int divider = incremental.size();
                incremental.add(batch.getQuick(i), batch.getQuick(i + 1));
                IntervalUtils.unionInPlace(incremental, divider);
            }

            // batched: sort-and-union the batch, then merge once - must be identical
            LongList batched = new LongList();
            batched.add(prefix, 0, prefix.size());
            int runStart = batched.size();
            batched.add(batch, 0, batch.size());
            IntervalUtils.sortAndUnionInPlace(batched, runStart);
            IntervalUtils.unionInPlace(batched, runStart);

            Assert.assertEquals(
                    "iteration " + iter,
                    toIntervalString(incremental, 0),
                    toIntervalString(batched, 0)
            );
        }
    }

    @Test
    public void testSortAndUnionInPlacePreservesPrefixAndCoalescesBatch() {
        LongList intervals = new LongList();
        // merged prefix - must stay untouched even though it lies below the batch range
        add(intervals, 0, 1);
        // unordered batch
        add(intervals, 50, 60);
        add(intervals, 10, 20);
        add(intervals, 15, 30);
        add(intervals, 61, 70);
        add(intervals, 20, 25);
        IntervalUtils.sortAndUnionInPlace(intervals, 2);
        // [61,70] stays separate from [50,60]: like unionInPlace, adjacent intervals do not merge
        TestUtils.assertEquals("[0,1], [10,30], [50,60], [61,70]", toIntervalString(intervals, 0));
    }

    @Test
    public void testUnionAllAfterB() {
        LongList intervals = new LongList();
        // A
        add(intervals, 100, 101);
        add(intervals, 200, 201);
        add(intervals, 205, 206);

        // B
        add(intervals, 1, 2);
        add(intervals, 3, 4);
        add(intervals, 6, 7);

        runTestUnionInPlace(intervals, 6, "[1,2], [3,4], [6,7], [100,101], [200,201], [205,206]");
    }

    @Test
    public void testUnionAppendedIntervals() {
        // unionAppendedIntervals() leaves the list as unionBracketExpandedIntervals() from startIndex
        // does, where the intervals before mergedEnd are the output of an earlier union. It counts the
        // new intervals it sorts, the merged ones it merges them with, the merged ones after those that
        // it moves, and the merged ones it compares with to find where the new ones land: the last one,
        // and those of a binary search when the new ones sort before the last one.
        final long[] merged = {0, 9, 20, 29, 40, 49};
        // after all: the new one, [40,49], and the comparison with it
        assertUnionAppended(null, merged, new long[]{60, 70}, "[0,9], [20,29], [40,49], [60,70]", 3);
        // adjacent to the last one, overlapping it, and inside it
        assertUnionAppended(null, merged, new long[]{50, 55}, "[0,9], [20,29], [40,55]", 3);
        assertUnionAppended(null, merged, new long[]{45, 60}, "[0,9], [20,29], [40,60]", 3);
        assertUnionAppended(null, merged, new long[]{42, 44}, "[0,9], [20,29], [40,49]", 3);
        // between two: the new one, [0,9], [20,29] and [40,49] moved right, and the last one and two
        // of the binary search compared
        assertUnionAppended(null, merged, new long[]{12, 15}, "[0,9], [12,15], [20,29], [40,49]", 7);
        // bridging two: the new one, [0,9] and [20,29], [40,49] moved left, three compared
        assertUnionAppended(null, merged, new long[]{10, 19}, "[0,29], [40,49]", 7);
        // reaching every merged one after it, the last one by a chain after the new one
        assertUnionAppended(null, merged, new long[]{5, 45}, "[0,49]", 7);
        // before all: the new one, the three merged ones moved right, three compared
        assertUnionAppended(null, merged, new long[]{-5, -2}, "[-5,-2], [0,9], [20,29], [40,49]", 7);
        // adjacent to the first one, which keeps the number of intervals: nothing moves
        assertUnionAppended(null, merged, new long[]{-5, -1}, "[-5,9], [20,29], [40,49]", 5);
        // a duplicate: the new one, [0,9] and [20,29], three compared
        assertUnionAppended(null, merged, new long[]{20, 29}, "[0,9], [20,29], [40,49]", 6);
        // two new ones in reverse order, spread over the list: two sorted, three merged, three compared
        assertUnionAppended(null, merged, new long[]{60, 70, 12, 15}, "[0,9], [12,15], [20,29], [40,49], [60,70]", 8);
        // no new one
        assertUnionAppended(null, merged, new long[0], "[0,9], [20,29], [40,49]", 0);
        // no merged one: a union of all
        assertUnionAppended(null, new long[0], new long[]{20, 29, 0, 9, 5, 25}, "[0,29]", 3);
        // an inverted merged interval that the new one reaches by adjacency
        assertUnionAppended(null, new long[]{10, 5}, new long[]{8, 9}, "[8,9]", 3);
        assertUnionAppended(null, new long[]{0, 9}, new long[]{10, 12}, "[0,12]", 3);
        // a merged interval up to Long.MAX_VALUE takes every one after it, and one right before
        // Long.MAX_VALUE takes Long.MAX_VALUE by adjacency, without overflow
        assertUnionAppended(null, new long[]{0, 9, 20, Long.MAX_VALUE}, new long[]{30, 40}, "[0,9], [20," + Long.MAX_VALUE + "]", 3);
        assertUnionAppended(null, new long[]{0, 9, 20, Long.MAX_VALUE - 1}, new long[]{Long.MAX_VALUE, Long.MAX_VALUE}, "[0,9], [20," + Long.MAX_VALUE + "]", 3);
        // Long.MIN_VALUE renders as null
        assertUnionAppended(null, new long[]{Long.MIN_VALUE, -10}, new long[]{Long.MIN_VALUE, 5}, "[null,5]", 3);
        // the intervals before startIndex stay as they are, though the new one overlaps them
        assertUnionAppended(new long[]{5, 25}, merged, new long[]{12, 15}, "[5,25], [0,9], [12,15], [20,29], [40,49]", 7);
        // equal inverted intervals stay apart: the new one goes first, the two merged ones move right,
        // two compared
        assertUnionAppended(null, new long[]{10, 5, 10, 5}, new long[]{10, 5}, "[10,5], [10,5], [10,5]", 5);
        // the order is by lo, then by hi: an order by lo alone would put [10,6] first, or start the
        // merge at [10,20] and take the inverted [10,5] into it
        assertUnionAppended(null, new long[]{10, 5, 10, 8}, new long[]{10, 6}, "[10,5], [10,6], [10,8]", 5);
        assertUnionAppended(null, new long[]{10, 5}, new long[]{10, 20}, "[10,5], [10,20]", 3);
    }

    @Test
    public void testUnionAppendedIntervalsMatchesUnionOfAll() {
        // Random merged intervals, the output of a union, with new intervals after them that land
        // before, between, in and after them, touch them, bridge or absorb them, repeat them, are
        // inverted, or reach Long.MIN_VALUE or Long.MAX_VALUE, and intervals before startIndex.
        // unionAppendedIntervals() must leave the list exactly as a union of all intervals from
        // startIndex does. Both lists hold the same longs, also past their ends, so they compare the
        // same values where a union of no interval exposes two of those.
        final Rnd rnd = TestUtils.generateRandom(LOG);
        final LongList merged = new LongList();
        final LongList appended = new LongList();
        // the shapes, counted from the inputs
        int landingFirstCount = 0;
        int landingMiddleCount = 0;
        int landingLastCount = 0;
        int moreWithLaterCount = 0;
        int fewerWithLaterCount = 0;
        int sameWithLaterCount = 0;
        int chainCount = 0;
        int noAppendedCount = 0;
        int noMergedCount = 0;
        int invertedCount = 0;
        int minMaxCount = 0;
        int duplicateCount = 0;
        for (int i = 0; i < 100_000; i++) {
            merged.clear();
            for (int j = 0, n = rnd.nextInt(31); j < n; j++) {
                addRandomInterval(rnd, merged);
            }
            if (merged.size() > 0) {
                IntervalUtils.unionBracketExpandedIntervalsForTesting(merged, 0);
            }
            appended.clear();
            for (int j = 0, n = rnd.nextInt(7); j < n; j++) {
                addRandomAppendedInterval(rnd, merged, appended);
            }
            final LongList intervals = new LongList();
            final LongList reference = new LongList();
            for (int j = 0, n = rnd.nextInt(3); j < n; j++) {
                final long lo = rnd.nextInt(100);
                intervals.add(lo, lo + 5);
                reference.add(lo, lo + 5);
            }
            final int startIndex = intervals.size();
            intervals.addAll(merged);
            reference.addAll(merged);
            final int mergedEnd = intervals.size();
            intervals.addAll(appended);
            reference.addAll(appended);

            IntervalUtils.unionBracketExpandedIntervalsForTesting(reference, startIndex);
            final int count = IntervalUtils.unionAppendedIntervalsForTesting(intervals, startIndex, mergedEnd);
            final String expected = toIntervalString(reference, 0);
            final String actual = toIntervalString(intervals, 0);
            if (!expected.equals(actual)) {
                Assert.fail("iteration " + i + ", head " + startIndex / 2 + ", merged " + toIntervalString(merged, 0)
                        + ", appended " + toIntervalString(appended, 0) + "\nexpected: " + expected + "\nactual:   " + actual);
            }
            final int mergedCount = merged.size() / 2;
            final int appendedCount = appended.size() / 2;
            Assert.assertTrue("iteration " + i + ", count " + count, count >= appendedCount && count <= 3 * (mergedCount + appendedCount));

            if (mergedCount == 0) {
                noMergedCount += appendedCount > 0 ? 1 : 0;
            } else if (appendedCount == 0) {
                noAppendedCount++;
            } else {
                // the merged intervals that sort before the first new one, and whether the last merged
                // one sorts after every new one
                int firstAppended = 0;
                int lastAppended = 0;
                for (int j = 1; j < appendedCount; j++) {
                    if (isIntervalBefore(appended, j, appended, firstAppended)) {
                        firstAppended = j;
                    }
                    if (isIntervalBefore(appended, lastAppended, appended, j)) {
                        lastAppended = j;
                    }
                }
                int landing = 0;
                while (landing < mergedCount && isIntervalBefore(merged, landing, appended, firstAppended)) {
                    landing++;
                }
                if (landing == 0) {
                    landingFirstCount++;
                } else if (landing < mergedCount) {
                    landingMiddleCount++;
                } else {
                    landingLastCount++;
                }
                final int resultCount = (reference.size() - startIndex) / 2;
                if (isIntervalBefore(appended, lastAppended, merged, mergedCount - 1)) {
                    if (resultCount > mergedCount) {
                        moreWithLaterCount++;
                    } else if (resultCount < mergedCount) {
                        fewerWithLaterCount++;
                    } else {
                        sameWithLaterCount++;
                    }
                }
                if (appendedCount == 1 && resultCount <= mergedCount - 1) {
                    // the new interval took two merged ones or more
                    chainCount++;
                }
                for (int j = 0; j < appendedCount; j++) {
                    for (int k = 0; k < mergedCount; k++) {
                        if (appended.getQuick(2 * j) == merged.getQuick(2 * k) && appended.getQuick(2 * j + 1) == merged.getQuick(2 * k + 1)) {
                            duplicateCount++;
                            j = appendedCount;
                            break;
                        }
                    }
                }
            }
            boolean isInverted = false;
            boolean isMinMax = false;
            for (LongList list : new LongList[]{merged, appended}) {
                for (int j = 0, n = list.size(); j < n; j += 2) {
                    isInverted |= list.getQuick(j) > list.getQuick(j + 1);
                    isMinMax |= list.getQuick(j) == Long.MIN_VALUE || list.getQuick(j + 1) == Long.MAX_VALUE;
                }
            }
            invertedCount += isInverted ? 1 : 0;
            minMaxCount += isMinMax ? 1 : 0;
        }
        LOG.info().$("union of appended intervals [landingFirst=").$(landingFirstCount)
                .$(", landingMiddle=").$(landingMiddleCount)
                .$(", landingLast=").$(landingLastCount)
                .$(", moreWithLater=").$(moreWithLaterCount)
                .$(", fewerWithLater=").$(fewerWithLaterCount)
                .$(", sameWithLater=").$(sameWithLaterCount)
                .$(", chain=").$(chainCount)
                .$(", noAppended=").$(noAppendedCount)
                .$(", noMerged=").$(noMergedCount)
                .$(", inverted=").$(invertedCount)
                .$(", minMax=").$(minMaxCount)
                .$(", duplicate=").$(duplicateCount)
                .I$();
        Assert.assertTrue(landingFirstCount > 0);
        Assert.assertTrue(landingMiddleCount > 0);
        Assert.assertTrue(landingLastCount > 0);
        Assert.assertTrue(moreWithLaterCount > 0);
        Assert.assertTrue(fewerWithLaterCount > 0);
        Assert.assertTrue(sameWithLaterCount > 0);
        Assert.assertTrue(chainCount > 0);
        Assert.assertTrue(noAppendedCount > 0);
        Assert.assertTrue(noMergedCount > 0);
        Assert.assertTrue(invertedCount > 0);
        Assert.assertTrue(minMaxCount > 0);
        Assert.assertTrue(duplicateCount > 0);
    }

    @Test
    public void testUnionBracketExpandedIntervalsAdjacentPairCoalesces() {
        // lo == prevHi + 1 at a normal boundary - the second disjunct of the guard merges it
        LongList intervals = new LongList();
        add(intervals, 10, 20);
        add(intervals, 21, 30);
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 0);
        TestUtils.assertEquals("[10,30]", toIntervalString(intervals, 0));

        // adjacency into an interval whose hi is Long.MAX_VALUE (prevHi here is finite)
        intervals.clear();
        add(intervals, 10, 20);
        add(intervals, 21, Long.MAX_VALUE);
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 0);
        TestUtils.assertEquals("[10," + Long.MAX_VALUE + "]", toIntervalString(intervals, 0));
    }

    @Test
    public void testUnionBracketExpandedIntervalsEmptyAndSingleBatch() {
        LongList intervals = new LongList();
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 0);
        Assert.assertEquals(0, intervals.size());

        add(intervals, 5, 6);
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 0);
        TestUtils.assertEquals("[5,6]", toIntervalString(intervals, 0));

        // empty tail after a prefix leaves the prefix intact
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 2);
        TestUtils.assertEquals("[5,6]", toIntervalString(intervals, 0));
    }

    @Test
    public void testUnionBracketExpandedIntervalsGapOfTwoStaysSeparate() {
        // lo == prevHi + 2 - not adjacent, must not coalesce
        LongList intervals = new LongList();
        add(intervals, 10, 20);
        add(intervals, 22, 30);
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 0);
        TestUtils.assertEquals("[10,20], [22,30]", toIntervalString(intervals, 0));
    }

    @Test
    public void testUnionBracketExpandedIntervalsMaxValueContainmentShapes() {
        // both intervals reach Long.MAX_VALUE - the earlier one contains the later one
        LongList intervals = new LongList();
        add(intervals, 0, Long.MAX_VALUE);
        add(intervals, 5, Long.MAX_VALUE);
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 0);
        TestUtils.assertEquals("[0," + Long.MAX_VALUE + "]", toIntervalString(intervals, 0));

        // the middle interval opens the union up to Long.MAX_VALUE; the later finite
        // interval overlaps (lo <= prevHi) and must fold in without prevHi + 1 wrapping
        intervals.clear();
        add(intervals, 5, 10);
        add(intervals, 8, Long.MAX_VALUE);
        add(intervals, 20, 25);
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 0);
        TestUtils.assertEquals("[5," + Long.MAX_VALUE + "]", toIntervalString(intervals, 0));
    }

    @Test
    public void testUnionBracketExpandedIntervalsMaxValueOverlapCoalesces() {
        // The overflow boundary: after sorting, the merge pass sees prevHi == Long.MAX_VALUE.
        // The old guard (lo <= prevHi + 1) wrapped prevHi + 1 to Long.MIN_VALUE and failed to
        // coalesce; the current guard checks lo <= prevHi first and merges. The prefix below
        // the batch must stay untouched, and the batch arrives unordered to exercise the sort.
        LongList intervals = new LongList();
        add(intervals, 0, 1);
        add(intervals, 200, 300);
        add(intervals, 100, Long.MAX_VALUE);
        IntervalUtils.unionBracketExpandedIntervalsForTesting(intervals, 2);
        TestUtils.assertEquals("[0,1], [100," + Long.MAX_VALUE + "]", toIntervalString(intervals, 0));
    }

    @Test
    public void testUnionEmpty1() {
        LongList intervals = new LongList();
        // A
        add(intervals, -1, 1);
        add(intervals, 2, 3);

        runTestUnionInPlace(intervals, 4, "[-1,1], [2,3]");
    }

    @Test
    public void testUnionEmpty2() {
        LongList intervals = new LongList();
        // A
        runTestUnionInPlace(intervals, 0, "");
    }

    @Test
    public void testUnionInPlaceSimple1() {
        LongList intervals = new LongList();
        // A
        add(intervals, -1, 10);

        // B
        add(intervals, 1, 2);
        add(intervals, 3, 4);
        add(intervals, 15, 16);

        runTestUnionInPlace(intervals, 2, "[-1,10], [15,16]");
    }

    @Test
    public void testUnionInPlaceSimple2() {
        LongList intervals = new LongList();
        // A
        add(intervals, -1, 1);
        add(intervals, 2, 3);

        // B
        add(intervals, 1, 2);
        add(intervals, 3, 4);
        add(intervals, 6, 7);

        runTestUnionInPlace(intervals, 4, "[-1,4], [6,7]");
    }

    @Test
    public void testUnionInPlaceAdjacentRegionsStaySeparate() {
        LongList intervals = new LongList();
        // A
        add(intervals, 1, 2);
        // B - begins right after A ends; the coalescing rule (lo <= prevHi) keeps them separate
        add(intervals, 3, 4);
        runTestUnionInPlace(intervals, 2, "[1,2], [3,4]");
    }

    @Test
    public void testUnionInPlaceMaxValueBounds() {
        LongList intervals = new LongList();
        // A
        add(intervals, 10, Long.MAX_VALUE);
        // B
        add(intervals, Long.MIN_VALUE, 7);
        // Long.MIN_VALUE is LONG_NULL and renders as "null" in the interval string
        runTestUnionInPlace(intervals, 2, "[null,7], [10," + Long.MAX_VALUE + "]");
    }

    @Test
    public void testUnionInPlaceRandomizedEquivalence() {
        Random rnd = new Random(42);
        for (int iter = 0; iter < 500; iter++) {
            LongList combined = randomMergedRegion(rnd, 8);
            int divider = combined.size();
            LongList b = randomMergedRegion(rnd, 8);
            combined.add(b, 0, b.size());

            LongList expected = new LongList();
            naiveUnion(combined, expected);

            IntervalUtils.unionInPlace(combined, divider);
            Assert.assertEquals(
                    "iteration " + iter,
                    toIntervalString(expected, 0),
                    toIntervalString(combined, 0)
            );
        }
    }

    @Test
    public void testUnionInPlaceTouchingRegionsMerge() {
        LongList intervals = new LongList();
        // A
        add(intervals, 1, 2);
        // B - shares a bound with A's last interval and must coalesce
        add(intervals, 2, 5);
        runTestUnionInPlace(intervals, 2, "[1,5]");
    }

    /**
     * Adds an interval of a new batch: mostly one at, next to, over, in or between the merged
     * intervals, else a random one.
     */
    private static void addRandomAppendedInterval(Rnd rnd, LongList merged, LongList appended) {
        final int mergedCount = merged.size() / 2;
        if (mergedCount == 0 || rnd.nextInt(8) == 0) {
            addRandomInterval(rnd, appended);
            return;
        }
        final int k = rnd.nextInt(mergedCount);
        final long lo = merged.getQuick(2 * k);
        final long hi = merged.getQuick(2 * k + 1);
        final long lastHi = merged.getQuick(merged.size() - 1);
        switch (rnd.nextInt(10)) {
            // after the last one, with a gap
            case 0 -> appended.add(lastHi + 2 + rnd.nextInt(5), lastHi + 8 + rnd.nextInt(5));
            // adjacent after one
            case 1 -> appended.add(hi + 1, hi + 1 + rnd.nextInt(4));
            // overlapping one
            case 2 -> appended.add(lo + rnd.nextInt(3), hi + rnd.nextInt(6));
            // inside one, inverted when it is short
            case 3 -> appended.add(lo + 1, hi - 1);
            // between one and the next
            case 4 -> appended.add(hi + 2, k + 1 < mergedCount ? merged.getQuick(2 * k + 2) - 2 : hi + 3);
            // before the first one, adjacent or with a gap
            case 5 -> appended.add(merged.getQuick(0) - 5 - rnd.nextInt(3), merged.getQuick(0) - 1 - rnd.nextInt(2));
            // bridging one and up to three after it
            case 6 -> {
                final int last = Math.min(mergedCount - 1, k + 1 + rnd.nextInt(3));
                appended.add(lo + rnd.nextInt(2), merged.getQuick(2 * last) + rnd.nextInt(2));
            }
            // from one to past the last one
            case 7 -> appended.add(lo, lastHi + rnd.nextInt(4));
            // a duplicate
            case 8 -> appended.add(lo, hi);
            // inverted
            default -> appended.add(lo + rnd.nextInt(5), lo - 1 - rnd.nextInt(3));
        }
    }

    /**
     * Adds a random interval over a small range, now and then inverted, or at Long.MIN_VALUE or
     * Long.MAX_VALUE.
     */
    private static void addRandomInterval(Rnd rnd, LongList out) {
        long lo = rnd.nextInt(100);
        long hi = lo + rnd.nextInt(12) - 2;
        switch (rnd.nextInt(40)) {
            case 0 -> lo = Long.MIN_VALUE;
            case 1 -> hi = Long.MAX_VALUE;
            case 2 -> {
                lo = Long.MIN_VALUE;
                hi = Long.MIN_VALUE;
            }
            case 3 -> {
                lo = Long.MAX_VALUE;
                hi = Long.MAX_VALUE;
            }
            default -> {
            }
        }
        out.add(lo, hi);
    }

    private static void assertParseFloorPartialTimestampEquals(long expectedTimestamp, CharSequence actual) throws NumericException {
        Assert.assertEquals(expectedTimestamp, MicrosTimestampDriver.floor(actual));
    }

    private static long getIntervalHi(LongList intervals, int pos) {
        return intervals.getQuick((pos << 1) + 1);
    }

    private static long getIntervalLo(LongList intervals, int pos) {
        return intervals.getQuick(pos << 1);
    }

    /**
     * Returns whether interval i of a sorts before interval j of b in the order of a union: by lo,
     * then by hi.
     */
    private static boolean isIntervalBefore(LongList a, int i, LongList b, int j) {
        final long loA = a.getQuick(2 * i);
        final long loB = b.getQuick(2 * j);
        return loA < loB || (loA == loB && a.getQuick(2 * i + 1) < b.getQuick(2 * j + 1));
    }

    /**
     * This is alternative intersect implementation used to be in main code base
     * but not used anymore and refactored to the tests code for comparison with in place intersect method.
     * <p>
     * Intersects two lists of intervals and returns result list. Both lists are expected
     * to be chronologically ordered and result list will be ordered as well.
     *
     * @param a   list of intervals
     * @param b   list of intervals
     * @param out intersection target
     */
    private static void intersect(LongList a, LongList b, LongList out) {
        final int sizeA = a.size() / 2;
        final int sizeB = b.size() / 2;
        int intervalA = 0;
        int intervalB = 0;

        while (intervalA != sizeA && intervalB != sizeB) {
            long aLo = getIntervalLo(a, intervalA);
            long aHi = getIntervalHi(a, intervalA);

            long bLo = getIntervalLo(b, intervalB);
            long bHi = getIntervalHi(b, intervalB);

            // a fully above b
            if (aHi < bLo) {
                // a loses
                intervalA++;
            } else if (getIntervalLo(a, intervalA) > getIntervalHi(b, intervalB)) {
                // a fully below b
                // b loses
                intervalB++;
            } else {
                append(out, Math.max(aLo, bLo), Math.min(aHi, bHi));

                if (aHi < bHi) {
                    // b hanging lower than a
                    // a loses
                    intervalA++;
                } else {
                    // otherwise a lower than b
                    // a loses
                    intervalB++;
                }
            }
        }
    }

    /**
     * Reference union: sort all intervals by lo then coalesce on overlap-or-touch
     * ({@code lo <= prevHi}), independently of the production merge implementations.
     */
    private static void naiveUnion(LongList intervals, LongList out) {
        final ArrayList<long[]> pairs = new ArrayList<>();
        for (int i = 0; i < intervals.size(); i += 2) {
            pairs.add(new long[]{intervals.getQuick(i), intervals.getQuick(i + 1)});
        }
        pairs.sort(Comparator.<long[]>comparingLong(p -> p[0]).thenComparingLong(p -> p[1]));
        out.clear();
        for (int i = 0, n = pairs.size(); i < n; i++) {
            long lo = pairs.get(i)[0];
            long hi = pairs.get(i)[1];
            if (out.size() > 0 && lo <= out.getQuick(out.size() - 1)) {
                if (hi > out.getQuick(out.size() - 1)) {
                    out.setQuick(out.size() - 1, hi);
                }
            } else {
                out.add(lo, hi);
            }
        }
    }

    /**
     * Generates a sorted region whose intervals never overlap or touch, i.e. a valid merged
     * accumulator under the {@code lo <= prevHi} coalescing rule. Adjacent intervals
     * ({@code lo == prevHi + 1}) are legal and deliberately included.
     */
    private static LongList randomMergedRegion(Random rnd, int maxIntervals) {
        LongList list = new LongList();
        int n = rnd.nextInt(maxIntervals + 1);
        long lo = rnd.nextInt(50);
        for (int i = 0; i < n; i++) {
            long hi = lo + rnd.nextInt(10);
            list.add(lo, hi);
            lo = hi + 1 + rnd.nextInt(10);
        }
        return list;
    }

    private void add(LongList intervals, long lo, long hi) {
        intervals.add(lo);
        intervals.add(hi);
    }

    /**
     * Asserts that unionAppendedIntervals() leaves the head, the merged intervals and the appended
     * ones after them as the expected list, the same as a union of all intervals after the head does,
     * and the number of intervals it counts.
     */
    private void assertUnionAppended(long[] head, long[] merged, long[] appended, String expected, int expectedCount) {
        // the merged intervals are the output of a union, which another union leaves as they are
        final LongList union = new LongList();
        for (long value : merged) {
            union.add(value);
        }
        final String mergedText = toIntervalString(union, 0);
        if (union.size() > 0) {
            IntervalUtils.unionBracketExpandedIntervalsForTesting(union, 0);
        }
        TestUtils.assertEquals(mergedText, toIntervalString(union, 0));

        final LongList intervals = new LongList();
        final LongList reference = new LongList();
        for (long[] values : new long[][]{head, merged, appended}) {
            if (values != null) {
                for (long value : values) {
                    intervals.add(value);
                    reference.add(value);
                }
            }
        }
        final int startIndex = head != null ? head.length : 0;
        IntervalUtils.unionBracketExpandedIntervalsForTesting(reference, startIndex);
        final int count = IntervalUtils.unionAppendedIntervalsForTesting(intervals, startIndex, startIndex + merged.length);
        TestUtils.assertEquals(expected, toIntervalString(intervals, 0));
        TestUtils.assertEquals(toIntervalString(reference, 0), toIntervalString(intervals, 0));
        Assert.assertEquals(expected, expectedCount, count);
    }

    private void assertLocalIntervalsToUtcMatchesUncached(TimeZoneRules rules, LongList input, int startIndex) {
        final LongList actual = new LongList(input.size());
        actual.add(input);
        IntervalUtils.localIntervalsToUtc(rules, actual, startIndex);
        IntervalUtils.sortAndUnionInPlace(actual, startIndex);

        final LongList expected = new LongList(input.size());
        for (int i = 0; i < startIndex; i++) {
            expected.add(input.getQuick(i));
        }
        final TimeZoneRules slowOracle = new SlowOnlyTimeZoneRules(rules);
        final LongList single = new LongList(4);
        for (int i = startIndex, n = input.size(); i < n; i += 2) {
            single.clear();
            single.add(input.getQuick(i), input.getQuick(i + 1));
            IntervalUtils.localIntervalsToUtc(slowOracle, single, 0);
            expected.add(single);
        }
        IntervalUtils.sortAndUnionInPlace(expected, startIndex);
        TestUtils.assertEquals(toIntervalString(expected, 0), toIntervalString(actual, 0));
    }

    private void runTestIntersectInplace(LongList intervals, int divider, String expected) {
        LongList copy = new LongList();
        copy.add(intervals, divider, intervals.size());
        copy.add(intervals, 0, divider);

        IntervalUtils.intersectInPlace(intervals, divider);
        TestUtils.assertEquals(expected, toIntervalString(intervals, 0));

        IntervalUtils.intersectInPlace(copy, copy.size() - divider);
        TestUtils.assertEquals(expected, toIntervalString(copy, 0));
    }

    private void runTestInvertInplace(LongList intervals, int divider, String expected) {
        LongList toInvertExtracted = new LongList(intervals);

        IntervalUtils.invert(intervals, divider);
        TestUtils.assertEquals(expected, toIntervalString(intervals, divider));

        LongList copy1 = new LongList(toInvertExtracted);
        IntervalUtils.invert(copy1, divider);
        TestUtils.assertEquals(expected, toIntervalString(copy1, divider));

        // Double invert must be same as in the beginning
        IntervalUtils.invert(copy1, divider);
        TestUtils.assertEquals(toIntervalString(toInvertExtracted, divider), toIntervalString(copy1, divider));
    }

    private void runTestUnionInPlace(LongList intervals, int divider, String expected) {
        LongList copy = new LongList();
        copy.add(intervals, divider, intervals.size());
        copy.add(intervals, 0, divider);

        IntervalUtils.unionInPlace(intervals, divider);
        TestUtils.assertEquals(expected, toIntervalString(intervals, 0));

        IntervalUtils.unionInPlace(copy, copy.size() - divider);
        TestUtils.assertEquals(expected, toIntervalString(copy, 0));
    }

    private String toIntervalString(LongList intervals, int divider) {
        sink.clear();
        for (int i = divider; i < intervals.size(); ) {
            if (i > divider) {
                sink.put(", ");
            }
            sink.put('[').put(intervals.get(i++)).put(',').put(intervals.get(i++)).put(']');
        }
        return sink.toString();
    }

    static void append(LongList list, long lo, long hi) {
        int n = list.size();
        if (n > 0) {
            long prevHi = list.getQuick(n - 1) + 1;
            if (prevHi >= lo) {
                list.setQuick(n - 1, hi);
                return;
            }
        }

        list.add(lo);
        list.add(hi);
    }

    private static class CountingTimeZoneRules implements TimeZoneRules {
        final TimeZoneRules delegate;
        int totalCalls;

        private CountingTimeZoneRules(TimeZoneRules delegate) {
            this.delegate = delegate;
        }

        @Override
        public long getDstGapOffset(long localEpoch) {
            totalCalls++;
            return delegate.getDstGapOffset(localEpoch);
        }

        @Override
        public long getLocalOffset(long localEpoch) {
            totalCalls++;
            return delegate.getLocalOffset(localEpoch);
        }

        @Override
        public long getLocalOffset(long localEpoch, int year) {
            totalCalls++;
            return delegate.getLocalOffset(localEpoch, year);
        }

        @Override
        public boolean getLocalTransitionFreeRange(long localEpoch, long[] out) {
            totalCalls++;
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
        public long getNextDST(long utcEpoch) {
            totalCalls++;
            return delegate.getNextDST(utcEpoch);
        }

        @Override
        public long getNextDST(long utcEpoch, int year) {
            totalCalls++;
            return delegate.getNextDST(utcEpoch, year);
        }

        @Override
        public long getOffset(long utcEpoch) {
            totalCalls++;
            return delegate.getOffset(utcEpoch);
        }

        @Override
        public long getOffset(long utcEpoch, int year) {
            totalCalls++;
            return delegate.getOffset(utcEpoch, year);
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

        void reset() {
            totalCalls = 0;
        }
    }

    // Delegates every method except getLocalTransitionFreeRange() so the default (false) path runs.
    private static class SlowOnlyTimeZoneRules implements TimeZoneRules {
        private final TimeZoneRules delegate;

        private SlowOnlyTimeZoneRules(TimeZoneRules delegate) {
            this.delegate = delegate;
        }

        @Override
        public long getDstGapOffset(long localEpoch) {
            return delegate.getDstGapOffset(localEpoch);
        }

        @Override
        public long getLocalOffset(long localEpoch) {
            return delegate.getLocalOffset(localEpoch);
        }

        @Override
        public long getLocalOffset(long localEpoch, int year) {
            return delegate.getLocalOffset(localEpoch, year);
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
        public long getNextDST(long utcEpoch) {
            return delegate.getNextDST(utcEpoch);
        }

        @Override
        public long getNextDST(long utcEpoch, int year) {
            return delegate.getNextDST(utcEpoch, year);
        }

        @Override
        public long getOffset(long utcEpoch) {
            return delegate.getOffset(utcEpoch);
        }

        @Override
        public long getOffset(long utcEpoch, int year) {
            return delegate.getOffset(utcEpoch, year);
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
    }
}
