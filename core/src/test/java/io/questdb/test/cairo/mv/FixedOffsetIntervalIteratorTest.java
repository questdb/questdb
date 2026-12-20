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

package io.questdb.test.cairo.mv;

import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.mv.FixedOffsetIntervalIterator;
import io.questdb.cairo.mv.SampleByIntervalIterator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.LongList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

@RunWith(Parameterized.class)
public class FixedOffsetIntervalIteratorTest extends AbstractIntervalIteratorTest {
    private static final Log LOG = LogFactory.getLog(FixedOffsetIntervalIteratorTest.class);

    public FixedOffsetIntervalIteratorTest(TimestampDriver timestampDriver) {
        super(timestampDriver);
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {MicrosTimestampDriver.INSTANCE}, {NanosTimestampDriver.INSTANCE}
        });
    }

    @Test
    public void testBigStep() throws Exception {
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        iterator.of(
                sampler,
                0,
                0,
                null,
                timestampDriver.parseFloorLiteral("2024-03-03T01:01:00.000000Z"),
                timestampDriver.parseFloorLiteral("2024-03-04T01:01:00.000000Z"),
                14
        );

        Assert.assertEquals(timestampDriver.parseFloorLiteral("2024-03-03T00:00:00.000000Z"), iterator.getMinTimestamp());
        Assert.assertEquals(timestampDriver.parseFloorLiteral("2024-03-05T00:00:00.000000Z"), iterator.getMaxTimestamp());

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.parseFloorLiteral("2024-03-03T00:00:00.000000Z"), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.parseFloorLiteral("2024-03-05T00:00:00.000000Z"), iterator.getTimestampHi());
        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testBucketCeil() throws Exception {
        // Daily buckets WITH OFFSET '09:00': a timestamp's bucket ends at the earliest 09:00 after it, where the
        // iterator ends the step-group of an interval that ends at the timestamp.
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        iterator.of(
                sampler,
                timestampDriver.fromHours(9),
                0,
                null,
                timestampDriver.parseFloorLiteral("2024-03-16T00:00:00.000000Z"),
                timestampDriver.parseFloorLiteral("2024-03-19T00:00:00.000000Z"),
                1
        );
        final String[][] ceils = {
                {"2024-03-16T00:00:00.000000Z", "2024-03-16T09:00:00.000000Z"},
                {"2024-03-17T08:59:59.999999Z", "2024-03-17T09:00:00.000000Z"},
                {"2024-03-17T09:00:00.000000Z", "2024-03-18T09:00:00.000000Z"},
                {"2024-03-18T00:00:00.000000Z", "2024-03-18T09:00:00.000000Z"},
                {"2024-03-18T23:59:59.999999Z", "2024-03-19T09:00:00.000000Z"}
        };
        for (String[] ceil : ceils) {
            final long timestamp = timestampDriver.parseFloorLiteral(ceil[0]);
            Assert.assertEquals(ceil[0], timestampDriver.parseFloorLiteral(ceil[1]), iterator.bucketCeil(timestamp));
            // the iterator merges no buckets
            Assert.assertTrue(ceil[0], iterator.isBucketCeilExact(timestamp));
        }
    }

    @Test
    public void testBucketFloor() throws Exception {
        // Daily buckets WITH OFFSET '09:00': a timestamp's bucket starts at the latest 09:00 at or before it.
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        iterator.of(
                sampler,
                timestampDriver.fromHours(9),
                0,
                null,
                timestampDriver.parseFloorLiteral("2024-03-16T00:00:00.000000Z"),
                timestampDriver.parseFloorLiteral("2024-03-19T00:00:00.000000Z"),
                1
        );
        final String[][] floors = {
                {"2024-03-16T00:00:00.000000Z", "2024-03-15T09:00:00.000000Z"},
                {"2024-03-17T08:59:59.999999Z", "2024-03-16T09:00:00.000000Z"},
                {"2024-03-17T09:00:00.000000Z", "2024-03-17T09:00:00.000000Z"},
                {"2024-03-18T00:00:00.000000Z", "2024-03-17T09:00:00.000000Z"},
                {"2024-03-18T23:59:59.999999Z", "2024-03-18T09:00:00.000000Z"}
        };
        for (String[] floor : floors) {
            Assert.assertEquals(
                    floor[0],
                    timestampDriver.parseFloorLiteral(floor[1]),
                    iterator.bucketFloor(timestampDriver.parseFloorLiteral(floor[0]))
            );
        }
    }

    @Test
    public void testFixedOffset() throws SqlException {
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        final long offset = timestampDriver.fromHours(1);
        iterator.of(
                sampler,
                offset,
                0,
                null,
                0,
                timestampDriver.fromDays(7) - 1,
                1
        );

        // the first row (0) falls into the bucket that starts a day before the offset
        Assert.assertEquals(offset - timestampDriver.fromDays(1), iterator.getMinTimestamp());
        Assert.assertEquals(offset + timestampDriver.fromDays(7), iterator.getMaxTimestamp());

        for (int i = -1; i < 7; i++) {
            Assert.assertTrue(iterator.next());
            Assert.assertEquals(offset + timestampDriver.fromDays(i), iterator.getTimestampLo());
            Assert.assertEquals(offset + timestampDriver.fromDays(i + 1), iterator.getTimestampHi());
        }
        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testFuzzFixedOffsetHour() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        testFuzz(
                rnd,
                null,
                timestampDriver.fromDays((int) (rnd.nextLong() % 24)),
                timestampDriver.parseFloorLiteral("2000-01-01T23:10:00.000000Z"),
                timestampDriver.parseFloorLiteral("2000-01-02T20:59:59.000000Z")
        );
    }

    @Test
    public void testFuzzFixedOffsetMinute() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        testFuzz(
                rnd,
                null,
                timestampDriver.fromMinutes((int) (rnd.nextLong() % 120)),
                timestampDriver.parseFloorLiteral("2000-01-01T23:10:00.000000Z"),
                timestampDriver.parseFloorLiteral("2000-01-02T20:59:59.000000Z")
        );
    }

    @Test
    public void testFuzzZeroOffset() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        testFuzz(
                rnd,
                null,
                0,
                timestampDriver.parseFloorLiteral("2024-03-03T12:01:01.000000Z"),
                timestampDriver.parseFloorLiteral("2024-03-07T12:01:01.000000Z")
        );
    }

    @Test
    public void testIntervalSingle() throws Exception {
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        final LongList intervals = new LongList();

        final long minTs = 0;
        final long maxTs = timestampDriver.fromDays(3) - 1;

        // match
        intervals.add(minTs, maxTs);
        iterator.of(sampler, 0, 0, intervals, minTs, maxTs, 1);
        for (int i = 0; i < 3; i++) {
            Assert.assertTrue(iterator.next());
            Assert.assertEquals(timestampDriver.fromDays(i), iterator.getTimestampLo());
            Assert.assertEquals(timestampDriver.fromDays(i + 1), iterator.getTimestampHi());
        }
        Assert.assertFalse(iterator.next());

        // to the left
        intervals.clear();
        intervals.add(-2L, -1L);
        iterator.of(sampler, 0, 0, intervals, minTs, maxTs, 1);
        Assert.assertFalse(iterator.next());

        // to the left with intersection
        intervals.clear();
        intervals.add(-2L, 0L);
        iterator.of(sampler, 0, 0, intervals, minTs, maxTs, 1);
        Assert.assertTrue(iterator.next());
        Assert.assertEquals(0, iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(1), iterator.getTimestampHi());
        Assert.assertFalse(iterator.next());

        // to the right
        intervals.clear();
        intervals.add(maxTs + 1, maxTs + 2);
        iterator.of(sampler, 0, 0, intervals, minTs, maxTs, 1);
        Assert.assertFalse(iterator.next());

        // to the right with intersection
        intervals.clear();
        intervals.add(maxTs, maxTs + 2);
        iterator.of(sampler, 0, 0, intervals, minTs, maxTs, 1);
        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.fromDays(2), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(3), iterator.getTimestampHi());
        Assert.assertFalse(iterator.next());

        // middle
        intervals.clear();
        intervals.add(timestampDriver.fromDays(1) + 1, timestampDriver.fromDays(2) - 1);
        iterator.of(sampler, 0, 0, intervals, minTs, maxTs, 1);
        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.fromDays(1), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(2), iterator.getTimestampHi());
        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testIntervalsEmpty() throws Exception {
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        iterator.of(
                sampler,
                0,
                0,
                new LongList(),
                0,
                timestampDriver.fromDays(7) - 1,
                1
        );

        Assert.assertEquals(0, iterator.getMinTimestamp());
        Assert.assertEquals(timestampDriver.fromDays(7), iterator.getMaxTimestamp());

        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testIntervalsToTop() throws Exception {
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        final LongList intervals = new LongList();

        intervals.add(0, timestampDriver.fromDays(1) - 1);
        iterator.of(sampler, 0, 0, intervals, 0, timestampDriver.fromDays(3) - 1, 1);

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(0, iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(1), iterator.getTimestampHi());
        Assert.assertFalse(iterator.next());

        iterator.toTop(1);

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(0, iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(1), iterator.getTimestampHi());
        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testMonthNegativeOffset() throws Exception {
        // MatViewRefreshJob passes a negative offset for a 1M view in a fixed-offset
        // zone ahead of UTC, e.g. '+03:00'; each bucket starts 3h before its month
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'M', 0);
        iterator.of(
                sampler,
                -timestampDriver.fromHours(3),
                0,
                null,
                timestampDriver.parseFloorLiteral("2024-01-15T00:00:00.000000Z"),
                timestampDriver.parseFloorLiteral("2024-05-20T00:00:00.000000Z"),
                1
        );

        final LongList expectedBounds = new LongList();
        expectedBounds.add(timestampDriver.parseFloorLiteral("2023-12-31T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-31T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-02-29T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-03-31T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-04-30T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-05-31T21:00:00.000000Z"));
        assertSteps(iterator, expectedBounds);
    }

    @Test
    public void testMonthNegativeOffsetBigStep() throws Exception {
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'M', 0);
        iterator.of(
                sampler,
                -timestampDriver.fromHours(3),
                0,
                null,
                timestampDriver.parseFloorLiteral("2024-01-15T00:00:00.000000Z"),
                timestampDriver.parseFloorLiteral("2024-05-20T00:00:00.000000Z"),
                2
        );

        // the last step stops at the upper bound instead of spanning two months
        final LongList expectedBounds = new LongList();
        expectedBounds.add(timestampDriver.parseFloorLiteral("2023-12-31T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-02-29T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-04-30T21:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-05-31T21:00:00.000000Z"));
        assertSteps(iterator, expectedBounds);
    }

    @Test
    public void testFuzzPerCluster() throws SqlException {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        for (int i = 0; i < 200; i++) {
            testFuzzPerCluster(
                    rnd,
                    null,
                    timestampDriver.parseFloorLiteral("2024-03-03T12:01:01.000000Z"),
                    timestampDriver.parseFloorLiteral("2024-03-20T12:01:01.000000Z")
            );
        }
    }

    @Test
    public void testStepGroupCapsAtIntervalCeilAcrossGap() throws SqlException {
        // Two day-wide intervals [0h, 24h) and [48h, 72h) with a 10 one-hour-bucket step.
        // Without the cap the third step-group would run from 20h to 30h and its replace range
        // would delete view rows in [24h, 30h); the cap ends it at the first interval's bucket
        // ceiling, 24h, so no step-group spans the gap [24h, 48h).
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'h', 0);

        final LongList intervals = new LongList();
        intervals.add(timestampDriver.fromHours(0), timestampDriver.fromHours(24) - 1);
        intervals.add(timestampDriver.fromHours(48), timestampDriver.fromHours(72) - 1);

        final LongList stepPerCluster = new LongList();
        stepPerCluster.add(10L);
        stepPerCluster.add(10L);

        iterator.of(
                sampler,
                0,
                0,
                intervals,
                timestampDriver.fromHours(0),
                timestampDriver.fromHours(72) - 1,
                stepPerCluster
        );

        final LongList expected = new LongList();
        expected.add(timestampDriver.fromHours(0), timestampDriver.fromHours(10));
        expected.add(timestampDriver.fromHours(10), timestampDriver.fromHours(20));
        expected.add(timestampDriver.fromHours(20), timestampDriver.fromHours(24)); // capped, not 30h
        expected.add(timestampDriver.fromHours(48), timestampDriver.fromHours(58));
        expected.add(timestampDriver.fromHours(58), timestampDriver.fromHours(68));
        expected.add(timestampDriver.fromHours(68), timestampDriver.fromHours(72));
        assertStepGroups(iterator, expected);
    }

    @Test
    public void testStepGroupDoesNotRecomputeSharedBucketTwice() throws SqlException {
        // Two intervals meet inside the same 1-day bucket (day 0); a far third interval (day 5)
        // keeps the iteration going past that bucket. With an overshooting 3-day step the first
        // step-group ends at day 0's bucket ceiling (day 1), so the day-0 bucket -- shared by both
        // intervals -- is emitted once, not recomputed for the second interval.
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);

        final LongList intervals = new LongList();
        intervals.add(timestampDriver.fromDays(0) + timestampDriver.fromHours(1), timestampDriver.fromDays(0) + timestampDriver.fromHours(5));
        intervals.add(timestampDriver.fromDays(0) + timestampDriver.fromHours(14), timestampDriver.fromDays(0) + timestampDriver.fromHours(20));
        intervals.add(timestampDriver.fromDays(5), timestampDriver.fromDays(5) + timestampDriver.fromHours(5));

        final LongList stepPerCluster = new LongList();
        stepPerCluster.add(3L);
        stepPerCluster.add(3L);
        stepPerCluster.add(1L);

        iterator.of(
                sampler,
                0,
                0,
                intervals,
                timestampDriver.fromDays(0) + timestampDriver.fromHours(1),
                timestampDriver.fromDays(5) + timestampDriver.fromHours(5),
                stepPerCluster
        );

        final LongList expected = new LongList();
        expected.add(timestampDriver.fromDays(0), timestampDriver.fromDays(1)); // both day-0 intervals, once
        expected.add(timestampDriver.fromDays(5), timestampDriver.fromDays(6));
        assertStepGroups(iterator, expected);
    }

    @Test
    public void testPerClusterStepSnapsAcrossGap() throws SqlException {
        // Two clusters: a narrow point at day 1 and a wide range at days 5..7.
        // Per-cluster steps: 1 bucket for the narrow cluster, 3 for the wide.
        // Expected emissions:
        //   1) [day 1, day 2)  -- narrow cluster, step 1
        //   2) [day 5, day 8)  -- wide cluster, step 3 (one step-group covers all 3 buckets)
        // The snap on the cluster boundary is what lets emission (2) start
        // exactly at day 5 instead of step-walking the day 2-5 gap.
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);

        final long narrowLo = timestampDriver.fromDays(1);
        final long narrowHi = timestampDriver.fromDays(2) - 1;
        final long wideLo = timestampDriver.fromDays(5);
        final long wideHi = timestampDriver.fromDays(8) - 1;

        final LongList intervals = new LongList();
        intervals.add(narrowLo, narrowHi);
        intervals.add(wideLo, wideHi);

        final LongList stepPerCluster = new LongList();
        stepPerCluster.add(1L);
        stepPerCluster.add(3L);

        iterator.of(sampler, 0, 0, intervals, narrowLo, wideHi, stepPerCluster);

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.fromDays(1), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(2), iterator.getTimestampHi());
        Assert.assertEquals(1L, iterator.getStep());

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.fromDays(5), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(8), iterator.getTimestampHi());
        Assert.assertEquals(3L, iterator.getStep());

        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testPerClusterStepThreeClusters() throws SqlException {
        // Three clusters: narrow point, wide, narrow point. Verifies that
        // each cluster gets its own step and the iterator snaps correctly
        // on both cluster boundaries.
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);

        final long c0Lo = timestampDriver.fromDays(1);
        final long c0Hi = timestampDriver.fromDays(2) - 1;
        final long c1Lo = timestampDriver.fromDays(5);
        final long c1Hi = timestampDriver.fromDays(7) - 1;
        final long c2Lo = timestampDriver.fromDays(10);
        final long c2Hi = timestampDriver.fromDays(11) - 1;

        final LongList intervals = new LongList();
        intervals.add(c0Lo, c0Hi);
        intervals.add(c1Lo, c1Hi);
        intervals.add(c2Lo, c2Hi);

        final LongList stepPerCluster = new LongList();
        stepPerCluster.add(1L);
        stepPerCluster.add(2L);
        stepPerCluster.add(1L);

        iterator.of(sampler, 0, 0, intervals, c0Lo, c2Hi, stepPerCluster);

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.fromDays(1), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(2), iterator.getTimestampHi());

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.fromDays(5), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(7), iterator.getTimestampHi());

        Assert.assertTrue(iterator.next());
        Assert.assertEquals(timestampDriver.fromDays(10), iterator.getTimestampLo());
        Assert.assertEquals(timestampDriver.fromDays(11), iterator.getTimestampHi());

        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testSmoke() throws SqlException {
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'd', 0);
        iterator.of(
                sampler,
                0,
                0,
                null,
                0,
                timestampDriver.fromDays(7) - 1,
                1
        );

        Assert.assertEquals(0, iterator.getMinTimestamp());
        Assert.assertEquals(timestampDriver.fromDays(7), iterator.getMaxTimestamp());

        for (int i = 0; i < 7; i++) {
            Assert.assertTrue(iterator.next());
            Assert.assertEquals(timestampDriver.fromDays(i), iterator.getTimestampLo());
            Assert.assertEquals(timestampDriver.fromDays(i + 1), iterator.getTimestampHi());
        }
        Assert.assertFalse(iterator.next());
    }

    @Test
    public void testWeeksInFixedZone() throws Exception {
        // '+02:00' starts weeks on the local Monday, at 22:00Z on Sunday, and WITH OFFSET '02:00' on the local
        // Thursday at 02:00, which is the Thursday's start in UTC
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'w', 0);
        final long zoneOffset = timestampDriver.fromHours(2);
        iterator.of(
                sampler,
                0,
                zoneOffset,
                null,
                timestampDriver.parseFloorLiteral("2024-01-07T21:59:59.999999Z"),
                timestampDriver.parseFloorLiteral("2024-01-15T12:00:00.000000Z"),
                1
        );
        final LongList expectedBounds = new LongList();
        expectedBounds.add(timestampDriver.parseFloorLiteral("2023-12-31T22:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-07T22:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-14T22:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-21T22:00:00.000000Z"));
        assertSteps(iterator, expectedBounds);
        Assert.assertEquals(
                timestampDriver.parseFloorLiteral("2024-01-07T22:00:00.000000Z"),
                iterator.bucketFloor(timestampDriver.parseFloorLiteral("2024-01-07T22:00:00.000000Z"))
        );

        iterator.of(
                sampler,
                zoneOffset,
                zoneOffset,
                null,
                timestampDriver.parseFloorLiteral("2024-01-10T23:59:59.999999Z"),
                timestampDriver.parseFloorLiteral("2024-01-18T00:00:00.000000Z"),
                1
        );
        expectedBounds.clear();
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-04T00:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-11T00:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-18T00:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-01-25T00:00:00.000000Z"));
        assertSteps(iterator, expectedBounds);
    }

    @Test
    public void testYearNegativeOffset() throws Exception {
        // a 1y view with a negative offset starts each bucket 1h before its year
        final FixedOffsetIntervalIterator iterator = new FixedOffsetIntervalIterator();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(timestampDriver, 1, 'y', 0);
        iterator.of(
                sampler,
                -timestampDriver.fromHours(1),
                0,
                null,
                timestampDriver.parseFloorLiteral("2021-06-01T00:00:00.000000Z"),
                timestampDriver.parseFloorLiteral("2024-03-01T00:00:00.000000Z"),
                1
        );

        final LongList expectedBounds = new LongList();
        expectedBounds.add(timestampDriver.parseFloorLiteral("2020-12-31T23:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2021-12-31T23:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2022-12-31T23:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2023-12-31T23:00:00.000000Z"));
        expectedBounds.add(timestampDriver.parseFloorLiteral("2024-12-31T23:00:00.000000Z"));
        assertSteps(iterator, expectedBounds);
    }

    @Override
    protected SampleByIntervalIterator createIterator(
            TimestampSampler sampler,
            @Nullable TimeZoneRules ignored,
            long offset,
            LongList intervals,
            long minTs,
            long maxTs,
            LongList stepPerInterval
    ) {
        return new FixedOffsetIntervalIterator().of(
                sampler,
                offset,
                0,
                intervals,
                minTs,
                maxTs,
                stepPerInterval
        );
    }

    @Override
    protected SampleByIntervalIterator createIterator(
            TimestampSampler sampler,
            @Nullable TimeZoneRules ignored,
            long offset,
            @Nullable LongList intervals,
            long minTs,
            long maxTs,
            int step
    ) {
        return new FixedOffsetIntervalIterator().of(
                sampler,
                offset,
                0,
                intervals,
                minTs,
                maxTs,
                step
        );
    }
}
