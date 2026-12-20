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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.lv.LiveViewCheckpointAnchorPlan;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.nanotime.Nanos;
import org.junit.Assert;
import org.junit.Test;

/**
 * Covers the segment boundary of a daily anchor read in a named time zone - what
 * {@code ANCHOR DAILY 'HH:MM' '<zone>'} desugars to.
 * <p>
 * The boundary matters only if it is the one the runtime anchor actually resets on, and a
 * plan that floors on the wrong local grid can still agree with itself: it re-floors its
 * own wrong boundaries consistently. So every case here asserts the plan against the
 * runtime {@code timestamp_floor_utc} function rather than against a second copy of the
 * plan's arithmetic, and does it one tick either side of the boundary, where the two
 * would first disagree.
 * <p>
 * Every case runs over both designated timestamp precisions. The origin and the two
 * bounds live in the base column's own units, and the desugared expression spells its
 * origin as a MICROSECOND constant whatever the base is, so the scaling between the two
 * is real arithmetic that a micro-only case leaves unpinned - and a nanosecond zone floor
 * additionally reads the transition table at nanosecond resolution.
 * <p>
 * Europe/Berlin in 2024 is the fixture: clocks go forward at 01:00Z on 31 March and back
 * at 01:00Z on 27 October, so the civil day starting 30 March is 23 hours wide and the one
 * starting 26 October is 25.
 */
public class LiveViewCheckpointTimeZoneAnchorPlanTest extends AbstractLiveViewTest {

    // A one-minute grid over three days: a day either side of the transition's own, so a
    // segment adjacent to it lies wholly inside the window rather than clipped by it.
    // Quarter-hour steps, not half-hour: Australia/Lord_Howe shifts by 30 minutes rather
    // than an hour, so its repeated local window is only 30 minutes wide and a half-hour
    // sweep lands on its edges instead of inside it.
    private static final int ANCHOR_SWEEP_STEP_MINUTES = 15;
    private static final int GRID_ROWS = 3 * 24 * 60;
    private static final long GRID_STEP_MICROS = Micros.MINUTE_MICROS;
    private static final String ZONE = "Europe/Berlin";

    @Test
    public void testADayLineSkipStartsTheMissingDaysSegmentAtTheJump() throws Exception {
        // Pacific/Apia jumped from UTC-10 to UTC+14 at 2011-12-30T10:00Z, so its civil 30
        // December never happened. A bucket starts at the first instant whose wall clock reads
        // its line or later: the missing day's 00:30 starts at the jump itself, and 31
        // December's at 10:30Z. The day below ends at the jump.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            final String zone = "Pacific/Apia";
            assertSegmentMatchesRuntime("00:30", zone, "2011-12-30T09:00:00.000000Z",
                    "2011-12-29T10:30:00.000000Z", "2011-12-30T10:00:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("00:30", zone, "2011-12-30T10:00:00.000000Z",
                    "2011-12-30T10:00:00.000000Z", "2011-12-30T10:30:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("00:30", zone, "2011-12-30T10:15:00.000000Z",
                    "2011-12-30T10:00:00.000000Z", "2011-12-30T10:30:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("00:30", zone, "2011-12-30T10:30:00.000000Z",
                    "2011-12-30T10:30:00.000000Z", "2011-12-31T10:30:00.000000Z", timestampType);
        }));
    }

    @Test
    public void testAFallBackKeepsTheRepeatedHourInTheDaysSegment() throws Exception {
        // 02:30 local happens twice on 27 October: at 00:30Z under CEST and again at 01:30Z
        // under CET. The floor reads the wall clock's highest reading, so the hour the fall-back
        // repeats, from 01:00Z, stays in the bucket the first 02:30 opened: one segment from
        // 00:30Z to 28 October's 02:30 CET, 01:30Z, whichever instant of it the probe is.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            for (String probe : new String[]{
                    "2024-10-27T00:30:00.000000Z",
                    "2024-10-27T00:45:00.000000Z",
                    "2024-10-27T01:00:00.000000Z",
                    "2024-10-27T01:30:00.000000Z",
                    "2024-10-27T01:59:00.000000Z",
                    "2024-10-28T01:29:00.000000Z"
            }) {
                assertSegmentMatchesRuntime("02:30", ZONE, probe,
                        "2024-10-27T00:30:00.000000Z", "2024-10-28T01:30:00.000000Z", timestampType);
            }
        }));
    }

    @Test
    public void testTheDayBelowAFallBackEndsAtTheFirstOccurrenceOfTheLine() throws Exception {
        // 02:30 local happens twice on 27 October, and the segment of 26 October ends at the
        // first of them, 00:30Z under CEST: the rows of the repeated hour above it carry 27
        // October's value, so no instant above that end carries 26 October's.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-10-26T20:00:00.000000Z",
                    "2024-10-26T00:30:00.000000Z", "2024-10-27T00:30:00.000000Z", timestampType);
            Assert.assertEquals(
                    ts("2024-10-27T00:30:00.000000Z", timestampType),
                    runtimeAnchor("02:30", ZONE, ts("2024-10-27T01:00:00.000000Z", timestampType), timestampType)
            );
        }));
    }

    @Test
    public void testAFixedOffsetZoneFollowsTheSameGridAsTheRuntime() throws Exception {
        // A zone whose rules carry no transition is still read through the zone table
        // rather than folded into arithmetic, and still has to land where the runtime
        // lands. UTC is the one the desugaring itself can emit, for a non-midnight
        // ANCHOR DAILY 'HH:MM' 'UTC'.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> assertSegmentMatchesRuntime(
                "09:30",
                "UTC",
                "2024-03-31T12:00:00.000000Z",
                "2024-03-31T09:30:00.000000Z",
                "2024-04-01T09:30:00.000000Z",
                timestampType
        )));
    }

    @Test
    public void testAGmtOffsetZoneFollowsTheRuntimeGridRatherThanADisplayName() throws Exception {
        // The zone table indexes the JDK's zone display names beside its zone ids, and some
        // of those names are offset-shaped. Which zone owns one is locale data rather than
        // the offset the string spells: on JDK 25 'GMT+05:00' names rules that stand at
        // +04:00 in January 2026 and 'GMT+14:00' names rules that stand at +13:00, while a
        // spelling the table holds no whole name for, 'GMT+05', matches its 'GMT' prefix and
        // reads as UTC. The runtime never asks the table about any of them - it parses each
        // as the fixed offset it spells - so the plan has to land on that offset's grid.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            assertOffsetZoneMatchesRuntime("GMT+05:00", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("GMT+05", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("GMT+05:30", "2026-01-10T18:30:00.000000Z", "2026-01-11T18:30:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("GMT+14:00", "2026-01-10T10:00:00.000000Z", "2026-01-11T10:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("GMT-08:00", "2026-01-10T08:00:00.000000Z", "2026-01-11T08:00:00.000000Z", timestampType);
        }));
    }

    @Test
    public void testAnOffsetStyleZoneFollowsTheRuntimeGrid() throws Exception {
        // The runtime timestamp_floor_utc reads its zone argument as a fixed UTC offset first
        // and consults the zone table only for a string that is not one. The table matches a
        // name by prefix, so read through it alone 'UTC+05:00' is plain UTC - a grid five
        // hours away from the one the runtime resets on, and one no self-check can see,
        // because the plan re-floors its own boundaries on its own rules. Every spelling
        // below is one the runtime takes as an offset, asserted against the runtime's floor.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            // Local midnight at +05:00 is 19:00Z.
            assertOffsetZoneMatchesRuntime("UTC+05:00", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("UTC+05", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("utc+05:00", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("+05:00", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("UTC+05:30", "2026-01-10T18:30:00.000000Z", "2026-01-11T18:30:00.000000Z", timestampType);
            // West of Greenwich the probe still reads the previous civil day.
            assertOffsetZoneMatchesRuntime("UTC-08:00", "2026-01-10T08:00:00.000000Z", "2026-01-11T08:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("-08:00", "2026-01-10T08:00:00.000000Z", "2026-01-11T08:00:00.000000Z", timestampType);
            // A zero offset is the UTC grid under either reading.
            assertOffsetZoneMatchesRuntime("UTC+00:00", "2026-01-11T00:00:00.000000Z", "2026-01-12T00:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("Z", "2026-01-11T00:00:00.000000Z", "2026-01-12T00:00:00.000000Z", timestampType);
            // Strings the offset parse stops short of the end of. The runtime keeps the minutes
            // the parse read and ignores how far it got, so the plan must keep them too. A plan
            // that asked for a whole-string parse would hand these to the zone table, which
            // matches the first by its 'UTC' prefix and holds no name for the other two.
            assertOffsetZoneMatchesRuntime("UTC+05:00 ", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("+05:30:00", "2026-01-10T18:30:00.000000Z", "2026-01-11T18:30:00.000000Z", timestampType);
            assertOffsetZoneMatchesRuntime("+05:00abc", "2026-01-10T19:00:00.000000Z", "2026-01-11T19:00:00.000000Z", timestampType);
            // A non-midnight origin sits on the offset's local grid too: 09:30 at +05:30 is
            // 04:00Z, and the probe reads 07:00 local, below that day's own 09:30.
            assertSegmentMatchesRuntime(
                    "09:30",
                    "UTC+05:30",
                    "2026-01-11T01:30:00.000000Z",
                    "2026-01-10T04:00:00.000000Z",
                    "2026-01-11T04:00:00.000000Z",
                    timestampType
            );
        }));
    }

    @Test
    public void testAnOriginInsideTheSpringForwardGapStartsTheSegmentAtTheTransition() throws Exception {
        // 02:30 local does not exist on 31 March: the clocks jump from 02:00 CET to 03:00 CEST
        // at 01:00Z. The bucket of that day's 02:30 starts at the first instant whose wall clock
        // reads it or later, the transition, so the row at the transition instant opens it.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-03-31T01:00:00.000000Z",
                    "2024-03-31T01:00:00.000000Z", "2024-04-01T00:30:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-03-31T10:00:00.000000Z",
                    "2024-03-31T01:00:00.000000Z", "2024-04-01T00:30:00.000000Z", timestampType);
        }));
    }

    @Test
    public void testAnOriginInsideTheSpringForwardGapEndsTheDayBelowAtTheTransition() throws Exception {
        // The other side of the same gap, one day lower. The local 02:30 the grid names next
        // never happens, and the day below ends where the next bucket starts, at the transition.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-03-30T10:00:00.000000Z",
                    "2024-03-30T01:30:00.000000Z", "2024-03-31T01:00:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-03-31T00:59:00.000000Z",
                    "2024-03-30T01:30:00.000000Z", "2024-03-31T01:00:00.000000Z", timestampType);
        }));
    }

    @Test
    public void testAnOriginInsideTheSpringForwardGapIsOrdinaryAwayFromIt() throws Exception {
        // The same anchor on a day the zone leaves alone. The declines above are scoped to
        // the transition, not to the anchor that straddles it.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> assertSegmentMatchesRuntime(
                "02:30",
                ZONE,
                "2024-06-15T12:00:00.000000Z",
                "2024-06-15T00:30:00.000000Z",
                "2024-06-16T00:30:00.000000Z",
                timestampType
        )));
    }

    @Test
    public void testATransitionDayReportsBothBounds() throws Exception {
        // Both bounds off ONE probe, on each side of each transition: every bucket starts at
        // the first instant of its value and ends where the next one starts, so a probe gets
        // two finite bounds and the repair never widens past the probe's own day.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-03-30T10:00:00.000000Z",
                    "2024-03-30T01:30:00.000000Z", "2024-03-31T01:00:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-03-31T10:00:00.000000Z",
                    "2024-03-31T01:00:00.000000Z", "2024-04-01T00:30:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-10-26T20:00:00.000000Z",
                    "2024-10-26T00:30:00.000000Z", "2024-10-27T00:30:00.000000Z", timestampType);
            assertSegmentMatchesRuntime("02:30", ZONE, "2024-10-27T10:00:00.000000Z",
                    "2024-10-27T00:30:00.000000Z", "2024-10-28T01:30:00.000000Z", timestampType);
        }));
    }

    @Test
    public void testAnUnresolvableZoneDeclines() throws Exception {
        forBothPrecisions(timestampType -> {
            Assert.assertNull(LiveViewCheckpointAnchorPlan.ofTimeZone(
                    'd', 1, 0, timestampType, "Nowhere/Atlantis"));
            // And the ordinary input checks still apply to the zone-aware factory.
            Assert.assertNull(LiveViewCheckpointAnchorPlan.ofTimeZone('d', 0, 0, timestampType, ZONE));
            Assert.assertNull(LiveViewCheckpointAnchorPlan.ofTimeZone('z', 1, 0, timestampType, ZONE));
        });
        Assert.assertNull(LiveViewCheckpointAnchorPlan.ofTimeZone('d', 1, 0, ColumnType.LONG, ZONE));
    }

    @Test
    public void testBelowTheOriginTheSegmentReportsNoEnd() throws Exception {
        // A non-midnight origin clamps every local time below it to the origin itself, and the
        // first aligned bucket above it floors there too. So the rows below the origin and the
        // whole first bucket carry ONE anchor value, and the origin is no wall between them: a
        // replacement stopping there would leave the first bucket reading state from below it.
        // The end the arithmetic names for a probe below the origin - where the first bucket
        // starts - converts back to the same instant as the start, and the plan refuses it.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            final LiveViewCheckpointAnchorPlan plan = plan("02:30", ZONE, timestampType);
            final long belowOrigin = ts("1970-01-01T00:30:00.000000Z", timestampType);
            final long origin = ts("1970-01-01T01:30:00.000000Z", timestampType);
            final long inFirstBucket = ts("1970-01-01T12:00:00.000000Z", timestampType);

            Assert.assertEquals(origin, runtimeAnchor("02:30", ZONE, belowOrigin, timestampType));
            Assert.assertEquals(origin, runtimeAnchor("02:30", ZONE, origin, timestampType));
            Assert.assertEquals(origin, runtimeAnchor("02:30", ZONE, inFirstBucket, timestampType));

            Assert.assertEquals(Long.MIN_VALUE, plan.getSegmentStart(belowOrigin));
            Assert.assertEquals(Numbers.LONG_NULL, plan.getSegmentEndExclusive(belowOrigin));
        }));
    }

    @Test
    public void testEveryReportedSegmentCoversItsWholeAnchorValue() throws Exception {
        // The property the two bounds exist to carry, swept rather than spot-checked: every
        // probe gets two finite bounds, both are walls, and together they cover every instant
        // the runtime gives the anchor value start - no fewer. A segment that held fewer would
        // let a repair bounded by it leave rows behind.
        //
        // The floor never decreases: a fall-back keeps the wall clock's highest reading through
        // the hour it repeats, and a bucket whose line a gap or a skipped day removes starts at
        // the first instant past the line. So no transition gives one anchor value two runs.
        //
        // The sweep runs every quarter-hour wall time of the day against a three-day window
        // around each of the seven transitions below, which is what makes it a general check
        // rather than one instant's: it covers both directions, the 30-minute shift
        // Lord Howe uses as well as the usual hour, a whole skipped day, and zones on both
        // sides of UTC. The return value is how many anchor values the window found split
        // across more than one interval.
        assertMemoryLeak(() -> {
            final String[][] windows = {
                    {ZONE, "2024-10-26T00:00:00.000000Z"},
                    {"America/New_York", "2024-11-02T00:00:00.000000Z"},
                    {"Australia/Lord_Howe", "2024-04-06T00:00:00.000000Z"},
                    {ZONE, "2024-03-30T00:00:00.000000Z"},
                    {"America/New_York", "2024-03-09T00:00:00.000000Z"},
                    {"Australia/Lord_Howe", "2024-10-05T00:00:00.000000Z"},
                    {"Pacific/Apia", "2011-12-29T00:00:00.000000Z"}
            };
            for (String[] window : windows) {
                Assert.assertEquals(
                        "the transition must split no anchor value in " + window[0] + " from " + window[1],
                        0,
                        assertSegmentsCoverTheirAnchorValues(window[0], window[1])
                );
            }
        });
    }

    @Test
    public void testMidnightSegmentIsTwentyFiveHoursWideAcrossFallBack() throws Exception {
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            final LiveViewCheckpointAnchorPlan plan = assertSegmentMatchesRuntime(
                    "00:00",
                    ZONE,
                    "2024-10-27T10:00:00.000000Z",
                    "2024-10-26T22:00:00.000000Z",
                    "2024-10-27T23:00:00.000000Z",
                    timestampType
            );
            final long probe = ts("2024-10-27T10:00:00.000000Z", timestampType);
            Assert.assertEquals(
                    hours(25, timestampType),
                    plan.getSegmentEndExclusive(probe) - plan.getSegmentStart(probe)
            );
        }));
    }

    @Test
    public void testMidnightSegmentIsTwentyThreeHoursWideAcrossSpringForward() throws Exception {
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            final LiveViewCheckpointAnchorPlan plan = assertSegmentMatchesRuntime(
                    "00:00",
                    ZONE,
                    "2024-03-31T10:00:00.000000Z",
                    "2024-03-30T23:00:00.000000Z",
                    "2024-03-31T22:00:00.000000Z",
                    timestampType
            );
            final long onTransitionDay = ts("2024-03-31T10:00:00.000000Z", timestampType);
            Assert.assertEquals(
                    hours(23, timestampType),
                    plan.getSegmentEndExclusive(onTransitionDay) - plan.getSegmentStart(onTransitionDay)
            );
            // The day below it is an ordinary 24 hours, so the width above is the zone's
            // and not the plan's.
            final long dayBelow = ts("2024-03-30T10:00:00.000000Z", timestampType);
            Assert.assertEquals(
                    hours(24, timestampType),
                    plan.getSegmentEndExclusive(dayBelow) - plan.getSegmentStart(dayBelow)
            );
        }));
    }

    @Test
    public void testNonMidnightOriginFloorsOnTheLocalGridRatherThanTheEpoch() throws Exception {
        // The origin is a modulus seed for the LOCAL grid, not a UTC instant. A plan that
        // dropped it - or applied it in UTC space - would floor 2024-10-26T18:00Z to the
        // previous local midnight at 2024-10-25T22:00Z, which re-floors to itself just as
        // consistently. Only the runtime can tell the two grids apart.
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            final LiveViewCheckpointAnchorPlan plan = assertSegmentMatchesRuntime(
                    "12:00",
                    ZONE,
                    "2024-10-26T18:00:00.000000Z",
                    "2024-10-26T10:00:00.000000Z",
                    "2024-10-27T11:00:00.000000Z",
                    timestampType
            );
            Assert.assertNotEquals(
                    ts("2024-10-25T22:00:00.000000Z", timestampType),
                    plan.getSegmentStart(ts("2024-10-26T18:00:00.000000Z", timestampType))
            );
        }));
    }

    @Test
    public void testNonMidnightOriginTracksBothTransitions() throws Exception {
        assertMemoryLeak(() -> forBothPrecisions(timestampType -> {
            // Spring forward falls inside a 12:00-anchored segment, so it is 23 hours wide.
            assertSegmentMatchesRuntime(
                    "12:00",
                    ZONE,
                    "2024-03-30T20:00:00.000000Z",
                    "2024-03-30T11:00:00.000000Z",
                    "2024-03-31T10:00:00.000000Z",
                    timestampType
            );
            // And the segment above it is back to 24.
            assertSegmentMatchesRuntime(
                    "12:00",
                    ZONE,
                    "2024-03-31T20:00:00.000000Z",
                    "2024-03-31T10:00:00.000000Z",
                    "2024-04-01T10:00:00.000000Z",
                    timestampType
            );
        }));
    }

    @Test
    public void testTheTopmostSegmentHasNoRepresentableEnd() throws Exception {
        forBothPrecisions(timestampType -> {
            final LiveViewCheckpointAnchorPlan plan = plan("00:00", ZONE, timestampType);
            Assert.assertEquals(Numbers.LONG_NULL, plan.getSegmentEndExclusive(Long.MAX_VALUE));
            Assert.assertEquals(Long.MIN_VALUE, plan.getSegmentStart(Long.MAX_VALUE));
            // LONG_NULL is Long.MIN_VALUE, which is what an absent change bound reaches the
            // plan as; it has no segment either.
            Assert.assertEquals(Numbers.LONG_NULL, plan.getSegmentEndExclusive(Numbers.LONG_NULL));
        });
    }

    /**
     * Asserts that no run of one anchor value reaches across {@code bound}: every row at or
     * above it carries an anchor value at or above it, and every row below it one below it.
     * The two value ranges are then disjoint, so no key can hold one run on both sides.
     */
    private static void assertIsAWall(LongList timestamps, LongList anchors, long bound, String where) {
        for (int i = 0, n = timestamps.size(); i < n; i++) {
            final long ts = timestamps.getQuick(i);
            final long anchor = anchors.getQuick(i);
            if (ts >= bound) {
                Assert.assertTrue("the row at " + Micros.toUSecString(ts) + " carries the anchor "
                                + Micros.toUSecString(anchor) + " from below the bound, " + where,
                        anchor >= bound);
            } else {
                Assert.assertTrue("the row at " + Micros.toUSecString(ts) + " carries the anchor "
                                + Micros.toUSecString(anchor) + " from at or above the bound, " + where,
                        anchor < bound);
            }
        }
    }

    /**
     * Runs one case over both designated timestamp precisions, so a bound expressed in the
     * column's own units is pinned in both of them.
     */
    private static void forBothPrecisions(PrecisionCase testCase) throws Exception {
        testCase.run(ColumnType.TIMESTAMP_MICRO);
        testCase.run(ColumnType.TIMESTAMP_NANO);
    }

    /**
     * {@code count} hours in {@code timestampType}'s own units.
     */
    private static long hours(int count, int timestampType) {
        return count * (ColumnType.isTimestampNano(timestampType) ? Nanos.HOUR_NANOS : Micros.HOUR_MICROS);
    }

    private static LiveViewCheckpointAnchorPlan plan(String anchorTime, String zone, int timestampType) {
        final LiveViewCheckpointAnchorPlan plan = LiveViewCheckpointAnchorPlan.ofTimeZone(
                'd',
                1,
                ts("1970-01-01T" + anchorTime + ":00.000000Z", timestampType),
                timestampType,
                zone
        );
        Assert.assertNotNull(
                "ANCHOR DAILY '" + anchorTime + "' '" + zone + "' must carry a segment on "
                        + ColumnType.nameOf(timestampType),
                plan
        );
        return plan;
    }

    /**
     * Parses a timestamp literal into {@code timestampType}'s own units, which is what
     * every bound the plan reports and every argument it takes is expressed in.
     */
    private static long ts(String timestamp, int timestampType) {
        final long micros = ts(timestamp);
        return ColumnType.isTimestampNano(timestampType) ? micros * Nanos.MICRO_NANOS : micros;
    }

    /**
     * The wall time {@code minuteOfDay} names, as {@code ANCHOR DAILY} spells it.
     */
    private static String wallTime(int minuteOfDay) {
        final int hour = minuteOfDay / 60;
        final int minute = minuteOfDay % 60;
        return (hour < 10 ? "0" : "") + hour + ":" + (minute < 10 ? "0" : "") + minute;
    }

    /**
     * Asserts the segment {@code ANCHOR DAILY '00:00' '<zone>'} gives 2026-01-11T01:30Z,
     * through {@link #assertSegmentMatchesRuntime} - which holds both bounds against the
     * runtime's own floor of the same zone string, so a plan that resolved {@code zone} to
     * another offset than the runtime did fails on the bound it moved.
     */
    private void assertOffsetZoneMatchesRuntime(
            String zone,
            String expectedStart,
            String expectedEnd,
            int timestampType
    ) throws SqlException {
        assertSegmentMatchesRuntime(
                "00:00",
                zone,
                "2026-01-11T01:30:00.000000Z",
                expectedStart,
                expectedEnd,
                timestampType
        );
    }

    /**
     * Sweeps every quarter-hour {@code ANCHOR DAILY} wall time over a three-day window of
     * {@code zone} at one-minute resolution, and asserts of every probe that the plan reports
     * both of its bounds and that each is a wall - see {@link #assertSegmentIsAWall}.
     * <p>
     * The anchor values come from {@code timestamp_floor_utc} rather than from a second
     * copy of the plan's own arithmetic, so the grid the assertions are made against is the
     * grid the runtime resets on. Values whose run touches either end of the window are
     * skipped, since the window rather than the zone would be bounding them.
     * <p>
     * The sweep runs on the microsecond precision alone. The bounds are the same zone
     * arithmetic on both, and the cases that pin them across precisions run
     * {@code forBothPrecisions}.
     *
     * @param windowLo the first instant of the window, a day below the transition's own
     * @return how many anchor values the window carried in more than one interval
     */
    private int assertSegmentsCoverTheirAnchorValues(String zone, String windowLo) throws SqlException {
        final int timestampType = ColumnType.TIMESTAMP_MICRO;
        final LongList timestamps = new LongList();
        final LongList anchors = new LongList();
        final LongList runValues = new LongList();
        final LongList runLo = new LongList();
        final LongList runHi = new LongList();
        int splitValues = 0;
        for (int minuteOfDay = 0; minuteOfDay < 24 * 60; minuteOfDay += ANCHOR_SWEEP_STEP_MINUTES) {
            final String anchorTime = wallTime(minuteOfDay);
            final LiveViewCheckpointAnchorPlan plan = plan(anchorTime, zone, timestampType);
            readAnchorGrid(anchorTime, zone, windowLo, timestamps, anchors);
            final int rows = timestamps.size();
            Assert.assertEquals(GRID_ROWS, rows);

            // The maximal runs of one anchor value, in timestamp order. A value the zone
            // splits owns more than one of them.
            runValues.clear();
            runLo.clear();
            runHi.clear();
            for (int i = 0; i < rows; i++) {
                if (i > 0 && anchors.getQuick(i - 1) == anchors.getQuick(i)) {
                    runHi.setQuick(runHi.size() - 1, i);
                    continue;
                }
                runValues.add(anchors.getQuick(i));
                runLo.add(i);
                runHi.add(i);
            }

            for (int r = 0, runs = runValues.size(); r < runs; r++) {
                final long value = runValues.getQuick(r);
                boolean isSeen = false;
                for (int s = 0; s < r; s++) {
                    isSeen |= runValues.getQuick(s) == value;
                }
                if (isSeen) {
                    continue; // a later run of a value the sweep has already asserted on
                }
                // The value's whole extent, across every run it owns.
                long valueLo = Long.MAX_VALUE;
                long valueHi = Long.MIN_VALUE;
                int ownRuns = 0;
                boolean isClipped = false;
                for (int s = r; s < runs; s++) {
                    if (runValues.getQuick(s) != value) {
                        continue;
                    }
                    final int lo = (int) runLo.getQuick(s);
                    final int hi = (int) runHi.getQuick(s);
                    isClipped |= lo == 0 || hi == rows - 1;
                    valueLo = Math.min(valueLo, timestamps.getQuick(lo));
                    valueHi = Math.max(valueHi, timestamps.getQuick(hi));
                    ownRuns++;
                }
                if (ownRuns > 1) {
                    splitValues++;
                }
                if (isClipped) {
                    continue; // the window bounds this value, not the zone
                }

                for (int s = r; s < runs; s++) {
                    if (runValues.getQuick(s) != value) {
                        continue;
                    }
                    assertSegmentIsAWall(
                            plan,
                            anchorTime,
                            zone,
                            timestamps,
                            anchors,
                            timestamps.getQuick((int) runLo.getQuick(s)),
                            value,
                            valueLo,
                            valueHi
                    );
                    assertSegmentIsAWall(
                            plan,
                            anchorTime,
                            zone,
                            timestamps,
                            anchors,
                            timestamps.getQuick((int) runHi.getQuick(s)),
                            value,
                            valueLo,
                            valueHi
                    );
                }
            }
        }
        return splitValues;
    }

    /**
     * One probe of the sweep. The plan reports both bounds finite, and each is a wall on its
     * own, which is the whole of what a localized repair rests on:
     * <ul>
     *     <li>{@code start} is the lowest instant carrying the probe's own anchor value, and
     *     no instant at or above it carries an anchor value from below it - so a replay from
     *     it starts every key on a reset rather than mid-run;</li>
     *     <li>{@code end} lies above the probe's anchor value's top instant, and no instant at
     *     or above it carries an anchor value from below it - so a replacement that stops there
     *     leaves nothing above it reading state the repair rewrote;</li>
     *     <li>and for either bound, no instant below it carries an anchor value from at or
     *     above it, so no run reaches across it from below either.</li>
     * </ul>
     */
    private void assertSegmentIsAWall(
            LiveViewCheckpointAnchorPlan plan,
            String anchorTime,
            String zone,
            LongList timestamps,
            LongList anchors,
            long probe,
            long value,
            long valueLo,
            long valueHi
    ) {
        final String where = "ANCHOR DAILY '" + anchorTime + "' '" + zone + "' at " + Micros.toUSecString(probe);
        final long start = plan.getSegmentStart(probe);
        Assert.assertNotEquals("the plan must report a start, " + where, Long.MIN_VALUE, start);
        final String startWhere = where + ", segment start " + Micros.toUSecString(start);
        Assert.assertEquals("the reported start must be an anchor value the runtime gives, " + startWhere,
                value, start);
        Assert.assertEquals("the segment must start where its anchor value does, " + startWhere,
                valueLo, start);
        assertIsAWall(timestamps, anchors, start, startWhere);
        final long end = plan.getSegmentEndExclusive(probe);
        Assert.assertNotEquals("the plan must report an end, " + where, Numbers.LONG_NULL, end);
        final String endWhere = where + ", segment end " + Micros.toUSecString(end);
        Assert.assertTrue("the segment must reach its anchor value's top instant "
                + Micros.toUSecString(valueHi) + ", " + endWhere, valueHi < end);
        assertIsAWall(timestamps, anchors, end, endWhere);
    }

    /**
     * Fills {@code timestamps} and {@code anchors} with a one-minute grid over three days
     * from {@code windowLo} and the anchor value {@code timestamp_floor_utc} gives each of
     * them - the very function {@code ANCHOR DAILY 'HH:MM' '<zone>'} desugars to.
     */
    private void readAnchorGrid(
            String anchorTime,
            String zone,
            String windowLo,
            LongList timestamps,
            LongList anchors
    ) throws SqlException {
        final String sql = "SELECT ts, timestamp_floor_utc('1d', ts, '1970-01-01T" + anchorTime
                + ":00.000000Z'::timestamp, '+00:00', '" + zone + "') AS anchor FROM ("
                + "SELECT (" + ts(windowLo) + " + (x - 1) * " + GRID_STEP_MICROS
                + ")::timestamp AS ts FROM long_sequence(" + GRID_ROWS + "))";
        timestamps.clear();
        anchors.clear();
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                timestamps.add(record.getTimestamp(0));
                anchors.add(record.getTimestamp(1));
            }
        }
    }

    /**
     * Asserts the plan's two bounds for {@code instant}, then asserts the runtime anchor
     * agrees that those bounds are where its own value changes: it holds the segment start
     * at the start, still holds it one tick below the end, and has moved on at the end
     * itself.
     */
    private LiveViewCheckpointAnchorPlan assertSegmentMatchesRuntime(
            String anchorTime,
            String zone,
            String instant,
            String expectedStart,
            String expectedEnd,
            int timestampType
    ) throws SqlException {
        final String where = instant + " on " + ColumnType.nameOf(timestampType);
        final LiveViewCheckpointAnchorPlan plan = plan(anchorTime, zone, timestampType);
        final long timestamp = ts(instant, timestampType);
        final long start = ts(expectedStart, timestampType);
        final long end = ts(expectedEnd, timestampType);
        Assert.assertEquals("segment start at " + where, start, plan.getSegmentStart(timestamp));
        Assert.assertEquals("segment end at " + where, end, plan.getSegmentEndExclusive(timestamp));

        Assert.assertEquals(
                "runtime anchor at " + where,
                start,
                runtimeAnchor(anchorTime, zone, timestamp, timestampType)
        );
        Assert.assertEquals(
                "runtime anchor at the segment start of " + where,
                start,
                runtimeAnchor(anchorTime, zone, start, timestampType)
        );
        Assert.assertEquals(
                "the runtime must still hold the segment one tick below its end, at " + where,
                start,
                runtimeAnchor(anchorTime, zone, end - 1, timestampType)
        );
        Assert.assertEquals(
                "and must have reset at the end itself, at " + where,
                end,
                runtimeAnchor(anchorTime, zone, end, timestampType)
        );
        return plan;
    }

    /**
     * The anchor value the runtime computes for one instant, through the very function the
     * desugared {@code ANCHOR DAILY 'HH:MM' '<zone>'} expression carries.
     * <p>
     * The origin stays a microsecond constant on both precisions because that is what the
     * desugaring emits whatever the base column is - {@code ExpressionParser.dailyAnchor}
     * spells it {@code '1970-01-01THH:MM:00.000000Z'::timestamp} - so the runtime scales it
     * the same way the plan's own origin has to be scaled, and the two are compared rather
     * than assumed equal.
     */
    private long runtimeAnchor(String anchorTime, String zone, long timestamp, int timestampType) throws SqlException {
        final String cast = ColumnType.isTimestampNano(timestampType) ? "::timestamp_ns" : "::timestamp";
        final String sql = "SELECT timestamp_floor_utc('1d', " + timestamp + cast + ", '1970-01-01T"
                + anchorTime + ":00.000000Z'::timestamp, '+00:00', '" + zone + "')";
        try (
                RecordCursorFactory factory = select(sql);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertTrue(sql, cursor.hasNext());
            return cursor.getRecord().getTimestamp(0);
        }
    }

    @FunctionalInterface
    private interface PrecisionCase {
        void run(int timestampType) throws Exception;
    }
}
