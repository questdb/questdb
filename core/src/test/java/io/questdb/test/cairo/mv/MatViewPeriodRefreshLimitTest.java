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

import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * {@code REFRESH LIMIT} on a materialized view that a period timer refreshes must cover the period's {@code LENGTH}
 * plus its {@code DELAY}, plus the largest step back of the clocks among the transitions of its {@code TIME ZONE}
 * in the next two years: {@code ALTER ... SET REFRESH LIMIT} and {@code ALTER ... SET REFRESH [IMMEDIATE | EVERY ...]
 * PERIOD (...)} refuse a shorter limit. A MANUAL view has no period timer and takes any limit. The minimum limits are
 * worked out by hand: LENGTH 1d is 24 hours, LENGTH 1d DELAY 2h 26 hours, LENGTH 90m DELAY 45m 2.25 hours, which rounds up to
 * 3 hours. The clock stands at 2024-09-10T12:00, and the transitions in the two years after it come from the IANA time
 * zone database, in local dates: Europe/Berlin goes back an hour on 2024-10-27 and 2025-10-26, Australia/Lord_Howe half
 * an hour on 2025-04-06 and 2026-04-05, Antarctica/Troll two hours on 2024-10-27 and 2025-10-26. Asia/Tokyo, whose
 * last transition was in 1951, and Asia/Kolkata, whose last was in 1945, have none.
 */
public class MatViewPeriodRefreshLimitTest extends AbstractCairoTest {
    private static final String DST_MARGIN_1_HOUR = "1 hour";
    private static final String VIEW_SQL = "SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1h";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // the zones' upcoming transitions count from the clock
        setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T12:00:00.000000Z"));
    }

    @Test
    public void testDelayCounts() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d DELAY 2h)");
            assertLimitRefused("25 HOURS", 25, 26);
            assertLimitRefused("1 DAY", 24, 26);
            assertLimitAccepted("26 HOURS", 26);
        });
    }

    @Test
    public void testErrorLeavesViewUnchanged() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            assertLimitAccepted("2 DAYS", 48);
            assertLimitRefused("1 HOUR", 1, 24);
            // 24 hours, a delay of 23.5 hours and an hour for daylight saving time: 48.5 hours, rounded up
            assertPeriodRefusedDst("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin' DELAY 1410m)", 48, 49);
            final MatViewDefinition definition = definition();
            Assert.assertEquals(48, definition.getRefreshLimitHoursOrMonths());
            Assert.assertEquals(1, definition.getPeriodLength());
            Assert.assertEquals(0, definition.getPeriodDelay());
            Assert.assertNull(definition.getTimerTimeZone());
            // the view still refreshes
            execute("INSERT INTO base_price VALUES ('a', 2.0, '2024-09-10T12:00')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT view_status FROM materialized_views()").noLeakCheck().noRandomAccess().returns("""
                    view_status
                    valid
                    """);
        });
    }

    @Test
    public void testDstMarginComesFromUpcomingTransitions() throws Exception {
        // the clock in the summer of 2024: Berlin's next step back is on 2024-10-27; in the winter of 2024-2025 it is
        // on 2025-10-26, inside the two years too
        assertMemoryLeak(() -> {
            setCurrentMicros(parseFloorPartialTimestamp("2025-01-15T12:00:00.000000Z"));
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin')");
            assertLimitRefused("24 HOURS", refusal(DST_MARGIN_1_HOUR, 24, 25));
            assertLimitAccepted("25 HOURS", 25);
        });
    }

    @Test
    public void testFixedOffsetTimeZoneNeedsNoMargin() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE '+03:00')");
            assertLimitRefused("23 HOURS", 23, 24);
            assertLimitAccepted("24 HOURS", 24);
        });
    }

    @Test
    public void testLengthInMinutesRoundsUpToHours() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 90m DELAY 45m)");
            assertLimitRefused("2 HOURS", 2, 3);
            assertLimitAccepted("3 HOURS", 3);
        });
    }

    @Test
    public void testLimitAtLengthAccepted() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            assertLimitRefused("23 HOURS", 23, 24);
            // the short form points at the same token
            assertLimitRefused("23h", 23, 24);
            assertLimitAccepted("24 HOURS", 24);
            assertLimitAccepted("1 DAY", 24);
            assertLimitAccepted("1 WEEK", 7 * 24);
            assertLimitAccepted("1 MONTH", -1);
            assertLimitAccepted("1 YEAR", -12);
            // removing the limit is always allowed
            assertLimitAccepted("0 HOURS", 0);
        });
    }

    @Test
    public void testManualPeriodViewTakesAnyLimit() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH MANUAL PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin' DELAY 2h)");
            assertLimitAccepted("1 HOUR", 1);
            // a MANUAL period view, with any limit, takes a new period
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL PERIOD (LENGTH 1d DELAY 23h)");
            drainWalQueue();
            Assert.assertEquals(23, definition().getPeriodDelay());
            Assert.assertEquals(1, definition().getRefreshLimitHoursOrMonths());
        });
    }

    @Test
    public void testMonthsLimitCoversAnyPeriod() throws Exception {
        assertMemoryLeak(() -> {
            // the longest period: 24 hours, a delay of 23 hours and an hour for daylight saving time
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin' DELAY 23h)");
            assertLimitRefusedDst("47 HOURS", 47, 48);
            assertLimitAccepted("48 HOURS", 48);
            assertLimitAccepted("1 MONTH", -1);
        });
    }

    @Test
    public void testNonPeriodViewTakesAnyLimit() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE");
            assertLimitAccepted("1 HOUR", 1);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH EVERY 1h");
            drainWalQueue();
            Assert.assertEquals(1, definition().getRefreshLimitHoursOrMonths());
        });
    }

    @Test
    public void testPendingChangesPassTheCheck() throws Exception {
        // The statement checks the definition that the view's WAL applied last. Two statements that run before the
        // first applies each pass against it, and together set a shorter limit: the backfill check stays correct for
        // such a view, see MatViewBackfillPeriodRefreshTest. The WAL apply, which compiles each statement again
        // against the definition the earlier ones left, does not refuse, which would suspend the view's WAL.
        assertMemoryLeak(() -> {
            createView("REFRESH MANUAL PERIOD (LENGTH 1d)");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT 1 HOUR");
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)");
            drainWalQueue();
            Assert.assertFalse(engine.getTableSequencerAPI().isSuspended(engine.verifyTableName("price_1h")));
            final MatViewDefinition definition = definition();
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_IMMEDIATE, definition.getRefreshType());
            Assert.assertEquals(1, definition.getPeriodLength());
            Assert.assertEquals(1, definition.getRefreshLimitHoursOrMonths());
            // once both applied, the next statement sees them
            assertLimitRefused("2 HOURS", 2, 24);
        });
    }

    @Test
    public void testPeriodTimeZoneWithHalfHourStepBack() throws Exception {
        // 24 hours and half an hour: 24.5 hours, rounded up
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Australia/Lord_Howe')");
            assertLimitRefused("24 HOURS", refusal("30 minutes", 24, 25));
            assertLimitAccepted("25 HOURS", 25);
        });
    }

    @Test
    public void testPeriodTimeZoneWithTwoHourStepBack() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Antarctica/Troll')");
            assertLimitRefused("25 HOURS", refusal("2 hours", 25, 26));
            assertLimitAccepted("26 HOURS", 26);
            // the margin counts for a new period too
            assertPeriodRefused("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Antarctica/Troll' DELAY 1h)", refusal("2 hours", 26, 27));
        });
    }

    @Test
    public void testPeriodTimeZoneWithoutUpcomingTransitionsNeedsNoMargin() throws Exception {
        // Asia/Tokyo changed its clocks last in 1951: its rules are not a fixed offset, but no period lasts longer
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Asia/Tokyo')");
            assertLimitRefused("23 HOURS", 23, 24);
            assertLimitAccepted("24 HOURS", 24);
            assertPeriodRefused("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Asia/Kolkata' DELAY 1h)", 24, 25);
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Asia/Kolkata')");
            drainWalQueue();
            Assert.assertEquals("Asia/Kolkata", definition().getTimerTimeZone());
        });
    }

    @Test
    public void testPeriodTimeZoneWithDaylightSavingTimeNeedsAnHourMore() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE PERIOD (LENGTH 1d TIME ZONE 'Europe/Berlin')");
            assertLimitRefusedDst("24 HOURS", 24, 25);
            assertLimitAccepted("25 HOURS", 25);
        });
    }

    @Test
    public void testSetPeriodOnLimitedView() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH IMMEDIATE");
            assertLimitAccepted("1 HOUR", 1);
            assertPeriodRefused("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1d)", 1, 24);
            assertPeriodRefused("ALTER MATERIALIZED VIEW price_1h SET REFRESH PERIOD (LENGTH 1d)", 1, 24);
            assertPeriodRefused("ALTER MATERIALIZED VIEW price_1h SET REFRESH EVERY 10m PERIOD (LENGTH 1d)", 1, 24);
            assertPeriodRefused("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1h DELAY 1m)", 1, 2);
            assertPeriodRefusedDst("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (LENGTH 1h TIME ZONE 'Europe/Berlin')", 1, 2);
            // the period of SAMPLE BY 1h is an hour long
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH IMMEDIATE PERIOD (SAMPLE BY INTERVAL)");
            drainWalQueue();
            Assert.assertEquals(1, definition().getPeriodLength());
            Assert.assertEquals('h', definition().getPeriodLengthUnit());
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH EVERY 10m PERIOD (LENGTH 1h)");
            drainWalQueue();
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_TIMER, definition().getRefreshType());
            // a MANUAL view takes a longer period
            execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH MANUAL PERIOD (LENGTH 1d)");
            drainWalQueue();
            Assert.assertEquals(MatViewDefinition.REFRESH_TYPE_MANUAL, definition().getRefreshType());
            Assert.assertEquals('d', definition().getPeriodLengthUnit());
            Assert.assertEquals(1, definition().getRefreshLimitHoursOrMonths());
        });
    }

    @Test
    public void testSetSampleByIntervalPeriodOnLimitedDayView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE MATERIALIZED VIEW price_1d REFRESH IMMEDIATE AS (SELECT sym, last(price) AS price, ts FROM base_price SAMPLE BY 1d) PARTITION BY MONTH");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW price_1d SET REFRESH LIMIT 23 HOURS");
            drainWalQueue();
            final String sql = "ALTER MATERIALIZED VIEW price_1d SET REFRESH IMMEDIATE PERIOD (SAMPLE BY INTERVAL)";
            assertExceptionNoLeakCheck(sql, sql.indexOf("PERIOD"), refusal(null, 23, 24));
        });
    }

    @Test
    public void testTimerPeriodViewRefused() throws Exception {
        assertMemoryLeak(() -> {
            createView("REFRESH EVERY 1h PERIOD (LENGTH 1d)");
            assertLimitRefused("1 HOUR", 1, 24);
            assertLimitAccepted("1 DAY", 24);
        });
    }

    private static void assertLimitAccepted(String limit, int expectedHoursOrMonths) throws Exception {
        execute("ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limit);
        drainWalQueue();
        Assert.assertEquals(expectedHoursOrMonths, definition().getRefreshLimitHoursOrMonths());
    }

    private static void assertLimitRefused(String limit, int limitHours, int minLimitHours) throws Exception {
        assertLimitRefused(limit, refusal(null, limitHours, minLimitHours));
    }

    private static void assertLimitRefused(String limit, String message) throws Exception {
        final int before = definition().getRefreshLimitHoursOrMonths();
        final String sql = "ALTER MATERIALIZED VIEW price_1h SET REFRESH LIMIT " + limit;
        assertExceptionNoLeakCheck(sql, sql.lastIndexOf(limit), message);
        drainWalQueue();
        Assert.assertEquals(before, definition().getRefreshLimitHoursOrMonths());
    }

    private static void assertLimitRefusedDst(String limit, int limitHours, int minLimitHours) throws Exception {
        assertLimitRefused(limit, refusal(DST_MARGIN_1_HOUR, limitHours, minLimitHours));
    }

    private static void assertPeriodRefused(String sql, int limitHours, int minLimitHours) throws Exception {
        assertPeriodRefused(sql, refusal(null, limitHours, minLimitHours));
    }

    private static void assertPeriodRefused(String sql, String message) throws Exception {
        final MatViewDefinition before = definition();
        assertExceptionNoLeakCheck(sql, sql.indexOf("PERIOD"), message);
        drainWalQueue();
        Assert.assertSame(before, definition());
    }

    private static void assertPeriodRefusedDst(String sql, int limitHours, int minLimitHours) throws Exception {
        assertPeriodRefused(sql, refusal(DST_MARGIN_1_HOUR, limitHours, minLimitHours));
    }

    private static void createView(String refresh) throws Exception {
        execute("CREATE TABLE base_price (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO base_price VALUES ('a', 1.0, '2024-09-10T10:00')");
        execute("CREATE MATERIALIZED VIEW price_1h " + refresh + " AS (" + VIEW_SQL + ") PARTITION BY DAY");
        drainWalAndMatViewQueues();
    }

    private static MatViewDefinition definition() {
        final MatViewDefinition definition = engine.getDependentViewGraph().getViewDefinition(engine.verifyTableName("price_1h"));
        Assert.assertNotNull(definition);
        return definition;
    }

    // dstMargin is the zone's margin as the message states it, null for none
    private static String refusal(@Nullable String dstMargin, int limitHours, int minLimitHours) {
        return "REFRESH LIMIT must cover PERIOD LENGTH plus DELAY"
                + (dstMargin != null ? " plus " + dstMargin + " for daylight saving time in the TIME ZONE" : "")
                + " for a materialized view that refreshes on a period timer [refreshLimitHours=" + limitHours
                + ", minRefreshLimitHours=" + minLimitHours + ']';
    }
}
