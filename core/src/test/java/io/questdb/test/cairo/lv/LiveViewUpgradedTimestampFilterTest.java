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

import io.questdb.ParanoiaState;
import io.questdb.PropertyKey;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.lv.LiveViewCheckpointRecoveryPhase;
import io.questdb.cairo.lv.LiveViewCheckpointRepairRoute;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewRefreshStats;
import io.questdb.cairo.lv.LiveViewRepairRuntime;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.TextPlanSink;
import io.questdb.std.Chars;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies that persisted live views created on earlier releases whose WHERE clause contains a
 * designated-timestamp OR tree or multi-value constant monotonic IN keep filtering accurately
 * after upgrading to the new planner's extended interval extractor:
 * <ul>
 *     <li>in-order WAL drain applies the complete WHERE predicate instead of dropping it</li>
 *     <li>seed, O3 replay, checkpoint repair, and restart recovery keep a full page-frame scan</li>
 *     <li>expression subqueries inside live-view refresh still use interval scans</li>
 *     <li>{@link LiveViewCompiledPlan#of} still rejects interval scans directly as defense in depth</li>
 * </ul>
 */
public class LiveViewUpgradedTimestampFilterTest extends AbstractLiveViewTest {
    private static final String WINDOW = "sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS 10 PRECEDING) AS s";

    @Before
    public void pinClockBelowTestData() {
        setCurrentMicros(0L);
    }

    @Test
    public void testCompiledPlanRejectsIntervalScan() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String select = "SELECT ts, sym, px, " + WINDOW + " FROM base WHERE ts > '2024-01-01'";
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = select(compiler, select, sqlExecutionContext)
            ) {
                try {
                    LiveViewCompiledPlan.of(factory, 17);
                    Assert.fail("expected LiveViewCompiledPlan.of to reject an interval scan");
                } catch (SqlException e) {
                    TestUtils.assertEquals("live view select cannot filter on the designated timestamp yet", e.getFlyweightMessage());
                    Assert.assertEquals(17, e.getPosition());
                }
            }
        });
    }

    @Test
    public void testCreateLiveViewRejectsNewlyExtractedTimestampPredicates() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertCreateLiveViewRejected(
                    "SELECT ts, sym, px, " + WINDOW + " FROM base WHERE ts BETWEEN '2024-01-01' AND '2024-01-02' OR ts BETWEEN '2024-01-03' AND '2024-01-04'",
                    "OR ts BETWEEN '2024-01-03'"
            );
            assertCreateLiveViewRejected(
                    "SELECT ts, sym, px, " + WINDOW + " FROM base WHERE year(ts) IN (2025, 2026)",
                    "IN (2025"
            );
            assertCreateLiveViewRejected(
                    "SELECT ts, sym, px, " + WINDOW + " FROM base WHERE ts < '2024-01-02' OR ts >= '2024-01-03'",
                    "OR ts >="
            );
            assertCreateLiveViewRejected(
                    "SELECT ts, sym, px, " + WINDOW + " FROM base WHERE (sym = 'A' AND ts >= '2024-01-01') OR (sym = 'B' AND ts >= '2024-01-02')",
                    "OR (sym = 'B'"
            );
        });
    }

    @Test
    public void testRefreshPreservesSubqueryIntervalScan() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE TABLE ref (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO ref VALUES
                    ('2024-01-01T12:00:00.000000Z', 'A', 15.0),
                    ('2024-01-02T12:00:00.000000Z', 'B', 100.0),
                    ('2024-01-03T12:00:00.000000Z', 'C', 200.0),
                    ('2024-01-04T12:00:00.000000Z', 'D', 300.0),
                    ('2024-01-05T12:00:00.000000Z', 'E', 400.0)""");
            drainWalQueue();

            final String inSubquerySql = "SELECT ts, sym, px, " + WINDOW + " FROM base "
                    + "WHERE sym IN (SELECT sym FROM ref WHERE ts IN '2024-01-01')";
            final String scalarSubquerySql = "SELECT ts, sym, px, " + WINDOW + " FROM base "
                    + "WHERE px > (SELECT max(px) FROM ref WHERE ts IN '2024-01-01')";
            final String upgradedOrAndSubquerySql = "SELECT ts, sym, px, " + WINDOW + " FROM base "
                    + "WHERE ((ts >= '2024-01-01T00:00:00.000000Z' AND ts <= '2024-01-02T00:00:00.000000Z') "
                    + "OR (ts >= '2024-01-03T00:00:00.000000Z' AND ts <= '2024-01-04T00:00:00.000000Z')) "
                    + "AND sym IN (SELECT sym FROM ref WHERE ts IN '2024-01-01')";

            execute("CREATE LIVE VIEW lv_in_subquery FLUSH EVERY 100ms START FROM NOW AS " + inSubquerySql);
            execute("CREATE LIVE VIEW lv_scalar_subquery FLUSH EVERY 100ms START FROM NOW AS " + scalarSubquerySql);
            createPreUpgradeLiveView("lv_upgraded_subquery", "START FROM NOW", upgradedOrAndSubquerySql);

            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T10:00:00.000000Z', 'A', 10.0),
                    ('2024-01-01T11:00:00.000000Z', 'A', 20.0),
                    ('2024-01-02T10:00:00.000000Z', 'A', 25.0),
                    ('2024-01-02T11:00:00.000000Z', 'B', 30.0),
                    ('2024-01-03T10:00:00.000000Z', 'A', 40.0),
                    ('2024-01-05T10:00:00.000000Z', 'A', 50.0)""");
            refreshAll();

            assertFullScanWithFilter("lv_in_subquery");
            assertFullScanWithFilter("lv_scalar_subquery");
            assertFullScanWithFilter("lv_upgraded_subquery");

            assertRefreshPlanUsesIntervalScanOnRef("lv_in_subquery", false);
            assertRefreshPlanUsesIntervalScanOnRef("lv_scalar_subquery", true);
            assertRefreshPlanUsesIntervalScanOnRef("lv_upgraded_subquery", false);

            assertActiveWithNoFaults("lv_in_subquery");
            assertActiveWithNoFaults("lv_scalar_subquery");
            assertActiveWithNoFaults("lv_upgraded_subquery");
            assertViewMatchesReference("lv_in_subquery", inSubquerySql);
            assertViewMatchesReference("lv_scalar_subquery", scalarSubquerySql);
            assertViewMatchesReference("lv_upgraded_subquery", upgradedOrAndSubquerySql);

            // O3 commit and restart recovery must preserve interval pruning on the subquery table.
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T12:00:00.000000Z', 'A', 18.0),
                    ('2024-01-02T12:00:00.000000Z', 'A', 99.0)""");
            refreshAll();
            assertViewMatchesReference("lv_in_subquery", inSubquerySql);
            assertViewMatchesReference("lv_scalar_subquery", scalarSubquerySql);
            assertViewMatchesReference("lv_upgraded_subquery", upgradedOrAndSubquerySql);

            restartLiveViewsAndRecover();
            assertRefreshPlanUsesIntervalScanOnRef("lv_in_subquery", false);
            assertRefreshPlanUsesIntervalScanOnRef("lv_scalar_subquery", true);
            assertRefreshPlanUsesIntervalScanOnRef("lv_upgraded_subquery", false);
            assertActiveWithNoFaults("lv_in_subquery");
            assertActiveWithNoFaults("lv_scalar_subquery");
            assertActiveWithNoFaults("lv_upgraded_subquery");
            assertViewMatchesReference("lv_in_subquery", inSubquerySql);
            assertViewMatchesReference("lv_scalar_subquery", scalarSubquerySql);
            assertViewMatchesReference("lv_upgraded_subquery", upgradedOrAndSubquerySql);
        });
    }

    @Test
    public void testUpgradedAnchoredMixedOrWithO3RepairAndParanoia() throws Exception {
        final boolean savedParanoia = ParanoiaState.PLAN_PARANOIA_MODE;
        try {
            runAnchoredMixedOrScenario(true);
            runAnchoredMixedOrScenario(false);
        } finally {
            ParanoiaState.PLAN_PARANOIA_MODE = savedParanoia;
        }
    }

    @Test
    public void testUpgradedBetweenOrStartFromBeginningAndNow() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String betweenOr = "(ts BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-02T00:00:00.000000Z' "
                    + "OR ts BETWEEN '2024-01-03T00:00:00.000000Z' AND '2024-01-04T00:00:00.000000Z')";
            final String viewSql = "SELECT ts, sym, px, " + WINDOW + " FROM base WHERE " + betweenOr;
            final String nowBoundLiteral = "2024-01-03T15:00:00.000000Z";
            final long nowBoundMicros = MicrosTimestampDriver.INSTANCE.parseFloorLiteral(nowBoundLiteral);
            final String nowReferenceSql = "SELECT ts, sym, px, " + WINDOW + " FROM base "
                    + "WHERE ts >= '" + nowBoundLiteral + "' AND " + betweenOr;

            // Pre-existing rows: START FROM BEGINNING seeds qualifying rows; START FROM NOW must cull all of them.
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T12:00:00.000000Z', 'A', 10.0),
                    ('2024-01-02T12:00:00.000000Z', 'A', 999.0),
                    ('2024-01-03T12:00:00.000000Z', 'A', 20.0)""");
            drainWalQueue();

            setCurrentMicros(nowBoundMicros);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute("CREATE LIVE VIEW lv_between_or_beg FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
            execute("CREATE LIVE VIEW lv_between_or_now FLUSH EVERY 100ms START FROM NOW AS " + viewSql);
            // Switch to the new planner before first refresh/seed (simulating an upgrade).
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            reloadLiveViewsFromDisk();

            final LiveViewInstance begInst = engine.getLiveViewRegistry().getViewInstance("lv_between_or_beg");
            final LiveViewInstance nowInst = engine.getLiveViewRegistry().getViewInstance("lv_between_or_now");
            Assert.assertNotNull(begInst);
            Assert.assertNotNull(nowInst);
            Assert.assertEquals(
                    "START FROM BEGINNING must still be seeding after simulated upgrade before first refresh",
                    LiveViewState.SEED_STATE_SEEDING,
                    begInst.getStateReader().getSeedState()
            );
            Assert.assertEquals(nowBoundMicros, nowInst.getDefinition().getViewLowerBoundTimestamp());

            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv_between_or_beg");
                driveRefreshToQuiescence(job);
            }
            assertFullScanWithFilter("lv_between_or_beg");
            assertFullScanWithFilter("lv_between_or_now");
            assertActiveWithNoFaults("lv_between_or_beg");
            assertActiveWithNoFaults("lv_between_or_now");
            assertViewMatchesReference("lv_between_or_beg", viewSql);
            assertViewMatchesReference("lv_between_or_now", nowReferenceSql);

            // In-order WAL rows: out-of-range rows ('2024-01-04T12:00' and '2024-01-05T00:00') must not leak in.
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-03T18:00:00.000000Z', 'A', 30.0),
                    ('2024-01-04T00:00:00.000000Z', 'A', 40.0),
                    ('2024-01-04T12:00:00.000000Z', 'A', 888.0),
                    ('2024-01-05T00:00:00.000000Z', 'A', 777.0)""");
            refreshAll();
            assertActiveWithNoFaults("lv_between_or_beg");
            assertActiveWithNoFaults("lv_between_or_now");
            assertViewMatchesReference("lv_between_or_beg", viewSql);
            assertViewMatchesReference("lv_between_or_now", nowReferenceSql);

            // O3 commit: pre-lower-bound rows, out-of-range middle gap ('2024-01-02T18:00'), and a post-lower-bound late row.
            final long begScanBefore = begInst.getO3ReplayScanRows();
            final long nowScanBefore = nowInst.getO3ReplayScanRows();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T18:00:00.000000Z', 'A', 5.0),
                    ('2024-01-02T18:00:00.000000Z', 'A', 555.0),
                    ('2024-01-03T06:00:00.000000Z', 'A', 7.0),
                    ('2024-01-03T16:00:00.000000Z', 'A', 12.0)""");
            refreshAll();
            Assert.assertTrue("expected O3 replay on START FROM BEGINNING view", begInst.getO3ReplayScanRows() > begScanBefore);
            Assert.assertTrue("expected O3 replay on START FROM NOW view", nowInst.getO3ReplayScanRows() > nowScanBefore);
            assertActiveWithNoFaults("lv_between_or_beg");
            assertActiveWithNoFaults("lv_between_or_now");
            assertViewMatchesReference("lv_between_or_beg", viewSql);
            assertViewMatchesReference("lv_between_or_now", nowReferenceSql);

            // Restart recovery after O3 repair.
            restartLiveViewsAndRecover();
            assertActiveWithNoFaults("lv_between_or_beg");
            assertActiveWithNoFaults("lv_between_or_now");
            assertViewMatchesReference("lv_between_or_beg", viewSql);
            assertViewMatchesReference("lv_between_or_now", nowReferenceSql);
        });
    }

    @Test
    public void testUpgradedBetweenOrWithParquetPartitionAndO3() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String viewSql = "SELECT ts, sym, px, " + WINDOW + " FROM base "
                    + "WHERE ts BETWEEN '2024-01-01T00:00:00.000000Z' AND '2024-01-01T23:59:59.999999Z' "
                    + "OR ts BETWEEN '2024-01-03T00:00:00.000000Z' AND '2024-01-03T23:59:59.999999Z'";

            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T10:00:00.000000Z', 'A', 10.0),
                    ('2024-01-02T10:00:00.000000Z', 'A', 999.0),
                    ('2024-01-03T10:00:00.000000Z', 'A', 20.0)""");
            drainWalQueue();
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03T00:00:00.000000Z'");
            drainWalQueue();
            assertQuery("SELECT isParquet FROM table_partitions('base') ORDER BY minTimestamp")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            isParquet
                            true
                            true
                            false
                            """);

            // Create pre-upgrade view with Parquet partitions already present, then upgrade and seed so
            // compilation runs with hasParquetPartitions == true under HINT_NO_INTERVAL_SCAN.
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute("CREATE LIVE VIEW lv_parquet_or FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            reloadLiveViewsFromDisk();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv_parquet_or");
                driveRefreshToQuiescence(job);
            }
            assertFullScanWithFilter("lv_parquet_or");
            assertActiveWithNoFaults("lv_parquet_or");
            assertViewMatchesReference("lv_parquet_or", viewSql);

            // O3 commit hitting both Parquet partitions (included day 1, excluded day 2) and native day 3.
            final LiveViewInstance beforeRestart = engine.getLiveViewRegistry().getViewInstance("lv_parquet_or");
            Assert.assertNotNull(beforeRestart);
            final long scanBefore = beforeRestart.getO3ReplayScanRows();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T12:00:00.000000Z', 'A', 5.0),
                    ('2024-01-02T12:00:00.000000Z', 'A', 888.0),
                    ('2024-01-03T12:00:00.000000Z', 'A', 7.0)""");
            refreshAll();
            Assert.assertTrue("expected O3 replay scanning Parquet partitions", beforeRestart.getO3ReplayScanRows() > scanBefore);
            assertActiveWithNoFaults("lv_parquet_or");
            assertViewMatchesReference("lv_parquet_or", viewSql);

            // Restart recompiles with hasParquetPartitions == true; exercise another O3 scan after restart.
            restartLiveViewsAndRecover();
            assertFullScanWithFilter("lv_parquet_or");
            final LiveViewInstance afterRestart = engine.getLiveViewRegistry().getViewInstance("lv_parquet_or");
            Assert.assertNotNull(afterRestart);
            final long scanAfterRestart = afterRestart.getO3ReplayScanRows();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T15:00:00.000000Z', 'A', 3.0),
                    ('2024-01-02T15:00:00.000000Z', 'A', 777.0),
                    ('2024-01-03T15:00:00.000000Z', 'A', 9.0)""");
            refreshAll();
            Assert.assertTrue("expected post-restart O3 replay scanning Parquet partitions", afterRestart.getO3ReplayScanRows() > scanAfterRestart);
            assertActiveWithNoFaults("lv_parquet_or");
            assertViewMatchesReference("lv_parquet_or", viewSql);
        });
    }

    @Test
    public void testUpgradedContradictoryTimestampOrDoesNotCollapseToEmpty() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String viewSql = "SELECT ts, sym, px, " + WINDOW + " FROM base "
                    + "WHERE (ts >= '2024-01-02' AND ts < '2024-01-01') "
                    + "OR (ts >= '2024-01-04' AND ts < '2024-01-03')";

            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T12:00:00.000000Z', 'A', 10.0),
                    ('2024-01-03T12:00:00.000000Z', 'A', 20.0)""");
            drainWalQueue();

            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute("CREATE LIVE VIEW lv_empty_or FLUSH EVERY 100ms START FROM BEGINNING AS " + viewSql);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            reloadLiveViewsFromDisk();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveSeedToCompletion(job, "lv_empty_or");
                driveRefreshToQuiescence(job);
            }
            assertFullScanWithFilter("lv_empty_or");
            assertActiveWithNoFaults("lv_empty_or");
            assertViewMatchesReference("lv_empty_or", viewSql);

            // Intra-commit O3 batch triggers O3 head-miss replay (ROUTE_RANGE_REBUILD) even with latestSeenTs == LONG_NULL.
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-05T12:00:00.000000Z', 'A', 40.0),
                    ('2024-01-01T06:00:00.000000Z', 'A', 30.0)""");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertEquals(
                        "expected intra-commit O3 batch to run range-rebuild O3 replay",
                        1,
                        job.getStatsForTest().getRouteCount(LiveViewCheckpointRepairRoute.ROUTE_RANGE_REBUILD)
                );
            }
            drainWalQueue();
            assertActiveWithNoFaults("lv_empty_or");
            assertViewMatchesReference("lv_empty_or", viewSql);
        });
    }

    @Test
    public void testUpgradedDisjointOpenEndedOrOnNanos() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (ts TIMESTAMP_NS, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String viewSql = "SELECT ts, sym, px, " + WINDOW + " FROM base "
                    + "WHERE ts < '2024-01-02T00:00:00.000000000Z' OR ts >= '2024-01-03T00:00:00.000000000Z'";

            createPreUpgradeLiveView("lv_open_or_ns", "START FROM NOW", viewSql);

            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T12:00:00.000000000Z', 'A', 1.0),
                    ('2024-01-02T00:00:00.000000000Z', 'A', 100.0),
                    ('2024-01-02T23:59:59.999999999Z', 'A', 200.0),
                    ('2024-01-03T00:00:00.000000000Z', 'A', 2.0),
                    ('2024-01-03T12:00:00.000000000Z', 'A', 3.0)""");
            refreshAll();
            assertFullScanWithFilter("lv_open_or_ns");
            assertActiveWithNoFaults("lv_open_or_ns");
            assertViewMatchesReference("lv_open_or_ns", viewSql);

            // O3 commit across the excluded gap and included tails.
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_open_or_ns");
            Assert.assertNotNull(instance);
            final long scanBefore = instance.getO3ReplayScanRows();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T18:00:00.000000000Z', 'A', 10.0),
                    ('2024-01-02T12:00:00.000000000Z', 'A', 500.0)""");
            refreshAll();
            Assert.assertTrue("expected O3 replay on nanosecond table", instance.getO3ReplayScanRows() > scanBefore);
            assertActiveWithNoFaults("lv_open_or_ns");
            assertViewMatchesReference("lv_open_or_ns", viewSql);
        });
    }

    @Test
    public void testUpgradedMonotonicInFilter() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String viewSql = "SELECT ts, sym, px, " + WINDOW + " FROM base WHERE year(ts) IN (2025, 2026)";

            createPreUpgradeLiveView("lv_mono_in", "START FROM NOW", viewSql);

            execute("""
                    INSERT INTO base VALUES
                    ('2024-06-01T00:00:00.000000Z', 'A', 999.0),
                    ('2025-01-01T00:00:00.000000Z', 'A', 10.0),
                    ('2025-06-01T00:00:00.000000Z', 'A', 20.0),
                    ('2026-01-01T00:00:00.000000Z', 'A', 30.0),
                    ('2027-01-01T00:00:00.000000Z', 'A', 888.0)""");
            refreshAll();
            assertFullScanWithFilter("lv_mono_in");
            assertActiveWithNoFaults("lv_mono_in");
            assertViewMatchesReference("lv_mono_in", viewSql);

            // O3 commit with both out-of-range (2024) and in-range (2025, 2026) rows.
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv_mono_in");
            Assert.assertNotNull(instance);
            final long scanBefore = instance.getO3ReplayScanRows();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-12-31T23:59:59.000000Z', 'A', 777.0),
                    ('2025-03-01T00:00:00.000000Z', 'A', 5.0),
                    ('2026-06-01T00:00:00.000000Z', 'A', 7.0)""");
            refreshAll();
            Assert.assertTrue("expected O3 replay on monotonic IN view", instance.getO3ReplayScanRows() > scanBefore);
            assertActiveWithNoFaults("lv_mono_in");
            assertViewMatchesReference("lv_mono_in", viewSql);

            // Restart recovery.
            restartLiveViewsAndRecover();
            assertFullScanWithFilter("lv_mono_in");
            assertActiveWithNoFaults("lv_mono_in");
            assertViewMatchesReference("lv_mono_in", viewSql);
        });
    }

    private void assertActiveWithNoFaults(String viewName) throws Exception {
        assertNoRefreshFaults(viewName);
        assertQuery("SELECT view_status FROM live_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_status\nactive\n");
    }

    private void assertCreateLiveViewRejected(String select, String offendingToken) {
        final String createSql = "CREATE LIVE VIEW lv_reject FLUSH EVERY 100ms START FROM NOW AS " + select;
        final int expectedPos = createSql.indexOf(offendingToken);
        Assert.assertTrue("offending token not found: " + offendingToken, expectedPos >= 0);
        try {
            execute(createSql);
            Assert.fail("expected CREATE LIVE VIEW to reject: " + select);
        } catch (SqlException e) {
            TestUtils.assertEquals("live view select cannot filter on the designated timestamp yet", e.getFlyweightMessage());
            Assert.assertEquals(expectedPos, e.getPosition());
        }
        Assert.assertNull(engine.getTableTokenIfExists("lv_reject"));
    }

    private void assertFullScanWithFilter(String viewName) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull(instance);
        final LiveViewCompiledPlan plan = instance.getCompiledPlan();
        Assert.assertNotNull("refresh must have compiled a plan", plan);
        Assert.assertFalse("refresh must use a full scan, not an interval scan", plan.getPageFrameFactory().isIntervalScan());
        Assert.assertNotNull("refresh must preserve the full WHERE predicate as its residual filter", plan.getFilter());
    }

    private void assertRefreshPlanUsesIntervalScanOnRef(String viewName, boolean expectVectorizedGroupBy) {
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
        Assert.assertNotNull(instance);
        final RecordCursorFactory factory = instance.getCompiledFactory();
        Assert.assertNotNull("refresh must have compiled a factory", factory);
        final TextPlanSink sink = new TextPlanSink();
        sink.of(factory, sqlExecutionContext);
        final CharSequence plan = sink.getSink();
        Assert.assertTrue(
                "refresh plan for " + viewName + " must keep interval scan on ref:\n" + plan,
                Chars.contains(plan, "Interval forward scan on: ref")
        );
        Assert.assertFalse(
                "refresh plan for " + viewName + " must not fall back to full frame scan on ref:\n" + plan,
                Chars.contains(plan, "Frame forward scan on: ref")
        );
        if (expectVectorizedGroupBy) {
            Assert.assertTrue(
                    "refresh plan for " + viewName + " must keep vectorized group by on ref:\n" + plan,
                    Chars.contains(plan, "vectorized: true")
            );
        }
    }

    private void assertViewMatchesReference(String viewName, String referenceSql) throws Exception {
        assertSqlCursors(referenceSql, "SELECT * FROM " + viewName + " ORDER BY ts");
    }

    private void createBase() throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private void createPreUpgradeLiveView(String viewName, String startFrom, String viewSql) throws SqlException {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        execute("CREATE LIVE VIEW " + viewName + " FLUSH EVERY 100ms " + startFrom + " AS " + viewSql);
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
        restartLiveViewsAndRecover();
    }

    private void refreshAll() {
        drainWalQueue();
        advanceClockToNextRefreshPass();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveRefreshToQuiescence(job);
        }
        drainWalQueue();
    }

    private void reloadLiveViewsFromDisk() {
        engine.getLiveViewRegistry().clear();
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        engine.releaseInactive();
        engine.buildViewGraphs();
    }

    private void runAnchoredMixedOrScenario(boolean paranoiaMode) throws Exception {
        ParanoiaState.PLAN_PARANOIA_MODE = paranoiaMode;
        setCurrentMicros(0L);
        setProperty(PropertyKey.CAIRO_LIVE_VIEW_CHECKPOINT_ROWS, 1);
        assertMemoryLeak(() -> {
            final String baseName = paranoiaMode ? "base_p1" : "base_p0";
            final String viewName = paranoiaMode ? "lv_mixed_or_p1" : "lv_mixed_or_p0";
            execute("CREATE TABLE " + baseName + " (ts TIMESTAMP, sym SYMBOL INDEX, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final String whereClause = "WHERE (sym = 'A' AND ts >= '2024-01-01T12:00:00.000000Z') "
                    + "OR (sym = 'B' AND ts >= '2024-01-02T12:00:00.000000Z') ";
            final String viewSql = "SELECT ts, sym, px, sum(px) OVER w AS s FROM " + baseName + " "
                    + whereClause
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ANCHOR EXPRESSION timestamp_floor('1d', ts))";
            final String referenceSql = "SELECT ts, sym, px, sum(px) OVER (PARTITION BY sym, timestamp_floor('1d', ts) ORDER BY ts) AS s FROM "
                    + baseName + " " + whereClause + "ORDER BY ts";

            createPreUpgradeLiveView(viewName, "START FROM NOW", viewSql);

            // In-order WAL rows across 3 anchor days with distinct timestamps (no ties) so day 1 is closed.
            execute("INSERT INTO " + baseName + """
                     VALUES
                    ('2024-01-01T06:00:00.000000Z', 'A', 100.0),
                    ('2024-01-01T12:00:00.000000Z', 'A', 10.0),
                    ('2024-01-01T18:00:00.000000Z', 'B', 200.0),
                    ('2024-01-02T06:00:00.000000Z', 'B', 300.0),
                    ('2024-01-02T12:00:00.000000Z', 'A', 20.0),
                    ('2024-01-02T12:01:00.000000Z', 'B', 30.0),
                    ('2024-01-02T18:00:00.000000Z', 'B', 40.0),
                    ('2024-01-03T12:00:00.000000Z', 'A', 45.0)""");
            refreshAll();
            assertFullScanWithFilter(viewName);
            assertActiveWithNoFaults(viewName);
            assertViewMatchesReference(viewName, referenceSql);

            // O3 commit inside closed day 1 must converge through the isolated repair runtime.
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance(viewName);
            Assert.assertNotNull(instance);
            final long scanBefore = instance.getO3ReplayScanRows();
            execute("INSERT INTO " + baseName + """
                     VALUES
                    ('2024-01-01T09:00:00.000000Z', 'A', 999.0),
                    ('2024-01-01T15:00:00.000000Z', 'A', 5.0)""");
            drainWalQueue();
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                driveRefreshToQuiescence(job);
                Assert.assertTrue(
                        "expected closed-day O3 commit to run segment repair",
                        job.getStatsForTest().get(LiveViewRefreshStats.SEGMENT_REPAIR_COUNT) > 0
                );
                Assert.assertTrue(
                        "expected closed-day O3 commit to run on isolated repair runtime",
                        job.getStatsForTest().get(LiveViewRefreshStats.ISOLATED_REPLAY_TURN_COUNT) > 0
                );
            }
            drainWalQueue();
            Assert.assertTrue("expected O3 replay scan rows", instance.getO3ReplayScanRows() > scanBefore);
            final LiveViewRepairRuntime repairRuntime = instance.getRepairRuntime();
            Assert.assertNotNull("isolated repair runtime must have been built", repairRuntime);
            Assert.assertFalse(
                    "repair runtime must use a full scan, not an interval scan",
                    repairRuntime.getPlan().getPageFrameFactory().isIntervalScan()
            );
            Assert.assertNotNull(
                    "repair runtime must preserve the residual filter",
                    repairRuntime.getPlan().getFilter()
            );
            assertActiveWithNoFaults(viewName);
            assertViewMatchesReference(viewName, referenceSql);

            // Restart recovery must take timeline_restore rather than falling back to a full rebuild.
            restartLiveViewsAndRecover();
            assertFullScanWithFilter(viewName);
            final LiveViewInstance restored = engine.getLiveViewRegistry().getViewInstance(viewName);
            Assert.assertNotNull(restored);
            Assert.assertEquals(
                    "restart recovery must restore from checkpoint timeline",
                    LiveViewCheckpointRecoveryPhase.ROUTE_TIMELINE_RESTORE,
                    restored.getCheckpointRestoreRoute()
            );
            assertActiveWithNoFaults(viewName);

            // Post-restart in-order rows.
            execute("INSERT INTO " + baseName + """
                     VALUES
                    ('2024-01-04T01:00:00.000000Z', 'A', 50.0),
                    ('2024-01-04T02:00:00.000000Z', 'B', 60.0)""");
            refreshAll();
            assertActiveWithNoFaults(viewName);
            assertViewMatchesReference(viewName, referenceSql);
        });
    }
}
