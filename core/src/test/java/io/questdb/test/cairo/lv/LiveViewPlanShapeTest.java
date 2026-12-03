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

import io.questdb.PropertyKey;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.griffin.SqlException;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class LiveViewPlanShapeTest extends AbstractLiveViewTest {
    private static final String PREFIX = "CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM BEGINNING AS ";
    private static final String W = "avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS 2 PRECEDING)";

    @Test
    public void testAcceptedShapeRefreshes() throws Exception {
        // Every optional operator of the shape at once: a sort the scan order delivers, an output projection, an
        // input projection and a residual filter.
        assertMemoryLeak(() -> {
            createBase();
            execute(PREFIX + "SELECT ts, sym, px * 2 p2, px - " + W + " d FROM base WHERE px > 0 ORDER BY ts");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T00:00:01.000000Z', NULL, 'a', -5.0),
                    ('2024-01-01T00:00:02.000000Z', NULL, 'a', 3.0),
                    ('2024-01-01T00:00:03.000000Z', NULL, 'b', 4.0)""");
            refresh();
            assertNoRefreshFaults("lv");
            assertQuery("SELECT * FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tp2\td
                            2024-01-01T00:00:00.000000Z\ta\t2.0\t0.0
                            2024-01-01T00:00:02.000000Z\ta\t6.0\t1.0
                            2024-01-01T00:00:03.000000Z\tb\t8.0\t0.0
                            """);
        });
    }

    @Test
    public void testDesignatedTimestampMustBeTheBaseTimestampUnderItsName() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            // the view has no designated timestamp: the SELECT lacks the column
            assertRejected("SELECT sym, " + W + " a FROM base", "SELECT",
                    "live view select must project the base table's designated timestamp 'ts' as a plain column");
            assertRejected("SELECT ts + 1 AS ts, sym, " + W + " a FROM base", "SELECT",
                    "live view select must project the base table's designated timestamp 'ts' as a plain column");
            // the base timestamp under another name
            assertRejected("SELECT ts AS t, sym, " + W + " a FROM base", "ts AS t",
                    "live view select cannot override the designated timestamp; expected 'ts', got 't'");
            // another column designated, under its own name and under the base timestamp's name, which the factories
            // took for the base timestamp
            final String unordered = "avg(px) OVER (PARTITION BY sym ROWS 2 PRECEDING)";
            assertRejected("SELECT ts2, sym, " + unordered + " a FROM base TIMESTAMP(ts2)", "ts2,",
                    "live view select cannot override the designated timestamp; expected 'ts', got 'ts2'");
            assertRejected("SELECT ts2 AS ts, sym, " + unordered + " a FROM base TIMESTAMP(ts2)", "ts2 AS ts",
                    "live view select cannot override the designated timestamp; expected 'ts', got 'ts'");
        });
    }

    @Test
    public void testExplainPlansAShapeCreateRejects() throws Exception {
        // EXPLAIN creates nothing, so it prints the plan of a SELECT that CREATE rejects: the SELECT's own plan under
        // the statement's line.
        assertMemoryLeak(() -> {
            createBase();
            final String select = "SELECT ts, sym, " + W + " a FROM base ORDER BY sym";
            final String selectPlan = TestUtils.printSqlToString(engine, sqlExecutionContext, "EXPLAIN " + select, sink);
            final StringBuilder expected = new StringBuilder("QUERY PLAN\nCreate live view\n");
            final String[] selectPlanLines = selectPlan.split("\n");
            for (int i = 1; i < selectPlanLines.length; i++) {
                expected.append("    ").append(selectPlanLines[i]).append('\n');
            }
            TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + PREFIX + select, sink);
            TestUtils.assertEquals(expected, sink);
            Assert.assertNull(engine.getTableTokenIfExists("lv"));
        });
    }

    @Test
    public void testLegacyPlannerChecksTheFactories() throws Exception {
        // The legacy planner builds no plan, so CREATE checks the factories it generates, at the view name.
        assertMemoryLeak(() -> {
            createBase();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            final int viewName = "CREATE LIVE VIEW ".length();
            assertRejectedAt("SELECT ts, sym, " + W + " a FROM base WHERE ts > '2024-01-01'", viewName,
                    "live view select cannot filter on the designated timestamp yet");
            assertRejectedAt("SELECT sym, " + W + " a FROM base", viewName,
                    "live view select must project the base table's designated timestamp 'ts' as a plain column");
            assertRejectedAt("SELECT ts, sym, " + W + " a FROM base ORDER BY sym", viewName,
                    "live view select must be a plain windowed scan of the base table; ORDER BY over a window function is not supported yet");
            execute(PREFIX + "SELECT ts, sym, " + W + " a FROM base");
            Assert.assertNotNull(engine.getTableTokenIfExists("lv"));
        });
    }

    @Test
    public void testOperatorsOverTheWindowAreRejectedAtTheirClause() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, px FROM base", "SELECT",
                    "live view select must contain at least one window function");
            assertRejected("SELECT ts, sym, " + W + " a FROM base ORDER BY sym", "ORDER BY sym",
                    "live view select must be a plain windowed scan of the base table; ORDER BY over a window function is not supported yet");
            assertRejected("SELECT ts, sym, " + W + " a FROM base LIMIT 10", "10",
                    "live view select must be a plain windowed scan of the base table; LIMIT over a window function is not supported yet");
            assertRejected("SELECT ts, sym, sum(px - " + W + ") a FROM base", "SELECT",
                    "live view select must be a plain windowed scan of the base table; GROUP BY over a window function is not supported yet");
            assertRejected("SELECT DISTINCT ts, sym, " + W + " a FROM base", "SELECT",
                    "live view select must be a plain windowed scan of the base table; DISTINCT over a window function is not supported yet");
            assertRejected("SELECT ts, px FROM base SUBSAMPLE lttb(px, 100)", "lttb",
                    "live view select must be a plain windowed scan of the base table; this query shape is not supported yet");
            // a second table read: the window over a set operation is not the one the view refreshes
            assertRejected("SELECT ts, sym, " + W + " a FROM base UNION ALL SELECT ts, sym, px FROM base", "SELECT",
                    "live view select must contain at least one window function");
        });
    }

    @Test
    public void testOperatorsUnderTheWindowAreRejectedAtTheirClause() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT b.ts, b.sym, avg(b.px) OVER (PARTITION BY b.sym ORDER BY b.ts ROWS 2 PRECEDING) a "
                            + "FROM base b JOIN base c ON (sym)", "SELECT",
                    "live view select must be a simple scan of a single WAL base table; joins, subqueries, GROUP BY, ORDER BY and LIMIT are not supported yet");
            assertRejected("SELECT ts, sym, " + W + " a FROM base LATEST ON ts PARTITION BY sym", "SELECT",
                    "live view select must be a simple scan of a single WAL base table; joins, subqueries, GROUP BY, ORDER BY and LIMIT are not supported yet");
        });
    }

    @Test
    public void testScanTheRefreshCannotDriveIsRejectedAtItsClause() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, " + W + " a FROM base WHERE ts > '2024-01-01'", "> '2024",
                    "live view select cannot filter on the designated timestamp yet");
            assertRejected("SELECT ts, sym, " + W + " a FROM base WHERE px > 1 AND ts IN '2024-01-01'", "AND",
                    "live view select cannot filter on the designated timestamp yet");
            // a backward scan under a window that reads no order keeps its sort
            assertRejected("SELECT ts, sym, avg(px) OVER (PARTITION BY sym ROWS 2 PRECEDING) a FROM base ORDER BY ts DESC",
                    "ORDER BY ts DESC",
                    "live view select must be a plain windowed scan of the base table; ORDER BY over a window function is not supported yet");
        });
    }

    @Test
    public void testWindowThatNeedsACacheIsRejectedAtTheFunction() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String byPx = "first_value(px) OVER (PARTITION BY sym ORDER BY px ROWS 2 PRECEDING)";
            assertRejected("SELECT ts, sym, " + W + " a, " + byPx + " b FROM base", "first_value",
                    "live view select may only use window functions that support incremental refresh; this query requires caching or multi-pass evaluation");
            // a window the scan order delivers needs the cache once the scan runs backwards
            assertRejected("SELECT ts, sym, " + W + " a FROM base ORDER BY ts DESC", "avg",
                    "live view select may only use window functions that support incremental refresh; this query requires caching or multi-pass evaluation");
        });
    }

    private static void assertRejected(String select, String token, String message) {
        final String sql = PREFIX + select;
        final int position = sql.indexOf(token, PREFIX.length());
        Assert.assertTrue(token, position > -1);
        assertRejectedAt(select, position, message);
    }

    private static void assertRejectedAt(String select, int position, String message) {
        final String sql = PREFIX + select;
        try {
            execute(sql);
            Assert.fail("expected a reject: " + sql);
        } catch (SqlException e) {
            TestUtils.assertEquals(sql, message, e.getFlyweightMessage());
            Assert.assertEquals(sql, position, e.getPosition());
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        Assert.assertNull(engine.getTableTokenIfExists("lv"));
    }

    private void createBase() throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, ts2 TIMESTAMP, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
    }

    private void refresh() {
        drainWalQueue();
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            driveSeedToCompletion(job, "lv");
            driveRefreshToQuiescence(job);
        }
    }
}
