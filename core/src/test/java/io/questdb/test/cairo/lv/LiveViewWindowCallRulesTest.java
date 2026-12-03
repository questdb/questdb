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

public class LiveViewWindowCallRulesTest extends AbstractLiveViewTest {
    private static final String ANCHOR = "ANCHOR EXPRESSION timestamp_floor('1d', ts)";
    private static final String BARE = "live view unbounded window must have an ANCHOR clause; bare unbounded windows are not supported. "
            + "Add an ANCHOR to bound per-partition state, e.g. ANCHOR EXPRESSION timestamp_floor('1d', ts)";
    private static final String PREFIX = "CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM BEGINNING AS ";
    private static final String ROWS = "ROWS 1 PRECEDING";

    @Test
    public void testAnchoredWindowsKeepNoUnboundedState() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertCreated("SELECT ts, sym, sum(px) OVER w s, row_number() OVER w r FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts " + ANCHOR + ")");
        });
    }

    @Test
    public void testBareUnboundedWindowIsRejectedAtItsPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts) s FROM base", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) s FROM base",
                    "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, px + sum(px) OVER (PARTITION BY sym ORDER BY ts) s FROM base", "sym ORDER", BARE);
            // a named window, read or inherited, answers at its definition
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts)", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, sum(px) OVER (w) s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts)", "sym ORDER", BARE);
            // last_value at the current row keeps no state, unless it skips NULLs or reads no order
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts) l FROM base");
            assertRejected("SELECT ts, sym, last_value(px) IGNORE NULLS OVER (PARTITION BY sym ORDER BY ts) l FROM base", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym) l FROM base", "sym)", BARE);
            // one call keeping state is enough
            assertRejected("SELECT ts, sym, last_value(px) OVER w l, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts)",
                    "sym ORDER", BARE);
        });
    }

    @Test
    public void testExplainPlansACallCreateRejects() throws Exception {
        // EXPLAIN creates nothing, so it applies none of the rules CREATE applies, and prints the plan of the SELECT
        // under the statement's line.
        assertMemoryLeak(() -> {
            createBase();
            final String select = "SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") n FROM base";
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
    public void testLeadIsRejectedAtTheCall() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String message = "lead() is not supported in live views; use lag() for lookback";
            assertRejected("SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") n FROM base", "lead", message);
            assertRejected("SELECT ts, sym, LEAD(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") + 1 n FROM base", "LEAD", message);
            // the bare-unbounded reject of its window comes first
            assertRejected("SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts) n FROM base", "sym ORDER", BARE);
        });
    }

    @Test
    public void testLegacyPlannerKeepsItsParserRules() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            assertRejected("SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") n FROM base", "lead",
                    "lead() is not supported in live views; use lag() for lookback");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
        });
    }

    @Test
    public void testNamedWindowMustOrderByTheDesignatedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym " + ROWS + ")", "sym " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            // with neither PARTITION BY nor ORDER BY, the reject points at the call
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (" + ROWS + ")", "sum",
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts, px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY a single column (ts)");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts2 " + ROWS + ")", "ts2 " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY timestamp_floor('1s', ts) " + ROWS + ")",
                    "timestamp_floor('1s'", "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts DESC " + ROWS + ")", "ts DESC",
                    "live view named WINDOW must ORDER BY ts ASC");
            // the binder names a column the input does not have
            assertRejected("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY nosuch " + ROWS + ")", "nosuch",
                    "Invalid column: nosuch");
        });
    }

    @Test
    public void testNamedWindowOrderedByTheTimestampUnderAnotherSpelling() throws Exception {
        // The rule reads the column the ORDER BY binds to, not its spelling.
        assertMemoryLeak(() -> {
            createBase();
            execute(PREFIX + "SELECT ts, sym, sum(px) OVER w s FROM base b WINDOW w AS (PARTITION BY sym ORDER BY b.ts " + ROWS + ")");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T00:00:01.000000Z', NULL, 'a', 2.0),
                    ('2024-01-01T00:00:02.000000Z', NULL, 'b', 4.0),
                    ('2024-01-01T00:00:03.000000Z', NULL, 'a', 3.0)""");
            refresh();
            assertNoRefreshFaults("lv");
            assertQuery("SELECT * FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:01.000000Z\ta\t3.0
                            2024-01-01T00:00:02.000000Z\tb\t4.0
                            2024-01-01T00:00:03.000000Z\ta\t5.0
                            """);
            execute("DROP LIVE VIEW lv");
            drainWalQueue();
            assertCreated("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY \"ts\" " + ROWS + ")");
            assertCreated("SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY base.ts ASC " + ROWS + ")");
        });
    }

    @Test
    public void testRankingNeedsAnAnchor() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, row_number() OVER (ORDER BY ts) r FROM base", "row_number",
                    "live view select cannot use row_number() without an anchored WINDOW; it has no finite out-of-order influence boundary. "
                            + "Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
            assertRejected("SELECT ts, sym, RANK() OVER (ORDER BY ts) r FROM base", "RANK",
                    "live view select cannot use RANK() without an anchored WINDOW; it has no finite out-of-order influence boundary. "
                            + "Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
            assertRejected("SELECT ts, sym, dense_rank() OVER (ORDER BY ts " + ROWS + ") r FROM base", "dense_rank",
                    "live view select cannot use dense_rank() without an anchored WINDOW; it has no finite out-of-order influence boundary. "
                            + "Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))");
        });
    }

    @Test
    public void testUnboundedFrameStartNeedsAnAnchor() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT ts, sym, sum(px) OVER (ORDER BY ts) s FROM base", "sum", unboundedStart("sum"));
            assertRejected("SELECT ts, sym, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) a FROM base",
                    "avg", unboundedStart("avg"));
            assertRejected("SELECT ts, sym, first_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) f FROM base",
                    "first_value", unboundedStart("first_value"));
            // last_value over a ROWS frame ending below the current row keeps the rows behind it, unless it skips NULLs
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) l FROM base");
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) l FROM base");
            // ending at the current row, it keeps no state at all
            assertCreated("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) l FROM base");
            // a frame starting at the current row passes the rule, and the check of the factories names what sum() lacks
            assertRejectedAt("SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS CURRENT ROW) s FROM base", "CREATE LIVE VIEW ".length(),
                    "live view select cannot use window function sum(); incremental snapshot is not supported for this function yet");
            // no frame ends at UNBOUNDED PRECEDING, inline or named
            final String endMessage = "frame end cannot be UNBOUNDED PRECEDING, use UNBOUNDED FOLLOWING";
            assertRejected("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING) l "
                    + "FROM base", "PRECEDING) l", endMessage);
            assertRejected("SELECT ts, sym, last_value(px) OVER w l FROM base "
                    + "WINDOW w AS (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED PRECEDING)", "PRECEDING)", endMessage);
            assertRejected("SELECT ts, sym, last_value(px) IGNORE NULLS OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) l FROM base",
                    "last_value", unboundedStart("last_value"));
            // a RANGE end is a time offset, which names no row
            assertRejected("SELECT ts, sym, last_value(px) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND '1' SECOND PRECEDING) l FROM base",
                    "last_value", unboundedStart("last_value"));
        });
    }

    @Test
    public void testUnreadNamedWindows() throws Exception {
        // A named window no call reads still answers to the ORDER BY rule, carries no ANCHOR, and keeps no bare
        // unbounded frame; a call inheriting from it does not read it.
        assertMemoryLeak(() -> {
            createBase();
            final String read = "sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts " + ROWS + "), ";
            assertCreated("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY ts " + ROWS + ")");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY ts DESC " + ROWS + ")", "ts DESC",
                    "live view named WINDOW must ORDER BY ts ASC");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY ts)", "sym ORDER BY ts)", BARE);
            assertCreated("SELECT ts, sym, " + read + "u AS (ORDER BY ts)");
            // nothing binds the ORDER BY of a window no call reads: it names the designated timestamp or it does not
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY nosuch " + ROWS + ")", "nosuch",
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, " + read + "u AS (PARTITION BY sym ORDER BY timestamp_floor('1s', ts) " + ROWS + ")",
                    "timestamp_floor('1s'", "live view named WINDOW must ORDER BY ts");
            // without PARTITION BY the reject points at the ORDER BY, and without either at the SELECT
            assertRejected("SELECT ts, sym, " + read + "u AS (ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, " + read + "u AS (" + ROWS + ")", "SELECT",
                    "live view named WINDOW must ORDER BY ts");
            // a SELECT without window calls reads none of its windows
            assertRejected("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY px " + ROWS + ")", "px " + ROWS,
                    "live view named WINDOW must ORDER BY ts");
            assertRejected("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts)", "sym ORDER", BARE);
            assertRejected("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts " + ROWS + ")", "SELECT",
                    "live view select must contain at least one window function");
            assertRejected("SELECT ts, sym, sum(px) OVER (u " + ROWS + ") s FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts " + ANCHOR + ")",
                    "ANCHOR", "live view anchored WINDOW 'u' is not referenced by any window function; an ANCHOR bounds the state of the calls "
                            + "over its window, so it has nothing to reset. A window inheriting from it, e.g. WINDOW w2 AS (u ORDER BY ts), "
                            + "does not carry its ANCHOR either - the call has to name it directly, e.g. OVER u");
        });
    }

    @Test
    public void testPlainSelectAnswersNoLiveViewRule() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T00:00:01.000000Z', NULL, 'b', 2.0),
                    ('2024-01-01T00:00:02.000000Z', NULL, 'a', 3.0)""");
            drainWalQueue();
            assertQuery("SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY px)")
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tpx
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:01.000000Z\tb\t2.0
                            2024-01-01T00:00:02.000000Z\ta\t3.0
                            """);
        });
    }

    @Test
    public void testWindowOverARightJoinAnswersTheShapeRule() throws Exception {
        // A RIGHT JOIN drops the designated timestamp, so the ORDER BY rule has none to ask for, and the plan shape
        // check refuses the window, which needs a cache to order the rows of the join by c.px.
        assertMemoryLeak(() -> {
            createBase();
            assertRejected("SELECT b.ts, b.sym, sum(b.px) OVER w s FROM base b RIGHT JOIN base c ON (sym) "
                            + "WINDOW w AS (PARTITION BY b.sym ORDER BY c.px " + ROWS + ")",
                    "sum(b.px)", "live view select may only use window functions that support incremental refresh; "
                            + "this query requires caching or multi-pass evaluation");
        });
    }

    @Test
    public void testWindowsOfAnExpressionSubqueryAnswerNoRule() throws Exception {
        // A sub-query in WHERE runs whole each time the refresh evaluates the filter, so the rules on the window state
        // the refresh keeps do not read its windows: neither lead() nor a named window ordered by another column.
        assertMemoryLeak(() -> {
            createBase();
            execute("CREATE TABLE plain (sym SYMBOL, px DOUBLE)");
            execute("INSERT INTO plain VALUES ('a', 1.0), ('b', 2.0), ('c', 3.0)");
            execute(PREFIX + "SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts " + ROWS + ") s FROM base "
                    + "WHERE sym IN (SELECT sym FROM (SELECT sym, lead(px) OVER (ORDER BY px) n, sum(px) OVER u t FROM plain "
                    + "WINDOW u AS (PARTITION BY sym ORDER BY px " + ROWS + ")) WHERE n IS NOT NULL)");
            execute("""
                    INSERT INTO base VALUES
                    ('2024-01-01T00:00:00.000000Z', NULL, 'a', 1.0),
                    ('2024-01-01T00:00:01.000000Z', NULL, 'c', 5.0),
                    ('2024-01-01T00:00:02.000000Z', NULL, 'b', 2.0),
                    ('2024-01-01T00:00:03.000000Z', NULL, 'a', 3.0)""");
            refresh();
            assertNoRefreshFaults("lv");
            // lead(px) is NULL for 'c' alone, the largest px of plain
            assertQuery("SELECT * FROM lv ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\ts
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:02.000000Z\tb\t2.0
                            2024-01-01T00:00:03.000000Z\ta\t4.0
                            """);
        });
    }

    private static void assertCreated(String select) throws SqlException {
        execute(PREFIX + select);
        Assert.assertNotNull(engine.getTableTokenIfExists("lv"));
        execute("DROP LIVE VIEW lv");
        drainWalQueue();
    }

    private static void assertRejected(String select, String token, String message) {
        final int position = (PREFIX + select).indexOf(token, PREFIX.length());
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

    private static String unboundedStart(String function) {
        return "live view select cannot use " + function + "() over a frame starting at UNBOUNDED PRECEDING; it has no finite out-of-order "
                + "influence boundary, so a late row would replay the whole history. Bound the frame, e.g. ROWS BETWEEN 1000 PRECEDING AND "
                + "CURRENT ROW, or add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION "
                + "timestamp_floor('1d', <ts>))";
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
