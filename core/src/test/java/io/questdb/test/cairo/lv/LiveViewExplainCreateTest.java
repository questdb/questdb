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
import io.questdb.griffin.LiveViewCompileMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * EXPLAIN CREATE LIVE VIEW rejects what CREATE LIVE VIEW rejects of the window calls and of the shape of the plan, with
 * the same message, at the same token of the statement.
 */
public class LiveViewExplainCreateTest extends AbstractLiveViewTest {
    private static final String ANCHOR = "ANCHOR EXPRESSION timestamp_floor('1d', ts)";
    private static final String BARE = "live view unbounded window must have an ANCHOR clause; bare unbounded windows are not supported. "
            + "Add an ANCHOR to bound per-partition state, e.g. ANCHOR EXPRESSION timestamp_floor('1d', ts)";
    private static final String CACHED = "live view select may only use window functions that support incremental refresh; "
            + "this query requires caching or multi-pass evaluation";
    private static final String FALSE_FILTER = "live view select cannot have a WHERE clause that is always false";
    private static final String IN_TYPE = "supported column types are VARCHAR, SYMBOL and STRING, found: ";
    private static final String NAMED_ORDER = "live view named WINDOW must ORDER BY ts";
    private static final String PREFIX = "CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM BEGINNING AS ";
    private static final String RANKING = "() without an anchored WINDOW; it has no finite out-of-order influence boundary. "
            + "Add an ANCHOR to reset per segment, e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))";
    private static final String READ = "sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts ROWS 1 PRECEDING), ";
    private static final String SELF_JOIN = "SELECT b.ts, b.sym, avg(b.px) OVER (PARTITION BY b.sym ORDER BY b.ts ROWS 2 PRECEDING) a FROM base b";
    private static final String SHAPE = "live view select must be a plain windowed scan of the base table; ";
    private static final String SINGLE_TABLE = "live view requires a single base table in FROM clause";
    private static final String TS_FILTER = "live view select cannot filter on the designated timestamp yet";
    private static final String W = "avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS 2 PRECEDING)";
    // the SELECT, the token the reject points at, which occurs in the SELECT first where the reject points, and the
    // message
    private static final String[][] REJECTS = {
            // the window calls
            {"SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY px ROWS 1 PRECEDING)", "px ROWS", NAMED_ORDER},
            {"SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts, px ROWS 1 PRECEDING)", "px ROWS",
                    "live view named WINDOW must ORDER BY a single column (ts)"},
            {"SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (PARTITION BY sym ORDER BY ts DESC ROWS 1 PRECEDING)", "ts DESC",
                    "live view named WINDOW must ORDER BY ts ASC"},
            {"SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (ROWS 1 PRECEDING)", "sum", NAMED_ORDER},
            {"SELECT ts, sym, sum(px) OVER (PARTITION BY sym ORDER BY ts) s FROM base", "sym ORDER", BARE},
            {"SELECT ts, sym, lead(px) OVER (PARTITION BY sym ORDER BY ts ROWS 1 PRECEDING) n FROM base", "lead",
                    "lead() is not supported in live views; use lag() for lookback"},
            {"SELECT ts, sym, rank() OVER (ORDER BY ts) r FROM base", "rank", "live view select cannot use rank" + RANKING},
            {"SELECT ts, sym, sum(px) OVER (ORDER BY ts) s FROM base", "sum", "live view select cannot use sum() over a frame starting at "
                    + "UNBOUNDED PRECEDING; it has no finite out-of-order influence boundary, so a late row would replay the whole history. "
                    + "Bound the frame, e.g. ROWS BETWEEN 1000 PRECEDING AND CURRENT ROW, or add an ANCHOR to reset per segment, "
                    + "e.g. WINDOW w AS (PARTITION BY <key> ORDER BY <ts> ANCHOR EXPRESSION timestamp_floor('1d', <ts>))"},
            {"SELECT ts, sym, avg(px) OVER (PARTITION BY sym ORDER BY px RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) a FROM base", "px RANGE",
                    "live view RANGE window function must ORDER BY the designated timestamp ASC [function=avg()]"},
            // the named windows no call reads
            {"SELECT ts, sym, sum(px) OVER (u ROWS 1 PRECEDING) s FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts " + ANCHOR + ")", "ANCHOR",
                    "live view anchored WINDOW 'u' is not referenced by any window function; an ANCHOR bounds the state of the calls "
                            + "over its window, so it has nothing to reset. A window inheriting from it, e.g. WINDOW w2 AS (u ORDER BY ts), "
                            + "does not carry its ANCHOR either - the call has to name it directly, e.g. OVER u"},
            {"SELECT ts, sym, " + READ + "u AS (PARTITION BY sym ORDER BY ts)", "sym ORDER BY ts)", BARE},
            {"SELECT ts, sym, " + READ + "u AS (PARTITION BY sym ORDER BY px ROWS 1 PRECEDING)", "px ROWS", NAMED_ORDER},
            {"SELECT ts, sym, " + READ + "u AS (ROWS 1 PRECEDING)", "SELECT", NAMED_ORDER},
            {"SELECT ts, sym, " + READ + "u AS (PARTITION BY sym ORDER BY pi ROWS 1 PRECEDING)", "pi ROWS", NAMED_ORDER},
            {"SELECT ts, sym, px FROM base WINDOW u AS (PARTITION BY sym ORDER BY ts)", "sym ORDER", BARE},
            // the shape of the plan
            {"SELECT ts, sym, px FROM base", "SELECT", "live view select must contain at least one window function"},
            {"SELECT ts, sym, " + W + " a FROM base ORDER BY sym", "ORDER BY sym", SHAPE + "ORDER BY over a window function is not supported yet"},
            {"SELECT ts, sym, " + W + " a FROM base LIMIT 10", "10", SHAPE + "LIMIT over a window function is not supported yet"},
            {"SELECT ts, sym, sum(px - " + W + ") a FROM base", "SELECT", SHAPE + "GROUP BY over a window function is not supported yet"},
            {"SELECT DISTINCT ts, sym, " + W + " a FROM base", "SELECT", SHAPE + "DISTINCT over a window function is not supported yet"},
            {"SELECT ts, px FROM base SUBSAMPLE lttb(px, 100)", "lttb", SHAPE + "this query shape is not supported yet"},
            // the FROM clause reads one base table: a comma join at the second source, any other join at its keyword
            {SELF_JOIN + ", base c", "base c", SINGLE_TABLE},
            {SELF_JOIN + ", (SELECT ts FROM base) c", "(SELECT ts FROM", SINGLE_TABLE},
            {SELF_JOIN + ", UNNEST(ARRAY[1.0, 2.0]) u", "UNNEST", SINGLE_TABLE},
            {SELF_JOIN + " JOIN base c ON (sym)", "JOIN", SINGLE_TABLE},
            {SELF_JOIN + " INNER JOIN base c ON (sym)", "INNER", SINGLE_TABLE},
            {SELF_JOIN + " LEFT JOIN base c ON (sym)", "LEFT", SINGLE_TABLE},
            {SELF_JOIN + " LEFT OUTER JOIN base c ON (sym)", "LEFT", SINGLE_TABLE},
            {SELF_JOIN + " RIGHT JOIN base c ON (sym)", "RIGHT", SINGLE_TABLE},
            {SELF_JOIN + " RIGHT OUTER JOIN base c ON (sym)", "RIGHT", SINGLE_TABLE},
            {SELF_JOIN + " FULL JOIN base c ON (sym)", "FULL", SINGLE_TABLE},
            {SELF_JOIN + " FULL OUTER JOIN base c ON (sym)", "FULL", SINGLE_TABLE},
            {SELF_JOIN + " CROSS JOIN base c", "CROSS", SINGLE_TABLE},
            {SELF_JOIN + " ASOF JOIN base c ON (sym)", "ASOF", SINGLE_TABLE},
            {SELF_JOIN + " LT JOIN base c ON (sym)", "LT", SINGLE_TABLE},
            {SELF_JOIN + " SPLICE JOIN base c ON (sym)", "SPLICE", SINGLE_TABLE},
            {SELF_JOIN + " WINDOW JOIN base c ON (sym) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING", "WINDOW", SINGLE_TABLE},
            {SELF_JOIN + " HORIZON JOIN base c ON (sym) LIST (0s) AS h", "HORIZON", SINGLE_TABLE},
            {SELF_JOIN + " CROSS JOIN LATERAL (SELECT px FROM base WHERE sym = b.sym) l", "CROSS", SINGLE_TABLE},
            {SELF_JOIN + " JOIN base c ON (sym) JOIN base d ON (sym)", "JOIN", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM (base JOIN base c ON (sym))", "JOIN", SINGLE_TABLE},
            // a source other than a base table, at its first token
            {"SELECT ts, sym, " + W + " a FROM (SELECT ts, sym, px FROM base)", "(SELECT ts, sym, px", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM (SELECT ts, sym, px FROM base) s", "(SELECT ts, sym, px", SINGLE_TABLE},
            // the source is refused before the window rules read the named window
            {"SELECT sym, sum(px) OVER w s FROM (SELECT sym, px FROM base) WINDOW w AS (PARTITION BY sym ROWS 1 PRECEDING)", "(SELECT sym, px",
                    SINGLE_TABLE},
            {"WITH CTE AS (SELECT ts, sym, px FROM base) SELECT ts, sym, " + W + " a FROM cte", "cte", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM vw", "vw", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM long_sequence(10)", "long_sequence", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM UNNEST(ARRAY[1.0]) u", "UNNEST", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM base PIVOT (sum(px) FOR sym IN ('A'))", "PIVOT", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM base PIVOT (sum(px) FOR sym IN ('A')) GROUP BY ts", "PIVOT", SINGLE_TABLE},
            {"SELECT now() ts, avg(1.0) OVER (ORDER BY ts ROWS 2 PRECEDING) a", "SELECT", SINGLE_TABLE},
            {"SHOW TABLES", "SHOW", SINGLE_TABLE},
            {"SELECT ts, sym, " + W + " a FROM base LATEST ON ts PARTITION BY sym", "SELECT", SHAPE + "LATEST ON is not supported yet"},
            {"SELECT ts, sym, " + W + " a FROM base WHERE ts > '2024-01-01'", "> '2024", TS_FILTER},
            // timestamp intervals that contradict each other leave no scan, where the WHERE root is
            {"SELECT ts, sym, " + W + " a FROM base WHERE ts = '2024-01-01' AND ts = '2025-01-01'", "AND", TS_FILTER},
            {"SELECT ts, sym, " + W + " a FROM base WHERE ts IN '2024' AND px > 0 AND ts IN '2025'", "AND ts IN '2025'", TS_FILTER},
            {"SELECT ts, sym, " + W + " a FROM base WHERE px > 0 AND false", "false", FALSE_FILTER},
            // the sub-query of a SYMBOL IN, indexed or not, yields no text
            {"SELECT ts, sym, " + W + " a FROM base WHERE isym IN (SELECT 'A')", "'A'", IN_TYPE + "CHAR"},
            {"SELECT ts, sym, " + W + " a FROM base WHERE sym NOT IN (SELECT 1)", "1)", IN_TYPE + "INT"},
            {"SELECT ts, sym, " + W + " a FROM base WHERE px <> px", "<>", FALSE_FILTER},
            {"SELECT ts, sym, sum(px) OVER (PARTITION BY sym order by ts desc ROWS 2 PRECEDING) s FROM base ORDER BY ts DESC", "ORDER BY ts DESC",
                    "live view select cannot ORDER BY the designated timestamp in descending order"},
            {"SELECT ts, sym, " + W + " a, first_value(px) OVER (PARTITION BY sym ORDER BY px ROWS 2 PRECEDING) b FROM base", "first_value", CACHED},
            {"SELECT ts, sym, " + W + " a FROM base ORDER BY ts DESC", "avg", CACHED},
            {"SELECT sym, " + W + " a FROM base", "SELECT", "live view select must project the base table's designated timestamp 'ts' as a plain column"},
            {"SELECT ts AS t, sym, " + W + " a FROM base", "ts AS t", "live view select cannot override the designated timestamp; expected 'ts', got 't'"},
            // the ORDER BY it keeps designates a cast of the timestamp
            {"SELECT ts::timestamp ts, sym, " + W + " a FROM base ORDER BY ts", "::timestamp",
                    "live view select must project the base table's designated timestamp 'ts' as a plain column"},
            {"SELECT ts2, sym, avg(px) OVER (PARTITION BY sym ROWS 2 PRECEDING) a FROM base TIMESTAMP(ts2)", "ts2,",
                    "live view select cannot override the designated timestamp; expected 'ts', got 'ts2'"}
    };

    @Test
    public void testExplainPrintsThePlanOfAView() throws Exception {
        // EXPLAIN prints the plan of the SELECT of a view CREATE accepts under the statement's line, and creates nothing
        assertMemoryLeak(() -> {
            createBase();
            final String select = "SELECT ts, sym, px * 2 p2, px - " + W + " d FROM base WHERE px > 0 ORDER BY ts";
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + PREFIX + select, sink);
                TestUtils.assertEquals("""
                        QUERY PLAN
                        Create live view
                            Batch Projection
                              functions: [ts,sym,p2,px-avg]
                                Batch Live View Window
                                  functions: [avg(px) over (partition by [sym] rows between 2 preceding and current row)]
                                    VirtualRecord
                                      functions: [ts,sym,px*2,px]
                                        Batch Filter
                                          filter: 0<px
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: base
                        """, sink);
            } else {
                final String selectPlan = TestUtils.printSqlToString(engine, sqlExecutionContext, "EXPLAIN " + select, sink);
                final StringBuilder expected = new StringBuilder("QUERY PLAN\nCreate live view\n");
                final String[] selectPlanLines = selectPlan.split("\n");
                Assert.assertEquals("QUERY PLAN", selectPlanLines[0]);
                for (int i = 1; i < selectPlanLines.length; i++) {
                    expected.append("    ").append(selectPlanLines[i]).append('\n');
                }
                TestUtils.printSql(engine, sqlExecutionContext, "EXPLAIN " + PREFIX + select, sink);
                TestUtils.assertEquals(expected, sink);
            }
            Assert.assertNull(engine.getTableTokenIfExists("lv"));
        });
    }

    @Test
    public void testExplainUnderTheLegacyPlannerPrintsThePlanCreateGenerates() throws Exception {
        // the legacy planner reads no indexed symbol filter while it generates the SELECT of a live view, and EXPLAIN
        // CREATE generates it that way only for its own plan
        assertMemoryLeak(() -> {
            createBase();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            // This test explicitly exercises the legacy planner's EXPLAIN CREATE LIVE VIEW path.
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            try {
                final String select = "SELECT ts, sym, " + W + " a FROM base WHERE isym = 'A'";
                final String selectPlan = TestUtils.printSqlToString(engine, sqlExecutionContext, "EXPLAIN " + select, sink);
                TestUtils.assertContains(selectPlan, "Index forward scan on: isym");
                final String createPlan = TestUtils.printSqlToString(engine, sqlExecutionContext, "EXPLAIN " + PREFIX + select, sink);
                Assert.assertTrue(createPlan, createPlan.startsWith("QUERY PLAN\nCreate live view\n"));
                Assert.assertFalse(createPlan, createPlan.contains("Index"));
                TestUtils.assertContains(createPlan, "filter: isym='A'");
                Assert.assertEquals(LiveViewCompileMode.NONE, sqlExecutionContext.getLiveViewCompileMode());
                TestUtils.assertEquals(selectPlan, TestUtils.printSqlToString(engine, sqlExecutionContext, "EXPLAIN " + select, sink));
                Assert.assertNull(engine.getTableTokenIfExists("lv"));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExplainRejectsAParenthesisWithoutASelect() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            final String create = PREFIX + "(";
            final String message = "'select', 'with', 'declare' or table name expected";
            assertRejectedAt(create, create.length(), message);
            assertRejectedAt("EXPLAIN " + create, "EXPLAIN ".length() + create.length(), message);
        });
    }

    @Test
    public void testExplainRejectsAStrayParenthesisAfterTheSelect() throws Exception {
        // the statement must parse before the live view rules read it: the first ')' closes the parentheses, and what
        // follows them is a syntax error, though the SELECT inside them reads no table
        assertMemoryLeak(() -> {
            createBase();
            final String closedEarly = PREFIX + "(SELECT ts, sym, " + W + " a) FROM base)";
            assertRejectedAt(closedEarly, closedEarly.indexOf("FROM base"), "unexpected token [FROM]");
            assertRejectedAt("EXPLAIN " + closedEarly, "EXPLAIN ".length() + closedEarly.indexOf("FROM base"), "unexpected token [FROM]");
            final String closedTwice = PREFIX + "(SELECT ts, sym, " + W + " a FROM base))";
            assertRejectedAt(closedTwice, closedTwice.length() - 1, "unexpected token [)]");
            assertRejectedAt("EXPLAIN " + closedTwice, "EXPLAIN ".length() + closedTwice.length() - 1, "unexpected token [)]");
            final String joinedTwice = PREFIX + "(SELECT ts, sym, " + W + " a FROM base b, base c))";
            assertRejectedAt(joinedTwice, joinedTwice.length() - 1, "unexpected token [)]");
            final String wildcard = PREFIX + "SELECT * FROM base junk junk";
            assertRejectedAt(wildcard, wildcard.lastIndexOf("junk"), "unexpected token [junk]");
            final String unpartitioned = PREFIX + "(SELECT ts, sym, sum(px) OVER w s FROM base WINDOW w AS (ORDER BY ts " + ANCHOR + "))";
            assertRejectedAt(unpartitioned, unpartitioned.indexOf("ANCHOR"), "live view anchored WINDOW requires PARTITION BY");
            assertRejectedAt(unpartitioned + " junk", unpartitioned.length() + 1, "unexpected token [junk]");
        });
    }

    @Test
    public void testExplainRejectsNonTimestampBaseTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE non_ts (id INT, v LONG, ts TIMESTAMP)");
            final String message = "live view base table must have a designated timestamp";
            final String[] selects = {
                    "SELECT id, sum(v) OVER (ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM non_ts",
                    "SELECT ts, sum(v) OVER (ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM non_ts TIMESTAMP(ts)"
            };
            for (String select : selects) {
                for (String create : new String[]{
                        PREFIX + select,
                        PREFIX + "(" + select + ")",
                        PREFIX + "( /* c */\n  " + select + "\n)"
                }) {
                    final String explain = "EXPLAIN " + create;
                    final int pos = explain.indexOf("non_ts", "EXPLAIN ".length() + PREFIX.length());
                    Assert.assertTrue(explain, pos > -1);
                    assertRejectedAt(explain, pos, message);
                }
            }
        });
    }

    @Test
    public void testExplainRejectsWhatCreateRejects() throws Exception {
        assertMemoryLeak(() -> {
            createBase();
            for (String[] reject : REJECTS) {
                final String select = reject[0];
                // the SELECT bare, and in parentheses after a comment, which moves it within the statement
                assertRejected(PREFIX + select, reject[1], reject[2]);
                assertRejected(PREFIX + "( /* c */\n  " + select + "\n)", reject[1], reject[2]);
            }
        });
    }

    private static void assertRejected(String create, String token, String message) {
        final int position = create.indexOf(token, PREFIX.length());
        Assert.assertTrue(token, position > -1);
        assertRejectedAt(create, position, message);
        assertRejectedAt("EXPLAIN " + create, "EXPLAIN ".length() + position, message);
    }

    private static void assertRejectedAt(String sql, int position, String message) {
        try {
            execute(sql);
            Assert.fail("expected a reject: " + sql);
        } catch (SqlException e) {
            TestUtils.assertEquals(sql, message, e.getFlyweightMessage());
            Assert.assertEquals(sql, position, e.getPosition());
        } catch (Exception e) {
            throw new AssertionError(sql, e);
        }
        Assert.assertNull(engine.getTableTokenIfExists("lv"));
    }

    private void createBase() throws SqlException {
        execute("CREATE TABLE base (ts TIMESTAMP, ts2 TIMESTAMP, sym SYMBOL, px DOUBLE, isym SYMBOL INDEX) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE VIEW vw AS (SELECT ts, sym, px FROM base)");
    }
}
