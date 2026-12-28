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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/**
 * The batch engine finds the last groups of a GROUP BY by time from the end of the table, and reads no more rows than it
 * has to. The LEGACY engine, which reads all of them, is the reference of the rows.
 */
public class LastGroupsTest extends AbstractCairoTest {
    private static final String BACKWARD = "order: ts desc";
    // of a query whose last groups lie in the last two days
    private static final int LAST_ROWS = lastRows(2);
    private static final int ROWS = 50_000;
    private static final Pattern SORT_BY_TIME = Pattern.compile("Sort workers: \\d+\\s+keys: \\[ts[,\\]]");

    /**
     * An aggregate that does not depend on the order of the last rows needs none, and no sort restores it.
     */
    @Test
    public void testAggregatesOfLastRows() throws Exception {
        run((engine, compiler, context) -> {
            final String groups = "FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -20)";
            final String rows = "FROM (SELECT * FROM t WHERE test_latched_counter() ORDER BY ts, v LIMIT -20)";
            for (String sql : new String[]{
                    "SELECT count() c, sum(s) s, min(ts) lo, max(ts) hi " + groups,
                    "SELECT s % 5 k, max(s) m " + groups + " ORDER BY k",
                    "SELECT k, sum(v) s " + rows + " ORDER BY k",
            }) {
                assertRows(compiler, context, sql, true, LAST_ROWS);
                assertSortsByTime(compiler, context, sql, false);
            }
            for (String sql : new String[]{"SELECT first(s) a, last(s) b " + groups, "SELECT first(v) a, last(v) b " + rows}) {
                assertRows(compiler, context, sql, true, LAST_ROWS);
                assertSortsByTime(compiler, context, sql, true);
            }
        });
    }

    /**
     * The rows of a group come from the last one on, and none of them takes memory of its own.
     */
    @Test
    public void testArraysOfRowsReadBackward() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE a AS (
                        SELECT ts, ARRAY[v, v % 7, v % 11, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, -v]::DOUBLE[] a FROM t
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            for (String function : new String[]{"avg", "max", "min", "sum"}) {
                final String sql = "SELECT ts, array_elem_" + function + "(a) r FROM a SAMPLE BY 1M ORDER BY ts DESC";
                // a block for each row takes 12 MiB and more
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L * 1024 * 1024);
                try {
                    assertRows(compiler, context, sql, true, 0);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
        });
    }

    /**
     * The groups of a bucket come in the order of their first rows, also where the LIMIT has the table read from its end.
     */
    @Test
    public void testGroupsOfABucketKeepTheirOrder() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("CREATE TABLE g (ts TIMESTAMP, k SYMBOL) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("""
                    INSERT INTO g VALUES
                    ('2024-01-01T00:10', 'c'),
                    ('2024-01-01T01:10', 'a'), ('2024-01-01T01:20', 'b'), ('2024-01-01T01:30', 'a')""", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final String sql = "SELECT ts, k, count() c FROM g SAMPLE BY 1h";
            final String c = "2024-01-01T00:00:00.000000Z\tc\t1";
            final String a = "2024-01-01T01:00:00.000000Z\ta\t2";
            final String b = "2024-01-01T01:00:00.000000Z\tb\t1";
            Assert.assertEquals(List.of(c, a, b), lines(compiler, context, sql));
            Assert.assertEquals(List.of(b), lines(compiler, context, sql + " LIMIT -1"));
            Assert.assertEquals(List.of(a), lines(compiler, context, sql + " LIMIT -2, -1"));
            Assert.assertEquals(List.of(c, a), lines(compiler, context, sql + " LIMIT -3, -1"));
            // read backward throughout, as the rows of a table are
            Assert.assertEquals(List.of(b, a, c), lines(compiler, context, sql + " ORDER BY ts DESC"));
            context.setQueryEngine(QueryEngine.LEGACY);
        });
    }

    @Test
    public void testLastGroupsOfOtherShapes() throws Exception {
        run((engine, compiler, context) -> {
            final String[] queries = {
                    // a fill of each key or between two groups, or a grid that begins at the first row, needs the groups before
                    "SELECT ts, k, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(NULL) ORDER BY ts, k LIMIT -3",
                    "SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(LINEAR) LIMIT -3",
                    "SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(PREV) LIMIT -$1::LONG, -10",
                    "SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(PREV) LIMIT -10, $2::LONG",
                    "SELECT ts, sum(v) s FROM u SAMPLE BY 1d FROM '1900-01-05' FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London' LIMIT -400",
                    "SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(NULL) ORDER BY s LIMIT -3",
                    "SELECT * FROM (SELECT ts, sum(v) s FROM t WHERE v % 100 < 50 SAMPLE BY 1h FILL(NULL)) WHERE s < 100_000 LIMIT -3",
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION LIMIT -3",
                    // the plan does not show the order of buckets that count from a time before 1970
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h FROM '1969-12-30' TO '1970-02-07' FILL(PREV) LIMIT -10",
                    // these keys do not go up with the time
                    "SELECT hour(ts) h, sum(v) s FROM t GROUP BY h ORDER BY h LIMIT -3",
                    "SELECT k, max(ts) m FROM t GROUP BY k ORDER BY k LIMIT -3",
                    "SELECT k, max(ts) m FROM t GROUP BY k ORDER BY m LIMIT -3",
                    "SELECT u, count() c FROM (SELECT (50_000 - v)::TIMESTAMP u FROM t) GROUP BY u ORDER BY u LIMIT -3",
                    // the first ones of the order
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h ORDER BY ts DESC LIMIT -3",
                    "SELECT * FROM (SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT -3) ORDER BY s LIMIT -2",
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT 830, -2",
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT 3",
                    // counts whose sign the planner does not know
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT $2::LONG",
                    "SELECT ts, sum(v) s FROM t SAMPLE BY 1h LIMIT -$1::LONG, -2",
                    "SELECT ts, k, sum(v) s FROM t SAMPLE BY 1h ORDER BY k, ts LIMIT -3",
                    // the rows of a join
                    "SELECT ts, count() c FROM (SELECT t.ts, t.v FROM t JOIN u ON t.k = u.k) SAMPLE BY 1h ORDER BY ts LIMIT -3",
            };
            context.getBindVariableService().setLong(0, 3);
            context.getBindVariableService().setLong(1, -3);
            for (String sql : queries) {
                assertRows(compiler, context, sql, sql.contains("DESC") || sql.contains("LIMIT -3)"), ROWS * 2L);
            }
        });
    }

    @Test
    public void testLastGroupsOfTime() throws Exception {
        run((engine, compiler, context) -> {
            final String[] queries = {
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3",
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts LIMIT -3",
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() GROUP BY ts ORDER BY ts LIMIT -3",
                    // calls that depend on the order of the rows
                    """
                            SELECT ts, first(v) a, last(v) b, first_not_null(n) c, last_not_null(n) d, first(w) e, string_agg(w, ',') f
                            FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3""",
                    // more keys, with ties of the last bucket and without
                    "SELECT ts, k, count() c FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts, k LIMIT -4",
                    "SELECT ts, k, count() c FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts, k DESC LIMIT -4",
                    // the last two buckets, whose groups LEGACY returns in any order
                    "SELECT * FROM (SELECT ts, k, count() c FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -10) ORDER BY ts, k",
                    // the steps between the groups and the LIMIT
                    "SELECT ts, k, sum(v) * 2 - 1 s FROM t WHERE test_latched_counter() SAMPLE BY 1h ORDER BY ts, k LIMIT -4",
                    "SELECT * FROM (SELECT ts, count() c, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h) WHERE s % 7 = 1 LIMIT -3",
                    "SELECT s FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h) LIMIT -3",
                    "SELECT timestamp_floor('2h', ts) h, max(v) m FROM t WHERE test_latched_counter() GROUP BY h ORDER BY h LIMIT -3",
                    // ranges, and counts that come with the execution
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -5, -2",
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -2, -5",
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -5, 0",
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -5, -5",
                    "SELECT ts, v FROM t WHERE test_latched_counter() ORDER BY ts, v LIMIT -5, -2",
                    "SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -$1::LONG",
                    // the statement around it
                    "SELECT * FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3) ORDER BY ts DESC",
                    "SELECT max(s) m FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3)",
                    "WITH l AS (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3) SELECT l.ts, l.s, u.v FROM l JOIN u ON l.s = u.v",
                    "(SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3) UNION ALL (SELECT u.ts, u.v FROM u LIMIT 1)",
                    "SELECT ts, s, row_number() OVER (ORDER BY ts) r FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h LIMIT -3)",
            };
            context.getBindVariableService().setLong(0, 3);
            for (String sql : queries) {
                assertRows(compiler, context, sql, true, LAST_ROWS);
            }
            // parts of the table in other formats
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts > '1970-01-20'", context);
            for (String sql : queries) {
                assertRows(compiler, context, sql, true, LAST_ROWS);
            }
        });
    }

    /**
     * The last rows of a FILL without keys need as many groups, whether the FILL adds rows between them, after them, or none.
     */
    @Test
    public void testLastRowsOfFill() throws Exception {
        run((engine, compiler, context) -> {
            // buckets without a row, and groups without a value
            final String rows = " FROM t WHERE test_latched_counter() AND v % 400 < 150 SAMPLE BY 1h";
            final String[] queries = {
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(NULL) LIMIT -10",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -10",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV, 7) LIMIT -3",
                    "SELECT ts, sum(v) s, first(CASE WHEN v % 3 = 0 THEN w END) f" + rows + " FILL(NULL, PREV) LIMIT -10",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -10, -3",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -3, -10",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(NULL) LIMIT -4, 0",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -$1::LONG",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) ORDER BY ts LIMIT -10",
                    "SELECT ts, 2 * sum(v) s" + rows + " FILL(PREV) LIMIT -10",
                    "SELECT * FROM (SELECT ts, sum(v) s" + rows + " FILL(PREV) LIMIT -10) ORDER BY ts DESC",
                    "SELECT ts, sum(v) s" + rows + " FROM '1970-01-01' TO '1970-02-07' FILL(PREV) LIMIT -10",
                    "SELECT ts, sum(v) s" + rows + " FROM '1970-01-10' TO '1970-01-20' FILL(NULL) LIMIT -10",
                    "SELECT ts, sum(v) s" + rows + " FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '00:20' LIMIT -10",
                    "SELECT ts, sum(v) s" + rows + " FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' LIMIT -10",
            };
            context.getBindVariableService().setLong(0, 3);
            for (String sql : queries) {
                assertRows(compiler, context, sql, true, LAST_ROWS);
            }
            // a day has 12 groups
            assertRows(compiler, context, "SELECT ts, sum(v) s" + rows + " FROM '1970-01-01' TO '1970-02-07' FILL(NULL) LIMIT -100", true, lastRows(9));
            // more rows than there are groups, and no group at all
            for (String sql : new String[]{
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -100_000",
                    "SELECT ts, sum(v) s, count() c" + rows + " FILL(PREV) LIMIT -800",
                    "SELECT ts, sum(v) s FROM empty SAMPLE BY 1h FILL(NULL) LIMIT -10",
                    "SELECT ts, sum(v) s FROM empty SAMPLE BY 1h FROM '1970-01-01' TO '1970-01-02' FILL(NULL) LIMIT -10",
                    // fewer groups than the LIMIT reads rows, and many buckets from FROM on
                    "SELECT ts, sum(v) s FROM t WHERE v > 49_900 SAMPLE BY 1h FROM '1970-01-01' FILL(NULL) LIMIT -10",
                    "SELECT ts, sum(v) s FROM t WHERE v > 49_990 SAMPLE BY 1m FROM '1970-01-01' FILL(PREV) LIMIT -30",
                    "SELECT ts, sum(v) s FROM t WHERE v > 49_000 SAMPLE BY 1d FROM '1970-01-05' FILL(NULL) LIMIT -7",
                    "SELECT ts, sum(v) s FROM t WHERE v > 49_000 SAMPLE BY 1d FROM '1970-01-05' FILL(NULL) LIMIT -70",
                    "SELECT ts, sum(v) s FROM t WHERE v > 49_990 SAMPLE BY 1h FROM '1970-01-01' FILL(NULL) LIMIT -$1::LONG",
                    "SELECT ts, sum(v) s FROM empty SAMPLE BY 1h FROM '1970-01-01' TO '1990-01-02' FILL(NULL) LIMIT -10",
            }) {
                assertRows(compiler, context, sql, true, ROWS);
            }
            // a negative number turns the LIMIT round, to the first rows from FROM on
            context.getBindVariableService().setLong(0, -3);
            assertRows(compiler, context, "SELECT ts, sum(v) s FROM t WHERE v > 49_990 SAMPLE BY 1h FROM '1970-01-01' FILL(NULL) LIMIT -$1::LONG", true, ROWS);
        });
    }

    /**
     * 2 billion buckets from FROM on, of which the LIMIT reads ten: the fill makes about as many.
     */
    @Test
    public void testLastRowsOfFillFromLongAgo() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("CREATE TABLE late AS (SELECT '2040-01-01'::TIMESTAMP ts, 10 v FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.setQueryEngine(QueryEngine.BATCH);
            for (String table : new String[]{"late", "empty"}) {
                final StringSink actual = new StringSink();
                TestUtils.printSql(
                        compiler,
                        context,
                        "SELECT ts, sum(v) s FROM " + table + " SAMPLE BY 1s FROM '1970-01-01' TO '2040-01-01T00:00:02' FILL(NULL) LIMIT -3",
                        actual
                );
                TestUtils.assertEquals(
                        "ts\ts\n2039-12-31T23:59:59.000000Z\tnull\n2040-01-01T00:00:00.000000Z\t" + (table.equals("late") ? "10" : "null")
                                + "\n2040-01-01T00:00:01.000000Z\tnull\n",
                        actual
                );
            }
        });
    }

    /**
     * Only early groups pass the filter, or fewer than the LIMIT asks for: the query reads each row of the table once.
     */
    @Test
    public void testLateGroupsDoNotPass() throws Exception {
        run((engine, compiler, context) -> {
            final String groups = "SELECT * FROM (SELECT ts, sum(v) s FROM t WHERE test_latched_counter() SAMPLE BY 1h) WHERE ";
            for (String filter : new String[]{"s < 100_000", "s < 10_000", "s < 0"}) {
                assertRows(compiler, context, groups + filter + " LIMIT -3", true, ROWS);
            }
        });
    }

    @Test
    public void testLimitsAroundTheNumberOfGroups() throws Exception {
        run((engine, compiler, context) -> {
            for (String table : new String[]{"t", "u", "empty"}) {
                for (String count : new String[]{"0", "1", "2", "833", "834", "835", "100_000"}) {
                    assertRows(compiler, context, "SELECT ts, sum(v) s, count() c FROM " + table + " SAMPLE BY 1h LIMIT -" + count, !count.equals("0"), ROWS);
                }
            }
        });
    }

    /**
     * SQL defines no order of rows with equal keys, but a LIMIT returns the rows that stand at its places of the full result,
     * from either end, so that pages of it neither repeat nor skip a row.
     */
    @Test
    public void testLimitsReadThePlacesOfTheFullOrder() throws Exception {
        assertLimitsReadThePlacesOfTheFullOrder();
    }

    /**
     * The drivers of a query share frames of a part of a day each.
     */
    @Test
    public void testLimitsReadThePlacesOfTheFullOrderFromManyFrames() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertLimitsReadThePlacesOfTheFullOrder();
    }

    /**
     * A sort leaves rows with equal keys in the order of the table, also where the scan under it reads the table backward
     * for the first key, and those of a join in the order of its first input.
     */
    @Test
    public void testTiesKeepTheOrderOfTheTable() throws Exception {
        run((engine, compiler, context) -> {
            createTies(engine, context);
            // the last key makes the order that of the table in LEGACY
            for (String sql : new String[]{
                    "SELECT ts, a, v FROM ties ORDER BY ts DESC, a",
                    "SELECT ts, a, v FROM ties WHERE v % 5 > 1 ORDER BY ts DESC, a",
                    "SELECT k, v FROM ties ORDER BY k",
                    "SELECT l.ts ts, l.v v, r.w w FROM ties l ASOF JOIN u r ORDER BY ts DESC",
                    "SELECT l.ts ts, l.v v, r.n n FROM ties l JOIN (SELECT k, count() n FROM ties) r ON l.k = r.k ORDER BY r.n",
                    "SELECT l.ts ts, l.v v, r.n n FROM (SELECT * FROM ties LIMIT 4_900) l JOIN (SELECT k, count() n FROM ties) r ON l.k = r.k ORDER BY ts DESC"
            }) {
                context.setQueryEngine(QueryEngine.LEGACY);
                final List<String> expected = lines(compiler, context, sql + ", v");
                context.setQueryEngine(QueryEngine.BATCH);
                Assert.assertEquals(sql, expected, lines(compiler, context, sql));
            }
            context.setQueryEngine(QueryEngine.LEGACY);
        });
    }

    private static void assertLimitsReadThePlacesOfTheFullOrder() throws Exception {
        run((engine, compiler, context) -> {
            createTies(engine, context);
            // few rows have as many drivers as many
            engine.getBatchTestHooks().setSmallDataShared(true);
            assertLimitsReadThePlacesOfTheFullOrder(compiler, context);
            try (SqlExecutionContextImpl alone = new SqlExecutionContextImpl(engine, 0)) {
                alone.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                assertLimitsReadThePlacesOfTheFullOrder(compiler, alone);
            }
        });
    }

    private static void assertLimitsReadThePlacesOfTheFullOrder(SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        // the full result, and the number of its first columns that are the keys
        final Object[][] queries = {
                {"SELECT ts, v FROM ties", 1},
                {"SELECT ts, v FROM ties ORDER BY ts", 1},
                {"SELECT ts, v FROM ties ORDER BY ts DESC", 1},
                {"SELECT ts, a, v FROM ties ORDER BY ts, a", 2},
                {"SELECT ts, a, v FROM ties WHERE v % 5 > 1 ORDER BY ts, a DESC", 2},
                {"SELECT ts, a, v FROM ties ORDER BY ts DESC, a", 2},
                {"SELECT a, k, v FROM ties ORDER BY a, k DESC", 2},
                {"SELECT ts + 1 t, -a b, v FROM ties ORDER BY ts, a", 2},
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts DESC LIMIT 4_800) ORDER BY ts, a", 2},
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts DESC LIMIT 4_800) ORDER BY ts DESC, a", 2},
                {"SELECT k, v FROM (SELECT ts, k, v FROM ties ORDER BY ts DESC LIMIT 4_800) ORDER BY k", 1},
                {"SELECT * FROM (SELECT ts, v FROM ties LIMIT 100) ORDER BY ts DESC", 1},
                {"SELECT * FROM (SELECT ts, v FROM ties LIMIT -100) ORDER BY ts DESC", 1},
                {"SELECT * FROM (SELECT k, v FROM ties ORDER BY k LIMIT 50) ORDER BY k DESC", 1},
                {"SELECT ts, v FROM ties LATEST ON ts PARTITION BY k ORDER BY ts DESC", 1},
                {"SELECT l.ts ts, l.v v, r.n n FROM ties l JOIN (SELECT k, count() n FROM ties) r ON l.k = r.k ORDER BY ts DESC", 1},
                // a range from the end under another LIMIT
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts, a LIMIT -5)", 2},
                {"SELECT * FROM (SELECT ts, a, v FROM ties ORDER BY ts, a LIMIT -200, -50)", 2},
                {"SELECT * FROM (SELECT ts, v FROM ties ORDER BY ts LIMIT -5)", 1},
                // groups, of which several have the time of a bucket
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 1h", 1},
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 5m", 1},
                {"SELECT ts, c, k FROM (SELECT ts, k, count() c FROM ties SAMPLE BY 1h) ORDER BY ts, c", 2},
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 1h ORDER BY ts, c", 1},
                {"SELECT ts, k, a, last(v) l FROM ties SAMPLE BY 7m ORDER BY ts", 1},
                {"SELECT ts, k, count() c FROM ties SAMPLE BY 1h ORDER BY ts DESC", 1},
                {"SELECT ts, a, first(v) f FROM ties GROUP BY ts, a ORDER BY ts", 1},
                {"SELECT DISTINCT timestamp_floor('5m', ts) t, k FROM ties ORDER BY t", 1},
        };
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            for (Object[] query : queries) {
                final String sql = (String) query[0];
                context.setQueryEngine(QueryEngine.BATCH);
                final List<String> all = lines(compiler, context, sql);
                final int count = all.size();
                final int[][] places = {
                        {0, 7}, {3, 9}, {count - 7, count}, {count - 7, count - 2}, {count - 90, count - 1}, {count - 1, count},
                        {count - 4_000, count}, {count - 4_500, count - 100}
                };
                final String[] limits = {"7", "3, 9", "-7", "-7, -2", "-1, -90", "-1", "-4_000", "-4_500, -100"};
                for (int i = 0; i < limits.length; i++) {
                    final String limited = sql + " LIMIT " + limits[i];
                    final List<String> actual = lines(compiler, context, limited);
                    Assert.assertEquals(limited, all.subList(clamp(places[i][0], count), clamp(places[i][1], count)), actual);
                    context.setQueryEngine(QueryEngine.LEGACY);
                    Assert.assertEquals(limited, keys(lines(compiler, context, limited), (int) query[1]), keys(actual, (int) query[1]));
                    context.setQueryEngine(QueryEngine.BATCH);
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that BATCH returns the rows of LEGACY, reads the table {@code t} backward or not, and at most
     * {@code maxReads} rows of it by {@code test_latched_counter()}.
     */
    private static void assertRows(SqlCompiler compiler, SqlExecutionContext context, String sql, boolean isBackward, long maxReads) throws Exception {
        final StringSink expected = new StringSink();
        withQueryEngine(QueryEngine.LEGACY, context, () -> TestUtils.printSql(compiler, context, sql, expected));
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            Assert.assertEquals(sql + '\n' + plan.getSink(), isBackward, plan.getSink().toString().contains(BACKWARD));
            for (int round = 0; round < 3; round++) {
                TestLatchedCounterFunctionFactory.reset(null);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                }
                TestUtils.assertEquals(sql, expected, actual);
                actual.clear();
                final long reads = TestLatchedCounterFunctionFactory.getCount();
                Assert.assertTrue(sql + ", reads=" + reads, reads <= maxReads);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static void assertSortsByTime(SqlCompiler compiler, SqlExecutionContext context, String sql, boolean isSorted) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            Assert.assertEquals(sql + '\n' + plan.getSink(), isSorted, SORT_BY_TIME.matcher(plan.getSink()).find());
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static int clamp(int place, int count) {
        return Math.min(Math.max(place, 0), count);
    }

    private static void createTies(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("""
                CREATE TABLE ties AS (
                    SELECT (x / 3 * 60_000_000)::TIMESTAMP ts, x / 2 % 3 a, x v, ('s' || x / 4 % 3)::SYMBOL k FROM long_sequence(5_000)
                ) TIMESTAMP(ts) PARTITION BY DAY""", context);
    }

    private static List<String> keys(List<String> lines, int keyCount) {
        return lines.stream().map(line -> String.join("\t", Arrays.copyOf(line.split("\t"), keyCount))).toList();
    }

    /**
     * The most rows that a query reads whose last groups lie in the last {@code days} days, each a morsel of 1,440 rows:
     * while the LIMIT takes the last of these morsels, the five drivers may be at any of the 20 from there on, four for
     * each, however long the consumer takes.
     */
    private static int lastRows(int days) {
        return (days - 1 + 5 * 4) * 1_440;
    }

    private static List<String> lines(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink rows = new StringSink();
        TestUtils.printSql(compiler, context, sql, rows);
        return rows.toString().lines().skip(1).toList();
    }

    private static void run(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("groups", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT (x * 60_000_000)::TIMESTAMP ts, x v, CASE WHEN x % 3 = 0 THEN x END n, ('s' || x % 5)::SYMBOL k, ('w' || x)::VARCHAR w
                        FROM long_sequence(50_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("CREATE TABLE u AS (SELECT * FROM t LIMIT 10) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE empty AS (SELECT * FROM t WHERE false) TIMESTAMP(ts) PARTITION BY DAY", context);
            runnable.run(engine, compiler, context);
        }, configuration, LOG));
    }
}
