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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * The batch engine reads equal sub-queries of a query level once for each execution, wherever the statement states them
 * and whichever stages read them. Each sub-query of the tests reads one row of a table by
 * {@code test_latched_counter()}, which counts the reads.
 */
public class SubqueryMergeTest extends AbstractCairoTest {
    private static final String LIMIT = "(SELECT y * 10 m FROM d WHERE y = 5 AND test_latched_counter())";
    // the sub-query of LIMIT with another name of its column and other places
    private static final String SAME_LIMIT = "(SELECT  y * 10 FROM d WHERE 5 = y  AND test_latched_counter())";
    private static final String TEXTS = "(SELECT ('k' || y)::SYMBOL FROM d WHERE y < 3 AND test_latched_counter())";

    @Test
    public void testDifferentSubqueriesStayApart() throws Exception {
        run((engine, compiler, context) -> {
            // another constant, another column, another type, another table and another order of the operands
            assertReads(compiler, context, "SELECT count() FROM t WHERE x < " + LIMIT + " AND x > (SELECT y * 10 FROM d WHERE y = 1 AND test_latched_counter())", 2, "count\n39\n");
            assertReads(compiler, context, "SELECT count() FROM t WHERE x < " + LIMIT + " AND x > (SELECT z FROM d WHERE y = 5 AND test_latched_counter())", 2, "count\n39\n");
            assertReads(compiler, context, "SELECT count() FROM t WHERE x < " + LIMIT + " AND x > (SELECT (y * 10)::INT FROM d WHERE y = 5 AND test_latched_counter())", 2, "count\n0\n");
            assertReads(compiler, context, "SELECT count() FROM t WHERE x < " + LIMIT + " AND x > (SELECT y * 10 FROM e WHERE y = 5 AND test_latched_counter())", 2, "count\n0\n");
            assertReads(compiler, context, "SELECT count() FROM t WHERE x < " + LIMIT + " AND x > (SELECT y - z FROM d WHERE y = 5 AND test_latched_counter())"
                    + " AND x > (SELECT z - y FROM d WHERE y = 5 AND test_latched_counter())", 3, "count\n44\n");
        });
    }

    @Test
    public void testEqualSubqueriesAreReadOnce() throws Exception {
        run((engine, compiler, context) -> {
            final StringSink expectedGt50 = new StringSink();
            expectedGt50.put("x\tb\n");
            for (int x = 51; x <= 100; x++) {
                expectedGt50.put(x).put("\tfalse\n");
            }
            final StringSink expectedWindow = new StringSink();
            expectedWindow.put("x\ts\n");
            final long[] runningByKey = new long[5];
            for (int x = 1; x < 50; x++) {
                final int k = x % 5;
                runningByKey[k] += x;
                expectedWindow.put(x).put('\t').put((double) runningByKey[k]).put('\n');
            }
            final String[][] queries = {
                    // the conjuncts of one filter, by any comparison
                    {"SELECT count() FROM t WHERE x <= " + LIMIT + " AND x >= " + SAME_LIMIT, "count\n1\n"},
                    {"SELECT count() FROM t WHERE x = " + LIMIT + " OR x > " + SAME_LIMIT + " OR " + LIMIT + " < x", "count\n51\n"},
                    {"DECLARE @m := " + LIMIT + " SELECT count() FROM t WHERE x <= @m AND x >= @m", "count\n1\n"},
                    {"WITH l AS " + LIMIT + " SELECT count() FROM t WHERE x <= (SELECT m FROM l) AND x >= (SELECT * FROM l)", "count\n1\n"},
                    // a filter and the projection above it, a sort key and an aggregate
                    {"SELECT x, x = " + SAME_LIMIT + " b FROM t WHERE x > " + LIMIT + " ORDER BY x", expectedGt50.toString()},
                    {"SELECT x FROM t WHERE x > " + LIMIT + " ORDER BY x < " + SAME_LIMIT + ", x LIMIT 3", "x\n51\n52\n53\n"},
                    {
                            "SELECT k, sum(CASE WHEN x < " + LIMIT + " THEN x END) a, count(CASE WHEN x >= " + SAME_LIMIT + " THEN x END) b "
                                    + "FROM t WHERE x <> " + LIMIT + " GROUP BY k ORDER BY k",
                            """
                                    k\ta\tb
                                    k0\t225\t10
                                    k1\t235\t10
                                    k2\t245\t10
                                    k3\t255\t10
                                    k4\t265\t10
                                    """
                    },
                    // both sides of a join, its condition and the filter above it
                    {"SELECT count(), sum(a.x) FROM (SELECT * FROM t WHERE x < " + LIMIT + ") a JOIN (SELECT * FROM u WHERE x < " + SAME_LIMIT + ") b ON a.x = b.x", "count\tsum\n49\t1225\n"},
                    {"SELECT count(), sum(b.x) FROM (SELECT * FROM t WHERE x > " + LIMIT + ") a LEFT JOIN u b ON a.x = b.x WHERE b.x IS NULL OR b.x > " + SAME_LIMIT, "count\tsum\n50\t1965\n"},
                    // the branches of a set operation
                    {"SELECT x FROM (SELECT x FROM t WHERE x = " + LIMIT + " UNION ALL SELECT x FROM u WHERE x = " + SAME_LIMIT + ") ORDER BY x", "x\n50\n50\n"},
                    // the argument of a window function
                    {"SELECT x, sum(CASE WHEN x < " + LIMIT + " THEN x ELSE 0 END) OVER (PARTITION BY k ORDER BY x) s FROM t WHERE x < " + SAME_LIMIT + " ORDER BY x", expectedWindow.toString()},
            };
            for (String[] query : queries) {
                assertReads(compiler, context, query[0], 1, query[1]);
            }
            // two rows of a list, which one read returns
            assertReads(compiler, context, "SELECT count() FROM t WHERE k IN " + TEXTS + " AND (x < 50 OR k IN " + TEXTS + ")", 2, "count\n40\n");
            assertReads(compiler, context, "SELECT count() FROM (SELECT * FROM t WHERE k IN " + TEXTS + ") a JOIN (SELECT * FROM u WHERE k IN " + TEXTS + ") b ON a.x = b.x", 2, "count\n32\n");
        });
    }

    @Test
    public void testEveryOperatorIsCompared() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("CREATE TABLE r AS (SELECT x, x % 3 i, ('k' || (x % 5))::SYMBOL k, (x * 600_000_000)::TIMESTAMP ts FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String row = " FROM r WHERE x = 5 AND test_latched_counter() ";
            // the sub-queries of a group differ in one part of their operator
            final String[][] groups = {
                    {
                            "SELECT x" + row + "ORDER BY i LIMIT 1", "SELECT x" + row + "ORDER BY i DESC LIMIT 1", "SELECT x" + row + "ORDER BY i, ts LIMIT 1",
                            "SELECT x" + row + "ORDER BY i NULLS LAST LIMIT 1", "SELECT x" + row + "ORDER BY k LIMIT 1", "SELECT x" + row + "ORDER BY i LIMIT 2",
                            "SELECT x" + row + "ORDER BY i LIMIT -1", "SELECT x" + row + "ORDER BY i LIMIT 0, 1"
                    },
                    {
                            "SELECT x" + row + "LATEST ON ts PARTITION BY k", "SELECT x" + row + "LATEST ON ts PARTITION BY i", "SELECT x" + row + "LATEST ON ts PARTITION BY k, i"
                    },
                    {
                            "SELECT sum(x) OVER (PARTITION BY k ORDER BY i)" + row, "SELECT sum(x) OVER (PARTITION BY k ORDER BY i DESC)" + row,
                            "SELECT sum(x) OVER (PARTITION BY k ORDER BY i ROWS 1 PRECEDING)" + row, "SELECT sum(x) OVER (PARTITION BY k ORDER BY i ROWS 2 PRECEDING)" + row,
                            "SELECT sum(x) OVER (PARTITION BY k ORDER BY ts)" + row, "SELECT sum(x) OVER (PARTITION BY i ORDER BY i)" + row,
                            "SELECT sum(x) OVER (ORDER BY i)" + row, "SELECT sum(i) OVER (PARTITION BY k ORDER BY i)" + row, "SELECT max(x) OVER (PARTITION BY k ORDER BY i)" + row
                    },
                    {
                            "SELECT sum(x)" + row + "SAMPLE BY 1h", "SELECT sum(x)" + row + "SAMPLE BY 2h", "SELECT sum(x)" + row + "SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                            "SELECT sum(x)" + row + "SAMPLE BY 2h ALIGN TO FIRST OBSERVATION", "SELECT sum(x)" + row + "SAMPLE BY 1h ALIGN TO CALENDAR WITH OFFSET '00:30'",
                            "SELECT sum(i)" + row + "SAMPLE BY 1h", "SELECT sum(x)" + row + "SAMPLE BY 1h FILL(LINEAR)", "SELECT sum(x)" + row + "SAMPLE BY 2h FILL(LINEAR)"
                    },
                    {
                            "SELECT x" + row + "AND x > (SELECT y FROM d WHERE y = 2)", "SELECT x" + row + "AND x > (SELECT y FROM d WHERE y = 3)",
                            "SELECT x" + row + "AND x > (SELECT y FROM d WHERE y = 2 ORDER BY z LIMIT 1)", "SELECT x" + row + "AND x > (SELECT y FROM e WHERE y = 2)"
                    },
            };
            for (String[] group : groups) {
                for (int i = 0; i < group.length; i++) {
                    final int vi = group[i].contains("sum(i)") ? 2 : 5;
                    for (int j = 0; j <= i; j++) {
                        final int vj = group[j].contains("sum(i)") ? 2 : 5;
                        int expectedCount = 0;
                        for (int x = 1; x <= 100; x++) {
                            if (x < vi || x > vj) {
                                expectedCount++;
                            }
                        }
                        assertReads(compiler, context, "SELECT count() FROM t WHERE x < (" + group[i] + ") OR x > (" + group[j] + ")", i == j ? 1 : 2, "count\n" + expectedCount + "\n");
                    }
                }
            }
        });
    }

    @Test
    public void testScansAndGridsReadTheSameValue() throws Exception {
        run((engine, compiler, context) -> {
            engine.execute("CREATE TABLE r AS (SELECT x, (x * 600_000_000)::TIMESTAMP ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String lo = "(SELECT (y * 6_000_000_000)::TIMESTAMP FROM d WHERE y = 5 AND test_latched_counter())";
            final String hi = "(SELECT (y * 6_000_000_000)::TIMESTAMP + 3_600_000_000L FROM d WHERE y = 9 AND test_latched_counter())";
            // lo = 1970-01-01T08:20:00 (x=50), hi = 1970-01-01T16:00:00 (x=96); rows are every 10 minutes
            final String expectedGrid = """
                    ts\tcount
                    1970-01-01T08:20:00.000000Z\t6
                    1970-01-01T09:20:00.000000Z\t6
                    1970-01-01T10:20:00.000000Z\t6
                    1970-01-01T11:20:00.000000Z\t6
                    1970-01-01T12:20:00.000000Z\t6
                    1970-01-01T13:20:00.000000Z\t6
                    1970-01-01T14:20:00.000000Z\t6
                    1970-01-01T15:20:00.000000Z\t4
                    """;
            // the intervals of a scan, the filter that stays above it, and the scan of another table
            assertReads(compiler, context, "SELECT count(), min(ts) FROM r WHERE ts >= " + lo, 1, "count\tmin\n451\t1970-01-01T08:20:00.000000Z\n");
            assertReads(compiler, context, "SELECT count(), min(ts) FROM r WHERE ts >= " + lo + " AND ts <= " + hi, 2, "count\tmin\n47\t1970-01-01T08:20:00.000000Z\n");
            assertReads(compiler, context, "SELECT count(), min(ts) FROM r WHERE ts >= " + lo + " AND (x % 2 = 0 OR ts > " + lo + ")", 1, "count\tmin\n451\t1970-01-01T08:20:00.000000Z\n");
            assertReads(compiler, context, "SELECT count() FROM (SELECT * FROM r WHERE ts > " + lo + ") a JOIN (SELECT * FROM r WHERE ts > " + lo + ") b ON a.x = b.x + 1", 1, "count\n449\n");
            // the grid of a SAMPLE BY and of its FILL
            assertReads(compiler, context, "SELECT ts, count() FROM r SAMPLE BY 1h FROM " + lo + " TO " + hi, 2, expectedGrid);
            assertReads(compiler, context, "SELECT ts, count() FROM r SAMPLE BY 1h FROM " + lo + " TO " + hi + " FILL(NULL)", 2, expectedGrid);
            assertReads(compiler, context, "SELECT ts, count() FROM r WHERE ts >= " + lo + " AND ts < " + hi + " SAMPLE BY 1h FROM " + lo + " TO " + hi + " FILL(0)", 2, expectedGrid);
        });
    }

    @Test
    public void testObservedSubqueriesStayApart() throws Exception {
        run((engine, compiler, context) -> {
            final String sql = "SELECT count() FROM t WHERE x <= " + LIMIT + " AND x >= " + SAME_LIMIT;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            // default callback has canReadAhead() == false, so test_latched_counter() is observed
            TestLatchedCounterFunctionFactory.reset(null);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                TestLatchedCounterFunctionFactory.reset(null);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSubqueriesThatDrawStayApart() throws Exception {
        run((engine, compiler, context) -> {
            final String draw = "(SELECT rnd_long(1, 1_000_000, 0) FROM d WHERE y = 5 AND test_latched_counter())";
            final String sql = "SELECT count() FROM t WHERE x > " + draw + " OR x < " + draw;
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            TestLatchedCounterFunctionFactory.reset(TestLatchedCounterFunctionFactory.Callback.READ_AHEAD);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                TestLatchedCounterFunctionFactory.reset(TestLatchedCounterFunctionFactory.Callback.READ_AHEAD);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2, TestLatchedCounterFunctionFactory.getCount());
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testChainedDiamondCtes() throws Exception {
        run((engine, compiler, context) -> {
            final StringBuilder joinCtes = new StringBuilder();
            joinCtes.append("WITH c0 AS (SELECT y FROM d WHERE y = 1)");
            for (int i = 1; i <= 8; i++) {
                joinCtes.append(", c").append(i)
                        .append(" AS (SELECT a.y FROM c").append(i - 1)
                        .append(" a JOIN c").append(i - 1).append(" b ON a.y = b.y)");
            }
            joinCtes.append(" SELECT count() c FROM c8");
            assertBatchExact(compiler, context, joinCtes.toString(), "c\n1\n");

            final StringBuilder scalarCtes = new StringBuilder();
            scalarCtes.append("WITH c0 AS (SELECT max(y) m FROM d)");
            for (int i = 1; i <= 8; i++) {
                scalarCtes.append(", c").append(i)
                        .append(" AS (SELECT (SELECT max(m) FROM c").append(i - 1)
                        .append(") + (SELECT max(m) FROM c").append(i - 1).append(") m FROM long_sequence(1))");
            }
            scalarCtes.append(" SELECT m FROM c8");
            assertBatchExact(compiler, context, scalarCtes.toString(), "m\n2304\n");

            final StringBuilder matDiamondCtes = new StringBuilder();
            matDiamondCtes.append("WITH c0 AS MATERIALIZED (SELECT max(y) m FROM d)");
            for (int i = 1; i <= 8; i++) {
                matDiamondCtes.append(", c").append(i)
                        .append(" AS MATERIALIZED (SELECT (SELECT max(m) FROM c").append(i - 1)
                        .append(") + (SELECT max(m) FROM c").append(i - 1).append(") m FROM long_sequence(1))");
            }
            matDiamondCtes.append(" SELECT m FROM c8");
            assertBatchExact(compiler, context, matDiamondCtes.toString(), "m\n2304\n");

            final StringBuilder unionDiamondCtes = new StringBuilder();
            unionDiamondCtes.append("WITH c0 AS (SELECT y FROM d WHERE y = 1)");
            for (int i = 1; i <= 8; i++) {
                unionDiamondCtes.append(", c").append(i)
                        .append(" AS (SELECT y FROM c").append(i - 1)
                        .append(" UNION ALL SELECT y FROM c").append(i - 1).append(")");
            }
            unionDiamondCtes.append(" SELECT count() c FROM c8");
            assertBatchExact(compiler, context, unionDiamondCtes.toString(), "c\n256\n");

            final StringBuilder filterCtes = new StringBuilder();
            filterCtes.append("WITH c0 AS (SELECT y FROM d)");
            for (int i = 1; i <= 8; i++) {
                filterCtes.append(", c").append(i)
                        .append(" AS (SELECT y FROM d WHERE y <= (SELECT max(y) FROM c").append(i - 1)
                        .append(") AND y >= (SELECT min(y) FROM c").append(i - 1).append("))");
            }
            filterCtes.append(" SELECT count() c FROM c8");
            assertBatchExact(compiler, context, filterCtes.toString(), "c\n9\n");
        });
    }

    @Test
    public void testDeepNestedScalarSubqueries() throws Exception {
        run((engine, compiler, context) -> {
            final int depth = 28;
            final StringBuilder sql = new StringBuilder();
            for (int i = 0; i < depth; i++) {
                sql.append("SELECT max(x) m FROM t WHERE x >= 1 AND x < (");
            }
            sql.append("SELECT max(x) m FROM t WHERE x >= 1");
            for (int i = 0; i < depth; i++) {
                sql.append(')');
            }
            assertBatchExact(compiler, context, sql.toString(), "m\n" + (100 - depth) + "\n");
        });
    }

    @Test
    public void testVolatileMaterializedCteEvaluatesOnce() throws Exception {
        run((engine, compiler, context) -> {
            final String topSql = """
                    WITH s AS MATERIALIZED (
                        SELECT x, rnd_int(1, 1_000_000_000, 0) r FROM t ORDER BY r LIMIT 10
                    )
                    SELECT count() c FROM s a JOIN s b ON a.x = b.x
                    """;
            assertBatchExact(compiler, context, topSql, "c\n10\n");

            final String distinctSql = """
                    WITH s AS MATERIALIZED (
                        SELECT DISTINCT x FROM t WHERE rnd_double() < 0.5
                    )
                    SELECT count() c FROM s a FULL JOIN s b ON a.x = b.x WHERE a.x IS NULL OR b.x IS NULL
                    """;
            assertBatchExact(compiler, context, distinctSql, "c\n0\n");
        });
    }

    private static void assertBatchExact(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            for (int pass = 0; pass < 2; pass++) {
                actual.clear();
                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                TestUtils.assertEquals(sql + " (pass " + pass + ")", expected, actual);
                cursor.toTop();
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that each execution on BATCH reads {@code reads} rows by {@code test_latched_counter()} and returns
     * {@code expected}.
     */
    private static void assertReads(SqlCompiler compiler, SqlExecutionContext context, String sql, int reads, String expected) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        TestLatchedCounterFunctionFactory.reset(TestLatchedCounterFunctionFactory.Callback.READ_AHEAD);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int round = 0; round < 3; round++) {
                TestLatchedCounterFunctionFactory.reset(TestLatchedCounterFunctionFactory.Callback.READ_AHEAD);
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (int pass = 0; pass < 2; pass++) {
                        actual.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        TestUtils.assertEquals(sql, expected, actual);
                        Assert.assertEquals(sql + ": round " + round + ", pass " + pass, reads, TestLatchedCounterFunctionFactory.getCount());
                        TestLatchedCounterFunctionFactory.reset(TestLatchedCounterFunctionFactory.Callback.READ_AHEAD);
                        cursor.toTop();
                    }
                }
            }
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
            context.setQueryEngine(previousEngine);
        }
    }

    private static void run(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("subqueries", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), (engine, compiler, context) -> {
            // the drivers of a few rows show what those of many do
            engine.getBatchTestHooks().setSmallDataShared(true);
            engine.execute("CREATE TABLE t AS (SELECT x, ('k' || (x % 5))::SYMBOL k, x::DOUBLE v FROM long_sequence(100))", context);
            engine.execute("CREATE TABLE u AS (SELECT x, ('k' || (x % 5))::SYMBOL k FROM long_sequence(80))", context);
            engine.execute("CREATE TABLE d AS (SELECT x y, x * 2 z FROM long_sequence(9))", context);
            engine.execute("CREATE TABLE e AS (SELECT x y, x * 2 z FROM long_sequence(9))", context);
            runnable.run(engine, compiler, context);
        }, configuration, LOG));
    }
}
