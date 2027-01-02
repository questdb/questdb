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

import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The table of operations of a plan: which of them the same threads run together, and on how many threads, which the
 * parallel hint limits.
 */
public class BatchExplainTest extends AbstractCairoTest {
    private static final String LIMIT_NOTE = "  - runs on one thread as parallel(1) says\n";
    // each query with the table of its plan on four workers, where each box holds the operations of one group of threads
    private static final String[][] PLANS = {
            {"SELECT a.k, sum(b.x) s FROM t a JOIN t b ON a.x = b.x WHERE a.k IN (SELECT k FROM t GROUP BY k HAVING sum(x) > 9) GROUP BY a.k ORDER BY s LIMIT 5", """
            ------------------------------------------------------------------
            |  Id | Seg | Operation                        | Table | Workers |
            ------------------------------------------------------------------
            |   0 | S0  | Top K                            |       |       1 |
            ------------------------------------------------------------------
            |   1 | S1  | └─Partial Group By               |       |       4 |
            |*  2 | S1  |   └─Hash Join                    |       |       4 |
            |*  3 | S1  |     ├─Hash Semi Join             |       |       4 |
            |   4 | S1  |     │ ├─Table Scan               | t     |       4 |
            ------------------------------------------------------------------
            |   5 | S2  |     │ └─Hash Build               |       |       4 |
            |   6 | S2  |     │   └─Projection             |       |       4 |
            |*  7 | S2  |     │     └─Filter               |       |       4 |
            |   8 | S2  |     │       └─Group By           |       |       4 |
            ------------------------------------------------------------------
            |   9 | S3  |     │         └─Partial Group By |       |       4 |
            |  10 | S3  |     │           └─Table Scan     | t     |       4 |
            ------------------------------------------------------------------
            |  11 | S4  |     └─Hash Build                 |       |       4 |
            |  12 | S4  |       └─Table Scan               | t     |       4 |
            ------------------------------------------------------------------
            """},
            // the drivers of the scan hand their rows to the query's thread
            {"SELECT k, x FROM t WHERE x > 5", """
            -----------------------------------------------
            | Id | Seg | Operation      | Table | Workers |
            -----------------------------------------------
            |  0 | S0  | Ordered Gather |       |       1 |
            -----------------------------------------------
            |* 1 | S1  | └─Table Scan   | t     |       4 |
            -----------------------------------------------
            """},
            // the drivers of the join take the rows of LIMIT, which one thread counts
            {"SELECT a.x, d.n FROM (SELECT k, x FROM t LIMIT 10) a JOIN d ON a.k = d.k", """
            -------------------------------------------------------
            | Id | Seg | Operation              | Table | Workers |
            -------------------------------------------------------
            |  0 | S0  | Ordered Gather         |       |       1 |
            -------------------------------------------------------
            |  1 | S1  | └─Projection           |       |       4 |
            |* 2 | S1  |   └─Hash Join          |       |       4 |
            -------------------------------------------------------
            |  3 | S2  |     ├─Limit            |       |       1 |
            |  4 | S2  |     │ └─Ordered Gather |       |       1 |
            -------------------------------------------------------
            |  5 | S3  |     │   └─Table Scan   | t     |       4 |
            -------------------------------------------------------
            |  6 | S4  |     └─Hash Build       |       |       4 |
            |  7 | S4  |       └─Table Scan     | d     |       4 |
            -------------------------------------------------------
            """},
            // the drivers read the branches of a UNION ALL one after another; those above a box go on below it
            {"SELECT k, count() FROM (SELECT k, x FROM t UNION ALL SELECT k, sum(x) FROM t GROUP BY k UNION ALL SELECT k, 1L FROM d) GROUP BY k", """
            -----------------------------------------------------------
            | Id | Seg | Operation                  | Table | Workers |
            -----------------------------------------------------------
            |  0 | S0  | Group By                   |       |       4 |
            -----------------------------------------------------------
            |  1 | S1  | └─Partial Group By         |       |       4 |
            |  2 | S1  |   └─Union All              |       |       4 |
            |  3 | S1  |     ├─Union All            |       |       4 |
            |  4 | S1  |     │ ├─Table Scan         | t     |       4 |
            |  5 | S1  |     │ └─Group By           |       |       4 |
            -----------------------------------------------------------
            |  6 | S2  |     │   └─Partial Group By |       |       4 |
            |  7 | S2  |     │     └─Table Scan     | t     |       4 |
            -----------------------------------------------------------
            |  8 | S1  |     └─Table Scan           | d     |       4 |
            -----------------------------------------------------------
            """},
            // a sub-query runs before the operation that reads its value
            {"SELECT count() FROM t WHERE k = (SELECT max(k) FROM d)", """
            -----------------------------------------------------------
            | Id | Seg | Operation                  | Table | Workers |
            -----------------------------------------------------------
            |  0 | S0  | Group By                   |       |       1 |
            -----------------------------------------------------------
            |  1 | S1  | └─Partial Group By         |       |       4 |
            |* 2 | S1  |   └─Table Scan             | t     |       4 |
            -----------------------------------------------------------
            |  3 | S2  |     └─Subquery #1          |       |       1 |
            |  4 | S2  |       └─Group By           |       |       1 |
            -----------------------------------------------------------
            |  5 | S3  |         └─Partial Group By |       |       4 |
            |  6 | S3  |           └─Table Scan     | d     |       4 |
            -----------------------------------------------------------
            """},
            // the groups that both sides read
            {"SELECT a.k, b.s FROM (SELECT k, sum(x) s FROM t GROUP BY k) a JOIN (SELECT k, sum(x) s FROM t GROUP BY k) b ON a.k = b.k", """
            -------------------------------------------------------------
            | Id | Seg | Operation                    | Table | Workers |
            -------------------------------------------------------------
            |  0 | S0  | Gather                       |       |       1 |
            -------------------------------------------------------------
            |  1 | S1  | └─Projection                 |       |       4 |
            |* 2 | S1  |   └─Hash Join                |       |       4 |
            |  3 | S1  |     ├─Projection             |       |       4 |
            |  4 | S1  |     │ └─Shared Result #1     |       |       4 |
            -------------------------------------------------------------
            |  5 | S2  |     │   └─Group By           |       |       4 |
            -------------------------------------------------------------
            |  6 | S3  |     │     └─Partial Group By |       |       4 |
            |  7 | S3  |     │       └─Table Scan     | t     |       4 |
            -------------------------------------------------------------
            |  8 | S4  |     └─Hash Build             |       |       4 |
            |  9 | S4  |       └─Shared Read #1       |       |       4 |
            -------------------------------------------------------------
            """},
            // the execution builds the input with fewer rows, so none has a step of its own for it
            {"SELECT count() FROM t JOIN d ON t.x > d.n", """
            ---------------------------------------------------
            | Id | Seg | Operation          | Table | Workers |
            ---------------------------------------------------
            |  0 | S0  | Group By           |       |       1 |
            ---------------------------------------------------
            |  1 | S1  | └─Partial Group By |       |       4 |
            |* 2 | S1  |   └─Filter         |       |       4 |
            |  3 | S1  |     └─Cross Join   |       |       4 |
            |  4 | S1  |       ├─Table Scan | t     |       4 |
            ---------------------------------------------------
            |  5 | S2  |       └─Table Scan | d     |       4 |
            ---------------------------------------------------
            """},
    };
    // each query with the table of its plan on one thread, whose hint the test adds
    private static final String[][] SERIAL_PLANS = {
            {"SELECT * FROM (SELECT t.k, sum(t.x) s FROM t JOIN d ON t.k = d.k GROUP BY t.k HAVING sum(t.x) > 3) ORDER BY s DESC LIMIT 5", """
            -----------------------------------------------
            | Id | Operation            | Table | Workers |
            -----------------------------------------------
            |  0 | Top K                |       |       1 |
            |* 1 | └─Filter             |       |       1 |
            |  2 |   └─Group By         |       |       1 |
            |* 3 |     └─Hash Join      |       |       1 |
            |  4 |       ├─Table Scan   | t     |       1 |
            |  5 |       └─Hash Build   |       |       1 |
            |  6 |         └─Table Scan | d     |       1 |
            -----------------------------------------------
            """},
            {"SELECT * FROM (SELECT DISTINCT k FROM t UNION ALL SELECT k FROM d WHERE k > (SELECT min(k) FROM t)) ORDER BY k", """
            -----------------------------------------------
            | Id | Operation            | Table | Workers |
            -----------------------------------------------
            |  0 | Sort                 |       |       1 |
            |  1 | └─Union All          |       |       1 |
            |  2 |   ├─Group By         |       |       1 |
            |  3 |   │ └─Table Scan     | t     |       1 |
            |* 4 |   └─Table Scan       | d     |       1 |
            |  5 |     └─Subquery #1    |       |       1 |
            |  6 |       └─Group By     |       |       1 |
            |  7 |         └─Table Scan | t     |       1 |
            -----------------------------------------------
            """},
            {"SELECT * FROM (SELECT a.k, b.s FROM (SELECT k, sum(x) s FROM t GROUP BY k) a JOIN (SELECT k, sum(x) s FROM t GROUP BY k) b ON a.k = b.k) ORDER BY k", """
            ---------------------------------------------------
            | Id | Operation                | Table | Workers |
            ---------------------------------------------------
            |  0 | Sort                     |       |       1 |
            |  1 | └─Projection             |       |       1 |
            |* 2 |   └─Hash Join            |       |       1 |
            |  3 |     ├─Projection         |       |       1 |
            |  4 |     │ └─Shared Result #1 |       |       1 |
            |  5 |     │   └─Group By       |       |       1 |
            |  6 |     │     └─Table Scan   | t     |       1 |
            |  7 |     └─Hash Build         |       |       1 |
            |  8 |       └─Shared Read #1   |       |       1 |
            ---------------------------------------------------
            """},
            {"SELECT * FROM (SELECT t.k, count() c FROM t JOIN d ON t.x > d.n GROUP BY t.k) ORDER BY k", """
            ---------------------------------------------
            | Id | Operation          | Table | Workers |
            ---------------------------------------------
            |  0 | Sort               |       |       1 |
            |  1 | └─Group By         |       |       1 |
            |* 2 |   └─Filter         |       |       1 |
            |  3 |     └─Cross Join   |       |       1 |
            |  4 |       ├─Table Scan | t     |       1 |
            |  5 |       └─Table Scan | d     |       1 |
            ---------------------------------------------
            """},
            {"SELECT k, x, row_number() OVER (PARTITION BY k ORDER BY x) r FROM t ORDER BY x", """
            --------------------------------------------
            | Id | Operation         | Table | Workers |
            --------------------------------------------
            |  0 | Sort              |       |       1 |
            |  1 | └─Projection      |       |       1 |
            |  2 |   └─Cached Window |       |       1 |
            |  3 |     └─Table Scan  | t     |       1 |
            --------------------------------------------
            """},
    };

    @After
    @Override
    public void tearDown() throws Exception {
        testMicrosClock = defaultMicrosecondClock;
        super.tearDown();
    }

    @Test
    public void testBoxesOfThreads() throws Exception {
        runOnWorkers(4, (pool, compiler, context) -> {
            for (String[] plan : PLANS) {
                TestUtils.assertEquals(plan[0], plan[1], operations(explain(compiler, context, plan[0])));
            }
        });
    }

    @Test
    public void testOneThreadRunsThePlanItself() throws Exception {
        makeDriversSlow();
        runOnWorkers(4, (pool, compiler, context) -> {
            for (int i = 0; i < SERIAL_PLANS.length; i++) {
                final String[] plan = SERIAL_PLANS[i];
                final String sql = "SELECT /*+ parallel(1) */" + plan[0].substring("SELECT".length());
                final String explained = explain(compiler, context, sql);
                TestUtils.assertEquals(sql, plan[1], operations(explained));
                // no stage repeats the reason
                Assert.assertTrue(explained, explained.contains(LIMIT_NOTE));
                Assert.assertFalse(explained, explained.contains("runs on one driver"));
                final String expected = expectedSerialPlanRows(i);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.assertEquals(sql, expected, rows(factory, context));
                    // a later execution keeps to the hint too
                    TestUtils.assertEquals(sql, expected, rows(factory, context));
                    Assert.assertEquals(sql, launches, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED));
                }
                // the same query without the hint runs on the workers
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals(sql, expected, rows(compiler, context, plan[0]));
                Assert.assertTrue(sql, pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
            }
        });
    }

    @Test
    public void testOneWorkerHelpsTheThreadOfTheQuery() throws Exception {
        // the steps are those of four workers, as two threads run them
        makeDriversSlow();
        runOnWorkers(1, (pool, compiler, context) -> {
            for (String[] plan : PLANS) {
                TestUtils.assertEquals(plan[0], plan[1].replace(" 4 |\n", " 1 |\n"), operations(explain(compiler, context, plan[0])));
            }
            for (int i = 0; i < SERIAL_PLANS.length; i++) {
                final String[] plan = SERIAL_PLANS[i];
                final String expected = expectedSerialPlanRows(i);
                final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                TestUtils.assertEquals(plan[0], expected, rows(compiler, context, plan[0]));
                Assert.assertTrue(plan[0], pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
            }
        });
    }

    @Test
    public void testParallelHintLimitsTheThreads() throws Exception {
        runOnWorkers(4, (pool, compiler, context) -> {
            final String query = " k, sum(x) s FROM t WHERE x > (SELECT min(n) FROM d) GROUP BY k ORDER BY k";
            final String expected = """
                    k\ts
                    0\t20010000
                    1\t19991999
                    2\t19994000
                    3\t19996000
                    4\t19998000
                    5\t20000000
                    6\t20002000
                    7\t20004000
                    8\t20006000
                    9\t20008000
                    """;
            // the hint, and the workers that help the statement
            final int[][] limits = {{2, 2}, {3, 3}, {4, 4}, {5, 4}, {Integer.MAX_VALUE, 4}};
            for (int[] limit : limits) {
                final String sql = "SELECT /*+ parallel(" + limit[0] + ") */" + query;
                final String explained = explain(compiler, context, sql);
                // both the query and its sub-query
                Assert.assertEquals(explained, 2, explained.lines().filter(line -> line.contains("Table Scan") && line.endsWith(" " + limit[1] + " |")).count());
                Assert.assertFalse(explained, explained.contains("parallel("));
                TestUtils.assertEquals(sql, expected, rows(compiler, context, sql));
            }
        });
    }

    @Test
    public void testParallelMergeUnionAllPlans() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(4, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ma AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, (x % 10)::INT k, x v FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE mb AS (SELECT timestamp_sequence('2024-01-01T00:00:00.5', 1_000_000) ts, (x % 10)::INT k, x v FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE mc AS (SELECT timestamp_sequence('2024-01-01', 2_000_000) ts, x price FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY", context);

            // Parallel ordered UNION ALL (ASC & DESC): Workers = 4 with range-merge note
            for (String dir : new String[]{"ASC", "DESC"}) {
                final String sql = "SELECT ts, k, v FROM ma UNION ALL SELECT ts, k, v FROM mb ORDER BY ts " + dir;
                final String plan = explain(compiler, context, sql);
                TestUtils.assertEquals(sql, """
                        --------------------------------------------------
                        | Id | Seg | Operation         | Table | Workers |
                        --------------------------------------------------
                        |  0 | S0  | Ordered Gather    |       |       1 |
                        --------------------------------------------------
                        |  1 | S1  | └─Merge Union All |       |       4 |
                        |  2 | S1  |   ├─Table Scan    | ma    |       4 |
                        |  3 | S1  |   └─Table Scan    | mb    |       4 |
                        --------------------------------------------------
                        """, operations(plan));
                TestUtils.assertContains(plan, "merges time ranges in parallel");
            }

            // Brief LIMIT -> streaming 1-driver Merge Union All with serial note
            final String briefSql = "SELECT ts, k, v FROM ma UNION ALL SELECT ts, k, v FROM mb ORDER BY ts LIMIT 10";
            final String briefPlan = explain(compiler, context, briefSql);
            TestUtils.assertContains(briefPlan, "streams rows for a small LIMIT");
            Assert.assertFalse(briefPlan, briefPlan.contains("merges time ranges in parallel"));
            Assert.assertTrue(briefPlan, briefPlan.lines().anyMatch(l -> l.contains("Merge Union All") && l.endsWith(" 1 |")));

            // PARALLEL(1) -> single-box direct Merge Union All, 0 Gather, limit note only
            final String serialSql = "SELECT /*+ parallel(1) */ ts, k, v FROM (SELECT ts, k, v FROM ma UNION ALL SELECT ts, k, v FROM mb ORDER BY ts)";
            final String serialPlan = explain(compiler, context, serialSql);
            Assert.assertFalse(serialPlan, serialPlan.contains("Gather"));
            Assert.assertFalse(serialPlan, serialPlan.contains("merges time ranges in parallel"));
            TestUtils.assertContains(serialPlan, LIMIT_NOTE);

            // Downstream SAMPLE BY and ASOF JOIN fuse directly over Merge Union All (0 intermediate Ordered Gather)
            final String fusedSample = explain(compiler, context,
                    "SELECT ts, count() FROM (SELECT ts, v FROM ma UNION ALL SELECT ts, v FROM mb ORDER BY ts) SAMPLE BY 1h");
            TestUtils.assertContains(fusedSample, "merges time ranges in parallel");
            TestUtils.assertEquals("""
                    ----------------------------------------------------
                    | Id | Seg | Operation           | Table | Workers |
                    ----------------------------------------------------
                    |  0 | S0  | Ordered Gather      |       |       1 |
                    ----------------------------------------------------
                    |  1 | S1  | └─Sample By         |       |       4 |
                    |  2 | S1  |   └─Merge Union All |       |       4 |
                    |  3 | S1  |     ├─Table Scan    | ma    |       4 |
                    |  4 | S1  |     └─Table Scan    | mb    |       4 |
                    ----------------------------------------------------
                    """, operations(fusedSample));

            final String fusedAsof = explain(compiler, context,
                    "SELECT u.ts, u.v, mc.price FROM (SELECT ts, v FROM ma UNION ALL SELECT ts, v FROM mb ORDER BY ts) u ASOF JOIN mc");
            TestUtils.assertContains(fusedAsof, "merges time ranges in parallel");
            // Only the final result Ordered Gather above Projection/Asof Join is allowed; none between Asof Join and Merge Union All
            final String fusedOps = operations(fusedAsof);
            Assert.assertEquals(fusedOps, 1, fusedOps.lines().filter(l -> l.contains("Ordered Gather")).count());
        }, configuration, LOG));
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        final StringSink sink = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, sink);
        return sink.toString();
    }

    /**
     * The table of operations of {@code plan}, without what follows it.
     */
    private static String operations(String plan) {
        final String table = plan.substring(plan.indexOf("--"));
        return table.substring(0, table.indexOf("\n\n") + 1);
    }

    /**
     * Has a millisecond pass between two looks at the clock: the thread of the query, which begins alone where the rows are few,
     * has the workers help it.
     */
    private static void makeDriversSlow() {
        final AtomicLong micros = new AtomicLong();
        testMicrosClock = () -> micros.addAndGet(1_000);
    }

    private static String expectedSerialPlanRows(int index) {
        return switch (index) {
            case 0 -> """
                    k\ts
                    8\t20006000
                    7\t20004000
                    6\t20002000
                    5\t20000000
                    4\t19998000
                    """;
            case 1 -> """
                    k
                    0
                    1
                    1
                    2
                    2
                    3
                    3
                    4
                    4
                    5
                    5
                    6
                    6
                    7
                    7
                    8
                    8
                    9
                    """;
            case 2 -> """
                    k\ts
                    0\t20010000
                    1\t19992000
                    2\t19994000
                    3\t19996000
                    4\t19998000
                    5\t20000000
                    6\t20002000
                    7\t20004000
                    8\t20006000
                    9\t20008000
                    """;
            case 3 -> """
                    k\tc
                    0\t16000
                    1\t15992
                    2\t15993
                    3\t15994
                    4\t15995
                    5\t15996
                    6\t15997
                    7\t15998
                    8\t15999
                    9\t16000
                    """;
            case 4 -> {
                final StringSink sink = new StringSink();
                sink.put("k\tx\tr\n");
                for (int x = 1; x <= 20_000; x++) {
                    sink.put(x % 10).put('\t').put(x).put('\t').put((x - 1) / 10 + 1).put('\n');
                }
                yield sink.toString();
            }
            default -> throw new AssertionError("unexpected plan index: " + index);
        };
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }

    private static String rows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        }
    }

    private void runOnWorkers(int workers, Check check) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool(workers, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x FROM long_sequence(20_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT x::INT k, x n FROM long_sequence(8))", context);
            // Share morsels across drivers even in explicit I/O read mode (where MORSEL_ROW_LIMIT is 122_880).
            engine.getBatchTestHooks().setSmallDataShared(true);
            try {
                check.run(pool, compiler, context);
            } finally {
                engine.getBatchTestHooks().setSmallDataShared(false);
            }
        }, configuration, LOG));
    }

    private interface Check {
        void run(TestWorkerPool pool, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
