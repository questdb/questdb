/*******************************************************************************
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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class PercentileDiscDoubleGroupByFunctionFactoryTest extends AbstractCairoTest {

    private static final String txDdl = """
            CREATE TABLE tx_traffic (timestamp TIMESTAMP, value DOUBLE);
            """;

    private static final String txDml = """
            INSERT INTO tx_traffic (timestamp, value) VALUES
            ('2022-05-02T14:51:28Z', '10.978'),
            ('2022-05-02T14:51:58Z', '85.063'),
            ('2022-05-02T14:52:28Z', '148.83'),
            ('2022-05-02T14:52:58Z', '135.881'),
            ('2022-05-02T14:53:28Z', '47.674'),
            ('2022-05-02T14:53:58Z', '61.336'),
            ('2022-05-02T14:54:28Z', '9.651'),
            ('2022-05-02T14:54:58Z', '63.451'),
            ('2022-05-02T14:55:28Z', '8.618'),
            ('2022-05-02T14:55:58Z', '61.774'),
            ('2022-05-02T14:56:28Z', '8.1'),
            ('2022-05-02T14:56:58Z', '177.434'),
            ('2022-05-02T14:57:28Z', '12.955'),
            ('2022-05-02T14:57:58Z', '62.164'),
            ('2022-05-02T14:58:28Z', '161.288'),
            ('2022-05-02T14:58:58Z', '63.363'),
            ('2022-05-02T14:59:28Z', '10.228'),
            ('2022-05-02T14:59:58Z', '60.801'),
            ('2022-05-02T15:00:28Z', '14.053'),
            ('2022-05-02T15:00:58Z', '200.455'),
            ('2022-05-02T15:01:28Z', '406.977'),
            ('2022-05-02T15:01:58Z', '849.035'),
            ('2022-05-02T15:02:28Z', '14.674'),
            ('2022-05-02T15:02:58Z', '126.668'),
            ('2022-05-02T15:03:28Z', '217.782'),
            ('2022-05-02T15:03:58Z', '66.75'),
            ('2022-05-02T15:04:28Z', '39.856'),
            ('2022-05-02T15:04:58Z', '289.615'),
            ('2022-05-02T15:05:28Z', '182.917'),
            ('2022-05-02T15:05:58Z', '219.222'),
            ('2022-05-02T15:06:28Z', '125.86'),
            ('2022-05-02T15:06:58Z', '87.316'),
            ('2022-05-02T15:07:28Z', '191.085'),
            ('2022-05-02T15:07:58Z', '242.04'),
            ('2022-05-02T15:08:28Z', '224.195'),
            ('2022-05-02T15:08:58Z', '240.752'),
            ('2022-05-02T15:09:28Z', '70.349'),
            ('2022-05-02T15:09:58Z', '177.227'),
            ('2022-05-02T15:10:28Z', '184.439'),
            ('2022-05-02T15:10:58Z', '118.329'),
            ('2022-05-02T15:11:28Z', '8.316'),
            ('2022-05-02T15:11:58Z', '63.863'),
            ('2022-05-02T15:12:28Z', '13.639'),
            ('2022-05-02T15:12:58Z', '60.102'),
            ('2022-05-02T15:13:28Z', '47.509'),
            ('2022-05-02T15:13:58Z', '62.541'),
            ('2022-05-02T15:14:28Z', '11.976'),
            ('2022-05-02T15:14:58Z', '59.689'),
            ('2022-05-02T15:15:28Z', '8.939'),
            ('2022-05-02T15:15:58Z', '65.81');
            """;

    @Test
    public void test0thPercentileDoubleValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertQuery("SELECT percentile_disc(x, 0) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n1.0\n");
        });
    }

    @Test
    public void test100thPercentileDoubleValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertQuery("SELECT percentile_disc(x, 1.0) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n100.0\n");
        });
    }

    @Test
    public void test50thPercentileDoubleValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n50.0\n");
        });
    }

    @Test
    public void test50thPercentileFloatValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS FLOAT) x FROM long_sequence(100))");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n50.0\n");
        });
    }

    // test increasing level of precision
    @Test
    public void test50thPercentileWithPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(1000))");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n500.0\n");
        });
    }

    @Test
    public void testInvalidPercentile1() throws Exception {
        assertException(
                "SELECT percentile_disc(x::DOUBLE, 1.1) FROM long_sequence(1)",
                34,
                "invalid percentile"
        );
    }

    @Test
    public void testInvalidPercentile2() throws Exception {
        assertException(
                "SELECT percentile_disc(x::DOUBLE, -1.1) FROM long_sequence(1)",
                34,
                "invalid percentile"
        );
    }

    @Test
    public void testMatchesCumeDist() throws Exception {
        // percentile_disc(p) is the first value whose cume_dist() reaches p. Each group holds
        // 100 values with duplicates, so p * 100 lands on a whole number for p = 0.07, 0.14,
        // 0.28, 0.55 and 0.56, where the double product rounds up past it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT (x * 7_919 % 101)::DOUBLE x, x % 7 k FROM long_sequence(700))");
            final StringSink expected = new StringSink();
            for (String p : new String[]{"0.0", "0.001", "0.01", "0.07", "0.1", "0.14", "0.28", "0.333", "0.5", "0.55", "0.56", "0.667", "0.9", "0.99", "1.0"}) {
                expected.clear();
                printSql(
                        "SELECT k, min(x) percentile_disc " +
                                "FROM (SELECT k, x, cume_dist() OVER (PARTITION BY k ORDER BY x) cd FROM test) " +
                                "WHERE cd >= " + p + " ORDER BY k",
                        expected
                );
                assertQuery("SELECT k, percentile_disc(x, " + p + ") FROM test ORDER BY k")
                        .noLeakCheck()
                        .expectSize()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testNegativePercentile() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertExceptionNoLeakCheck(
                    "SELECT percentile_disc(x, -0.5) FROM test",
                    26,
                    "invalid percentile [expected=range(0.0, 1.0), actual=-0.5]"
            );
            assertExceptionNoLeakCheck(
                    "SELECT percentile_disc(x, -1.0) FROM test",
                    26,
                    "invalid percentile [expected=range(0.0, 1.0), actual=-1.0]"
            );
        });
    }

    @Test
    public void testNegativeZeroPercentile() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertQuery("SELECT percentile_disc(x, -0.0) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n1.0\n");
        });
    }

    @Test
    public void testPercentileAtWholeNumberProduct() throws Exception {
        // 0.07 * 100 evaluates to 7.000000000000001; the 7th value's cumulative distribution,
        // 7 / 100, already reaches 0.07, so the result is 7, not 8
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT cast(x AS DOUBLE) x FROM long_sequence(100))");
            assertQuery(
                    "SELECT percentile_disc(x, 0.07) p07, percentile_disc(x, 0.14) p14, percentile_disc(x, 0.28) p28, " +
                            "percentile_disc(x, 0.55) p55, percentile_disc(x, 0.56) p56 FROM test"
            )
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            p07\tp14\tp28\tp55\tp56
                            7.0\t14.0\t28.0\t55.0\t56.0
                            """);
        });
    }

    @Test
    public void testNegativeValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (1.0), (-1.0)");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_disc
                            -1.0
                            """);
        });
    }

    @Test
    public void testNonConstantPercentile() throws Exception {
        // getDouble() evaluates the percentile against the GROUP BY output record, which holds
        // no input columns, so a percentile that varies per row has no meaningful value
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE, p DOUBLE)");
            assertQuery("SELECT percentile_disc(x, p) FROM test")
                    .noLeakCheck()
                    .fails(26, "percentile must be a constant or runtime constant");
            assertQuery("SELECT percentile_disc(x, x / 100) FROM test")
                    .noLeakCheck()
                    .fails(28, "percentile must be a constant or runtime constant");
            assertQuery("SELECT quantile_disc(x, p) FROM test")
                    .noLeakCheck()
                    .fails(24, "percentile must be a constant or runtime constant");
        });
    }

    @Test
    public void testPercentileAllNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x LONG)");
            execute("INSERT INTO test VALUES (null), (null), (null)");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_disc
                            null
                            """);
        });
    }

    @Test
    public void testPercentileAllSameValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT 5.0 x FROM long_sequence(100))");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n5.0\n");
        });
    }

    @Test
    public void testPercentileDiscGroupBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x % 2 AS category, cast(x AS DOUBLE) AS value FROM long_sequence(10)" +
                    ")");
            assertQuery("SELECT category, percentile_disc(value, 0.5) FROM test GROUP BY category ORDER BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_disc
                            0\t6.0
                            1\t5.0
                            """);
        });
    }

    @Test
    public void testPercentileDiscGroupByMultipleGroups() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x % 3 AS category, cast(x AS DOUBLE) AS value FROM long_sequence(12)" +
                    ")");
            // cat=0: 3, 6, 9, 12 → 50th percentile index = ceil(4*0.5)-1 = 1 → 6.0
            // cat=1: 1, 4, 7, 10 → 50th percentile index = ceil(4*0.5)-1 = 1 → 4.0
            // cat=2: 2, 5, 8, 11 → 50th percentile index = ceil(4*0.5)-1 = 1 → 5.0
            assertQuery("SELECT category, percentile_disc(value, 0.5) FROM test GROUP BY category ORDER BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_disc
                            0\t6.0
                            1\t4.0
                            2\t5.0
                            """);
        });
    }

    @Test
    public void testPercentileDiscGroupByWithNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (" +
                    "SELECT x % 2 AS category, " +
                    "CASE WHEN x % 4 = 0 THEN null ELSE cast(x AS DOUBLE) END AS value " +
                    "FROM long_sequence(10)" +
                    ")");
            // cat=0: 2, null, 6, null, 10 → non-null: 2, 6, 10 (3 values) → 50th: ceil(3*0.5)-1 = 1 → 6.0
            // cat=1: 1, 3, 5, 7, 9 (5 values) → 50th: ceil(5*0.5)-1 = 2 → 5.0
            assertQuery("SELECT category, percentile_disc(value, 0.5) FROM test GROUP BY category ORDER BY category")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            category\tpercentile_disc
                            0\t6.0
                            1\t5.0
                            """);
        });
    }

    @Test
    public void testParallelGroupBy() throws Exception {
        // Small page frames spread the rows over 40 frames and only every tenth frame holds values,
        // so the workers regularly hand merge() an empty partial result on either side.
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
            final WorkerPool pool = new TestWorkerPool(4, workerPoolMode);
            final String batchGroupOp = workerPoolMode == WorkerPoolMode.FIBER_HOST ? "Partial Group By" : "Group By";
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                engine.execute("""
                        CREATE TABLE tab AS (
                            SELECT CASE WHEN ((x - 1) / 100) % 10 = 0 THEN x::DOUBLE END v, (x % 4)::INT k
                            FROM long_sequence(4_000)
                        )""", sqlExecutionContext);
                assertQuery("SELECT percentile_disc(v, 0.25) p25, percentile_disc(v, 0.5) p50, percentile_disc(v, 0.75) p75 FROM tab")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Async Group By workers: 4")
                        .withBatchPlanContaining(batchGroupOp, "values: [percentile_disc(v, 0.25) AS p25, percentile_disc(v, 0.5) AS p50, percentile_disc(v, 0.75) AS p75]")
                        .returns("""
                                p25\tp50\tp75
                                100.0\t1100.0\t2100.0
                                """);
                assertQuery("SELECT k, percentile_disc(v, 0.25) p25, percentile_disc(v, 0.5) p50, percentile_disc(v, 0.75) p75 FROM tab ORDER BY k")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Async Group By workers: 4")
                        .withBatchPlanContaining(batchGroupOp, "keys: [k]", "values: [percentile_disc(v, 0.25) AS p25, percentile_disc(v, 0.5) AS p50, percentile_disc(v, 0.75) AS p75]")
                        .returns("""
                                k\tp25\tp50\tp75
                                0\t100.0\t1100.0\t2100.0
                                1\t97.0\t1097.0\t2097.0
                                2\t98.0\t1098.0\t2098.0
                                3\t99.0\t1099.0\t2099.0
                                """);
            }, configuration, LOG);
        });
    }

    @Test
    public void testParallelGroupByPercentileFromSubquery() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
            final WorkerPool pool = new TestWorkerPool(4, workerPoolMode);
            final String batchGroupOp = workerPoolMode == WorkerPoolMode.FIBER_HOST ? "Partial Group By" : "Group By";
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                engine.execute("CREATE TABLE t AS (SELECT x lx, x::DOUBLE dx, (x % 4)::INT s FROM long_sequence(4_000))", sqlExecutionContext);
                engine.execute("CREATE TABLE t2 (k INT, y INT)", sqlExecutionContext);
                engine.execute("INSERT INTO t2 VALUES (1, 300), (2, 100)", sqlExecutionContext);
                assertQuery("SELECT s, percentile_disc(dx, CASE WHEN (SELECT max(y) > 200 FROM t2 WHERE k = 1) THEN 0.9 ELSE 0.1 END) p FROM t GROUP BY s ORDER BY s")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .withPlanContaining("Async Group By workers: 4", "Frame forward scan on: t2 [state-shared],0.9,0.1")
                        .withBatchPlanContaining(batchGroupOp, "Subquery #1", "percentile_disc(dx, case((subquery #1), 0.9, 0.1)) AS p")
                        .returns("""
                                s\tp
                                0\t3600.0
                                1\t3597.0
                                2\t3598.0
                                3\t3599.0
                                """);
            }, configuration, LOG);
        });
    }

    @Test
    public void testParallelWindowJoinPercentileFromSubquery() throws Exception {
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                engine.execute("CREATE TABLE m AS (SELECT (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                engine.execute("CREATE TABLE w AS (SELECT (x * 500_000)::TIMESTAMP ts, x::DOUBLE v FROM long_sequence(8)) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                engine.execute("CREATE TABLE t2 (k INT, y INT)", sqlExecutionContext);
                engine.execute("INSERT INTO t2 VALUES (1, 300), (2, 100)", sqlExecutionContext);
                assertQuery("""
                        SELECT m.ts, percentile_disc(w.v, CASE WHEN (SELECT max(y) > 200 FROM t2 WHERE k = 1) THEN 0.9 ELSE 0.1 END) p
                        FROM m
                        WINDOW JOIN w RANGE BETWEEN 1 SECOND PRECEDING AND 1 SECOND FOLLOWING
                        """)
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .noRandomAccess()
                        .timestamp("ts")
                        .withPlanContaining("Async Window Join workers: 4")
                        .withBatchPlanContaining("Window Join", "Subquery #1", "percentile_disc(v, case((subquery #1), 0.9, 0.1)) AS p")
                        .returns("""
                                ts\tp
                                1970-01-01T00:00:01.000000Z\t4.0
                                1970-01-01T00:00:02.000000Z\t6.0
                                1970-01-01T00:00:03.000000Z\t8.0
                                """);
            }, configuration, LOG);
        });
    }

    @Test
    public void testPercentileEmptyTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_disc
                            null
                            """);
        });
    }

    @Test(timeout = 120_000)
    public void testPercentileOrganPipeLarge() throws Exception {
        // Rise-then-fall stored order, each of 0..1_999_999 twice. A median-of-first-middle-last
        // pivot without a depth limit made selection O(n^2) on this shape: many minutes per query.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT (CASE WHEN x <= 2_000_000 THEN x - 1 ELSE 4_000_000 - x END)::DOUBLE v,
                        (CASE WHEN x <= 2_000_000 THEN x - 1 ELSE 4_000_000 - x END)::LONG lv
                        FROM long_sequence(4_000_000)
                    )""");
            assertQuery("""
                    SELECT percentile_disc(v, 0.5) pd, percentile_cont(v, 0.5) pc, percentile_disc(lv, 0.5) pl,
                    percentile_cont(v, ARRAY[0.1, 0.5, 0.9]) pa
                    FROM t
                    """)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            pd\tpc\tpl\tpa
                            999999.0\t999999.5\t999999\t[199999.90000000002,999999.5,1799999.1]
                            """);
        });
    }

    @Test(timeout = 120_000)
    public void testPercentileOrganPipeLargeParallel() throws Exception {
        // merge() concatenates the per-worker lists, so selection sees a different order than
        // the stored one; results must not depend on it
        assertMemoryLeak(() -> {
            final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
            final WorkerPool pool = new TestWorkerPool(4, workerPoolMode);
            final String batchGroupOp = workerPoolMode == WorkerPoolMode.FIBER_HOST ? "Partial Group By" : "Group By";
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                engine.execute("""
                        CREATE TABLE t AS (
                            SELECT (CASE WHEN x <= 2_000_000 THEN x - 1 ELSE 4_000_000 - x END)::DOUBLE v,
                            (CASE WHEN x <= 2_000_000 THEN x - 1 ELSE 4_000_000 - x END)::LONG lv
                            FROM long_sequence(4_000_000)
                        )""", sqlExecutionContext);
                assertQuery("""
                        SELECT percentile_disc(v, 0.5) pd, percentile_cont(v, 0.5) pc, percentile_disc(lv, 0.5) pl,
                        percentile_cont(v, ARRAY[0.1, 0.5, 0.9]) pa
                        FROM t
                        """)
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("Async Group By workers: 4")
                        .withBatchPlanContaining(batchGroupOp, "percentile_disc(v, 0.5) AS pd", "percentile_cont(v, array(0.1, 0.5, 0.9)) AS pa")
                        .returns("""
                                pd\tpc\tpl\tpa
                                999999.0\t999999.5\t999999\t[199999.90000000002,999999.5,1799999.1]
                                """);
            }, configuration, LOG);
        });
    }

    @Test
    public void testPercentileOrganPipeWithNulls() throws Exception {
        // NULLs interleaved with rise-then-fall values never reach selection; the 'n' group
        // holds only NULLs and still returns NULL
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT (CASE WHEN x % 5 = 0 THEN 'n' ELSE 's' END)::SYMBOL k,
                        (CASE WHEN x % 5 = 0 OR x % 7 = 0 THEN NULL WHEN x <= 500_000 THEN x - 1 ELSE 1_000_000 - x END)::DOUBLE v,
                        (CASE WHEN x % 5 = 0 OR x % 7 = 0 THEN NULL WHEN x <= 500_000 THEN x - 1 ELSE 1_000_000 - x END)::LONG lv
                        FROM long_sequence(1_000_000)
                    )""");
            assertQuery("""
                    SELECT k, percentile_disc(v, 0.5) pd, percentile_cont(v, 0.5) pc, percentile_disc(lv, 0.5) pl,
                    percentile_cont(v, ARRAY[0.1, 0.5, 0.9]) pa
                    FROM t
                    ORDER BY k
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tpd\tpc\tpl\tpa
                            n\tnull\tnull\tnull\tnull
                            s\t250000.0\t250000.5\t250000\t[49999.600000000006,250000.5,449998.70000000007]
                            """);
        });
    }

    @Test
    public void testPercentileSomeNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (x DOUBLE)");
            execute("INSERT INTO test VALUES (1.0), (null), (null), (null)");
            assertQuery("SELECT percentile_disc(x, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_disc
                            1.0
                            """);
        });
    }

    @Test
    public void testPercentileWithNullLiteralValue() throws Exception {
        // A NULL literal matches the DOUBLE and LONG overloads at the same distance.
        // function_list.txt pins the DOUBLE overload first, so the result type does
        // not depend on the order in which the classpath scan finds the factories.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x FROM long_sequence(10))");
            assertQuery("SELECT percentile_disc(NULL, 0.5), quantile_disc(NULL, 0.5) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .columnType(0, ColumnType.DOUBLE)
                    .columnType(1, ColumnType.DOUBLE)
                    .returns("""
                            percentile_disc\tquantile_disc
                            null\tnull
                            """);
        });
    }

    @Test
    public void testPercentileWithPercentileBindVariable() throws Exception {
        // 0.07 * 100 rounds up to 7.000000000000001; the 7th value is still the answer
        bindVariableService.setDouble(0, 0.07);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x FROM long_sequence(100))");
            assertQuery("SELECT percentile_disc(x, $1) FROM test")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("percentile_disc\n7.0\n");
        });
    }

    @Test
    public void testPercentileWithUntypedBindVariable() throws Exception {
        // An untyped percentile bind variable matches the DOUBLE and DOUBLE[] overloads
        // at the same distance. function_list.txt pins the DOUBLE overload first, so the
        // compiler types the bind variable as DOUBLE rather than DOUBLE[].
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::DOUBLE x FROM long_sequence(10))");
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("SELECT percentile_disc(x, $1), quantile_disc(x, $2) FROM test")) {
                Assert.assertEquals(ColumnType.DOUBLE, bindVariableService.getFunction(0).getType());
                Assert.assertEquals(ColumnType.DOUBLE, bindVariableService.getFunction(1).getType());
                bindVariableService.setDouble(0, 0.5);
                bindVariableService.setDouble(1, 0.9);
                assertFactory(factory)
                        .withContext(sqlExecutionContext)
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                percentile_disc\tquantile_disc
                                5.0\t9.0
                                """);
            }
        });
    }

    @Test
    public void testEmptyGroupSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test AS (SELECT x::double AS val, timestamp_sequence('2024-01-01T00:00:00', 3600000000L) ts FROM long_sequence(5)) TIMESTAMP(ts)");
            assertQuery("SELECT ts, percentile_disc(val, 0.5) FROM test SAMPLE BY 1h")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tpercentile_disc\n" +
                            "2024-01-01T00:00:00.000000Z\t1.0\n" +
                            "2024-01-01T01:00:00.000000Z\t2.0\n" +
                            "2024-01-01T02:00:00.000000Z\t3.0\n" +
                            "2024-01-01T03:00:00.000000Z\t4.0\n" +
                            "2024-01-01T04:00:00.000000Z\t5.0\n");
        });
    }

    @Test
    public void testSampleByFill() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('a', 3.0, '2024-01-01T00:20:00.000000Z'),
                    ('b', 10.0, '2024-01-01T00:40:00.000000Z'),
                    ('a', 5.0, '2024-01-01T03:00:00.000000Z'),
                    ('b', null, '2024-01-01T03:30:00.000000Z'),
                    ('c', 7.0, '2024-01-01T03:45:00.000000Z')
                    """);
            assertQuery("SELECT ts, percentile_disc(v, 0.5) p FROM t SAMPLE BY 1h FILL(NULL)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tp
                            2024-01-01T00:00:00.000000Z\t3.0
                            2024-01-01T01:00:00.000000Z\tnull
                            2024-01-01T02:00:00.000000Z\tnull
                            2024-01-01T03:00:00.000000Z\t5.0
                            """);
            assertQuery("SELECT ts, percentile_disc(v, 0.5) p FROM t SAMPLE BY 1h FILL(PREV)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tp
                            2024-01-01T00:00:00.000000Z\t3.0
                            2024-01-01T01:00:00.000000Z\t3.0
                            2024-01-01T02:00:00.000000Z\t3.0
                            2024-01-01T03:00:00.000000Z\t5.0
                            """);
            assertQuery("SELECT ts, percentile_disc(v, 0.5) p FROM t SAMPLE BY 1h FILL(42)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tp
                            2024-01-01T00:00:00.000000Z\t3.0
                            2024-01-01T01:00:00.000000Z\t42.0
                            2024-01-01T02:00:00.000000Z\t42.0
                            2024-01-01T03:00:00.000000Z\t5.0
                            """);
            // ALIGN TO FIRST OBSERVATION runs the keyed fill cursors, which seed every key with setNull():
            // 'c' has no value until 03:00 and must stay null rather than borrow another key's list
            assertQuery("SELECT ts, k, percentile_disc(v, 0.5) p FROM t SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tp
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:00.000000Z\tb\t10.0
                            2024-01-01T00:00:00.000000Z\tc\tnull
                            2024-01-01T01:00:00.000000Z\ta\t1.0
                            2024-01-01T01:00:00.000000Z\tb\t10.0
                            2024-01-01T01:00:00.000000Z\tc\tnull
                            2024-01-01T02:00:00.000000Z\ta\t1.0
                            2024-01-01T02:00:00.000000Z\tb\t10.0
                            2024-01-01T02:00:00.000000Z\tc\tnull
                            2024-01-01T03:00:00.000000Z\ta\t5.0
                            2024-01-01T03:00:00.000000Z\tb\tnull
                            2024-01-01T03:00:00.000000Z\tc\t7.0
                            """);
            assertQuery("SELECT ts, k, percentile_disc(v, 0.5) p FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tp
                            2024-01-01T00:00:00.000000Z\ta\t1.0
                            2024-01-01T00:00:00.000000Z\tb\t10.0
                            2024-01-01T00:00:00.000000Z\tc\tnull
                            2024-01-01T01:00:00.000000Z\ta\tnull
                            2024-01-01T01:00:00.000000Z\tb\tnull
                            2024-01-01T01:00:00.000000Z\tc\tnull
                            2024-01-01T02:00:00.000000Z\ta\tnull
                            2024-01-01T02:00:00.000000Z\tb\tnull
                            2024-01-01T02:00:00.000000Z\tc\tnull
                            2024-01-01T03:00:00.000000Z\ta\t5.0
                            2024-01-01T03:00:00.000000Z\tb\tnull
                            2024-01-01T03:00:00.000000Z\tc\t7.0
                            """);
        });
    }

    @Test
    public void testSampleByFillLinearNotSupported() throws Exception {
        // the list pointer in the map value cannot hold an interpolated value
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT ts, percentile_disc(v, 0.5) FROM t SAMPLE BY 1h FILL(LINEAR)";
            assertExceptionNoLeakCheck(sql, sql.indexOf("LINEAR"), "support for LINEAR fill is not yet implemented");
            final String sqlAligned = "SELECT ts, percentile_disc(v, 0.5) FROM t SAMPLE BY 1h FILL(LINEAR) ALIGN TO FIRST OBSERVATION";
            assertExceptionNoLeakCheck(sqlAligned, sqlAligned.indexOf("LINEAR"), "support for LINEAR fill is not yet implemented");
        });
    }

    @Test
    public void testWithKnownData() throws Exception {
        assertMemoryLeak(() -> {
            execute(txDdl);
            execute(txDml);
            assertQuery("SELECT percentile_disc(value, 0.95) FROM tx_traffic")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            percentile_disc
                            289.615
                            """);
        });
    }
}
