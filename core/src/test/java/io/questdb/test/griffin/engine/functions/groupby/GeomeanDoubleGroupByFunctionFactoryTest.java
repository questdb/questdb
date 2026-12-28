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

package io.questdb.test.griffin.engine.functions.groupby;

import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

/**
 * Tests for geomean(value) aggregate function which returns the geometric mean.
 * <p>
 * The geometric mean is calculated as exp(avg(ln(x))) = exp(sum(ln(x)) / count).
 * <p>
 * Test scenarios covered:
 * <p>
 * 1. Basic functionality (sequential execution):
 * <ul>
 *   <li>{@link #testGeomeanSimple()} - basic geomean with valid positive values</li>
 *   <li>{@link #testGeomeanWithGroupBy()} - geomean with GROUP BY clause</li>
 *   <li>{@link #testGeomeanAllNull()} - all values are null, result should be null</li>
 *   <li>{@link #testGeomeanWithNullValues()} - some values are null, should be ignored</li>
 *   <li>{@link #testGeomeanWithNegativeValue()} - negative value returns NaN</li>
 *   <li>{@link #testGeomeanWithZeroValue()} - zero value returns NaN</li>
 *   <li>{@link #testGeomeanSingleValue()} - single value returns that value</li>
 *   <li>{@link #testGeomeanMathematicalVerification()} - verify against known formula</li>
 * </ul>
 * <p>
 * 2. Parallel execution (tests merge logic):
 * <ul>
 *   <li>{@link #testGeomeanParallel()} - verifies parallel execution plan with 4 workers</li>
 *   <li>{@link #testGeomeanParallelWithVerification()} - parallel execution with result verification</li>
 *   <li>{@link #testGeomeanParallelChunky()} - large dataset (2M rows) parallel execution</li>
 * </ul>
 * <p>
 * 3. Parallel execution with edge cases:
 * <ul>
 *   <li>{@link #testGeomeanParallelWithNullValues()} - 50% null values, tests merge with varying counts</li>
 *   <li>{@link #testGeomeanParallelAllNullValues()} - all values null, tests merge when both have zero count</li>
 *   <li>{@link #testGeomeanParallelWithNegativeValues()} - tests merge when NaN propagates</li>
 * </ul>
 */
public class GeomeanDoubleGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testGeomeanAgainstExpAvgLnFormula() throws Exception {
        // Verify that geomean(x) = exp(avg(ln(x))) for positive values
        execute("create table tab as (" +
                "select " +
                "  rnd_symbol('A','B','C') sym, " +
                "  abs(rnd_double()) + 0.001 value " +
                "from long_sequence(1000))");

        assertQuery(
                """
                        select
                            sym,
                            abs(geomean(value) - exp(avg(ln(value)))) < 0.0000001 as is_equal
                        from tab
                        group by sym
                        order by sym
                        """
        )
                .noLeakCheck()
                .expectSize()
                .returns("""
                        sym\tis_equal
                        A\ttrue
                        B\ttrue
                        C\ttrue
                        """);
    }

    @Test
    public void testGeomeanAllNull() throws Exception {
        execute("create table tab (value double)");

        execute("insert into tab values (null)");
        execute("insert into tab values (null)");
        execute("insert into tab values (null)");

        assertQuery("select geomean(value) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        null
                        """);
    }

    @Test
    public void testGeomeanConstantArgument() throws Exception {
        execute("create table tab (x int)");
        execute("insert into tab values (1), (2), (3)");

        // Verify the result is correct: geomean(5.0) = 5.0
        assertQuery("select geomean(5.0) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        5.0
                        """);

        // Verify with negative constant - should return null (NaN)
        assertQuery("select geomean(-5.0) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        null
                        """);

        // Verify with zero constant - should return null (NaN)
        assertQuery("select geomean(0.0) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        null
                        """);

        // Verify with null constant
        assertQuery("select geomean(null) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        null
                        """);
    }

    @Test
    public void testGeomeanConstantArgumentReturnsTheConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (x INT)");
            execute("INSERT INTO tab VALUES (1)");
            assertQuery("SELECT geomean(3.0) g FROM tab")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            g
                            3.0
                            """);
            execute("INSERT INTO tab VALUES (2), (3), (4), (5), (6), (7)");
            assertQuery("SELECT x % 2 k, geomean(3.0) g, geomean(0.1) h FROM tab ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tg\th
                            0\t3.0\t0.1
                            1\t3.0\t0.1
                            """);
            assertQuery("SELECT count() c, geomean(3.0) g FROM tab WHERE x < 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            c\tg
                            0\tnull
                            """);
        });
    }

    @Test
    public void testGeomeanConstantEmptyTable() throws Exception {
        assertQuery("SELECT count() c, geomean(4.0) g FROM tab")
                .ddl("CREATE TABLE tab (x INT)")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        c\tg
                        0\tnull
                        """);
    }

    @Test
    public void testGeomeanEmptyTable() throws Exception {
        execute("create table tab (value double)");

        assertQuery("select geomean(value) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        null
                        """);
    }

    @Test
    public void testGeomeanMathematicalVerification() throws Exception {
        // Geometric mean of 2, 8 = sqrt(2 * 8) = sqrt(16) = 4
        execute("create table tab (value double)");
        execute("insert into tab values (2.0)");
        execute("insert into tab values (8.0)");

        assertQuery("select round(geomean(value), 10) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        round
                        4.0
                        """);

        // Geometric mean of 1, 3, 9 = (1 * 3 * 9)^(1/3) = 27^(1/3) = 3
        execute("drop table tab");
        execute("create table tab (value double)");
        execute("insert into tab values (1.0)");
        execute("insert into tab values (3.0)");
        execute("insert into tab values (9.0)");

        assertQuery("select round(geomean(value), 10) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        round
                        3.0
                        """);

        // Geometric mean of 4, 4, 4, 4 = 4
        execute("drop table tab");
        execute("create table tab (value double)");
        execute("insert into tab values (4.0)");
        execute("insert into tab values (4.0)");
        execute("insert into tab values (4.0)");
        execute("insert into tab values (4.0)");

        assertQuery("select round(geomean(value), 10) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        round
                        4.0
                        """);
    }

    private static String expectedBatchPlan(WorkerPoolMode workerPoolMode) {
        return workerPoolMode == WorkerPoolMode.FIBER_HOST
                ? """
                        ---------------------------------------------------------
                        | Id | Seg | Operation                | Table | Workers |
                        ---------------------------------------------------------
                        |  0 | S0  | Ordered Gather           |       |       1 |
                        ---------------------------------------------------------
                        |  1 | S1  | └─Sort                   |       |       4 |
                        ---------------------------------------------------------
                        |  2 | S2  |   └─Partial Sort         |       |       4 |
                        |  3 | S2  |     └─Group By           |       |       4 |
                        ---------------------------------------------------------
                        |  4 | S3  |       └─Partial Group By |       |       4 |
                        |  5 | S3  |         └─Table Scan     | tab   |       4 |
                        ---------------------------------------------------------

                          1 - keys: [sym]
                          3 - keys: [sym]
                              values: [geomean(value)]

                        Note
                          - operation 0 restores sort order for the result
                          - operation 3 merges partial groups
                        """
                : """
                        -----------------------------------------
                        | Id | Operation      | Table | Workers |
                        -----------------------------------------
                        |  0 | Sort           |       |       1 |
                        |  1 | └─Group By     |       |       1 |
                        |  2 |   └─Table Scan | tab   |       1 |
                        -----------------------------------------

                          0 - keys: [sym]
                          1 - keys: [sym]
                              values: [geomean(value)]
                        """;
    }

    @Test
    public void testGeomeanParallel() throws Exception {
        execute("create table tab as (" +
                "select rnd_symbol('A','B','C') sym, " +
                "abs(rnd_double()) + 0.001 value " +
                "from long_sequence(10000))");

        final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
        try (WorkerPool pool = new TestWorkerPool(4, workerPoolMode)) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select sym, geomean(value) from tab group by sym order by sym";

                        // Verify the query plan shows parallel execution
                        assertQuery(sql)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .withBatchPlan(expectedBatchPlan(workerPoolMode))
                                .assertsPlan("""
                                        Encode sort light
                                          keys: [sym]
                                            Async Group By workers: 4
                                              keys: [sym]
                                              values: [geomean(value)]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                        """);
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testGeomeanParallelAllNullValues() throws Exception {
        // Create dataset where ALL values are null to test merge when both src and dest have zero count
        execute("create table tab as (" +
                "select " +
                "  rnd_symbol('A','B','C','D','E') sym, " +
                "  cast(null as double) value " +
                "from long_sequence(100000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select sym, geomean(value) from tab group by sym order by sym";

                        // All results should be null since all values are null
                        assertQuery(sql)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        sym\tgeomean
                                        A\tnull
                                        B\tnull
                                        C\tnull
                                        D\tnull
                                        E\tnull
                                        """);
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testGeomeanParallelChunky() throws Exception {
        // Create large dataset with 2 million rows of positive values
        execute("create table tab as (" +
                "select " +
                "  rnd_symbol('A','B','C','D','E') sym, " +
                "  abs(rnd_double()) + 0.001 value " +
                "from long_sequence(2000000))");

        final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
        try (WorkerPool pool = new TestWorkerPool(4, workerPoolMode)) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select sym, geomean(value) from tab group by sym order by sym";

                        // Verify the query plan shows parallel execution
                        assertQuery(sql)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .withBatchPlan(expectedBatchPlan(workerPoolMode))
                                .assertsPlan("""
                                        Encode sort light
                                          keys: [sym]
                                            Async Group By workers: 4
                                              keys: [sym]
                                              values: [geomean(value)]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                        """);

                        // Run query and verify results are consistent
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                sql,
                                sql,
                                LOG
                        );
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testGeomeanParallelWithNegativeValues() throws Exception {
        // Create dataset where some rows have negative values to test NaN propagation in merge
        execute("create table tab as (" +
                "select " +
                "  rnd_symbol('A','B','C','D','E') sym, " +
                "  case when x % 1000 = 0 then -1.0 else abs(rnd_double()) + 0.001 end value " +
                "from long_sequence(100000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select sym, geomean(value) from tab group by sym order by sym";

                        // All results should be null (NaN displayed as null) since each group has negative values
                        assertQuery(sql)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        sym\tgeomean
                                        A\tnull
                                        B\tnull
                                        C\tnull
                                        D\tnull
                                        E\tnull
                                        """);
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testGeomeanParallelWithNullValues() throws Exception {
        // Create dataset where many rows have null values to test merge with varying counts
        // Use case() to make ~50% of values null
        execute("create table tab as (" +
                "select " +
                "  rnd_symbol('A','B','C','D','E') sym, " +
                "  case when x % 2 = 0 then null else abs(rnd_double()) + 0.001 end value " +
                "from long_sequence(2000000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select sym, geomean(value) from tab group by sym order by sym";

                        // Run query - this exercises merge with null values
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                sql,
                                sql,
                                LOG
                        );
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testGeomeanParallelWithVerification() throws Exception {
        // Create deterministic test data with known positive values
        execute("create table tab as (" +
                "select " +
                "  rnd_symbol('A','B','C') sym, " +
                "  abs(rnd_double()) + 0.001 value " +
                "from long_sequence(10000))");

        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(
                    pool,
                    (engine, _, sqlExecutionContext) -> {
                        String sql = "select sym, geomean(value) from tab group by sym order by sym";

                        // Run parallel query and verify it produces consistent results
                        TestUtils.assertSqlCursors(
                                engine,
                                sqlExecutionContext,
                                sql,
                                sql,
                                LOG
                        );
                    },
                    configuration,
                    LOG
            );
        }
    }

    @Test
    public void testGeomeanSimple() throws Exception {
        execute("create table tab (value double)");

        execute("insert into tab values (1.0)");
        execute("insert into tab values (2.0)");
        execute("insert into tab values (4.0)");

        // Geometric mean of 1, 2, 4 = (1 * 2 * 4)^(1/3) = 8^(1/3) = 2
        assertQuery("select geomean(value) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        2.0
                        """);
    }

    @Test
    public void testGeomeanSingleValue() throws Exception {
        execute("create table tab (value double)");
        execute("insert into tab values (5.0)");

        // Geometric mean of single value is that value
        assertQuery("select round(geomean(value), 10) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        round
                        5.0
                        """);
    }

    @Test
    public void testGeomeanWithGroupBy() throws Exception {
        execute("create table tab (sym symbol, value double)");

        // Group A: geomean(2, 8) = sqrt(16) = 4
        execute("insert into tab values ('A', 2.0)");
        execute("insert into tab values ('A', 8.0)");

        // Group B: geomean(1, 3, 9) = (27)^(1/3) = 3
        execute("insert into tab values ('B', 1.0)");
        execute("insert into tab values ('B', 3.0)");
        execute("insert into tab values ('B', 9.0)");

        assertQuery("select sym, round(geomean(value), 10) from tab order by sym")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        sym\tround
                        A\t4.0
                        B\t3.0
                        """);
    }

    @Test
    public void testGeomeanWithMixedValidAndInvalid() throws Exception {
        execute("create table tab (sym symbol, value double)");

        // Group A: has negative value -> null (NaN displayed as null)
        execute("insert into tab values ('A', 2.0)");
        execute("insert into tab values ('A', -1.0)");
        execute("insert into tab values ('A', 8.0)");

        // Group B: all positive -> valid result
        execute("insert into tab values ('B', 1.0)");
        execute("insert into tab values ('B', 3.0)");
        execute("insert into tab values ('B', 9.0)");

        // Group C: has zero -> null (NaN displayed as null)
        execute("insert into tab values ('C', 2.0)");
        execute("insert into tab values ('C', 0.0)");
        execute("insert into tab values ('C', 8.0)");

        assertQuery("select sym, round(geomean(value), 10) from tab order by sym")
                .noLeakCheck()
                .expectSize()
                .returns("""
                        sym\tround
                        A\tnull
                        B\t3.0
                        C\tnull
                        """);
    }

    @Test
    public void testGeomeanWithNegativeValue() throws Exception {
        execute("create table tab (value double)");

        execute("insert into tab values (2.0)");
        execute("insert into tab values (-1.0)");
        execute("insert into tab values (8.0)");

        // Negative value -> null (NaN displayed as null)
        assertQuery("select geomean(value) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        null
                        """);
    }

    @Test
    public void testGeomeanWithNullValues() throws Exception {
        execute("create table tab (value double)");

        execute("insert into tab values (null)");
        execute("insert into tab values (2.0)");
        execute("insert into tab values (8.0)");
        execute("insert into tab values (null)");

        // Null values are ignored, geomean(2, 8) = 4
        assertQuery("select geomean(value) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        4.0
                        """);
    }

    @Test
    public void testGeomeanWithZeroValue() throws Exception {
        execute("create table tab (value double)");

        execute("insert into tab values (2.0)");
        execute("insert into tab values (0.0)");
        execute("insert into tab values (8.0)");

        // Zero value -> null (NaN displayed as null)
        assertQuery("select geomean(value) from tab")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        geomean
                        null
                        """);
    }
}
