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

import io.questdb.PropertyKey;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Test;

/**
 * Tests for arg_max(varchar, timestamp) - returns varchar value at max timestamp key.
 */
public class ArgMaxVarcharTimestampGroupByFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testArgMaxAllNull() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES (null, null), (null, null)");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxEmptyStringValue() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES ('', '2023-01-05T00:00:00.000000Z'), ('beta', '2023-01-03T00:00:00.000000Z')");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxEmptyTable() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxMixedNullValueAndNullKey() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES (null, '2023-01-05T00:00:00.000000Z'), ('beta', null)");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxParallel() throws Exception {
        execute("CREATE TABLE tab AS (" +
                "SELECT rnd_symbol('A','B','C') sym, " +
                "rnd_varchar('foo','bar','baz','qux') value, " +
                "timestamp_sequence(0, 1000) key " +
                "FROM long_sequence(10000))");

        final WorkerPoolMode workerPoolMode = TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG));
        try (WorkerPool pool = new TestWorkerPool(4, workerPoolMode)) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "SELECT sym, arg_max(value, key) FROM tab GROUP BY sym ORDER BY sym";

                // Verify the query plan shows parallel execution
                assertQuery(sql)
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .withBatchPlan(workerPoolMode == WorkerPoolMode.FIBER_HOST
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
                                              values: [arg_max(value, key)]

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
                                              values: [arg_max(value, key)]
                                        """)
                        .assertsPlan(
                                """
                                        Encode sort light
                                          keys: [sym]
                                            Async Group By workers: 4
                                              keys: [sym]
                                              values: [arg_max(value,key)]
                                              filter: null
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                        """
                        );
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxParallelAllNullKeys() throws Exception {
        execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, CAST(null AS timestamp) key FROM long_sequence(100000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "SELECT sym, arg_max(value, key) FROM tab GROUP BY sym ORDER BY sym";
                assertQuery(sql)
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .returns("sym\targ_max\nA\t\nB\t\nC\t\nD\t\nE\t\n");
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxParallelChunky() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, timestamp_sequence(0, 1000) key FROM long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "SELECT sym, arg_max(value, key) FROM tab GROUP BY sym ORDER BY sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxParallelMergeNullDestValidSrc() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, CASE WHEN x <= 10_000 THEN CAST(null AS timestamp) ELSE timestamp_sequence(0, 1000) END key FROM long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "SELECT sym, arg_max(value, key) FROM tab GROUP BY sym ORDER BY sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxParallelWithNullKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        execute("CREATE TABLE tab AS (SELECT rnd_symbol('A','B','C','D','E') sym, rnd_varchar('foo','bar','baz','qux') value, CASE WHEN x % 2 = 0 THEN CAST(null AS timestamp) ELSE timestamp_sequence(0, 1000) END key FROM long_sequence(20_000))");
        try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
            TestUtils.execute(pool, (engine, _, sqlExecutionContext) -> {
                String sql = "SELECT sym, arg_max(value, key) FROM tab GROUP BY sym ORDER BY sym";
                TestUtils.assertSqlCursors(engine, sqlExecutionContext, ArgMinMaxTestUtils.ARG_MAX_ORACLE, sql, LOG);
            }, configuration, LOG);
        }
    }

    @Test
    public void testArgMaxSimple() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES ('alpha', '2023-01-01T00:00:00.000000Z'), ('beta', '2023-01-03T00:00:00.000000Z'), ('gamma', '2023-01-02T00:00:00.000000Z')");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\nbeta\n");
    }

    @Test
    public void testArgMaxTieBreaking() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES ('alpha', '2023-01-03T00:00:00.000000Z'), ('beta', '2023-01-03T00:00:00.000000Z'), ('gamma', '2023-01-01T00:00:00.000000Z')");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\nalpha\n");
    }

    @Test
    public void testArgMaxWithGroupBy() throws Exception {
        execute("CREATE TABLE tab (sym symbol, value varchar, key timestamp)");
        execute("""
                INSERT INTO tab VALUES
                    ('A', 'alpha', '2023-01-01T00:00:00.000000Z'),
                    ('A', 'beta', '2023-01-03T00:00:00.000000Z'),
                    ('B', 'gamma', '2023-01-05T00:00:00.000000Z'),
                    ('B', 'delta', '2023-01-04T00:00:00.000000Z')
                """);
        assertQuery("SELECT sym, arg_max(value, key) FROM tab ORDER BY sym").expectSize().returns("sym\targ_max\nA\tbeta\nB\tgamma\n");
    }

    @Test
    public void testArgMaxWithNullKey() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES ('alpha', null), ('beta', '2023-01-03T00:00:00.000000Z'), ('gamma', '2023-01-02T00:00:00.000000Z')");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\nbeta\n");
    }

    @Test
    public void testArgMaxWithNullValue() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES (null, '2023-01-05T00:00:00.000000Z'), ('beta', '2023-01-03T00:00:00.000000Z')");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\n\n");
    }

    @Test
    public void testArgMaxWithNullValueNotAtMax() throws Exception {
        execute("CREATE TABLE tab (value varchar, key timestamp)");
        execute("INSERT INTO tab VALUES (null, '2023-01-01T00:00:00.000000Z'), ('beta', '2023-01-03T00:00:00.000000Z')");
        assertQuery("SELECT arg_max(value, key) FROM tab").noRandomAccess().expectSize().returns("arg_max\nbeta\n");
    }
}
